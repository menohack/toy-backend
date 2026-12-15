// profile (M3): one document per player: level, XP, MMR, win/loss record.
//   consumes account.created (creates the profile), match.completed (XP + MMR; liveops xp_multiplier),
//            profile.requests (profile.get)                         (group "profile")
//   produces profile.updated (via the outbox; a full snapshot with a per-player `rev`), replies
//
// profile.updated is compacted by player_id, so leaderboard and matchmaking can rebuild their
// projections by replaying it. Relays may publish two updates for one player out of order, so every
// snapshot carries `rev` (incremented on each change) and consumers ignore anything older than what
// they have. That makes them order-insensitive instead of needing an ordered relay.
//
// A player's events arrive on different topics (account.created, match.completed) with no ordering
// between them, so every handler upserts: whichever comes first creates the document.

#include <csignal>
#include <optional>
#include <thread>
#include <vector>

#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/json.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/options/replace.hpp>
#include <mongocxx/uri.hpp>
#include <pthread.h>

#include "rating.hpp"
#include "toy/common/config.hpp"
#include "toy/common/live_config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/store/mongo.hpp"

using bsoncxx::builder::basic::kvp;
using bsoncxx::builder::basic::make_document;
using nlohmann::json;
namespace topics = toy::topics;

namespace {

json fresh_profile(const std::string& player_id) {
    return {{"_id", player_id}, {"username", ""},          {"level", 1},  {"xp", 0}, {"mmr", profile::kStartMmr},
            {"wins", 0},        {"losses", 0},             {"matches", 0}, {"rev", 0}};
}

// The public shape of a profile (profile.updated payload and the GET body).
json snapshot(const json& p) {
    json s = p;
    s["player_id"] = s["_id"];
    s.erase("_id");
    return s;
}

class Service {
public:
    Service(const std::string& uri, const std::string& db, toy::kafka::Producer& producer,
            const toy::LiveConfig& config)
        : client_{mongocxx::uri{uri}}, db_{client_[db]}, producer_(producer), config_(config) {
        toy::mongo::ensure_collections(db_, {"profiles"});
    }

    void handle(const toy::kafka::InMessage& m) {
        auto e = toy::Envelope::parse(m.value);
        if (m.topic == topics::kAccountCreated) return on_account_created(e);
        if (m.topic == topics::kMatchCompleted) return on_match_completed(e);
        if (!e.reply_to) return;
        if (e.type == "profile.get") {
            auto p = load(nullptr, e.payload.value("player_id", ""));
            if (!p) return reply_now(e, 404, {{"error", "no such profile"}});
            return reply_now(e, 200, snapshot(*p));
        }
        reply_now(e, 400, {{"error", "unknown request type " + e.type}});
    }

private:
    void on_account_created(const toy::Envelope& e) {
        auto player_id = e.payload.at("player_id").get<std::string>();
        transact(e, [&](mongocxx::client_session& s) {
            auto p = load(&s, player_id).value_or(fresh_profile(player_id));
            p["username"] = e.payload.value("username", "");
            save(s, e, p);
        });
    }

    void on_match_completed(const toy::Envelope& e) {
        if (e.payload.value("status", "") != "completed") return;  // abandoned: nobody played
        transact(e, [&](mongocxx::client_session& s) {
            std::vector<json> players;
            std::vector<int> mmr;
            std::vector<bool> won;
            for (auto& p : e.payload.at("players")) {
                auto id = p.at("player_id").get<std::string>();
                auto doc = load(&s, id).value_or(fresh_profile(id));
                doc["_result"] = p.value("result", "loss");  // no_show counts as a loss
                mmr.push_back(doc["mmr"].get<int>());
                won.push_back(doc["_result"] == "win");
                players.push_back(std::move(doc));
            }
            auto deltas = profile::mmr_deltas(mmr, won);
            auto multiplier = config_.number("xp_multiplier", 1.0);
            for (std::size_t i = 0; i < players.size(); ++i) {
                auto& p = players[i];
                auto result = p["_result"].get<std::string>();
                p.erase("_result");
                p["mmr"] = mmr[i] + deltas[i];
                // The multiplier in force when the result is *processed* (see DESIGN.md, M4).
                p["xp"] = p["xp"].get<int>() + static_cast<int>(profile::xp_for(result) * multiplier);
                p["level"] = 1 + p["xp"].get<int>() / profile::kXpPerLevel;
                p["matches"] = p["matches"].get<int>() + 1;
                auto record = result == "win" ? "wins" : "losses";
                p[record] = p[record].get<int>() + 1;
                save(s, e, p);
            }
        });
    }

    // Runs `body` in a transaction together with the inbox check; skips redeliveries.
    template <typename F>
    void transact(const toy::Envelope& e, F&& body) {
        auto session = client_.start_session();
        session.with_transaction([&](mongocxx::client_session* s) {
            if (!toy::mongo::inbox_try_mark(*s, db_, e.event_id)) return;
            body(*s);
        });
    }

    std::optional<json> load(mongocxx::client_session* s, const std::string& player_id) {
        auto filter = make_document(kvp("_id", player_id));
        auto doc = s ? db_["profiles"].find_one(*s, filter.view()) : db_["profiles"].find_one(filter.view());
        if (!doc) return std::nullopt;
        return json::parse(bsoncxx::to_json(doc->view(), bsoncxx::ExtendedJsonMode::k_relaxed));
    }

    // Bumps rev, writes the document, and outboxes the new snapshot.
    void save(mongocxx::client_session& s, const toy::Envelope& cause, json p) {
        p["rev"] = p["rev"].get<long long>() + 1;
        mongocxx::options::replace upsert;
        upsert.upsert(true);
        db_["profiles"].replace_one(s, make_document(kvp("_id", p["_id"].get<std::string>())),
                                    bsoncxx::from_json(p.dump()), upsert);
        auto id = p["_id"].get<std::string>();
        toy::mongo::outbox_insert(s, db_, topics::kProfileUpdated,
                                  toy::Envelope::caused_by(cause, "profile.updated", id, snapshot(p)));
    }

    void reply_now(const toy::Envelope& req, int status, json body) {
        auto reply = toy::Envelope::reply(req, status, std::move(body));
        producer_.produce_and_wait({{topics::kGatewayInbound, reply.key, reply.dump()}});
    }

    mongocxx::client client_;
    mongocxx::database db_;
    toy::kafka::Producer& producer_;
    const toy::LiveConfig& config_;
};

}  // namespace

int main() {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    const auto brokers = toy::env("KAFKA_BROKERS", "kafka:9092");
    const auto mongo_uri = toy::env_required("MONGO_URI");
    const auto mongo_db = toy::env("MONGO_DB", "profile");
    const auto instance = toy::instance_id();
    toy::log::info("profile starting: instance={}", instance);
    toy::mongo::init();

    toy::kafka::Producer producer(brokers, instance);
    toy::LiveConfig config;

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "liveops", [&](std::stop_token st) { config.run(st, brokers, "profile", instance); });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) {
            toy::mongo::run_outbox_relay(st, mongo_uri, mongo_db, producer, instance);
        });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            Service service(mongo_uri, mongo_db, producer, config);
            toy::kafka::Consumer consumer(brokers, "profile", instance,
                                          {topics::kAccountCreated, topics::kMatchCompleted, topics::kProfileRequests});
            toy::log::info("consuming {}, {}, {}", topics::kAccountCreated, topics::kMatchCompleted,
                           topics::kProfileRequests);
            consumer.run(st, [&](const toy::kafka::InMessage& m) { service.handle(m); });
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();
    return 0;
}
