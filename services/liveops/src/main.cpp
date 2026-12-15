// liveops (M4): remote config and timed events, set by an admin, followed by the services.
//   consumes liveops.requests (liveops.set from admins, liveops.get)   (group "liveops")
//   produces liveops.config (via the outbox; compacted, 1 partition), replies
//
// Known keys (anything else is rejected, so a typo can't silently do nothing):
//   xp_multiplier      number 1..5         profile: XP per match (a double-XP weekend is 2)
//   store.discount_pct integer 0..90       store: a sale on every catalog price
//   queues.closed      array of queue ids  matchmaking: refuses new tickets for these queues
// Each may carry `until` (UTC ISO-8601) to end by itself. Setting a value to null clears the key.
// Every change bumps the key's `rev`; followers (toy::LiveConfig) ignore older revs.

#include <csignal>
#include <thread>
#include <vector>

#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/json.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/options/replace.hpp>
#include <mongocxx/uri.hpp>
#include <pthread.h>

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

// Empty string if valid, else why not.
std::string validate(const std::string& key, const json& v) {
    if (v.is_null()) return "";
    if (key == "xp_multiplier") return v.is_number() && v.get<double>() >= 1 && v.get<double>() <= 5 ? "" : "must be 1..5";
    if (key == "store.discount_pct")
        return v.is_number_integer() && v.get<int>() >= 0 && v.get<int>() <= 90 ? "" : "must be an integer 0..90";
    if (key == "queues.closed") {
        if (!v.is_array()) return "must be an array of queue ids";
        for (auto& q : v)
            if (!q.is_string()) return "must be an array of queue ids";
        return "";
    }
    return "unknown key (xp_multiplier, store.discount_pct, queues.closed)";
}

class Service {
public:
    Service(const std::string& uri, const std::string& db, toy::kafka::Producer& producer)
        : client_{mongocxx::uri{uri}}, db_{client_[db]}, producer_(producer) {
        toy::mongo::ensure_collections(db_, {"config"});
    }

    void handle(const toy::Envelope& e) {
        if (!e.reply_to) return;
        if (e.type == "liveops.get") return get(e);
        if (e.type == "liveops.set") return set(e);
        reply_now(e, 400, {{"error", "unknown request type " + e.type}});
    }

private:
    void set(const toy::Envelope& e) {
        auto key = e.payload.value("key", "");
        auto value = e.payload.value("value", json());
        if (auto why = validate(key, value); !why.empty()) return reply_now(e, 400, {{"error", key + ": " + why}});
        json until = nullptr;
        if (e.payload.contains("until") && !e.payload["until"].is_null()) {
            if (!e.payload["until"].is_string() || !toy::parse_utc(e.payload["until"]))
                return reply_now(e, 400, {{"error", "until must be UTC ISO-8601, e.g. 2026-12-31T23:59:59Z"}});
            until = e.payload["until"];
        }

        auto session = client_.start_session();
        session.with_transaction([&](mongocxx::client_session* s) {
            if (!toy::mongo::inbox_try_mark(*s, db_, e.event_id)) return;
            long long rev = 0;
            if (auto doc = db_["config"].find_one(*s, make_document(kvp("_id", key)))) {
                rev = json::parse(bsoncxx::to_json(doc->view(), bsoncxx::ExtendedJsonMode::k_relaxed)).value("rev", 0LL);
            }
            json entry = {{"key", key}, {"value", value}, {"until", until}, {"rev", rev + 1},
                          {"updated_at", e.occurred_at}, {"updated_by", e.payload.value("admin", "")}};
            json doc = entry;
            doc["_id"] = key;
            mongocxx::options::replace upsert;
            upsert.upsert(true);
            db_["config"].replace_one(*s, make_document(kvp("_id", key)), bsoncxx::from_json(doc.dump()), upsert);
            toy::mongo::outbox_insert(*s, db_, topics::kLiveopsConfig,
                                      toy::Envelope::caused_by(e, "liveops.config", key, entry));
            toy::mongo::outbox_insert(*s, db_, topics::kGatewayInbound, toy::Envelope::reply(e, 200, entry));
        });
        toy::log::info("set {} = {} until {}", key, value.dump(), until.dump());
    }

    void get(const toy::Envelope& e) {
        json body = json::object();
        auto now = std::chrono::system_clock::now();
        for (auto&& doc : db_["config"].find(make_document())) {
            auto c = json::parse(bsoncxx::to_json(doc, bsoncxx::ExtendedJsonMode::k_relaxed));
            if (c["value"].is_null()) continue;
            bool active = !c["until"].is_string() || now <= toy::parse_utc(c["until"]).value_or(now);
            body[c["key"].get<std::string>()] = {{"value", c["value"]}, {"until", c["until"]}, {"active", active}};
        }
        reply_now(e, 200, body);
    }

    void reply_now(const toy::Envelope& req, int status, json body) {
        auto reply = toy::Envelope::reply(req, status, std::move(body));
        producer_.produce_and_wait({{topics::kGatewayInbound, reply.key, reply.dump()}});
    }

    mongocxx::client client_;
    mongocxx::database db_;
    toy::kafka::Producer& producer_;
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
    const auto mongo_db = toy::env("MONGO_DB", "liveops");
    const auto instance = toy::instance_id();
    toy::log::info("liveops starting: instance={}", instance);
    toy::mongo::init();

    toy::kafka::Producer producer(brokers, instance);

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) {
            toy::mongo::run_outbox_relay(st, mongo_uri, mongo_db, producer, instance);
        });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            Service service(mongo_uri, mongo_db, producer);
            toy::kafka::Consumer consumer(brokers, "liveops", instance, {topics::kLiveopsRequests});
            toy::log::info("consuming {}", topics::kLiveopsRequests);
            consumer.run(st, [&](const toy::kafka::InMessage& m) { service.handle(toy::Envelope::parse(m.value)); });
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();
    return 0;
}
