// matchmaking (M2): a ticket pool per queue, and a matcher that groups tickets by MMR.
//   consumes matchmaking.requests (ticket create/get/cancel), match.allocated,
//            profile.updated (the MMR projection)                              (group "matchmaking")
//            liveops.config (every instance: queues.closed)
//   produces gateway.inbound (replies), match.formed (via the outbox)
// Threads: outbox relay, consumer, matcher. The matcher for a queue runs on whichever instance holds
// that queue's Redis lease; the form_match check-and-set keeps it safe if two briefly overlap.

#include <algorithm>
#include <chrono>
#include <csignal>
#include <map>
#include <sstream>
#include <thread>
#include <vector>

#include <pthread.h>

#include "matcher.hpp"
#include "pool.hpp"
#include "toy/common/config.hpp"
#include "toy/common/live_config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/common/uuid.hpp"
#include "toy/store/redis.hpp"

using nlohmann::json;
namespace topics = toy::topics;

namespace {

constexpr auto kMatcherTick = std::chrono::milliseconds(200);
constexpr int kLeaseMs = 3000;

long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
        .count();
}

// "duel:2,brawl:4" -> {duel: 2, brawl: 4}
std::map<std::string, std::size_t> parse_queues(const std::string& spec) {
    std::map<std::string, std::size_t> out;
    std::stringstream ss(spec);
    for (std::string item; std::getline(ss, item, ',');) {
        auto colon = item.find(':');
        if (colon == std::string::npos) throw std::runtime_error("bad QUEUES entry: " + item);
        out[item.substr(0, colon)] = std::stoul(item.substr(colon + 1));
    }
    return out;
}

class Service {
public:
    Service(const std::string& redis_uri, toy::kafka::Producer& producer, std::map<std::string, std::size_t> queues,
            const toy::LiveConfig& config)
        : pool_(redis_uri), producer_(producer), queues_(std::move(queues)), config_(config) {}

    void handle(const toy::kafka::InMessage& m) {
        auto e = toy::Envelope::parse(m.value);
        if (m.topic == topics::kMatchAllocated) return on_allocated(e);
        if (m.topic == topics::kProfileUpdated) {
            pool_.apply_mmr(e.payload.at("player_id").get<std::string>(), e.payload.at("mmr").get<int>(),
                            e.payload.at("rev").get<long long>());
            return;
        }
        if (!e.reply_to) return toy::log::warn("dropping {} {}: no reply_to", e.type, e.event_id);
        auto player = e.payload.value("player_id", "");
        if (e.type == "matchmaking.ticket.create") {
            auto queue = e.payload.value("queue", "");
            if (!queues_.contains(queue)) return reply_now(e, 400, {{"error", "unknown queue " + queue}});
            for (auto& closed : config_.value("queues.closed", json::array()))
                if (closed == queue) return reply_now(e, 409, {{"error", "queue " + queue + " is closed"}});
            pool_.create(e, player, queue, toy::new_uuid(), pool_.mmr_of(player), now_ms());
        } else if (e.type == "matchmaking.ticket.get") {
            auto t = pool_.get(e.payload.value("ticket_id", ""));
            if (!t || t->player_id != player) return reply_now(e, 404, {{"error", "no such ticket"}});
            json body = {{"ticket_id", t->ticket_id}, {"queue", t->queue}, {"status", t->status}};
            if (!t->match_id.empty()) body["match_id"] = t->match_id;
            if (t->status == "ready") {
                body["server_addr"] = t->server_addr;
                body["join_token"] = t->join_token;
            }
            reply_now(e, 200, body);
        } else if (e.type == "matchmaking.ticket.cancel") {
            pool_.cancel(e, player, e.payload.value("ticket_id", ""));
        } else {
            reply_now(e, 400, {{"error", "unknown request type " + e.type}});
        }
    }

private:
    void on_allocated(const toy::Envelope& e) {
        std::vector<matchmaking::Assignment> assignments;
        for (auto& p : e.payload.at("players"))
            assignments.push_back({p.at("ticket_id").get<std::string>(), p.at("join_token").get<std::string>()});
        pool_.apply_allocation(e, e.payload.at("match_id").get<std::string>(),
                               e.payload.at("server_addr").get<std::string>(), assignments);
    }

    void reply_now(const toy::Envelope& req, int status, json body) {
        auto reply = toy::Envelope::reply(req, status, std::move(body));
        producer_.produce_and_wait({{topics::kGatewayInbound, reply.key, reply.dump()}});
    }

    matchmaking::Pool pool_;
    toy::kafka::Producer& producer_;
    std::map<std::string, std::size_t> queues_;
    const toy::LiveConfig& config_;
};

void run_matcher(std::stop_token st, const std::string& redis_uri, const std::map<std::string, std::size_t>& queues,
                 const std::string& instance, std::chrono::seconds queue_timeout) {
    matchmaking::Pool pool(redis_uri);
    matchmaking::Rules rules;
    std::map<std::string, bool> leading;
    while (toy::sleep_for(st, kMatcherTick)) {
        for (auto& [queue, size] : queues) {
            bool lead = pool.hold_lease(queue, instance, kLeaseMs);
            if (lead != leading[queue]) toy::log::info("matcher for queue {}: {}", queue, lead ? "leading" : "standby");
            leading[queue] = lead;
            if (!lead) continue;

            auto now = now_ms();
            auto tickets = pool.searching(queue);
            std::vector<matchmaking::Waiting> waiting;
            for (auto& t : tickets) {
                if (now - t.created_ms > queue_timeout.count() * 1000 &&
                    pool.expire(queue, t.ticket_id, now - queue_timeout.count() * 1000)) {
                    toy::log::info("ticket {} expired in {}", t.ticket_id, queue);
                    continue;
                }
                waiting.push_back({t.ticket_id, t.mmr, (now - t.created_ms) / 1000.0});
            }

            for (auto& group : matchmaking::form_groups(waiting, size, rules)) {
                auto match_id = toy::new_uuid();
                std::vector<std::string> ids;
                for (auto i : group) ids.push_back(waiting[i].ticket_id);
                auto formed = toy::Envelope::make("match.formed", match_id, json::object());
                if (pool.form_match(queue, match_id, ids, formed, now)) {
                    toy::log::info("formed match {} in {}: mmr {}..{}, oldest wait {:.1f}s", match_id, queue,
                                   waiting[group.front()].mmr, waiting[group.back()].mmr,
                                   [&] {
                                       double w = 0;
                                       for (auto i : group) w = std::max(w, waiting[i].wait_s);
                                       return w;
                                   }());
                }
            }
        }
    }
}

}  // namespace

int main() {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    const auto brokers = toy::env("KAFKA_BROKERS", "kafka:9092");
    const auto redis_uri = toy::env_required("REDIS_URI");
    const auto queues = parse_queues(toy::env("QUEUES", "duel:2,brawl:4"));
    const auto queue_timeout = std::chrono::seconds(toy::env_int("QUEUE_TIMEOUT_S", 60));
    const auto instance = toy::instance_id();
    toy::log::info("matchmaking starting: instance={} queues={}", instance, toy::env("QUEUES", "duel:2,brawl:4"));

    toy::kafka::Producer producer(brokers, instance);
    toy::LiveConfig config;

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "liveops", [&](std::stop_token st) { config.run(st, brokers, "matchmaking", instance); });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) {
            toy::redis::run_outbox_relay(st, redis_uri, producer, instance);
        });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            Service service(redis_uri, producer, queues, config);
            toy::kafka::Consumer consumer(brokers, "matchmaking", instance,
                                          {topics::kMatchmakingRequests, topics::kMatchAllocated, topics::kProfileUpdated});
            toy::log::info("consuming {}, {}, {}", topics::kMatchmakingRequests, topics::kMatchAllocated,
                           topics::kProfileUpdated);
            consumer.run(st, [&](const toy::kafka::InMessage& m) { service.handle(m); });
        });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "matcher",
                         [&](std::stop_token st) { run_matcher(st, redis_uri, queues, instance, queue_timeout); });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();
    return 0;
}
