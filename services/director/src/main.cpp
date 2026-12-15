// director (M2): assigns each formed match to a live gameserver and issues the players' join tokens.
//   consumes match.formed, match.completed     (group "director", shared by all instances)
//            gameserver.heartbeat              (a group per instance: every director reads every
//                                               heartbeat, see below)
//   produces match.allocated (via the outbox)
// When every server is full, a formed match is parked in a Redis FIFO and placed later (after a
// completion, or on the scheduler tick). The consumer never waits for capacity: the message that
// frees capacity (match.completed) may be queued behind it on the same consumer.
//
// Liveness: a server is dead when Redis hasn't seen its heartbeat for HEARTBEAT_TIMEOUT_MS. If the
// instances split the heartbeat partitions in a shared group, a director dying stalls its share for
// the consumer session timeout (10s), longer than that window, and healthy servers get reaped. So
// every instance reads every heartbeat (the writes are idempotent), and an instance that hasn't seen
// any heartbeat lately doesn't reap: it is more likely deaf than the whole fleet dead.
// Threads: outbox relay, matches consumer, heartbeat consumer, scheduler (drain + reap dead servers).

#include <atomic>
#include <chrono>
#include <csignal>
#include <thread>
#include <vector>

#include <pthread.h>

#include "fleet.hpp"
#include "toy/common/config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/common/uuid.hpp"
#include "toy/store/redis.hpp"

using nlohmann::json;
namespace topics = toy::topics;

namespace {

long long now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch())
        .count();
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
    // A server is dead after missing ~3 heartbeats (they come every 2s).
    const auto heartbeat_timeout_ms = toy::env_int("HEARTBEAT_TIMEOUT_MS", 6000);
    const auto instance = toy::instance_id();
    toy::log::info("director starting: instance={}", instance);

    toy::kafka::Producer producer(brokers, instance);
    std::atomic<long long> last_heartbeat_ms{0};  // when this instance last processed one

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) {
            toy::redis::run_outbox_relay(st, redis_uri, producer, instance);
        });
    });

    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "matches", [&](std::stop_token st) {
            director::Fleet fleet(redis_uri);
            toy::kafka::Consumer consumer(brokers, "director", instance, {topics::kMatchFormed, topics::kMatchCompleted});
            toy::log::info("consuming {}, {}", topics::kMatchFormed, topics::kMatchCompleted);
            consumer.run(st, [&](const toy::kafka::InMessage& m) {
                auto e = toy::Envelope::parse(m.value);
                auto match_id = e.payload.at("match_id").get<std::string>();
                auto now = now_ms();
                if (m.topic == topics::kMatchCompleted) {
                    auto status = e.payload.value("status", "completed");
                    if (fleet.complete(e, match_id, status, now)) toy::log::info("match {} {}", match_id, status);
                    if (auto n = fleet.drain(now, now - heartbeat_timeout_ms))
                        toy::log::info("placed {} waiting match(es)", n);
                    return;
                }
                json players = json::array();
                for (auto& p : e.payload.at("players"))
                    players.push_back({{"player_id", p.at("player_id")},
                                       {"ticket_id", p.at("ticket_id")},
                                       {"join_token", toy::new_uuid()}});
                auto queue = e.payload.value("queue", "");
                auto allocated = toy::Envelope::caused_by(e, "match.allocated", match_id, json::object());
                switch (fleet.allocate(e, match_id, queue, players, now, now - heartbeat_timeout_ms, allocated)) {
                    case director::Fleet::Allocated::kOk:
                        toy::log::info("allocated match {} ({} players)", match_id, players.size());
                        break;
                    case director::Fleet::Allocated::kDuplicate: break;
                    case director::Fleet::Allocated::kQueued:
                        toy::log::info("match {} waiting for a free server", match_id);
                        break;
                }
            });
        });
    });

    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "heartbeats", [&](std::stop_token st) {
            director::Fleet fleet(redis_uri);
            toy::kafka::Consumer consumer(brokers, "director-heartbeats-" + instance, instance,
                                          {topics::kGameserverHeartbeat}, {.offset_reset = "latest", .commit = false});
            toy::log::info("consuming {}", topics::kGameserverHeartbeat);
            consumer.run(st, [&](const toy::kafka::InMessage& m) {
                last_heartbeat_ms = now_ms();
                auto p = toy::Envelope::parse(m.value).payload;
                director::Heartbeat hb{p.at("server_id").get<std::string>(), p.at("addr").get<std::string>(),
                                       p.at("boot_id").get<std::string>(), p.at("capacity").get<int>(),
                                       p.at("active").get<int>(), p.at("sent_ms").get<long long>()};
                if (fleet.heartbeat(hb))
                    toy::log::info("gameserver {} up at {} (capacity {})", hb.server_id, hb.addr, hb.capacity);
            });
        });
    });

    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "scheduler", [&](std::stop_token st) {
            director::Fleet fleet(redis_uri);
            int ticks = 0;
            while (toy::sleep_for(st, std::chrono::milliseconds(200))) {
                auto now = now_ms();
                // Also covers capacity that appears without a completion: a new or restarted server.
                if (auto n = fleet.drain(now, now - heartbeat_timeout_ms))
                    toy::log::info("placed {} waiting match(es)", n);
                if (++ticks % 5 == 0 && now - last_heartbeat_ms < heartbeat_timeout_ms / 2)
                    fleet.reap(now - heartbeat_timeout_ms);
                if (ticks % 50 == 0) {
                    auto s = fleet.stats(now - heartbeat_timeout_ms);
                    toy::log::info("fleet: {} servers, {}/{} match slots in use, {} match(es) waiting", s.servers,
                                   s.assigned, s.capacity, s.pending);
                }
            }
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();
    return 0;
}
