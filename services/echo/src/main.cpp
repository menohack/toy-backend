// echo (M0): proves outbox -> Kafka -> inbox against one store, chosen by STORE=pg|mongo|redis.
//
// Threads:
//   pinger   every PING_INTERVAL_MS: counter "sent"++ and an echo.ping event in the outbox, atomically
//   relay    the store's outbox relay: outbox -> Kafka
//   consumer consumer group "echo-<store>" on echo.ping: inbox dedupe + counter "recv:<from>"++, atomically
//   stats    logs the counters every 5s
// Every store consumes every store's pings, so once traffic stops, for each pair of stores X and Y:
//   X.recv:<Y> == Y.sent    (nothing lost, nothing double-counted). tests/m0_test.py checks this.

#include <atomic>
#include <csignal>
#include <filesystem>
#include <format>
#include <functional>
#include <stdexcept>
#include <thread>
#include <vector>

#include <pthread.h>

#include "repo.hpp"
#include "toy/common/config.hpp"
#include "toy/common/kafka.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/store/mongo.hpp"
#include "toy/store/pg.hpp"
#include "toy/store/redis.hpp"



namespace {
constexpr const char* kTopic = toy::topics::echo_ping;
constexpr const char* kPauseFile = "/tmp/pause";
}  // namespace

int main() {
    // Block SIGINT/SIGTERM in every thread; main waits for them with sigwait.
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    const auto store = toy::env_required("STORE");
    const auto brokers = toy::env("KAFKA_BROKERS", "kafka:9092");
    const auto instance = toy::instance_id();
    const auto interval = std::chrono::milliseconds(toy::env_int("PING_INTERVAL_MS", 1000));

    std::function<std::unique_ptr<echo::Repo>()> make_repo;
    std::function<void(std::stop_token, toy::kafka::Producer&)> run_relay;
    if (store == "pg") {
        auto uri = toy::env_required("PG_URI");
        make_repo = [uri] { return echo::make_pg_repo(uri); };
        run_relay = [uri](std::stop_token st, toy::kafka::Producer& p) { toy::pg::run_outbox_relay(st, uri, p); };
    } else if (store == "mongo") {
        toy::mongo::init();
        auto uri = toy::env_required("MONGO_URI");
        auto db = toy::env("MONGO_DB", "echo");
        make_repo = [uri, db] { return echo::make_mongo_repo(uri, db); };
        run_relay = [uri, db, instance](std::stop_token st, toy::kafka::Producer& p) {
            toy::mongo::run_outbox_relay(st, uri, db, p, instance);
        };
    } else if (store == "redis") {
        auto uri = toy::env_required("REDIS_URI");
        make_repo = [uri] { return echo::make_redis_repo(uri); };
        run_relay = [uri, instance](std::stop_token st, toy::kafka::Producer& p) {
            toy::redis::run_outbox_relay(st, uri, p, instance);
        };
    } else {
        throw std::runtime_error("STORE must be pg, mongo or redis, got " + store);
    }

    toy::log::info("echo starting: store={} instance={} brokers={}", store, instance, brokers);
    toy::kafka::Producer producer(brokers, instance);
    std::atomic<long long> duplicates{0};
    long long seq = 0;

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) { run_relay(st, producer); });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "pinger", [&](std::stop_token st) {
            auto repo = make_repo();
            while (toy::sleep_for(st, interval)) {
                if (std::filesystem::exists(kPauseFile)) continue;  // tests/m0_test.py pauses pings
                auto ping = toy::Envelope::make(kTopic, instance,
                                                {{"from_store", store}, {"from_instance", instance}, {"seq", ++seq}});
                repo->record_ping_sent(kTopic, ping);
            }
        });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            auto repo = make_repo();
            toy::kafka::Consumer consumer(brokers, "echo-" + store, instance, {kTopic});
            toy::log::info("consuming {} as group echo-{}", kTopic, store);
            consumer.run(st, [&](const toy::kafka::InMessage& m) {
                if (!repo->record_ping_received(toy::Envelope::parse(m.value))) ++duplicates;
            });
        });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "stats", [&](std::stop_token st) {
            auto repo = make_repo();
            while (toy::sleep_for(st, std::chrono::seconds(5))) {
                std::string line;
                for (auto& [name, value] : repo->counters()) line += std::format("{}={} ", name, value);
                toy::log::info("{}| duplicates skipped by this instance={}", line, duplicates.load());
            }
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();  // joins
    toy::log::info("stopped");
    return 0;
}
