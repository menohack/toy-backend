// account (M1): signup, login, get. Owns accounts in Postgres; issues signed tokens.
//   consumes account.requests (group "account", shared by all instances)
//   produces gateway.inbound (replies), account.created (via the outbox)

#include <csignal>
#include <thread>
#include <vector>

#include <pthread.h>

#include "handlers.hpp"
#include "toy/common/config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/store/pg.hpp"

int main() {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    const auto brokers = toy::env("KAFKA_BROKERS", "kafka:9092");
    const auto pg_uri = toy::env_required("PG_URI");
    const auto secret = toy::env_required("TOKEN_SECRET");
    const auto instance = toy::instance_id();
    toy::log::info("account starting: instance={}", instance);

    toy::kafka::Producer producer(brokers, instance);

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) { toy::pg::run_outbox_relay(st, pg_uri, producer); });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            account::Handlers handlers(pg_uri, producer, secret);
            toy::kafka::Consumer consumer(brokers, "account", instance, {toy::topics::kAccountRequests});
            toy::log::info("consuming {}", toy::topics::kAccountRequests);
            consumer.run(st, [&](const toy::kafka::InMessage& m) { handlers.handle(toy::Envelope::parse(m.value)); });
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();
    return 0;
}
