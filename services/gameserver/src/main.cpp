// gameserver (M2): a fake match host. Clients talk to it over UDP; it talks to the backend via Kafka.
//   consumes match.allocated (a consumer group of one: every server reads every allocation and keeps
//            the ones naming it, like gateway replies)
//   produces gameserver.heartbeat (every 2s, with its UDP address), match.completed
// No store: both are produced directly. A completed result waits in memory until Kafka confirms it.
// Threads: allocations consumer, heartbeat, UDP loop (which also advances the matches).

#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <pthread.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <cstring>
#include <stdexcept>
#include <thread>
#include <vector>

#include "arena.hpp"
#include "toy/common/config.hpp"
#include "toy/common/kafka.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/common/uuid.hpp"

namespace topics = toy::topics;

namespace {

// This container's IPv4 address: Docker maps the hostname to it in /etc/hosts.
std::string own_ip() {
    addrinfo hints{};
    hints.ai_family = AF_INET;
    addrinfo* res = nullptr;
    if (getaddrinfo(toy::instance_id().c_str(), nullptr, &hints, &res) != 0 || !res)
        throw std::runtime_error("cannot resolve own hostname");
    char buf[INET_ADDRSTRLEN];
    inet_ntop(AF_INET, &reinterpret_cast<sockaddr_in*>(res->ai_addr)->sin_addr, buf, sizeof buf);
    freeaddrinfo(res);
    return buf;
}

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
    const auto port = toy::env_int("UDP_PORT", 7777);
    const auto capacity = toy::env_int("CAPACITY", 8);
    const auto instance = toy::instance_id();
    const auto addr = toy::env("ADVERTISE_ADDR", own_ip() + ":" + std::to_string(port));
    const auto boot_id = toy::new_uuid();  // tells director a restarted server lost its matches
    toy::log::info("gameserver starting: id={} addr={} capacity={}", instance, addr, capacity);

    gameserver::Arena arena({.server_id = instance,
                             .join_timeout = std::chrono::milliseconds(toy::env_int("JOIN_TIMEOUT_MS", 20'000)),
                             .match_length = std::chrono::milliseconds(toy::env_int("MATCH_MS", 3'000))});
    toy::kafka::Producer producer(brokers, instance);
    std::atomic<bool> ready{false};

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "allocations", [&](std::stop_token st) {
            ready = false;
            toy::kafka::Consumer consumer(brokers, "gameserver-" + instance, instance, {topics::kMatchAllocated},
                                          {.offset_reset = "latest", .commit = false});
            consumer.run(
                st, [&](const toy::kafka::InMessage& m) { arena.on_allocated(toy::Envelope::parse(m.value)); },
                [&] {
                    // No heartbeats (so no allocations) until we are surely reading them.
                    if (!ready && consumer.assigned_partitions() > 0) {
                        ready = true;
                        toy::log::info("receiving allocations: ready");
                    }
                });
        });
    });

    workers.emplace_back([&](std::stop_token st) {
        toy::log::set_thread_name("heartbeat");
        while (toy::sleep_for(st, std::chrono::milliseconds(2000))) {
            if (!ready) continue;
            auto hb = toy::Envelope::make("gameserver.heartbeat", instance,
                                          {{"server_id", instance},
                                           {"addr", addr},
                                           {"boot_id", boot_id},
                                           {"capacity", capacity},
                                           {"active", arena.active()},
                                           {"sent_ms", now_ms()}});
            try {
                producer.produce_and_wait({{topics::kGameserverHeartbeat, hb.key, hb.dump()}});
            } catch (const std::exception& e) {
                toy::log::warn("heartbeat failed: {}", e.what());
            }
        }
    });

    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "udp", [&](std::stop_token st) {
            int fd = socket(AF_INET, SOCK_DGRAM, 0);
            if (fd < 0) throw std::runtime_error("socket failed");
            timeval tv{0, 100'000};  // wake every 100ms to advance the matches
            setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);
            sockaddr_in bind_addr{};
            bind_addr.sin_family = AF_INET;
            bind_addr.sin_addr.s_addr = htonl(INADDR_ANY);
            bind_addr.sin_port = htons(port);
            if (bind(fd, reinterpret_cast<sockaddr*>(&bind_addr), sizeof bind_addr) < 0) {
                close(fd);
                throw std::runtime_error(std::string("bind failed: ") + std::strerror(errno));
            }
            toy::log::info("listening on udp :{}", port);

            std::vector<toy::Envelope> unsent;  // results waiting for Kafka
            char buf[512];
            while (!st.stop_requested()) {
                sockaddr_in from{};
                socklen_t from_len = sizeof from;
                auto n = recvfrom(fd, buf, sizeof buf - 1, 0, reinterpret_cast<sockaddr*>(&from), &from_len);
                if (n > 0) {
                    auto reply = arena.on_packet(std::string(buf, n));
                    sendto(fd, reply.data(), reply.size(), 0, reinterpret_cast<sockaddr*>(&from), from_len);
                }
                for (auto& e : arena.tick()) unsent.push_back(std::move(e));
                if (unsent.empty()) continue;
                std::vector<toy::kafka::OutMessage> msgs;
                for (auto& e : unsent) msgs.push_back({topics::kMatchCompleted, e.key, e.dump()});
                try {
                    producer.produce_and_wait(msgs);
                    unsent.clear();
                } catch (const std::exception& e) {
                    // Same envelopes (same event_ids) next time, so a partial success dedupes downstream.
                    toy::log::warn("publishing {} result(s) failed: {} (will retry)", unsent.size(), e.what());
                }
            }
            close(fd);
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();
    return 0;
}
