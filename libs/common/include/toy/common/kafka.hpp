#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <stop_token>
#include <string>
#include <vector>

namespace RdKafka {
class Producer;
class KafkaConsumer;
}  // namespace RdKafka

namespace toy::kafka {

struct OutMessage {
    std::string topic;
    std::string key;
    std::string value;
};

struct InMessage {
    std::string topic;
    std::int32_t partition = 0;
    std::int64_t offset = 0;
    std::string key;
    std::string value;
};

// Idempotent producer (acks=all). Outbox relays use it, and so do publishes that need no atomicity
// with a state change: read-only replies, gateway requests, gameserver heartbeats and results.
class Producer {
public:
    Producer(const std::string& brokers, const std::string& client_id);
    ~Producer();
    Producer(const Producer&) = delete;
    Producer& operator=(const Producer&) = delete;

    // Produces every message and blocks until each has a delivery report.
    // Throws if any message failed, so the caller keeps its outbox rows and retries.
    void produce_and_wait(const std::vector<OutMessage>& msgs);

private:
    struct DeliveryCb;
    std::unique_ptr<DeliveryCb> cb_;
    std::unique_ptr<RdKafka::Producer> p_;
};

struct ConsumerOptions {
    // Where a group with no committed offset starts: "earliest" (replay everything retained) or
    // "latest" (only new messages, e.g. a gateway listening for replies).
    std::string offset_reset = "earliest";
    // Commit after each handled message. Off for consumers that never resume (gateway replies).
    bool commit = true;
};

// Consumer-group member with manual commits: an offset is committed only after the handler returns,
// so a crash mid-handler means redelivery (at-least-once). Handlers must be idempotent (inbox).
class Consumer {
public:
    using Handler = std::function<void(const InMessage&)>;

    Consumer(const std::string& brokers, const std::string& group_id, const std::string& client_id,
             const std::vector<std::string>& topics, const ConsumerOptions& options = {});
    ~Consumer();
    Consumer(const Consumer&) = delete;
    Consumer& operator=(const Consumer&) = delete;

    // Polls until stop is requested. A handler exception is logged and the same message is retried
    // after a backoff (blocking its partition): no dead-letter topic yet.
    // `on_tick` (optional) runs on this thread after every poll, message or not.
    void run(std::stop_token st, const Handler& handler, const std::function<void()>& on_tick = {});

    // Number of partitions currently assigned to this member. Call only from the run() thread
    // (e.g. in on_tick).
    int assigned_partitions();

private:
    std::unique_ptr<RdKafka::KafkaConsumer> c_;
    bool commit_ = true;
};

}  // namespace toy::kafka
