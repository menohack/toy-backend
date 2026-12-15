#include "toy/common/kafka.hpp"

#include <atomic>
#include <chrono>
#include <mutex>
#include <stdexcept>

#include <librdkafka/rdkafkacpp.h>

#include "toy/common/config.hpp"
#include "toy/common/log.hpp"

namespace toy::kafka {
namespace {

void set(RdKafka::Conf& conf, const std::string& k, const std::string& v) {
    std::string err;
    if (conf.set(k, v, err) != RdKafka::Conf::CONF_OK) throw std::runtime_error("kafka conf " + k + ": " + err);
}

// Tracks one produce_and_wait() call; each message's opaque points at it.
struct Batch {
    std::atomic<int> pending{0};
    std::mutex m;
    std::string first_error;
};

}  // namespace

struct Producer::DeliveryCb : RdKafka::DeliveryReportCb {
    void dr_cb(RdKafka::Message& msg) override {
        auto* batch = static_cast<Batch*>(msg.msg_opaque());
        if (msg.err() != RdKafka::ERR_NO_ERROR) {
            std::lock_guard lock(batch->m);
            if (batch->first_error.empty()) batch->first_error = msg.errstr();
        }
        batch->pending.fetch_sub(1);
    }
};

Producer::Producer(const std::string& brokers, const std::string& client_id) : cb_(std::make_unique<DeliveryCb>()) {
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    set(*conf, "bootstrap.servers", brokers);
    set(*conf, "client.id", client_id);
    set(*conf, "enable.idempotence", "true");  // implies acks=all, no reordering/dupes on producer retry
    set(*conf, "linger.ms", "5");
    // Every message gets a delivery report within this time, success or failure, so the wait below ends.
    set(*conf, "message.timeout.ms", "10000");
    std::string err;
    if (conf->set("dr_cb", static_cast<RdKafka::DeliveryReportCb*>(cb_.get()), err) != RdKafka::Conf::CONF_OK)
        throw std::runtime_error("kafka dr_cb: " + err);
    p_.reset(RdKafka::Producer::create(conf.get(), err));
    if (!p_) throw std::runtime_error("kafka producer: " + err);
}

Producer::~Producer() {
    if (p_) p_->flush(5000);
}

void Producer::produce_and_wait(const std::vector<OutMessage>& msgs) {
    Batch batch;
    for (const auto& m : msgs) {
        batch.pending.fetch_add(1);
        for (;;) {
            auto rc = p_->produce(m.topic, RdKafka::Topic::PARTITION_UA, RdKafka::Producer::RK_MSG_COPY,
                                  const_cast<char*>(m.value.data()), m.value.size(), m.key.data(), m.key.size(),
                                  0, &batch);
            if (rc == RdKafka::ERR_NO_ERROR) break;
            if (rc == RdKafka::ERR__QUEUE_FULL) {
                p_->poll(100);
                continue;
            }
            batch.pending.fetch_sub(1);
            // Messages already queued still reference `batch`: wait for them before throwing.
            while (batch.pending.load() > 0) p_->poll(50);
            throw std::runtime_error("kafka produce to " + m.topic + ": " + RdKafka::err2str(rc));
        }
    }
    while (batch.pending.load() > 0) p_->poll(50);
    if (!batch.first_error.empty()) throw std::runtime_error("kafka delivery failed: " + batch.first_error);
}

Consumer::Consumer(const std::string& brokers, const std::string& group_id, const std::string& client_id,
                   const std::vector<std::string>& topics, const ConsumerOptions& options)
    : commit_(options.commit) {
    std::unique_ptr<RdKafka::Conf> conf(RdKafka::Conf::create(RdKafka::Conf::CONF_GLOBAL));
    set(*conf, "bootstrap.servers", brokers);
    set(*conf, "group.id", group_id);
    set(*conf, "client.id", client_id);
    set(*conf, "enable.auto.commit", "false");
    set(*conf, "auto.offset.reset", options.offset_reset);
    set(*conf, "partition.assignment.strategy", "cooperative-sticky");
    // A member that dies without leaving (kill -9) keeps its partitions until this expires; the default
    // 45s stalls those partitions' requests for 45s. 10s trades that against false evictions on GC/IO hiccups.
    set(*conf, "session.timeout.ms", "10000");
    set(*conf, "heartbeat.interval.ms", "3000");
    std::string err;
    c_.reset(RdKafka::KafkaConsumer::create(conf.get(), err));
    if (!c_) throw std::runtime_error("kafka consumer: " + err);
    if (auto rc = c_->subscribe(topics); rc != RdKafka::ERR_NO_ERROR)
        throw std::runtime_error("kafka subscribe: " + RdKafka::err2str(rc));
}

Consumer::~Consumer() {
    if (c_) c_->close();  // leaves the group cleanly so partitions move to other instances at once
}

void Consumer::run(std::stop_token st, const Handler& handler, const std::function<void()>& on_tick) {
    while (!st.stop_requested()) {
        std::unique_ptr<RdKafka::Message> msg(c_->consume(500));
        if (on_tick) on_tick();
        switch (msg->err()) {
            case RdKafka::ERR_NO_ERROR: break;
            case RdKafka::ERR__TIMED_OUT:
            case RdKafka::ERR__PARTITION_EOF: continue;
            default: log::warn("kafka consume: {}", msg->errstr()); continue;
        }
        InMessage in{msg->topic_name(), msg->partition(), msg->offset(),
                     msg->key() ? *msg->key() : std::string{},
                     std::string(static_cast<const char*>(msg->payload()), msg->len())};
        auto backoff = std::chrono::milliseconds(200);
        for (;;) {
            try {
                handler(in);
                break;
            } catch (const std::exception& e) {
                log::error("handler failed on {}[{}]@{}: {} (retrying)", in.topic, in.partition, in.offset, e.what());
                if (!sleep_for(st, backoff)) return;  // uncommitted: redelivered after restart
                backoff = std::min(backoff * 2, std::chrono::milliseconds(5000));
            }
        }
        if (!commit_) continue;
        if (auto rc = c_->commitSync(msg.get()); rc != RdKafka::ERR_NO_ERROR)
            log::warn("kafka commit: {}", RdKafka::err2str(rc));  // redelivery is harmless (inbox)
    }
}

int Consumer::assigned_partitions() {
    std::vector<RdKafka::TopicPartition*> parts;
    if (c_->assignment(parts) != RdKafka::ERR_NO_ERROR) return 0;
    int n = static_cast<int>(parts.size());
    RdKafka::TopicPartition::destroy(parts);
    return n;
}

}  // namespace toy::kafka
