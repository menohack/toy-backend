// create-topics: creates every topic in toy::topics::all that the broker does not have yet, then exits.
// Compose runs it as kafka-init, which every service waits for. A topic that exists keeps its partitions
// and config, so changing either in topics.hpp affects new stacks only.

#include <chrono>
#include <exception>
#include <memory>
#include <stdexcept>
#include <string>
#include <vector>

#include <librdkafka/rdkafka.h>

#include "toy/common/config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"

namespace {

constexpr std::chrono::milliseconds broker_timeout{30'000};

struct destroy {
    void operator()(rd_kafka_conf_t* p) const { rd_kafka_conf_destroy(p); }
    void operator()(rd_kafka_t* p) const { rd_kafka_destroy(p); }
    void operator()(rd_kafka_queue_t* p) const { rd_kafka_queue_destroy(p); }
    void operator()(rd_kafka_event_t* p) const { rd_kafka_event_destroy(p); }
    void operator()(rd_kafka_AdminOptions_t* p) const { rd_kafka_AdminOptions_destroy(p); }
    void operator()(rd_kafka_NewTopic_t* p) const { rd_kafka_NewTopic_destroy(p); }
};
template <class T>
using handle = std::unique_ptr<T, destroy>;

handle<rd_kafka_t> connect(const std::string& brokers) {
    char err[512];
    handle<rd_kafka_conf_t> conf(rd_kafka_conf_new());
    if (rd_kafka_conf_set(conf.get(), "bootstrap.servers", brokers.c_str(), err, sizeof err) != RD_KAFKA_CONF_OK)
        throw std::runtime_error(std::string("kafka conf: ") + err);
    handle<rd_kafka_t> client(rd_kafka_new(RD_KAFKA_PRODUCER, conf.get(), err, sizeof err));
    if (!client) throw std::runtime_error(std::string("kafka client: ") + err);
    conf.release();  // the client owns it once rd_kafka_new succeeds
    return client;
}

handle<rd_kafka_NewTopic_t> request_for(const toy::topics::topic& t) {
    char err[512];
    handle<rd_kafka_NewTopic_t> request(rd_kafka_NewTopic_new(t.name, t.partitions, 1, err, sizeof err));
    if (!request) throw std::runtime_error(std::string(t.name) + ": " + err);
    if (t.config_name) rd_kafka_NewTopic_set_config(request.get(), t.config_name, t.config_value);
    return request;
}

void create_topics(rd_kafka_t* client) {
    std::vector<handle<rd_kafka_NewTopic_t>> requests;
    std::vector<rd_kafka_NewTopic_t*> raw;
    for (const auto& t : toy::topics::all) raw.push_back(requests.emplace_back(request_for(t)).get());

    char err[512];
    const auto timeout_ms = static_cast<int>(broker_timeout.count());
    handle<rd_kafka_AdminOptions_t> options(rd_kafka_AdminOptions_new(client, RD_KAFKA_ADMIN_OP_CREATETOPICS));
    // The broker answers once the topics are usable, not when it has only accepted them.
    if (rd_kafka_AdminOptions_set_operation_timeout(options.get(), timeout_ms, err, sizeof err) != RD_KAFKA_RESP_ERR_NO_ERROR ||
        rd_kafka_AdminOptions_set_request_timeout(options.get(), timeout_ms, err, sizeof err) != RD_KAFKA_RESP_ERR_NO_ERROR)
        throw std::runtime_error(std::string("admin options: ") + err);

    handle<rd_kafka_queue_t> queue(rd_kafka_queue_new(client));
    rd_kafka_CreateTopics(client, raw.data(), raw.size(), options.get(), queue.get());
    handle<rd_kafka_event_t> event(rd_kafka_queue_poll(queue.get(), 2 * timeout_ms));
    if (!event) throw std::runtime_error("no answer from the broker");
    if (rd_kafka_event_error(event.get()) != RD_KAFKA_RESP_ERR_NO_ERROR)
        throw std::runtime_error(rd_kafka_event_error_string(event.get()));

    std::size_t count = 0;
    const auto* results = rd_kafka_CreateTopics_result_topics(rd_kafka_event_CreateTopics_result(event.get()), &count);
    bool all_exist = count == raw.size();
    for (std::size_t i = 0; i < count; ++i) {
        const auto* name = rd_kafka_topic_result_name(results[i]);
        switch (rd_kafka_topic_result_error(results[i])) {
            case RD_KAFKA_RESP_ERR_NO_ERROR: toy::log::info("created {}", name); break;
            case RD_KAFKA_RESP_ERR_TOPIC_ALREADY_EXISTS: toy::log::info("{} exists", name); break;
            default:
                all_exist = false;
                toy::log::error("{}: {}", name, rd_kafka_topic_result_error_string(results[i]));
        }
    }
    if (!all_exist) throw std::runtime_error("not every topic exists");
}

}  // namespace

int main() {
    try {
        create_topics(connect(toy::env("KAFKA_BROKERS", "kafka:9092")).get());
    } catch (const std::exception& e) {
        toy::log::error("create-topics: {}", e.what());
        return 1;
    }
    return 0;
}
