// telemetry (M3): taps the event topics and keeps raw events plus per-minute KPI rollups. MongoDB
// stands in for a data warehouse; scripts/kpis.sh reads it the way a BI tool would.
//   consumes a regex subscription over the *fact* topics (group "telemetry"; new matching topics are
//            picked up automatically). Never requests or replies: they carry passwords and tokens.
//   produces nothing
// Collections:
//   events       one document per event, _id = event_id (so it is also the inbox), TTL 7 days
//   kpi_minute   _id = "YYYY-MM-DDTHH:MM": counts per event type, queue waits, matches per queue,
//                orders by outcome, coins spent in the store (the soft-currency "revenue"),
//                coins granted
// The event insert and the rollup $inc are one transaction: a redelivery finds its event already
// stored and adds nothing, so the rollups stay exact under at-least-once delivery.

#include <csignal>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <optional>
#include <thread>

#include <bsoncxx/builder/basic/array.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/json.hpp>
#include <bsoncxx/types.hpp>
#include <mongocxx/client.hpp>
#include <mongocxx/options/index.hpp>
#include <mongocxx/options/update.hpp>
#include <mongocxx/uri.hpp>
#include <pthread.h>

#include "toy/common/config.hpp"
#include "toy/common/kafka.hpp"
#include "toy/common/log.hpp"
#include "toy/store/mongo.hpp"

using bsoncxx::builder::basic::kvp;
using bsoncxx::builder::basic::make_document;
using nlohmann::json;

namespace {

constexpr const char* kFactTopics =
    R"(^(account\.created|match\.(formed|allocated|completed)|profile\.updated|inventory\.changed|store\.order\.[a-z]+|liveops\.config)$)";

// "2026-12-15T01:02:03.456Z" -> time_point
std::chrono::system_clock::time_point parse_ts(const std::string& s) {
    std::tm tm{};
    int ms = 0;
    if (std::sscanf(s.c_str(), "%d-%d-%dT%d:%d:%d.%dZ", &tm.tm_year, &tm.tm_mon, &tm.tm_mday, &tm.tm_hour, &tm.tm_min,
                    &tm.tm_sec, &ms) < 6)
        return std::chrono::system_clock::now();
    tm.tm_year -= 1900;
    tm.tm_mon -= 1;
    return std::chrono::system_clock::from_time_t(timegm(&tm)) + std::chrono::milliseconds(ms);
}

std::string field_name(std::string s) {  // Mongo field names can't contain dots
    for (auto& c : s)
        if (c == '.') c = '_';
    return s;
}

class Sink {
public:
    Sink(const std::string& uri, const std::string& db) : client_{mongocxx::uri{uri}}, db_{client_[db]} {
        toy::mongo::ensure_collections(db_, {"events", "kpi_minute"});
        mongocxx::options::index ttl;
        ttl.expire_after(std::chrono::seconds(7 * 24 * 3600));
        db_["events"].create_index(make_document(kvp("ts", 1)), ttl);
        db_["events"].create_index(make_document(kvp("type", 1), kvp("ts", 1)));
    }

    void handle(const toy::kafka::InMessage& m) {
        auto e = toy::Envelope::parse(m.value);
        auto minute = e.occurred_at.substr(0, 16);

        // What this event adds to its minute's rollup.
        bsoncxx::builder::basic::document inc, update;
        std::optional<bsoncxx::document::value> push;
        inc.append(kvp("counts." + field_name(e.type), 1));
        if (e.type == "match.formed") {
            bsoncxx::builder::basic::array waits;
            for (auto& p : e.payload.value("players", json::array())) waits.append(static_cast<std::int64_t>(p.value("wait_ms", 0LL)));
            push = make_document(kvp("queue_wait_ms", make_document(kvp("$each", waits))));
        } else if (e.type == "match.completed" && e.payload.value("status", "") == "completed") {
            inc.append(kvp("matches_by_queue." + e.payload.value("queue", "unknown"), 1));
        } else if (e.type == "inventory.changed" && e.payload.value("delta", 0LL) > 0) {
            inc.append(kvp("coins_granted", static_cast<std::int64_t>(e.payload.value("delta", 0LL))));
        } else if (e.type == "store.order.completed") {
            auto status = e.payload.value("status", "");
            inc.append(kvp("orders." + status, 1));
            if (status == "COMPLETE") inc.append(kvp("coins_spent", static_cast<std::int64_t>(e.payload.value("price", 0LL))));
        }
        update.append(kvp("$inc", inc.extract()));
        if (push) update.append(kvp("$push", *push));  // an empty $push is an error

        auto session = client_.start_session();
        session.with_transaction([&](mongocxx::client_session* s) {
            auto events = db_["events"];
            if (events.find_one(*s, make_document(kvp("_id", e.event_id)))) return;  // redelivery
            events.insert_one(*s, make_document(kvp("_id", e.event_id), kvp("topic", m.topic), kvp("type", e.type),
                                                kvp("key", e.key), kvp("correlation_id", e.correlation_id),
                                                kvp("ts", bsoncxx::types::b_date{parse_ts(e.occurred_at)}),
                                                kvp("payload", bsoncxx::from_json(e.payload.dump()))));
            mongocxx::options::update upsert;
            upsert.upsert(true);
            db_["kpi_minute"].update_one(*s, make_document(kvp("_id", minute)), update.view(), upsert);
        });
    }

private:
    mongocxx::client client_;
    mongocxx::database db_;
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
    const auto mongo_db = toy::env("MONGO_DB", "telemetry");
    const auto instance = toy::instance_id();
    toy::log::info("telemetry starting: instance={}", instance);
    toy::mongo::init();

    std::jthread consumer_thread([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            Sink sink(mongo_uri, mongo_db);
            toy::kafka::Consumer consumer(brokers, "telemetry", instance, {kFactTopics});
            toy::log::info("consuming {}", kFactTopics);
            consumer.run(st, [&](const toy::kafka::InMessage& m) { sink.handle(m); });
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    consumer_thread.request_stop();
    return 0;
}
