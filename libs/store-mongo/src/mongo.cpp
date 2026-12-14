#include "toy/store/mongo.hpp"

#include <chrono>
#include <memory>
#include <vector>

#include <bsoncxx/builder/basic/array.hpp>
#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <bsoncxx/types.hpp>
#include <mongocxx/exception/operation_exception.hpp>
#include <mongocxx/instance.hpp>
#include <mongocxx/options/change_stream.hpp>
#include <mongocxx/options/find_one_and_update.hpp>
#include <mongocxx/pipeline.hpp>
#include <mongocxx/uri.hpp>

#include "toy/common/log.hpp"

namespace toy::mongo {

using bsoncxx::builder::basic::kvp;
using bsoncxx::builder::basic::make_array;
using bsoncxx::builder::basic::make_document;
using bsoncxx::types::b_date;
using std::chrono::system_clock;

namespace {
constexpr int kNamespaceExists = 48;
constexpr auto kLease = std::chrono::seconds(30);
}  // namespace

void init() {
    static mongocxx::instance instance{};
}

void ensure_collections(mongocxx::database& db, std::initializer_list<std::string_view> extra) {
    auto create = [&](std::string_view name) {
        try {
            db.create_collection(name);
        } catch (const mongocxx::operation_exception& e) {
            if (e.code().value() != kNamespaceExists) throw;
        }
    };
    create("outbox");
    create("inbox");
    for (auto name : extra) create(name);
    db["outbox"].create_index(make_document(kvp("status", 1), kvp("_id", 1)));
}

void outbox_insert(mongocxx::client_session& s, mongocxx::database& db, const std::string& topic, const Envelope& e) {
    db["outbox"].insert_one(s, make_document(kvp("topic", topic), kvp("key", e.key), kvp("value", e.dump()),
                                             kvp("status", "pending"), kvp("created_at", b_date{system_clock::now()})));
}

bool inbox_try_mark(mongocxx::client_session& s, mongocxx::database& db, const std::string& event_id) {
    auto inbox = db["inbox"];
    if (inbox.find_one(s, make_document(kvp("_id", event_id)))) return false;
    // A concurrent duplicate (only during a rebalance) fails here with a duplicate-key error, which
    // aborts the transaction; the handler is retried and then takes the find_one path above.
    inbox.insert_one(s, make_document(kvp("_id", event_id), kvp("processed_at", b_date{system_clock::now()})));
    return true;
}

void run_outbox_relay(std::stop_token st, const std::string& uri, const std::string& db_name,
                      kafka::Producer& producer, const std::string& owner) {
    mongocxx::client client{mongocxx::uri{uri}};
    auto db = client[db_name];
    ensure_collections(db);  // the relay may start before the service creates them
    auto outbox = db["outbox"];

    mongocxx::options::change_stream cso;
    cso.max_await_time(std::chrono::milliseconds(1000));
    mongocxx::pipeline inserts;
    inserts.match(make_document(kvp("operationType", "insert")));
    auto stream = outbox.watch(inserts, cso);

    mongocxx::options::find_one_and_update claim_opts;
    claim_opts.sort(make_document(kvp("_id", 1)));
    claim_opts.return_document(mongocxx::options::return_document::k_after);

    log::info("mongo outbox relay started");
    while (!st.stop_requested()) {
        // Claim up to 100 documents: pending ones, or in-flight ones whose owner's lease ran out.
        auto now = system_clock::now();
        auto claimable = make_document(kvp(
            "$or", make_array(make_document(kvp("status", "pending")),
                              make_document(kvp("status", "inflight"),
                                            kvp("lease_until", make_document(kvp("$lt", b_date{now})))))));
        auto claim = make_document(kvp("$set", make_document(kvp("status", "inflight"), kvp("owner", owner),
                                                             kvp("lease_until", b_date{now + kLease}))));
        std::vector<kafka::OutMessage> msgs;
        bsoncxx::builder::basic::array ids;
        for (int i = 0; i < 100; ++i) {
            auto doc = outbox.find_one_and_update(claimable.view(), claim.view(), claim_opts);
            if (!doc) break;
            auto v = doc->view();
            msgs.push_back({std::string(v["topic"].get_string().value), std::string(v["key"].get_string().value),
                            std::string(v["value"].get_string().value)});
            ids.append(v["_id"].get_oid());
        }
        if (msgs.empty()) {
            for (auto&& event : stream) (void)event;  // block up to max_await_time for new inserts
            continue;
        }
        producer.produce_and_wait(msgs);  // on throw, the lease expires and the docs are retried
        outbox.delete_many(make_document(kvp("_id", make_document(kvp("$in", ids.view())))));
    }
}

}  // namespace toy::mongo
