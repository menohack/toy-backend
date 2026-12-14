#include <cstdint>

#include <bsoncxx/builder/basic/document.hpp>
#include <bsoncxx/builder/basic/kvp.hpp>
#include <mongocxx/uri.hpp>

#include "repo.hpp"
#include "toy/store/mongo.hpp"

namespace echo {
namespace {

using bsoncxx::builder::basic::kvp;
using bsoncxx::builder::basic::make_document;

class MongoRepo final : public Repo {
public:
    MongoRepo(const std::string& uri, const std::string& db) : client_{mongocxx::uri{uri}}, db_{client_[db]} {
        toy::mongo::ensure_collections(db_, {"counters"});
    }

    void record_ping_sent(const std::string& topic, const toy::Envelope& ping) override {
        auto session = client_.start_session();
        session.with_transaction([&](mongocxx::client_session* s) {
            inc(*s, "sent");
            toy::mongo::outbox_insert(*s, db_, topic, ping);
        });
    }

    bool record_ping_received(const toy::Envelope& ping) override {
        bool fresh = false;
        auto session = client_.start_session();
        // with_transaction retries the whole callback on transient errors (e.g. write conflicts on
        // the shared counter between instances), so `fresh` is reassigned on each attempt.
        session.with_transaction([&](mongocxx::client_session* s) {
            fresh = toy::mongo::inbox_try_mark(*s, db_, ping.event_id);
            if (fresh) inc(*s, "recv:" + ping.payload.at("from_store").get<std::string>());
        });
        return fresh;
    }

    std::map<std::string, long long> counters() override {
        std::map<std::string, long long> out;
        for (auto&& doc : db_["counters"].find(make_document())) {
            auto v = doc["value"];
            long long n = v.type() == bsoncxx::type::k_int64 ? v.get_int64().value : v.get_int32().value;
            out[std::string(doc["_id"].get_string().value)] = n;
        }
        return out;
    }

private:
    void inc(mongocxx::client_session& s, const std::string& name) {
        mongocxx::options::update upsert;
        upsert.upsert(true);
        db_["counters"].update_one(s, make_document(kvp("_id", name)),
                                   make_document(kvp("$inc", make_document(kvp("value", std::int64_t{1})))), upsert);
    }

    mongocxx::client client_;
    mongocxx::database db_;
};

}  // namespace

std::unique_ptr<Repo> make_mongo_repo(const std::string& uri, const std::string& db) {
    return std::make_unique<MongoRepo>(uri, db);
}

}  // namespace echo
