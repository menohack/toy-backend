#include "repo.hpp"
#include "toy/store/pg.hpp"

namespace echo {
namespace {

class PgRepo final : public Repo {
public:
    explicit PgRepo(const std::string& uri) : c_(uri) {
        toy::pg::migrate(c_, "CREATE TABLE IF NOT EXISTS echo_counters (name TEXT PRIMARY KEY, value BIGINT NOT NULL)");
    }

    void record_ping_sent(const std::string& topic, const toy::Envelope& ping) override {
        pqxx::work tx(c_);
        inc(tx, "sent");
        toy::pg::outbox_insert(tx, topic, ping);
        tx.commit();
    }

    bool record_ping_received(const toy::Envelope& ping) override {
        pqxx::work tx(c_);
        if (!toy::pg::inbox_try_mark(tx, ping.event_id)) return false;
        inc(tx, "recv:" + ping.payload.at("from_store").get<std::string>());
        tx.commit();
        return true;
    }

    std::map<std::string, long long> counters() override {
        pqxx::work tx(c_);
        std::map<std::string, long long> out;
        for (const auto& row : tx.exec("SELECT name, value FROM echo_counters"))
            out[row[0].as<std::string>()] = row[1].as<long long>();
        return out;
    }

private:
    static void inc(pqxx::work& tx, const std::string& name) {
        tx.exec_params(
            "INSERT INTO echo_counters (name, value) VALUES ($1, 1) "
            "ON CONFLICT (name) DO UPDATE SET value = echo_counters.value + 1",
            name);
    }

    pqxx::connection c_;
};

}  // namespace

std::unique_ptr<Repo> make_pg_repo(const std::string& uri) { return std::make_unique<PgRepo>(uri); }

}  // namespace echo
