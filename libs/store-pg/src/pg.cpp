#include "toy/store/pg.hpp"

#include <vector>

#include "toy/common/config.hpp"
#include "toy/common/log.hpp"

namespace toy::pg {

void migrate(pqxx::connection& c, std::string_view service_sql) {
    pqxx::work tx(c);
    tx.exec("SELECT pg_advisory_xact_lock(7340001)");
    tx.exec(R"(
        CREATE TABLE IF NOT EXISTS outbox (
            id         BIGSERIAL PRIMARY KEY,
            topic      TEXT NOT NULL,
            key        TEXT NOT NULL,
            value      JSONB NOT NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
        CREATE TABLE IF NOT EXISTS inbox (
            event_id     TEXT PRIMARY KEY,
            processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
        );
    )");
    if (!service_sql.empty()) tx.exec(service_sql);
    tx.commit();
}

void outbox_insert(pqxx::work& tx, const std::string& topic, const Envelope& e) {
    tx.exec_params("INSERT INTO outbox (topic, key, value) VALUES ($1, $2, $3::jsonb)", topic, e.key, e.dump());
}

bool inbox_try_mark(pqxx::work& tx, const std::string& event_id) {
    auto r = tx.exec_params("INSERT INTO inbox (event_id) VALUES ($1) ON CONFLICT DO NOTHING", event_id);
    return r.affected_rows() == 1;
}

void run_outbox_relay(std::stop_token st, const std::string& uri, kafka::Producer& producer) {
    pqxx::connection c(uri);
    migrate(c, "");  // the relay may start before the service's first migration
    log::info("pg outbox relay started");
    while (!st.stop_requested()) {
        pqxx::work tx(c);
        auto rows = tx.exec(
            "SELECT id, topic, key, value::text FROM outbox ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED");
        if (rows.empty()) {
            tx.commit();
            sleep_for(st, std::chrono::milliseconds(100));  // polling; LISTEN/NOTIFY would cut latency
            continue;
        }
        std::vector<kafka::OutMessage> msgs;
        std::string ids = "{";
        for (const auto& row : rows) {
            msgs.push_back({row[1].as<std::string>(), row[2].as<std::string>(), row[3].as<std::string>()});
            ids += row[0].c_str();
            ids += ',';
        }
        ids.back() = '}';
        // If this throws, the transaction rolls back and the rows are retried. If the delete below fails
        // after a successful publish, the rows are published again: consumers' inboxes absorb that.
        producer.produce_and_wait(msgs);
        tx.exec_params("DELETE FROM outbox WHERE id = ANY($1::bigint[])", ids);
        tx.commit();
    }
}

}  // namespace toy::pg
