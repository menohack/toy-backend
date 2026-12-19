// store (M4): the catalog and purchase orders. A purchase is a saga across two services and two
// databases, with no distributed transaction:
//   1. store.order.create: store writes the order PENDING (price fixed now, sale included) and, in
//      the same transaction, outboxes inventory.commands{purchase} and the 202 reply.
//   2. inventory applies it in one transaction, idempotent on order_id: debit + grant, or refuse for
//      insufficient funds. Either way it publishes inventory.changed{order_id, result}.
//   3. store consumes that and moves the order PENDING -> COMPLETE | FAILED (only from PENDING, so a
//      redelivered result changes nothing), outboxing store.order.completed.
// The client polls GET /store/orders/{id}. No step can fail halfway: each is one local transaction
// plus an outboxed message, so the saga only ever waits, it never needs compensating.
// One purchase at a time per player (a unique index on PENDING orders), which lets the player's own
// requests repair a lost message instead of a background poller: a POST or a poll that finds the
// player's order PENDING for over PENDING_RESEND_AFTER_SECONDS (default 10) sends its command again.
// Inventory is idempotent on order_id, so a resend never charges twice.
//   consumes store.requests, inventory.changed (group "store"); liveops.config (every instance)
//   produces inventory.commands, store.order.completed (via the outbox), replies

#include <cmath>
#include <csignal>
#include <thread>
#include <vector>

#include <pthread.h>

#include "toy/common/config.hpp"
#include "toy/common/live_config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/common/uuid.hpp"
#include "toy/store/pg.hpp"

using nlohmann::json;
namespace topics = toy::topics;

namespace {

constexpr const char* kSchema = R"(
    CREATE TABLE IF NOT EXISTS catalog (
        item_id TEXT PRIMARY KEY,
        name    TEXT NOT NULL,
        price   BIGINT NOT NULL CHECK (price > 0)
    );
    INSERT INTO catalog (item_id, name, price) VALUES
        ('potion', 'Potion', 50), ('shield', 'Shield', 200), ('sword', 'Sword', 300),
        ('skin_gold', 'Gold skin', 1000)
    ON CONFLICT (item_id) DO NOTHING;
    CREATE TABLE IF NOT EXISTS orders (
        order_id   TEXT PRIMARY KEY,
        player_id  TEXT NOT NULL,
        item_id    TEXT NOT NULL REFERENCES catalog,
        price      BIGINT NOT NULL,
        status     TEXT NOT NULL CHECK (status IN ('PENDING', 'COMPLETE', 'FAILED')),
        reason     TEXT,
        idem_key   TEXT,  -- the client's Idempotency-Key: a retried POST finds its first order
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
    );
    CREATE INDEX IF NOT EXISTS orders_pending ON orders (created_at) WHERE status = 'PENDING';
    ALTER TABLE orders ADD COLUMN IF NOT EXISTS idem_key TEXT;
    CREATE UNIQUE INDEX IF NOT EXISTS orders_idem ON orders (player_id, idem_key) WHERE idem_key IS NOT NULL;
    CREATE UNIQUE INDEX IF NOT EXISTS orders_one_pending ON orders (player_id) WHERE status = 'PENDING';
)";

long long sale_price(long long price, int discount_pct) {
    return std::max(1LL, std::llround(price * (100 - discount_pct) / 100.0));
}

class Service {
public:
    Service(const std::string& uri, toy::kafka::Producer& producer, const toy::LiveConfig& config, int resend_after_s)
        : db_(uri), producer_(producer), config_(config), resend_after_s_(resend_after_s) {
        toy::pg::migrate(db_, kSchema);
    }

    void handle(const toy::kafka::InMessage& m) {
        auto e = toy::Envelope::parse(m.value);
        if (m.topic == topics::kInventoryChanged) return on_inventory_changed(e);
        if (!e.reply_to) return;
        if (e.type == "store.catalog") return catalog(e);
        if (e.type == "store.order.create") return create(e);
        if (e.type == "store.order.get") return get(e);
        reply_now(e, 400, {{"error", "unknown request type " + e.type}});
    }

private:
    int discount() const { return static_cast<int>(config_.number("store.discount_pct", 0)); }

    void catalog(const toy::Envelope& req) {
        pqxx::work tx(db_);
        auto rows = tx.exec("SELECT item_id, name, price FROM catalog ORDER BY price");
        tx.commit();
        auto pct = discount();
        json body = {{"discount_pct", pct}, {"items", json::array()}};
        for (auto row : rows)
            body["items"].push_back({{"item_id", row[0].c_str()},
                                     {"name", row[1].c_str()},
                                     {"list_price", row[2].as<long long>()},
                                     {"price", sale_price(row[2].as<long long>(), pct)}});
        reply_now(req, 200, body);
    }

    void create(const toy::Envelope& req) {
        auto player = req.payload.value("player_id", "");
        auto item = req.payload.value("item_id", "");
        auto idem_key = req.payload.value("idempotency_key", "");
        pqxx::work tx(db_);
        if (!toy::pg::inbox_try_mark(tx, req.event_id)) return;
        // A retry after a timeout is a *new* request (new event_id), so the inbox can't catch it; the
        // client's key can. Answer with the first order instead of buying twice. A player's requests
        // share a partition, so a retry and its original are never handled concurrently.
        if (!idem_key.empty()) {
            auto prior = tx.exec_params(
                "SELECT order_id, item_id, price, status FROM orders WHERE player_id = $1 AND idem_key = $2", player,
                idem_key);
            if (!prior.empty()) {
                auto p = prior[0];
                resend_if_stale(tx, req, p[0].as<std::string>());
                auto reply = p[1].as<std::string>() != item
                                 ? toy::Envelope::reply(req, 422, {{"error", "Idempotency-Key reused for another item"}})
                                 : toy::Envelope::reply(req, 202, {{"order_id", p[0].c_str()}, {"item_id", p[1].c_str()},
                                                                   {"price", p[2].as<long long>()},
                                                                   {"status", p[3].c_str()}, {"replayed", true}});
                toy::pg::outbox_insert(tx, topics::kGatewayInbound, reply);
                return tx.commit();
            }
        }
        auto rows = tx.exec_params("SELECT price FROM catalog WHERE item_id = $1", item);
        if (rows.empty()) {
            toy::pg::outbox_insert(tx, topics::kGatewayInbound, toy::Envelope::reply(req, 404, {{"error", "no such item"}}));
            return tx.commit();
        }
        // One purchase at a time per player. If the last one is still PENDING, don't start another: a
        // stale one gets its command re-sent here (this request is the repair trigger), and the client
        // is pointed at it. The unique index on PENDING orders is the backstop if two instances race:
        // the INSERT below throws, the consumer retries the message, and this check then catches it.
        auto open = tx.exec_params("SELECT order_id FROM orders WHERE player_id = $1 AND status = 'PENDING'", player);
        if (!open.empty()) {
            auto open_id = open[0][0].as<std::string>();
            resend_if_stale(tx, req, open_id);
            toy::pg::outbox_insert(tx, topics::kGatewayInbound,
                                   toy::Envelope::reply(req, 409, {{"error", "another purchase is still pending"},
                                                                   {"order_id", open_id}}));
            return tx.commit();
        }
        auto price = sale_price(rows[0][0].as<long long>(), discount());  // fixed at order time
        auto order_id = toy::new_uuid();
        tx.exec_params("INSERT INTO orders (order_id, player_id, item_id, price, status, idem_key) "
                       "VALUES ($1, $2, $3, $4, 'PENDING', NULLIF($5, ''))",
                       order_id, player, item, price, idem_key);
        toy::pg::outbox_insert(tx, topics::kInventoryCommands,
                               toy::Envelope::caused_by(req, "inventory.purchase", player,
                                                        {{"order_id", order_id}, {"player_id", player},
                                                         {"item_id", item}, {"price", price}}));
        toy::pg::outbox_insert(tx, topics::kGatewayInbound,
                               toy::Envelope::reply(req, 202, {{"order_id", order_id}, {"item_id", item},
                                                               {"price", price}, {"status", "PENDING"}}));
        tx.commit();
    }

    void on_inventory_changed(const toy::Envelope& e) {
        if (!e.payload.contains("order_id")) return;  // not a purchase outcome
        auto order_id = e.payload.at("order_id").get<std::string>();
        bool ok = e.payload.value("result", "") == "ok";
        pqxx::work tx(db_);
        if (!toy::pg::inbox_try_mark(tx, e.event_id)) return;
        auto rows = tx.exec_params(
            "UPDATE orders SET status = $2, reason = NULLIF($3, ''), updated_at = now() "
            "WHERE order_id = $1 AND status = 'PENDING' RETURNING player_id, item_id, price",
            order_id, std::string(ok ? "COMPLETE" : "FAILED"), ok ? std::string() : e.payload.value("result", ""));
        if (!rows.empty()) {
            auto player = rows[0][0].as<std::string>();
            toy::pg::outbox_insert(tx, topics::kStoreOrderCompleted,
                                   toy::Envelope::caused_by(e, "store.order.completed", player,
                                                            {{"order_id", order_id},
                                                             {"player_id", player},
                                                             {"item_id", rows[0][1].as<std::string>()},
                                                             {"price", rows[0][2].as<long long>()},
                                                             {"status", ok ? "COMPLETE" : "FAILED"}}));
        }
        tx.commit();
    }

    void get(const toy::Envelope& req) {
        pqxx::work tx(db_);
        auto rows = tx.exec_params(
            "SELECT order_id, item_id, price, status, COALESCE(reason, '') FROM orders "
            "WHERE order_id = $1 AND player_id = $2",
            req.payload.value("order_id", ""), req.payload.value("player_id", ""));
        if (!rows.empty()) resend_if_stale(tx, req, rows[0][0].as<std::string>());  // the client's poll repairs it
        tx.commit();
        if (rows.empty()) return reply_now(req, 404, {{"error", "no such order"}});
        json body = {{"order_id", rows[0][0].c_str()},
                     {"item_id", rows[0][1].c_str()},
                     {"price", rows[0][2].as<long long>()},
                     {"status", rows[0][3].c_str()}};
        if (!rows[0][4].as<std::string>().empty()) body["reason"] = rows[0][4].c_str();
        reply_now(req, 200, body);
    }

    // Repairs a lost message. If the order is still PENDING after resend_after_s_ (its command or
    // inventory's outcome never made it), outboxes the purchase command again. It is a *new* command
    // (new event_id), so inventory's inbox doesn't swallow it; inventory's ledger is idempotent on
    // order_id and repeats the first outcome without charging twice. Store only moves an order out of
    // PENDING, so a late duplicate outcome changes nothing. updated_at doubles as "last sent", so a
    // repeated poll doesn't resend again until another resend_after_s_ has passed.
    void resend_if_stale(pqxx::work& tx, const toy::Envelope& cause, const std::string& order_id) {
        auto rows = tx.exec_params(
            "UPDATE orders SET updated_at = now() WHERE order_id = $1 AND status = 'PENDING' "
            "AND updated_at < now() - make_interval(secs => $2::double precision) "
            "RETURNING player_id, item_id, price",
            order_id, resend_after_s_);
        if (rows.empty()) return;
        auto player = rows[0][0].as<std::string>();
        toy::pg::outbox_insert(tx, topics::kInventoryCommands,
                               toy::Envelope::caused_by(cause, "inventory.purchase", player,
                                                        {{"order_id", order_id}, {"player_id", player},
                                                         {"item_id", rows[0][1].as<std::string>()},
                                                         {"price", rows[0][2].as<long long>()}}));
        toy::log::warn("order {} still PENDING after {}s: resending its purchase command", order_id, resend_after_s_);
    }

    void reply_now(const toy::Envelope& req, int status, json body) {
        auto reply = toy::Envelope::reply(req, status, std::move(body));
        producer_.produce_and_wait({{topics::kGatewayInbound, reply.key, reply.dump()}});
    }

    pqxx::connection db_;
    toy::kafka::Producer& producer_;
    const toy::LiveConfig& config_;
    int resend_after_s_;
};

}  // namespace

int main() {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    const auto brokers = toy::env("KAFKA_BROKERS", "kafka:9092");
    const auto pg_uri = toy::env_required("PG_URI");
    const auto instance = toy::instance_id();
    toy::log::info("store starting: instance={}", instance);

    toy::kafka::Producer producer(brokers, instance);
    toy::LiveConfig config;

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "liveops", [&](std::stop_token st) { config.run(st, brokers, "store", instance); });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) { toy::pg::run_outbox_relay(st, pg_uri, producer); });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            Service service(pg_uri, producer, config, toy::env_int("PENDING_RESEND_AFTER_SECONDS", 10));
            toy::kafka::Consumer consumer(brokers, "store", instance, {topics::kStoreRequests, topics::kInventoryChanged});
            toy::log::info("consuming {}, {}", topics::kStoreRequests, topics::kInventoryChanged);
            consumer.run(st, [&](const toy::kafka::InMessage& m) { service.handle(m); });
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    for (auto& w : workers) w.request_stop();
    workers.clear();
    return 0;
}
