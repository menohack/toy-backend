// inventory: each player's wallet (soft currency) and items, with an append-only ledger.
//   consumes account.created (starter coins), match.completed (rewards),
//            inventory.commands (the store's purchase: debit + grant, idempotent on order_id),
//            inventory.requests (inventory.get)                      (group "inventory")
//   produces inventory.changed (via the outbox), replies
//
// Money rules: a balance only changes together with a ledger row, in one transaction; the ledger is
// unique on (player, reason, ref), a second guard behind the inbox against paying anything twice.
// Like profile, handlers upsert the wallet: account.created and match.completed can arrive in
// either order.

#include <csignal>
#include <thread>
#include <vector>

#include <pthread.h>

#include "toy/common/config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/store/pg.hpp"

using nlohmann::json;
namespace topics = toy::topics;

namespace {

constexpr long long kStarterCoins = 500;
long long reward_for(const std::string& result) { return result == "win" ? 100 : result == "loss" ? 30 : 0; }

constexpr const char* kSchema = R"(
    CREATE TABLE IF NOT EXISTS wallets (
        player_id TEXT PRIMARY KEY,
        coins     BIGINT NOT NULL DEFAULT 0 CHECK (coins >= 0),
        rev       BIGINT NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS items (
        player_id TEXT NOT NULL,
        item_id   TEXT NOT NULL,
        qty       INT  NOT NULL CHECK (qty >= 0),
        PRIMARY KEY (player_id, item_id)
    );
    CREATE TABLE IF NOT EXISTS ledger (
        id         BIGSERIAL PRIMARY KEY,
        player_id  TEXT   NOT NULL,
        delta      BIGINT NOT NULL,
        balance    BIGINT NOT NULL,
        item_id    TEXT,
        reason     TEXT   NOT NULL,
        ref        TEXT   NOT NULL,
        created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
        UNIQUE (player_id, reason, ref)
    );
)";

class Service {
public:
    Service(const std::string& uri, toy::kafka::Producer& producer) : db_(uri), producer_(producer) {
        toy::pg::migrate(db_, kSchema);
    }

    void handle(const toy::kafka::InMessage& m) {
        auto e = toy::Envelope::parse(m.value);
        if (m.topic == topics::kAccountCreated) {
            auto player = e.payload.at("player_id").get<std::string>();
            return in_tx(e, [&](pqxx::work& tx) { credit(tx, e, player, kStarterCoins, "", "starter", player); });
        }
        if (m.topic == topics::kInventoryCommands) {
            if (e.type == "inventory.purchase") return in_tx(e, [&](pqxx::work& tx) { purchase(tx, e); });
            return toy::log::warn("ignoring unknown command {}", e.type);
        }
        if (m.topic == topics::kMatchCompleted) {
            if (e.payload.value("status", "") != "completed") return;
            auto match_id = e.payload.at("match_id").get<std::string>();
            return in_tx(e, [&](pqxx::work& tx) {
                for (auto& p : e.payload.at("players")) {
                    auto result = p.value("result", "");
                    auto coins = reward_for(result);
                    if (coins == 0) continue;
                    credit(tx, e, p.at("player_id").get<std::string>(), coins, result == "win" ? "trophy" : "",
                           "match_" + result, match_id);
                }
            });
        }
        if (!e.reply_to) return;
        if (e.type == "inventory.get") return get(e);
        reply_now(e, 400, {{"error", "unknown request type " + e.type}});
    }

private:
    template <typename F>
    void in_tx(const toy::Envelope& e, F&& body) {
        pqxx::work tx(db_);
        if (!toy::pg::inbox_try_mark(tx, e.event_id)) return;
        body(tx);
        tx.commit();
    }

    // The store's purchase command: debit the price and grant the item, or refuse. Either way the
    // outcome goes out as inventory.changed{order_id, result}, which completes the store's saga.
    void purchase(pqxx::work& tx, const toy::Envelope& cmd) {
        auto order_id = cmd.payload.at("order_id").get<std::string>();
        auto player = cmd.payload.at("player_id").get<std::string>();
        auto item = cmd.payload.at("item_id").get<std::string>();
        auto price = cmd.payload.at("price").get<long long>();
        auto outcome = [&](const std::string& result, long long delta, long long coins, long long rev) {
            json change = {{"player_id", player}, {"order_id", order_id}, {"result", result},
                           {"delta", delta},      {"coins", coins},       {"reason", "purchase"},
                           {"ref", order_id},     {"rev", rev}};
            if (result == "ok") change["item_id"] = item;
            toy::pg::outbox_insert(tx, topics::kInventoryChanged,
                                   toy::Envelope::caused_by(cmd, "inventory.changed", player, change));
        };

        // Idempotent on order_id, not just event_id: if the store re-sent this order as a new
        // command, the ledger already has it; repeat the outcome instead of charging twice.
        auto done = tx.exec_params(
            "SELECT l.balance, w.rev FROM ledger l JOIN wallets w USING (player_id) "
            "WHERE l.player_id = $1 AND l.reason = 'purchase' AND l.ref = $2",
            player, order_id);
        if (!done.empty()) return outcome("ok", -price, done[0][0].as<long long>(), done[0][1].as<long long>());

        // FOR UPDATE: two purchases by one player (on different instances) can't both pass the check.
        tx.exec_params("INSERT INTO wallets (player_id) VALUES ($1) ON CONFLICT DO NOTHING", player);
        auto w = tx.exec_params1("SELECT coins, rev FROM wallets WHERE player_id = $1 FOR UPDATE", player);
        if (w[0].as<long long>() < price)
            return outcome("insufficient_funds", 0, w[0].as<long long>(), w[1].as<long long>());

        auto after = tx.exec_params1(
            "UPDATE wallets SET coins = coins - $2, rev = rev + 1 WHERE player_id = $1 RETURNING coins, rev", player,
            price);
        tx.exec_params("INSERT INTO items (player_id, item_id, qty) VALUES ($1, $2, 1) "
                       "ON CONFLICT (player_id, item_id) DO UPDATE SET qty = items.qty + 1",
                       player, item);
        tx.exec_params("INSERT INTO ledger (player_id, delta, balance, item_id, reason, ref) "
                       "VALUES ($1, $2, $3, $4, 'purchase', $5)",
                       player, -price, after[0].as<long long>(), item, order_id);
        outcome("ok", -price, after[0].as<long long>(), after[1].as<long long>());
    }

    // Adds `coins` (and one `item`, if given) with a ledger row, then outboxes inventory.changed.
    void credit(pqxx::work& tx, const toy::Envelope& cause, const std::string& player, long long coins,
                const std::string& item, const std::string& reason, const std::string& ref) {
        tx.exec_params("INSERT INTO wallets (player_id) VALUES ($1) ON CONFLICT DO NOTHING", player);
        auto w = tx.exec_params1("UPDATE wallets SET coins = coins + $2, rev = rev + 1 WHERE player_id = $1 "
                                 "RETURNING coins, rev",
                                 player, coins);
        auto balance = w[0].as<long long>();
        if (!item.empty())
            tx.exec_params("INSERT INTO items (player_id, item_id, qty) VALUES ($1, $2, 1) "
                           "ON CONFLICT (player_id, item_id) DO UPDATE SET qty = items.qty + 1",
                           player, item);
        tx.exec_params("INSERT INTO ledger (player_id, delta, balance, item_id, reason, ref) "
                       "VALUES ($1, $2, $3, NULLIF($4, ''), $5, $6)",
                       player, coins, balance, item, reason, ref);
        json change = {{"player_id", player}, {"delta", coins},    {"coins", balance},
                       {"reason", reason},    {"ref", ref},        {"rev", w[1].as<long long>()}};
        if (!item.empty()) change["item_id"] = item;
        toy::pg::outbox_insert(tx, topics::kInventoryChanged,
                               toy::Envelope::caused_by(cause, "inventory.changed", player, change));
    }

    void get(const toy::Envelope& req) {
        auto player = req.payload.value("player_id", "");
        pqxx::work tx(db_);
        auto wallet = tx.exec_params("SELECT coins FROM wallets WHERE player_id = $1", player);
        auto items = tx.exec_params("SELECT item_id, qty FROM items WHERE player_id = $1 ORDER BY item_id", player);
        auto ledger = tx.exec_params(
            "SELECT delta, balance, reason, ref, COALESCE(item_id, '') FROM ledger WHERE player_id = $1 "
            "ORDER BY id DESC LIMIT 10",
            player);
        tx.commit();
        json body = {{"player_id", player},
                     {"coins", wallet.empty() ? 0 : wallet[0][0].as<long long>()},
                     {"items", json::array()},
                     {"ledger", json::array()}};
        for (auto row : items) body["items"].push_back({{"item_id", row[0].c_str()}, {"qty", row[1].as<int>()}});
        for (auto row : ledger) {
            json entry = {{"delta", row[0].as<long long>()},
                          {"balance", row[1].as<long long>()},
                          {"reason", row[2].c_str()},
                          {"ref", row[3].c_str()}};
            if (!row[4].as<std::string>().empty()) entry["item_id"] = row[4].c_str();
            body["ledger"].push_back(entry);
        }
        reply_now(req, 200, body);
    }

    void reply_now(const toy::Envelope& req, int status, json body) {
        auto reply = toy::Envelope::reply(req, status, std::move(body));
        producer_.produce_and_wait({{topics::kGatewayInbound, reply.key, reply.dump()}});
    }

    pqxx::connection db_;
    toy::kafka::Producer& producer_;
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
    toy::log::info("inventory starting: instance={}", instance);

    toy::kafka::Producer producer(brokers, instance);

    std::vector<std::jthread> workers;
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "relay", [&](std::stop_token st) { toy::pg::run_outbox_relay(st, pg_uri, producer); });
    });
    workers.emplace_back([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            Service service(pg_uri, producer);
            toy::kafka::Consumer consumer(brokers, "inventory", instance,
                                          {topics::kAccountCreated, topics::kMatchCompleted, topics::kInventoryRequests,
                                           topics::kInventoryCommands});
            toy::log::info("consuming {}, {}, {}, {}", topics::kAccountCreated, topics::kMatchCompleted,
                           topics::kInventoryRequests, topics::kInventoryCommands);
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
