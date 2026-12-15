#include "handlers.hpp"

#include <chrono>
#include <regex>

#include "toy/auth/password.hpp"
#include "toy/auth/token.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/common/uuid.hpp"
#include "toy/store/pg.hpp"

namespace account {

using nlohmann::json;
namespace topics = toy::topics;

namespace {

constexpr auto kTokenLifetime = std::chrono::hours(24);

constexpr const char* kSchema = R"(
    CREATE TABLE IF NOT EXISTS accounts (
        player_id     TEXT PRIMARY KEY,
        username      TEXT NOT NULL UNIQUE,
        password_hash TEXT NOT NULL,
        created_at    TIMESTAMPTZ NOT NULL DEFAULT now()
    );
)";

bool valid_username(const std::string& u) {
    static const std::regex re("^[A-Za-z0-9_]{3,32}$");
    return std::regex_match(u, re);
}

}  // namespace

Handlers::Handlers(const std::string& pg_uri, toy::kafka::Producer& producer, std::string token_secret)
    : db_(pg_uri), producer_(producer), token_secret_(std::move(token_secret)) {
    toy::pg::migrate(db_, kSchema);
}

void Handlers::handle(const toy::Envelope& req) {
    if (!req.reply_to) {
        toy::log::warn("dropping {} {}: no reply_to", req.type, req.event_id);
        return;
    }
    if (req.type == "account.signup") signup(req);
    else if (req.type == "account.login") login(req);
    else if (req.type == "account.get") get(req);
    else reply_now(req, 400, {{"error", "unknown request type " + req.type}});
}

void Handlers::signup(const toy::Envelope& req) {
    auto username = req.payload.value("username", "");
    auto password = req.payload.value("password", "");
    if (!valid_username(username)) return reply_now(req, 400, {{"error", "username must be 3-32 of [A-Za-z0-9_]"}});
    if (password.size() < 8) return reply_now(req, 400, {{"error", "password must be at least 8 characters"}});

    auto player_id = toy::new_uuid();
    auto hash = toy::auth::hash_password(password);  // before the transaction: it's the slow part

    pqxx::work tx(db_);
    if (!toy::pg::inbox_try_mark(tx, req.event_id)) return;  // redelivery: already handled and replied
    auto inserted = tx.exec_params(
        "INSERT INTO accounts (player_id, username, password_hash) VALUES ($1, $2, $3) "
        "ON CONFLICT (username) DO NOTHING",
        player_id, username, hash);
    if (inserted.affected_rows() == 0) {
        toy::pg::outbox_insert(tx, topics::kGatewayInbound, toy::Envelope::reply(req, 409, {{"error", "username taken"}}));
    } else {
        toy::pg::outbox_insert(tx, topics::kAccountCreated,
                               toy::Envelope::caused_by(req, "account.created", player_id,
                                                        {{"player_id", player_id}, {"username", username}}));
        toy::pg::outbox_insert(
            tx, topics::kGatewayInbound,
            toy::Envelope::reply(req, 201, {{"player_id", player_id}, {"token", token_for(player_id, username)}}));
    }
    tx.commit();
}

void Handlers::login(const toy::Envelope& req) {
    auto username = req.payload.value("username", "");
    auto password = req.payload.value("password", "");
    pqxx::work tx(db_);
    auto rows = tx.exec_params("SELECT player_id, password_hash FROM accounts WHERE username = $1", username);
    tx.commit();
    // Same answer for "no such user" and "wrong password": don't reveal which usernames exist.
    if (rows.empty() || !toy::auth::verify_password(password, rows[0][1].as<std::string>()))
        return reply_now(req, 401, {{"error", "invalid username or password"}});
    auto player_id = rows[0][0].as<std::string>();
    reply_now(req, 200, {{"player_id", player_id}, {"token", token_for(player_id, username)}});
}

void Handlers::get(const toy::Envelope& req) {
    auto player_id = req.payload.value("player_id", "");
    pqxx::work tx(db_);
    auto rows = tx.exec_params(
        "SELECT username, to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"') "
        "FROM accounts WHERE player_id = $1",
        player_id);
    tx.commit();
    if (rows.empty()) return reply_now(req, 404, {{"error", "no such player"}});
    reply_now(req, 200, {{"player_id", player_id},
                         {"username", rows[0][0].as<std::string>()},
                         {"created_at", rows[0][1].as<std::string>()}});
}

void Handlers::reply_now(const toy::Envelope& req, int status, json body) {
    auto reply = toy::Envelope::reply(req, status, std::move(body));
    producer_.produce_and_wait({{topics::kGatewayInbound, reply.key, reply.dump()}});
}

std::string Handlers::token_for(const std::string& player_id, const std::string& username) const {
    auto exp = std::chrono::system_clock::now() + kTokenLifetime;
    return toy::auth::sign_token(
        {player_id, username, std::chrono::duration_cast<std::chrono::seconds>(exp.time_since_epoch()).count()},
        token_secret_);
}

}  // namespace account
