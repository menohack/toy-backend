// gateway: the only thing clients talk to. HTTP + JSON in, Kafka requests out, replies back.
// Stateless: any instance can serve any request; a load balancer (HAProxy) spreads clients across them.
//
//   POST   /signup  {username, password}        -> account.signup   (201 {player_id, token})
//   POST   /login   {username, password}        -> account.login    (200 {player_id, token})
//   GET    /me                                  -> account.get      (200 {player_id, username, created_at})
//   POST   /matchmaking/tickets  {queue}        -> matchmaking.ticket.create  (202 {ticket_id, status})
//   GET    /matchmaking/tickets/{id}            -> matchmaking.ticket.get     (200 {status, server_addr?, join_token?})
//   DELETE /matchmaking/tickets/{id}            -> matchmaking.ticket.cancel  (200 | 409 once matched)
//   GET    /profile                             -> profile.get      (200 {level, xp, mmr, wins, ...})
//   GET    /inventory                           -> inventory.get    (200 {coins, items, ledger})
//   GET    /leaderboards/{mmr|xp|wins}?limit=N  -> leaderboard.get  (200 {top, me?})
//   GET    /store/catalog                       -> store.catalog    (200 {discount_pct, items})
//   POST   /store/orders  {item_id}             -> store.order.create (202 {order_id, price, status});
//          safe to retry with the same "Idempotency-Key: <client-chosen, <= 64 chars>" header;
//          409 {order_id} if the player's previous order is still PENDING (one at a time)
//   GET    /store/orders/{id}                   -> store.order.get  (200 {status: PENDING|COMPLETE|FAILED})
//   GET    /liveops                             -> liveops.get      (200 {key: {value, until, active}})
//   PUT    /admin/liveops/{key} {value, until?} -> liveops.set      (X-Admin-Key instead of a token)
//   GET    /healthz                            -> 200 once this instance can receive replies, else 503
// Every other route needs "Authorization: Bearer <token>".
//
// Tokens are verified here, locally; services trust the player_id the gateway puts in a request.

#include <atomic>
#include <chrono>
#include <csignal>
#include <thread>

#include <httplib.h>
#include <pthread.h>

#include "rpc.hpp"
#include "toy/auth/token.hpp"
#include "toy/common/config.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"

using nlohmann::json;

namespace {

void send_json(httplib::Response& res, int status, const json& body) {
    res.status = status;
    res.set_content(body.dump(), "application/json");
}

// Publishes `request` and turns the reply's {"status", "body"} into the HTTP response.
void forward(gateway::Rpc& rpc, httplib::Response& res, const std::string& topic, toy::Envelope request) {
    res.set_header("X-Correlation-Id", request.correlation_id);
    auto reply = rpc.call(topic, std::move(request));
    if (!reply) return send_json(res, 504, {{"error", "upstream timeout"}});
    send_json(res, reply->payload.value("status", 500), reply->payload.value("body", json::object()));
}

// Parses the JSON body, or answers 400 and returns nullopt.
std::optional<json> json_body(const httplib::Request& req, httplib::Response& res) {
    auto body = json::parse(req.body, nullptr, /*allow_exceptions=*/false);
    if (body.is_discarded() || !body.is_object()) {
        send_json(res, 400, {{"error", "body must be a JSON object"}});
        return std::nullopt;
    }
    return body;
}

// Verifies the bearer token, or answers 401 and returns nullopt.
std::optional<toy::auth::Claims> authed(const httplib::Request& req, httplib::Response& res, const std::string& secret) {
    auto claims = toy::auth::verify_token(toy::auth::bearer(req.get_header_value("Authorization")), secret);
    if (!claims) send_json(res, 401, {{"error", "missing or invalid token"}});
    return claims;
}

// Admin routes take a shared key (production: SSO + roles, and an audit trail). Constant-time
// compare; an unset ADMIN_KEY disables them.
bool admin(const httplib::Request& req, httplib::Response& res, const std::string& admin_key) {
    auto given = req.get_header_value("X-Admin-Key");
    unsigned diff = given.size() ^ admin_key.size();
    for (std::size_t i = 0; i < given.size() && i < admin_key.size(); ++i) diff |= given[i] ^ admin_key[i];
    if (admin_key.empty() || diff != 0) {
        send_json(res, 403, {{"error", "admin key required"}});
        return false;
    }
    return true;
}

}  // namespace

int main() {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGINT);
    sigaddset(&signals, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &signals, nullptr);

    const auto brokers = toy::env("KAFKA_BROKERS", "kafka:9092");
    const auto secret = toy::env_required("TOKEN_SECRET");
    const auto admin_key = toy::env("ADMIN_KEY");
    const auto port = toy::env_int("PORT", 8000);
    // Above the load balancer's maxconn (infra/haproxy/haproxy.cfg), so a worker is always free for /healthz.
    const auto workers = toy::env_int("HTTP_WORKERS", 64);
    const auto timeout = std::chrono::milliseconds(toy::env_int("REQUEST_TIMEOUT_MS", 5000));
    const auto instance = toy::instance_id();
    toy::log::info("gateway starting: instance={} port={}", instance, port);

    toy::kafka::Producer producer(brokers, instance);
    gateway::Rpc rpc(producer, instance, timeout);
    std::atomic<bool> ready{false};

    // Replies: a consumer group of one (unique group id), so this instance sees every reply on every
    // partition; "latest" because replies from before this process started are useless.
    std::jthread replies([&](std::stop_token st) {
        toy::run_forever(st, "replies", [&](std::stop_token st) {
            ready = false;
            toy::kafka::Consumer consumer(brokers, "gateway-" + instance, instance, {toy::topics::kGatewayInbound},
                                          {.offset_reset = "latest", .commit = false});
            consumer.run(
                st, [&](const toy::kafka::InMessage& m) { rpc.on_reply(toy::Envelope::parse(m.value)); },
                [&] {
                    // Not ready until partitions are assigned: a reply published before that would be
                    // skipped by "latest" and its request would time out.
                    if (!ready && consumer.assigned_partitions() > 0) {
                        ready = true;
                        toy::log::info("receiving replies: ready");
                    }
                });
        });
    });

    httplib::Server http;
    http.new_task_queue = [workers] { return new httplib::ThreadPool(workers); };
    http.set_logger([](const httplib::Request& req, const httplib::Response& res) {
        if (req.path != "/healthz") toy::log::info("{} {} -> {}", req.method, req.path, res.status);
    });
    http.set_exception_handler([](const httplib::Request&, httplib::Response& res, std::exception_ptr ep) {
        try {
            std::rethrow_exception(ep);
        } catch (const std::exception& e) {
            toy::log::error("request failed: {}", e.what());
        }
        send_json(res, 500, {{"error", "internal error"}});
    });

    http.Get("/healthz", [&](const httplib::Request&, httplib::Response& res) {
        send_json(res, ready ? 200 : 503, {{"instance", instance}, {"ready", ready.load()}});
    });

    http.Post("/signup", [&](const httplib::Request& req, httplib::Response& res) {
        auto body = json_body(req, res);
        if (!body) return;
        auto username = body->value("username", "");
        forward(rpc, res, toy::topics::kAccountRequests,
                toy::Envelope::make("account.signup", username,
                                    {{"username", username}, {"password", body->value("password", "")}}));
    });

    http.Post("/login", [&](const httplib::Request& req, httplib::Response& res) {
        auto body = json_body(req, res);
        if (!body) return;
        auto username = body->value("username", "");
        forward(rpc, res, toy::topics::kAccountRequests,
                toy::Envelope::make("account.login", username,
                                    {{"username", username}, {"password", body->value("password", "")}}));
    });

    http.Get("/me", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kAccountRequests,
                toy::Envelope::make("account.get", claims->player_id, {{"player_id", claims->player_id}}));
    });

    // Matchmaking: keyed by player_id so one player's create/cancel stay in order.
    http.Post("/matchmaking/tickets", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        auto body = json_body(req, res);
        if (!body) return;
        forward(rpc, res, toy::topics::kMatchmakingRequests,
                toy::Envelope::make("matchmaking.ticket.create", claims->player_id,
                                    {{"player_id", claims->player_id}, {"queue", body->value("queue", "")}}));
    });

    http.Get(R"(/matchmaking/tickets/([0-9a-f-]{36}))", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kMatchmakingRequests,
                toy::Envelope::make("matchmaking.ticket.get", claims->player_id,
                                    {{"player_id", claims->player_id}, {"ticket_id", req.matches[1].str()}}));
    });

    http.Delete(R"(/matchmaking/tickets/([0-9a-f-]{36}))", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kMatchmakingRequests,
                toy::Envelope::make("matchmaking.ticket.cancel", claims->player_id,
                                    {{"player_id", claims->player_id}, {"ticket_id", req.matches[1].str()}}));
    });

    // Store: the purchase saga (see services/store). Keyed by player_id.
    http.Get("/store/catalog", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kStoreRequests,
                toy::Envelope::make("store.catalog", claims->player_id, {{"player_id", claims->player_id}}));
    });

    http.Post("/store/orders", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        auto body = json_body(req, res);
        if (!body) return;
        auto idem_key = req.get_header_value("Idempotency-Key");
        if (idem_key.size() > 64) return send_json(res, 400, {{"error", "Idempotency-Key is at most 64 chars"}});
        forward(rpc, res, toy::topics::kStoreRequests,
                toy::Envelope::make("store.order.create", claims->player_id,
                                    {{"player_id", claims->player_id},
                                     {"item_id", body->value("item_id", "")},
                                     {"idempotency_key", idem_key}}));
    });

    http.Get(R"(/store/orders/([0-9a-f-]{36}))", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kStoreRequests,
                toy::Envelope::make("store.order.get", claims->player_id,
                                    {{"player_id", claims->player_id}, {"order_id", req.matches[1].str()}}));
    });

    // Live ops: players read the active config; admins change it. Keyed by config key.
    http.Get("/liveops", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kLiveopsRequests, toy::Envelope::make("liveops.get", "all", json::object()));
    });

    http.Put(R"(/admin/liveops/([a-z_.]+))", [&](const httplib::Request& req, httplib::Response& res) {
        if (!admin(req, res, admin_key)) return;
        auto body = json_body(req, res);
        if (!body) return;
        auto key = req.matches[1].str();
        forward(rpc, res, toy::topics::kLiveopsRequests,
                toy::Envelope::make("liveops.set", key,
                                    {{"key", key},
                                     {"value", body->value("value", json())},
                                     {"until", body->value("until", json())},
                                     {"admin", "admin-key"}}));
    });

    // Read models, all keyed by player_id.
    http.Get("/profile", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kProfileRequests,
                toy::Envelope::make("profile.get", claims->player_id, {{"player_id", claims->player_id}}));
    });

    http.Get("/inventory", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        forward(rpc, res, toy::topics::kInventoryRequests,
                toy::Envelope::make("inventory.get", claims->player_id, {{"player_id", claims->player_id}}));
    });

    http.Get(R"(/leaderboards/([a-z]+))", [&](const httplib::Request& req, httplib::Response& res) {
        auto claims = authed(req, res, secret);
        if (!claims) return;
        int limit = 10;
        if (req.has_param("limit")) limit = std::atoi(req.get_param_value("limit").c_str());
        forward(rpc, res, toy::topics::kLeaderboardRequests,
                toy::Envelope::make("leaderboard.get", claims->player_id,
                                    {{"player_id", claims->player_id}, {"board", req.matches[1].str()}, {"limit", limit}}));
    });

    std::jthread server([&] {
        toy::log::set_thread_name("http");
        if (!http.listen("0.0.0.0", port)) toy::log::error("could not listen on port {}", port);
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    http.stop();
    server.join();
    replies.request_stop();
    return 0;
}
