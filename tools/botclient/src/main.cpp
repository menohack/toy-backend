// botclient: simulated players. Each bot signs up, queues, polls its ticket until a server is
// assigned, joins the gameserver over UDP, waits for the result, then polls its profile and
// inventory until they show the match (XP/MMR, coins). Runs inside the compose network
// (gameservers advertise container addresses):
//   docker compose run --rm botclient --bots 40 --queue mix
// Prints a summary, one "match <id> <queue> <players>" line per match, and exits non-zero if any bot
// failed or a match looks wrong (wrong size, not exactly one winner).

#include <arpa/inet.h>
#include <netdb.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <map>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include <httplib.h>
#include <nlohmann/json.hpp>

using nlohmann::json;
using Clock = std::chrono::steady_clock;
using namespace std::chrono_literals;

namespace {

struct Options {
    std::string url = "http://lb:8000";
    int bots = 20;
    std::string queue = "mix";  // duel | brawl | mix (alternates)
    int timeout_s = 90;
};

struct Outcome {
    std::string stage = "ok";  // where it failed, or "ok"
    std::string detail, queue, match_id, result, server;
    double queue_s = 0, play_s = 0, settle_s = 0;
    int retries = 0;  // ticket creates repeated after a timeout
};

const std::map<std::string, int> kQueueSize{{"duel", 2}, {"brawl", 4}};

double secs(Clock::duration d) { return std::chrono::duration<double>(d).count(); }

// One UDP request/response with a timeout. nullopt if nothing came back.
std::optional<std::string> udp_call(int fd, const sockaddr_storage& to, socklen_t to_len, const std::string& msg) {
    sendto(fd, msg.data(), msg.size(), 0, reinterpret_cast<const sockaddr*>(&to), to_len);
    char buf[256];
    auto n = recv(fd, buf, sizeof buf, 0);
    if (n <= 0) return std::nullopt;
    return std::string(buf, n);
}

Outcome run_bot(const Options& o, const std::string& run, int i) {
    Outcome out;
    out.queue = o.queue == "mix" ? (i % 2 ? "brawl" : "duel") : o.queue;
    auto fail = [&](std::string stage, std::string detail) {
        out.stage = std::move(stage);
        out.detail = std::move(detail);
        return out;
    };
    auto deadline = Clock::now() + std::chrono::seconds(o.timeout_s);

    httplib::Client http(o.url);
    http.set_connection_timeout(5s);
    http.set_read_timeout(10s);

    // 1. Sign up.
    auto user = json{{"username", "bot_" + run + "_" + std::to_string(i)}, {"password", "bot-password-123"}}.dump();
    auto res = http.Post("/signup", user, "application/json");
    if (!res || res->status != 201) res = http.Post("/login", user, "application/json");  // e.g. a 504'd signup
    if (!res || (res->status != 201 && res->status != 200))
        return fail("signup", res ? std::to_string(res->status) : "no response");
    auto account = json::parse(res->body);
    auto token = account.at("token").get<std::string>();
    auto player_id = account.at("player_id").get<std::string>();
    httplib::Headers auth{{"Authorization", "Bearer " + token}};

    // 2. Queue.
    auto queued_at = Clock::now();
    // Safe to retry after a timeout: a player has one searching ticket, so a repeat returns the same one.
    for (int attempt = 0; attempt < 4; ++attempt) {
        if (attempt) std::this_thread::sleep_for(1s);
        res = http.Post("/matchmaking/tickets", auth, json{{"queue", out.queue}}.dump(), "application/json");
        if (res && res->status != 504) break;
        ++out.retries;
    }
    if (!res || res->status != 202) return fail("queue", res ? std::to_string(res->status) + " " + res->body : "no response");
    auto ticket_id = json::parse(res->body).at("ticket_id").get<std::string>();

    // 3. Poll the ticket until a server is assigned.
    json ticket;
    for (;;) {
        if (Clock::now() > deadline) return fail("poll", "timed out waiting for a match");
        std::this_thread::sleep_for(250ms);
        res = http.Get("/matchmaking/tickets/" + ticket_id, auth);
        if (!res || res->status != 200) continue;  // a 504 here is just a missed poll
        ticket = json::parse(res->body);
        auto status = ticket.value("status", "");
        if (status == "ready") break;
        if (status == "expired" || status == "cancelled") return fail("poll", "ticket " + status);
    }
    out.queue_s = secs(Clock::now() - queued_at);
    out.match_id = ticket.at("match_id");
    out.server = ticket.at("server_addr");

    // 4. Join over UDP, then poll status until the result.
    auto colon = out.server.rfind(':');
    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_DGRAM;
    addrinfo* ai = nullptr;
    if (getaddrinfo(out.server.substr(0, colon).c_str(), out.server.substr(colon + 1).c_str(), &hints, &ai) != 0)
        return fail("join", "cannot resolve " + out.server);
    sockaddr_storage to{};
    std::memcpy(&to, ai->ai_addr, ai->ai_addrlen);
    socklen_t to_len = ai->ai_addrlen;
    freeaddrinfo(ai);
    int fd = socket(AF_INET, SOCK_DGRAM, 0);
    timeval tv{0, 300'000};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof tv);

    auto creds = out.match_id + " " + player_id + " " + ticket.at("join_token").get<std::string>();
    auto joined_at = Clock::now();
    bool joined = false;
    for (;;) {
        if (Clock::now() > deadline) {
            close(fd);
            return fail(joined ? "play" : "join", "timed out");
        }
        auto reply = udp_call(fd, to, to_len, (joined ? "STATUS " : "JOIN ") + creds);
        if (!reply) continue;  // lost datagram: ask again
        if (reply->starts_with("DONE ")) {
            out.result = reply->substr(5);
            break;
        }
        if (*reply == "OK") joined = true;
        else if (*reply == "ERR unknown_match") {}  // allocation not there yet: retry
        else if (reply->starts_with("ERR")) {
            close(fd);
            return fail("join", *reply);
        }
        std::this_thread::sleep_for(joined ? 250ms : 100ms);
    }
    close(fd);
    out.play_s = secs(Clock::now() - joined_at);

    // 5. Eventual consistency: poll profile and inventory until both reflect the match. A fresh bot
    // has played exactly one match, so the expected values are known.
    auto result_at = Clock::now();
    bool win = out.result == "win";
    long long want_coins = 500 + (win ? 100 : out.result == "loss" ? 30 : 0);
    bool profile_ok = false, inventory_ok = false;
    std::string last;
    while (!(profile_ok && inventory_ok)) {
        if (Clock::now() > deadline) return fail("settle", "profile/inventory never caught up: " + last);
        if (!profile_ok) {
            res = http.Get("/profile", auth);
            if (res && res->status == 200) {
                auto p = json::parse(res->body);
                last = res->body;
                if (p.value("matches", 0) == 1) {
                    if (p.value("wins", 0) != (win ? 1 : 0)) return fail("settle", "wrong record: " + res->body);
                    profile_ok = true;
                }
            }
        }
        if (!inventory_ok) {
            res = http.Get("/inventory", auth);
            if (res && res->status == 200) {
                auto inv = json::parse(res->body);
                last = res->body;
                auto coins = inv.value("coins", 0LL);
                if (coins == want_coins) inventory_ok = true;
                else if (coins > want_coins) return fail("settle", "paid twice? " + res->body);
            }
        }
        if (!(profile_ok && inventory_ok)) std::this_thread::sleep_for(200ms);
    }
    out.settle_s = secs(Clock::now() - result_at);
    return out;
}

double pct(std::vector<double> v, double p) {
    if (v.empty()) return 0;
    std::sort(v.begin(), v.end());
    return v[std::min(v.size() - 1, static_cast<std::size_t>(p * v.size()))];
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    if (auto* url = std::getenv("GATEWAY_URL")) o.url = url;
    for (int i = 1; i + 1 < argc; i += 2) {
        std::string k = argv[i], v = argv[i + 1];
        if (k == "--bots") o.bots = std::stoi(v);
        else if (k == "--queue") o.queue = v;
        else if (k == "--url") o.url = v;
        else if (k == "--timeout-s") o.timeout_s = std::stoi(v);
        else {
            std::fprintf(stderr, "usage: botclient [--bots N] [--queue duel|brawl|mix] [--url U] [--timeout-s S]\n");
            return 2;
        }
    }
    char run[7];
    std::snprintf(run, sizeof run, "%06x", std::random_device{}() & 0xffffff);
    std::printf("botclient run %s: %d bots, queue %s, via %s\n", run, o.bots, o.queue.c_str(), o.url.c_str());
    if (o.queue == "mix" && o.bots % 8 != 0)  // half duel (2), half brawl (4)
        std::printf("warning: with --queue mix use a multiple of 8 bots, or some can never fill a match\n");
    std::fflush(stdout);

    std::vector<Outcome> outcomes(o.bots);
    auto started = Clock::now();
    {
        std::vector<std::jthread> bots;
        for (int i = 0; i < o.bots; ++i) bots.emplace_back([&, i] { outcomes[i] = run_bot(o, run, i); });
    }
    auto took = secs(Clock::now() - started);

    std::map<std::string, int> stages;
    std::vector<double> queue_s, play_s, settle_s;
    std::map<std::string, std::vector<const Outcome*>> matches;
    for (auto& r : outcomes) {
        stages[r.stage]++;
        if (r.stage != "ok") {
            std::printf("  bot failed at %s: %s\n", r.stage.c_str(), r.detail.c_str());
            continue;
        }
        queue_s.push_back(r.queue_s);
        play_s.push_back(r.play_s);
        settle_s.push_back(r.settle_s);
        matches[r.match_id].push_back(&r);
    }

    int bad = 0, incomplete = 0;  // incomplete: some of its bots failed (counted above)
    for (auto& [id, players] : matches) {
        auto queue = players.front()->queue;
        int wins = 0;
        bool one_server = true;
        for (auto* p : players) {
            wins += p->result == "win";
            one_server &= p->server == players.front()->server && p->queue == queue;
        }
        int size = static_cast<int>(players.size()), want = kQueueSize.at(queue);
        bool ok = size <= want && one_server && wins <= 1 && (size < want || wins == 1);
        incomplete += ok && size < want;
        bad += !ok;
        std::printf("match %s %s %d%s\n", id.c_str(), queue.c_str(), size, ok ? "" : " BAD");
    }

    std::printf("\nbots: %d in %.1fs\n", o.bots, took);
    for (auto& [stage, n] : stages) std::printf("  %-6s %d\n", stage.c_str(), n);
    int retries = 0;
    for (auto& r : outcomes) retries += r.retries;
    std::printf("matches: %zu (%d bad, %d missing players)\n", matches.size(), bad, incomplete);
    std::printf("ticket creates retried after a timeout: %d\n", retries);
    std::printf("queue time s: p50 %.2f  p95 %.2f  max %.2f\n", pct(queue_s, 0.5), pct(queue_s, 0.95), pct(queue_s, 1));
    std::printf("join->result s: p50 %.2f  p95 %.2f\n", pct(play_s, 0.5), pct(play_s, 0.95));
    std::printf("result->profile+inventory s: p50 %.2f  p95 %.2f  max %.2f\n", pct(settle_s, 0.5),
                pct(settle_s, 0.95), pct(settle_s, 1));
    bool ok = stages["ok"] == o.bots && bad == 0;
    std::printf("%s\n", ok ? "OK" : "FAIL");
    return ok ? 0 : 1;
}
