// leaderboard (M3): ranked views of players, projected from profile.updated.
//   consumes profile.updated (group "leaderboard"), leaderboard.requests (leaderboard.get)
//   produces replies
// Redis keys:
//   lb:board:<board>   zset  player -> score, for boards mmr, xp, wins
//   lb:rev             hash  player -> rev of the snapshot applied
//   lb:name            hash  player -> username
// No inbox and no outbox: applying a snapshot is gated on its rev (newer wins), which makes it
// idempotent and order-insensitive at once. Losing Redis loses nothing: a new consumer group (or
// resetting this one) replays the compacted profile.updated topic from the start.

#include <algorithm>
#include <csignal>
#include <iterator>
#include <set>
#include <thread>
#include <vector>

#include <pthread.h>
#include <sw/redis++/redis++.h>

#include "toy/common/config.hpp"
#include "toy/common/envelope.hpp"
#include "toy/common/kafka.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"

using nlohmann::json;
namespace topics = toy::topics;

namespace {

const std::set<std::string> kBoards{"mmr", "xp", "wins"};

// ARGV: player, rev, username, mmr, xp, wins
constexpr const char* kApply = R"lua(
local player, rev = ARGV[1], tonumber(ARGV[2])
local have = tonumber(redis.call('HGET', 'lb:rev', player) or '0')
if rev <= have then return 0 end
redis.call('HSET', 'lb:rev', player, rev)
redis.call('HSET', 'lb:name', player, ARGV[3])
redis.call('ZADD', 'lb:board:mmr', ARGV[4], player)
redis.call('ZADD', 'lb:board:xp', ARGV[5], player)
redis.call('ZADD', 'lb:board:wins', ARGV[6], player)
return 1
)lua";

class Service {
public:
    Service(const std::string& uri, toy::kafka::Producer& producer) : r_(uri), producer_(producer) {}

    void handle(const toy::kafka::InMessage& m) {
        auto e = toy::Envelope::parse(m.value);
        if (m.topic == topics::kProfileUpdated) return apply(e.payload);
        if (!e.reply_to) return;
        if (e.type == "leaderboard.get") return get(e);
        reply_now(e, 400, {{"error", "unknown request type " + e.type}});
    }

private:
    void apply(const json& p) {
        std::vector<std::string> keys;
        std::vector<std::string> args{p.at("player_id").get<std::string>(),
                                      std::to_string(p.at("rev").get<long long>()),
                                      p.value("username", ""),
                                      std::to_string(p.value("mmr", 0)),
                                      std::to_string(p.value("xp", 0)),
                                      std::to_string(p.value("wins", 0))};
        r_.eval<long long>(kApply, keys.begin(), keys.end(), args.begin(), args.end());
    }

    void get(const toy::Envelope& req) {
        auto board = req.payload.value("board", "");
        if (!kBoards.contains(board)) return reply_now(req, 404, {{"error", "boards are mmr, xp, wins"}});
        auto limit = std::clamp(req.payload.value("limit", 10), 1, 100);
        auto key = "lb:board:" + board;

        std::vector<std::pair<std::string, double>> top;
        r_.zrevrange(key, 0, limit - 1, std::back_inserter(top));
        std::vector<std::string> ids;
        for (auto& [id, _] : top) ids.push_back(id);
        std::vector<sw::redis::OptionalString> names;
        if (!ids.empty()) r_.hmget("lb:name", ids.begin(), ids.end(), std::back_inserter(names));

        json body = {{"board", board}, {"top", json::array()}};
        for (std::size_t i = 0; i < top.size(); ++i)
            body["top"].push_back({{"rank", i + 1},
                                   {"player_id", top[i].first},
                                   {"username", names[i].value_or("")},
                                   {"score", static_cast<long long>(top[i].second)}});
        auto player = req.payload.value("player_id", "");
        if (auto rank = r_.zrevrank(key, player)) {
            body["me"] = {{"rank", *rank + 1}, {"score", static_cast<long long>(r_.zscore(key, player).value_or(0))}};
        }
        body["players"] = r_.zcard(key);
        reply_now(req, 200, body);
    }

    void reply_now(const toy::Envelope& req, int status, json body) {
        auto reply = toy::Envelope::reply(req, status, std::move(body));
        producer_.produce_and_wait({{topics::kGatewayInbound, reply.key, reply.dump()}});
    }

    sw::redis::Redis r_;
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
    const auto redis_uri = toy::env_required("REDIS_URI");
    const auto instance = toy::instance_id();
    toy::log::info("leaderboard starting: instance={}", instance);

    toy::kafka::Producer producer(brokers, instance);

    std::jthread consumer_thread([&](std::stop_token st) {
        toy::run_forever(st, "consumer", [&](std::stop_token st) {
            Service service(redis_uri, producer);
            toy::kafka::Consumer consumer(brokers, "leaderboard", instance,
                                          {topics::kProfileUpdated, topics::kLeaderboardRequests});
            toy::log::info("consuming {}, {}", topics::kProfileUpdated, topics::kLeaderboardRequests);
            consumer.run(st, [&](const toy::kafka::InMessage& m) { service.handle(m); });
        });
    });

    int sig = 0;
    sigwait(&signals, &sig);
    toy::log::info("signal {}: stopping", sig);
    consumer_thread.request_stop();
    return 0;
}
