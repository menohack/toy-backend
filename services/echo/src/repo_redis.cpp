#include <iterator>
#include <unordered_map>
#include <vector>

#include <sw/redis++/redis++.h>

#include "repo.hpp"
#include "toy/store/redis.hpp"

namespace echo {
namespace {

constexpr const char* kCounters = "echo:counters";

// KEYS: counters hash, outbox stream. ARGV: topic, key, value.
constexpr const char* kSentScript = R"lua(
redis.call('HINCRBY', KEYS[1], 'sent', 1)
redis.call('XADD', KEYS[2], '*', 'topic', ARGV[1], 'key', ARGV[2], 'value', ARGV[3])
return 1
)lua";

// KEYS: inbox key, counters hash. ARGV: counter field, inbox TTL seconds.
constexpr const char* kReceivedScript = R"lua(
if not redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[2]) then return 0 end
redis.call('HINCRBY', KEYS[2], ARGV[1], 1)
return 1
)lua";

class RedisRepo final : public Repo {
public:
    explicit RedisRepo(const std::string& uri) : r_(uri) {}

    void record_ping_sent(const std::string& topic, const toy::Envelope& ping) override {
        std::vector<std::string> keys{kCounters, toy::redis::kOutbox};
        std::vector<std::string> args{topic, ping.key, ping.dump()};
        r_.eval<long long>(kSentScript, keys.begin(), keys.end(), args.begin(), args.end());
    }

    bool record_ping_received(const toy::Envelope& ping) override {
        std::vector<std::string> keys{toy::redis::kInboxPrefix + ping.event_id, kCounters};
        std::vector<std::string> args{"recv:" + ping.payload.at("from_store").get<std::string>(),
                                      std::to_string(toy::redis::kInboxTtlSeconds)};
        return r_.eval<long long>(kReceivedScript, keys.begin(), keys.end(), args.begin(), args.end()) == 1;
    }

    std::map<std::string, long long> counters() override {
        std::unordered_map<std::string, std::string> raw;
        r_.hgetall(kCounters, std::inserter(raw, raw.end()));
        std::map<std::string, long long> out;
        for (auto& [k, v] : raw) out[k] = std::stoll(v);
        return out;
    }

private:
    sw::redis::Redis r_;
};

}  // namespace

std::unique_ptr<Repo> make_redis_repo(const std::string& uri) { return std::make_unique<RedisRepo>(uri); }

}  // namespace echo
