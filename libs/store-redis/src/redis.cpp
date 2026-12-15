#include "toy/store/redis.hpp"

#include <chrono>
#include <format>
#include <iterator>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include <sw/redis++/redis++.h>

#include "toy/common/log.hpp"

namespace toy::redis {
namespace {
constexpr const char* kGroup = "relay";
constexpr auto kClaimEvery = std::chrono::seconds(10);
}  // namespace

std::string lua(std::string_view body) {
    std::string s = std::format(R"lua(
local function seen(event_id) return redis.call('EXISTS', '{0}' .. event_id) == 1 end
local function mark(event_id) redis.call('SET', '{0}' .. event_id, '1', 'EX', {1}) end
local function outbox(topic, key, value) redis.call('XADD', '{2}', '*', 'topic', topic, 'key', key, 'value', value) end
local function publish(topic, envelope_json, payload)
  local e = cjson.decode(envelope_json)
  e.payload = payload
  outbox(topic, e.key, cjson.encode(e))
end
)lua",
                                kInboxPrefix, kInboxTtlSeconds, kOutbox);
    s += body;
    return s;
}

void run_outbox_relay(std::stop_token st, const std::string& uri, kafka::Producer& producer,
                      const std::string& consumer_name) {
    sw::redis::Redis r(uri);
    try {
        r.xgroup_create(kOutbox, kGroup, "0", /*mkstream=*/true);
    } catch (const sw::redis::ReplyError& e) {
        if (std::string_view(e.what()).find("BUSYGROUP") == std::string_view::npos) throw;
    }
    log::info("redis outbox relay started");

    // "0" re-reads this consumer's own pending entries (read but never acked); ">" reads new ones.
    std::string next_id = "0";
    auto last_claim = std::chrono::steady_clock::time_point{};
    while (!st.stop_requested()) {
        if (std::chrono::steady_clock::now() - last_claim > kClaimEvery) {
            // Take over entries a dead relay left pending for 30s+. JUSTID just moves ownership to us;
            // the "0" read below then picks them up.
            r.command("XAUTOCLAIM", kOutbox, kGroup, consumer_name, "30000", "0-0", "COUNT", "100", "JUSTID");
            last_claim = std::chrono::steady_clock::now();
            next_id = "0";
        }

        using Attrs = std::vector<std::pair<std::string, std::string>>;
        using Item = std::pair<std::string, sw::redis::Optional<Attrs>>;
        std::unordered_map<std::string, std::vector<Item>> result;
        if (next_id == "0")
            r.xreadgroup(kGroup, consumer_name, kOutbox, next_id, 100, std::inserter(result, result.end()));
        else
            r.xreadgroup(kGroup, consumer_name, kOutbox, next_id, std::chrono::milliseconds(1000), 100,
                         std::inserter(result, result.end()));

        auto& items = result[kOutbox];
        if (items.empty()) {
            next_id = ">";
            continue;
        }
        std::vector<std::string> ids;
        std::vector<kafka::OutMessage> msgs;
        for (auto& [id, attrs] : items) {
            ids.push_back(id);
            if (!attrs) continue;  // entry was deleted while pending
            kafka::OutMessage m;
            for (auto& [field, value] : *attrs) {
                if (field == "topic") m.topic = std::move(value);
                else if (field == "key") m.key = std::move(value);
                else if (field == "value") m.value = std::move(value);
            }
            msgs.push_back(std::move(m));
        }
        if (!msgs.empty()) producer.produce_and_wait(msgs);  // on throw, entries stay pending: retried
        r.xack(kOutbox, kGroup, ids.begin(), ids.end());
        r.xdel(kOutbox, ids.begin(), ids.end());
    }
}

}  // namespace toy::redis
