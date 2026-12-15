#pragma once

// Live-ops config, as every instance of a service sees it. run() reads the compacted liveops.config
// topic from the beginning as a broadcast consumer (a group per instance, no commits), so each
// instance holds the latest value of every key in memory and keeps following changes.
// Entries can carry `until` (UTC ISO-8601): after it, value() returns the fallback, so a timed event
// ends on its own without anyone publishing again.
//
// Until the replay catches up, value() returns fallbacks: a just-started instance briefly runs on
// defaults. (Production would block readiness on catching up to the end offsets.)

#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <stop_token>
#include <string>

#include <nlohmann/json.hpp>

namespace toy {

class LiveConfig {
public:
    // Blocks until stop is requested; call from its own thread (wrap in run_forever).
    void run(std::stop_token st, const std::string& brokers, const std::string& group_prefix,
             const std::string& instance);

    nlohmann::json value(const std::string& key, const nlohmann::json& fallback) const;
    double number(const std::string& key, double fallback) const;

    // Every live entry, for logging.
    nlohmann::json snapshot() const;

private:
    struct Entry {
        nlohmann::json value;
        std::optional<std::chrono::system_clock::time_point> until;
        long long rev = 0;
    };
    mutable std::mutex mu_;
    std::map<std::string, Entry> entries_;
};

// "2026-12-15T01:02:03Z" or with milliseconds -> time_point; nullopt if it doesn't parse.
std::optional<std::chrono::system_clock::time_point> parse_utc(const std::string& iso);

}  // namespace toy
