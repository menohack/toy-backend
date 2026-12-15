#include "toy/common/live_config.hpp"

#include <cstdio>
#include <ctime>

#include "toy/common/envelope.hpp"
#include "toy/common/kafka.hpp"
#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"

namespace toy {

std::optional<std::chrono::system_clock::time_point> parse_utc(const std::string& iso) {
    std::tm tm{};
    int ms = 0;
    int n = std::sscanf(iso.c_str(), "%d-%d-%dT%d:%d:%d.%d", &tm.tm_year, &tm.tm_mon, &tm.tm_mday, &tm.tm_hour,
                        &tm.tm_min, &tm.tm_sec, &ms);
    if (n < 6) return std::nullopt;
    tm.tm_year -= 1900;
    tm.tm_mon -= 1;
    return std::chrono::system_clock::from_time_t(timegm(&tm)) + std::chrono::milliseconds(n == 7 ? ms : 0);
}

void LiveConfig::run(std::stop_token st, const std::string& brokers, const std::string& group_prefix,
                     const std::string& instance) {
    kafka::Consumer consumer(brokers, group_prefix + "-liveops-" + instance, instance, {topics::kLiveopsConfig},
                             {.offset_reset = "earliest", .commit = false});
    log::info("following {}", topics::kLiveopsConfig);
    consumer.run(st, [&](const kafka::InMessage& m) {
        auto p = Envelope::parse(m.value).payload;
        auto key = p.at("key").get<std::string>();
        auto rev = p.value("rev", 0LL);
        std::lock_guard lock(mu_);
        auto& e = entries_[key];
        if (rev <= e.rev) return;  // stale or duplicate
        e.rev = rev;
        e.value = p.value("value", nlohmann::json());
        e.until = p.contains("until") && p["until"].is_string() ? parse_utc(p["until"]) : std::nullopt;
        log::info("liveops {} = {}{} (rev {})", key, e.value.dump(),
                  e.until ? " until " + p["until"].get<std::string>() : "", rev);
    });
}

nlohmann::json LiveConfig::value(const std::string& key, const nlohmann::json& fallback) const {
    std::lock_guard lock(mu_);
    auto it = entries_.find(key);
    if (it == entries_.end() || it->second.value.is_null()) return fallback;
    if (it->second.until && std::chrono::system_clock::now() > *it->second.until) return fallback;
    return it->second.value;
}

double LiveConfig::number(const std::string& key, double fallback) const {
    auto v = value(key, fallback);
    return v.is_number() ? v.get<double>() : fallback;
}

nlohmann::json LiveConfig::snapshot() const {
    nlohmann::json out = nlohmann::json::object();
    std::lock_guard lock(mu_);
    for (auto& [k, e] : entries_) out[k] = e.value;
    return out;
}

}  // namespace toy
