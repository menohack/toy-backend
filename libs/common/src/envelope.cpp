#include "toy/common/envelope.hpp"

#include <chrono>
#include <format>

#include "toy/common/uuid.hpp"

namespace toy {
namespace {
std::string now_iso() {
    auto now = std::chrono::floor<std::chrono::milliseconds>(std::chrono::system_clock::now());
    return std::format("{:%FT%T}Z", now);
}
}  // namespace

Envelope Envelope::make(std::string type, std::string key, nlohmann::json payload, int version) {
    Envelope e;
    e.event_id = new_uuid();
    e.type = std::move(type);
    e.version = version;
    e.occurred_at = now_iso();
    e.key = std::move(key);
    e.correlation_id = e.event_id;
    e.payload = std::move(payload);
    return e;
}

Envelope Envelope::caused_by(const Envelope& cause, std::string type, std::string key, nlohmann::json payload) {
    Envelope e = make(std::move(type), std::move(key), std::move(payload));
    e.correlation_id = cause.correlation_id;
    e.causation_id = cause.event_id;
    return e;
}

Envelope Envelope::reply(const Envelope& request, int status, nlohmann::json body) {
    return caused_by(request, request.type + ".reply", request.reply_to.value_or(""),
                     {{"status", status}, {"body", std::move(body)}});
}

std::string Envelope::dump() const {
    nlohmann::json j = {
        {"event_id", event_id},       {"type", type},
        {"version", version},         {"occurred_at", occurred_at},
        {"key", key},                 {"correlation_id", correlation_id},
        {"causation_id", causation_id}, {"payload", payload},
    };
    if (reply_to) j["reply_to"] = *reply_to;
    return j.dump();
}

Envelope Envelope::parse(std::string_view json) {
    auto j = nlohmann::json::parse(json);
    Envelope e;
    e.event_id = j.at("event_id").get<std::string>();
    e.type = j.at("type").get<std::string>();
    e.version = j.value("version", 1);
    e.occurred_at = j.value("occurred_at", "");
    e.key = j.value("key", "");
    e.correlation_id = j.value("correlation_id", "");
    e.causation_id = j.value("causation_id", "");
    if (j.contains("reply_to")) e.reply_to = j["reply_to"].get<std::string>();
    e.payload = j.value("payload", nlohmann::json::object());
    return e;
}

}  // namespace toy
