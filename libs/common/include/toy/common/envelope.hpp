#pragma once

#include <optional>
#include <string>
#include <string_view>

#include <nlohmann/json.hpp>

namespace toy {

// The JSON value of every Kafka message (see DESIGN.md, Messaging conventions).
struct Envelope {
    std::string event_id;        // UUID; consumers dedupe on it (inbox)
    std::string type;            // e.g. "echo.ping"
    int version = 1;             // payload schema version
    std::string occurred_at;     // UTC ISO-8601
    std::string key;             // partition key, also the Kafka message key
    std::string correlation_id;  // ties a whole flow together
    std::string causation_id;    // event_id of the message that caused this one
    std::optional<std::string> reply_to;
    nlohmann::json payload = nlohmann::json::object();

    // A new event with fresh ids. correlation_id defaults to the new event_id (start of a flow).
    static Envelope make(std::string type, std::string key, nlohmann::json payload, int version = 1);

    // An event caused by `cause`: keeps its correlation_id, sets causation_id to its event_id.
    static Envelope caused_by(const Envelope& cause, std::string type, std::string key, nlohmann::json payload);

    // The reply to a request: type "<request type>.reply", causation_id = the request's event_id (the
    // gateway matches on it), key = the request's reply_to (the gateway instance), so it can be
    // published to topics::kGatewayInbound. Payload convention: {"status": <http>, "body": {...}}.
    static Envelope reply(const Envelope& request, int status, nlohmann::json body);

    std::string dump() const;
    static Envelope parse(std::string_view json);  // throws on malformed input
};

}  // namespace toy
