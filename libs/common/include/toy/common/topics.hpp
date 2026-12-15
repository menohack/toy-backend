#pragma once

// Every Kafka topic, in one place. Creation (partitions, retention) is in infra/kafka/create-topics.sh.

namespace toy::topics {

// Replies from services to gateways. Key = gateway instance id. Short retention: replies are useless
// after the request times out.
inline constexpr const char* kGatewayInbound = "gateway.inbound";

// gateway -> account. Short retention: signup/login requests carry passwords.
inline constexpr const char* kAccountRequests = "account.requests";
// account -> anyone. Key = player_id.
inline constexpr const char* kAccountCreated = "account.created";

}  // namespace toy::topics
