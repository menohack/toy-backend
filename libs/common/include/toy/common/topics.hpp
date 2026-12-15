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

// gateway -> matchmaking. Key = player_id, so one player's create/cancel stay in order.
inline constexpr const char* kMatchmakingRequests = "matchmaking.requests";
// matchmaking -> director. Key = match_id.
inline constexpr const char* kMatchFormed = "match.formed";
// director -> gameservers (each reads them all and keeps its own) and matchmaking. Key = match_id.
inline constexpr const char* kMatchAllocated = "match.allocated";
// gameserver -> director (and, from M3, profile and inventory). Key = match_id.
inline constexpr const char* kMatchCompleted = "match.completed";
// gameserver -> director, every couple of seconds. Key = server_id. Short retention.
inline constexpr const char* kGameserverHeartbeat = "gameserver.heartbeat";

// gateway -> profile / inventory / leaderboard. Key = player_id.
inline constexpr const char* kProfileRequests = "profile.requests";
inline constexpr const char* kInventoryRequests = "inventory.requests";
inline constexpr const char* kLeaderboardRequests = "leaderboard.requests";
// profile -> leaderboard, matchmaking. Key = player_id. Compacted: the latest snapshot per player,
// so projections rebuild by replaying it. Carries a per-player `rev` (see services/profile).
inline constexpr const char* kProfileUpdated = "profile.updated";
// inventory -> store, telemetry. Key = player_id. A purchase's outcome carries order_id + result.
inline constexpr const char* kInventoryChanged = "inventory.changed";

// gateway -> store / liveops (admin). Key = player_id, or the config key for liveops.
inline constexpr const char* kStoreRequests = "store.requests";
inline constexpr const char* kLiveopsRequests = "liveops.requests";
// store -> inventory: "debit and grant", idempotent on order_id. Key = player_id.
inline constexpr const char* kInventoryCommands = "inventory.commands";
// store -> anyone (telemetry: revenue). Key = player_id.
inline constexpr const char* kStoreOrderCompleted = "store.order.completed";
// liveops -> every instance of profile, store, matchmaking. Key = config key. Compacted, 1 partition:
// the latest value of each key, in one total order. Read with toy::LiveConfig.
inline constexpr const char* kLiveopsConfig = "liveops.config";

}  // namespace toy::topics
