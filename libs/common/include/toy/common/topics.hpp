#pragma once

// Every Kafka topic, in one place: its name and key here, its partitions and config in `all` below.

namespace toy::topics {

// echo -> echo: the pings of the store adapters' own test. Key = echo instance id.
inline constexpr const char* echo_ping = "echo.ping";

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

struct topic {
    const char* name;
    int partitions = 6;
    const char* config_name = nullptr;
    const char* config_value = nullptr;
};

inline constexpr const char* one_hour_ms = "3600000";

// What tools/create-topics creates. The broker creates no topic by itself, so one missing here does not exist.
inline constexpr topic all[] = {
    {echo_ping},
    {kGatewayInbound, 6, "retention.ms", one_hour_ms},
    {kAccountRequests, 6, "retention.ms", one_hour_ms},
    {kAccountCreated},
    {kMatchmakingRequests, 6, "retention.ms", one_hour_ms},
    {kMatchFormed},
    {kMatchAllocated},
    {kMatchCompleted},
    {kGameserverHeartbeat, 6, "retention.ms", one_hour_ms},
    {kProfileRequests, 6, "retention.ms", one_hour_ms},
    {kInventoryRequests, 6, "retention.ms", one_hour_ms},
    {kLeaderboardRequests, 6, "retention.ms", one_hour_ms},
    {kProfileUpdated, 6, "cleanup.policy", "compact"},
    {kInventoryChanged},
    {kStoreRequests, 6, "retention.ms", one_hour_ms},
    {kLiveopsRequests, 6, "retention.ms", one_hour_ms},
    {kInventoryCommands},
    {kStoreOrderCompleted},
    {kLiveopsConfig, 1, "cleanup.policy", "compact"},
};

}  // namespace toy::topics
