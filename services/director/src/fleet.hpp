#pragma once

// Director's view of the gameserver fleet and the matches running on it, in Redis. Keys:
//   dir:servers                 zset  server_id -> last heartbeat (ms); stale score = dead server
//   dir:server:<id>             hash  addr, capacity, active (reported), assigned (ours), boot_id
//   dir:server:<id>:matches     set   match ids allocated to it and not yet completed
//   dir:match:<id>              hash  status (pending|allocated|completed|abandoned|lost), server_id, queue, ...
//   dir:pending                 list  match ids waiting for a free server slot, oldest first
// All of it can be rebuilt: heartbeats arrive every couple of seconds, and matches from match.* topics.

#include <string>

#include <nlohmann/json.hpp>
#include <sw/redis++/redis++.h>

#include "toy/common/envelope.hpp"

namespace director {

struct Heartbeat {
    std::string server_id, addr, boot_id;
    int capacity = 0, active = 0;
    long long sent_ms = 0;
};

struct FleetStats {
    long long servers = 0, assigned = 0, capacity = 0, pending = 0;
};

class Fleet {
public:
    explicit Fleet(const std::string& uri);

    // Returns true if this is a server we haven't seen (or it restarted with a new boot_id).
    bool heartbeat(const Heartbeat& hb);

    enum class Allocated { kOk, kDuplicate, kQueued };
    // Picks the least-loaded live server with room and outboxes match.allocated (`allocated` is its
    // envelope; the script fills in the payload), or parks the match in dir:pending if none has room
    // or others are already waiting. `players` already carries each join token.
    Allocated allocate(const toy::Envelope& formed, const std::string& match_id, const std::string& queue,
                       const nlohmann::json& players, long long now_ms, long long alive_after_ms,
                       const toy::Envelope& allocated);

    // Allocates parked matches, oldest first, while servers have room. Returns how many.
    long long drain(long long now_ms, long long alive_after_ms);

    // match.completed: frees the server slot. False if a redelivery.
    bool complete(const toy::Envelope& event, const std::string& match_id, const std::string& status, long long now_ms);

    // Removes servers whose last heartbeat is older than dead_before_ms; their matches become "lost".
    // Returns the number of servers removed.
    int reap(long long dead_before_ms);

    FleetStats stats(long long alive_after_ms);

private:
    sw::redis::Redis r_;
};

}  // namespace director
