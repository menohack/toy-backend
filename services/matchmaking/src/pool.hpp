#pragma once

// The ticket pool in Redis. Every state change is one Lua script (atomic), with its inbox check and
// outbox write inside it. Keys:
//   mm:ticket:<id>       hash  ticket_id, player_id, queue, mmr, status, created_ms, match_id,
//                              server_addr, join_token. Expires after kTicketTtlSeconds.
//   mm:queue:<queue>     zset  searching ticket ids, scored by MMR
//   mm:player:<player>   str   the player's searching ticket (one at a time)
//   mm:mmr, mm:mmr_rev   hash  player -> MMR, and the rev of the profile.updated it came from
//   mm:lease:<queue>     str   which instance runs the matcher for that queue
// Ticket status: searching -> matched -> ready, or searching -> cancelled | expired.

#include <optional>
#include <string>
#include <vector>

#include <sw/redis++/redis++.h>

#include "matcher.hpp"
#include "toy/common/envelope.hpp"

namespace matchmaking {

inline constexpr int kTicketTtlSeconds = 600;

struct Ticket {
    std::string ticket_id, player_id, queue, status, match_id, server_addr, join_token;
    int mmr = 0;
    long long created_ms = 0;
};

struct Assignment {
    std::string ticket_id, join_token;
};

class Pool {
public:
    explicit Pool(const std::string& uri);

    // Each takes the request and a prebuilt reply envelope; the script fills in and outboxes the
    // reply. Return false if the request was a redelivery (already handled).
    bool create(const toy::Envelope& req, const std::string& player_id, const std::string& queue,
                const std::string& ticket_id, int mmr, long long now_ms);
    bool cancel(const toy::Envelope& req, const std::string& player_id, const std::string& ticket_id);

    std::optional<Ticket> get(const std::string& ticket_id);
    int mmr_of(const std::string& player_id);
    // profile.updated: keeps the projection, newest rev wins. False if stale.
    bool apply_mmr(const std::string& player_id, int mmr, long long rev);

    // True if `owner` holds (or just took) the matcher lease for `queue`.
    bool hold_lease(const std::string& queue, const std::string& owner, int ttl_ms);
    // Searching tickets in `queue`, sorted by MMR. Drops ids whose ticket hash has expired.
    std::vector<Ticket> searching(const std::string& queue);
    // searching -> expired, if the ticket is still searching and older than cutoff_ms.
    bool expire(const std::string& queue, const std::string& ticket_id, long long cutoff_ms);
    // Check-and-set: only if every ticket is still searching, mark them matched and outbox
    // match.formed (`formed` is its envelope; the script fills in the payload).
    bool form_match(const std::string& queue, const std::string& match_id, const std::vector<std::string>& ticket_ids,
                    const toy::Envelope& formed, long long now_ms);
    // match.allocated: matched -> ready, with the server address and each player's join token.
    bool apply_allocation(const toy::Envelope& event, const std::string& match_id, const std::string& server_addr,
                          const std::vector<Assignment>& assignments);

private:
    long long eval(const std::string& script, const std::vector<std::string>& args);
    sw::redis::Redis r_;
};

}  // namespace matchmaking
