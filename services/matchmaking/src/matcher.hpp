#pragma once

// The matching rule, kept free of Redis and Kafka so it is easy to read and change.
// A queue's waiting tickets are sorted by MMR. Walk them in order and take the first `size`
// consecutive tickets whose MMR spread is within what the longest-waiting of them will accept.
// The accepted spread widens the longer a ticket waits: fair matches first, a match eventually.

#include <cstddef>
#include <string>
#include <vector>

namespace matchmaking {

struct Waiting {
    std::string ticket_id;
    int mmr = 0;
    double wait_s = 0;
};

struct Rules {
    int base_spread = 50;     // accepted MMR spread for a ticket that just arrived
    int spread_per_s = 50;    // widening per second waited
    int max_spread = 1000;
};

int allowed_spread(double wait_s, const Rules& rules);

// `pool` must be sorted by mmr ascending. Returns groups of indexes into `pool`, each of `size`.
std::vector<std::vector<std::size_t>> form_groups(const std::vector<Waiting>& pool, std::size_t size,
                                                  const Rules& rules);

}  // namespace matchmaking
