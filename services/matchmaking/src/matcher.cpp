#include "matcher.hpp"

#include <algorithm>

namespace matchmaking {

int allowed_spread(double wait_s, const Rules& rules) {
    return std::min(rules.max_spread, rules.base_spread + static_cast<int>(wait_s * rules.spread_per_s));
}

std::vector<std::vector<std::size_t>> form_groups(const std::vector<Waiting>& pool, std::size_t size,
                                                  const Rules& rules) {
    std::vector<std::vector<std::size_t>> groups;
    if (size == 0) return groups;
    std::size_t i = 0;
    while (i + size <= pool.size()) {
        double oldest = 0;
        for (std::size_t j = i; j < i + size; ++j) oldest = std::max(oldest, pool[j].wait_s);
        int spread = pool[i + size - 1].mmr - pool[i].mmr;
        if (spread <= allowed_spread(oldest, rules)) {
            std::vector<std::size_t> g;
            for (std::size_t j = i; j < i + size; ++j) g.push_back(j);
            groups.push_back(std::move(g));
            i += size;
        } else {
            ++i;
        }
    }
    return groups;
}

}  // namespace matchmaking
