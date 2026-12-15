#pragma once

// Progression rules, kept free of storage so they're easy to read and change.

#include <cmath>
#include <string>
#include <vector>

namespace profile {

// XP per result, and level = 1 + xp / kXpPerLevel.
inline int xp_for(const std::string& result) { return result == "win" ? 100 : result == "loss" ? 40 : 0; }
inline constexpr int kXpPerLevel = 500;
inline constexpr int kStartMmr = 1000;

// Multiplayer Elo. Each player's expected share of the win is q_i / sum(q), q = 10^(mmr/400); the
// winner scores 1, everyone else 0. For two players this is plain Elo, and the deltas always sum to
// zero, so MMR is neither created nor destroyed.
inline std::vector<int> mmr_deltas(const std::vector<int>& mmr, const std::vector<bool>& won, double k = 32) {
    double sum = 0;
    for (int m : mmr) sum += std::pow(10.0, m / 400.0);
    std::vector<int> out;
    for (std::size_t i = 0; i < mmr.size(); ++i) {
        double expected = std::pow(10.0, mmr[i] / 400.0) / sum;
        out.push_back(static_cast<int>(std::lround(k * ((won[i] ? 1.0 : 0.0) - expected))));
    }
    return out;
}

}  // namespace profile
