#pragma once

// The matches one gameserver is running, in memory. Nothing here survives a restart: a crashed
// server's matches are lost, and director notices from the missing heartbeats.
//
// UDP protocol (one text line per datagram, one reply per request):
//   JOIN   <match_id> <player_id> <join_token>  -> OK | DONE <result> | ERR <reason>
//   STATUS <match_id> <player_id> <join_token>  -> WAITING | PLAYING | DONE <result> | ERR <reason>
// A match starts when every player has joined, or at the join deadline with whoever came. It "plays"
// for a fixed time, then picks a random winner among the players who joined.

#include <chrono>
#include <map>
#include <mutex>
#include <random>
#include <string>
#include <vector>

#include "toy/common/envelope.hpp"

namespace gameserver {

using Clock = std::chrono::steady_clock;

struct Settings {
    std::string server_id;
    // Must outlast the slowest path to the player: matchmaking learns of the allocation via Kafka (up
    // to a consumer session timeout, 10s, if an instance dies), then the client has to poll.
    std::chrono::milliseconds join_timeout{20'000};
    std::chrono::milliseconds match_length{3'000};
    std::chrono::milliseconds keep_done{60'000};  // answer STATUS for this long after a match ends
};

class Arena {
public:
    explicit Arena(Settings s);

    // A match.allocated event; ignored unless it names this server.
    void on_allocated(const toy::Envelope& allocated);
    // One UDP request line -> the reply line.
    std::string on_packet(const std::string& line);
    // Advances every match; returns the match.completed events to publish.
    std::vector<toy::Envelope> tick();
    int active();

private:
    enum class State { kWaiting, kPlaying, kDone };
    struct Player {
        std::string token;
        bool joined = false;
        std::string result;
    };
    struct Match {
        toy::Envelope allocated;
        std::string queue;
        std::map<std::string, Player> players;
        State state = State::kWaiting;
        Clock::time_point join_deadline, started_at, ends_at, done_at;
    };
    toy::Envelope finish(Match& m, const std::string& match_id, Clock::time_point now);

    Settings s_;
    std::mutex mu_;
    std::map<std::string, Match> matches_;
    std::mt19937 rng_{std::random_device{}()};
};

}  // namespace gameserver
