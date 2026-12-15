#include "arena.hpp"

#include <sstream>

#include "toy/common/log.hpp"

namespace gameserver {

using nlohmann::json;

Arena::Arena(Settings s) : s_(std::move(s)) {}

void Arena::on_allocated(const toy::Envelope& allocated) {
    if (allocated.payload.value("server_id", "") != s_.server_id) return;
    auto match_id = allocated.payload.at("match_id").get<std::string>();
    std::lock_guard lock(mu_);
    if (matches_.contains(match_id)) return;  // redelivery
    Match m;
    m.allocated = allocated;
    m.queue = allocated.payload.value("queue", "");
    for (auto& p : allocated.payload.at("players"))
        m.players[p.at("player_id").get<std::string>()].token = p.at("join_token").get<std::string>();
    m.join_deadline = Clock::now() + s_.join_timeout;
    toy::log::info("match {} assigned: {} players, waiting for joins", match_id, m.players.size());
    matches_.emplace(match_id, std::move(m));
}

std::string Arena::on_packet(const std::string& line) {
    std::istringstream in(line);
    std::string verb, match_id, player_id, token;
    in >> verb >> match_id >> player_id >> token;
    if (verb != "JOIN" && verb != "STATUS") return "ERR bad_request";

    std::lock_guard lock(mu_);
    auto it = matches_.find(match_id);
    if (it == matches_.end()) return "ERR unknown_match";  // maybe not allocated to us yet: retry
    auto& m = it->second;
    auto p = m.players.find(player_id);
    if (p == m.players.end() || p->second.token != token) return "ERR bad_token";

    if (m.state == State::kDone) return "DONE " + p->second.result;
    if (verb == "JOIN") {
        if (m.state == State::kPlaying && !p->second.joined) return "ERR started";
        p->second.joined = true;
        return "OK";
    }
    return m.state == State::kWaiting ? "WAITING" : "PLAYING";
}

std::vector<toy::Envelope> Arena::tick() {
    std::vector<toy::Envelope> out;
    auto now = Clock::now();
    std::lock_guard lock(mu_);
    for (auto it = matches_.begin(); it != matches_.end();) {
        auto& [id, m] = *it;
        int joined = 0;
        for (auto& [_, p] : m.players) joined += p.joined;

        if (m.state == State::kWaiting &&
            (joined == static_cast<int>(m.players.size()) || now >= m.join_deadline)) {
            if (joined == 0) {
                out.push_back(finish(m, id, now));
            } else {
                m.state = State::kPlaying;
                m.started_at = now;
                m.ends_at = now + s_.match_length;
                toy::log::info("match {} started with {}/{} players", id, joined, m.players.size());
            }
        } else if (m.state == State::kPlaying && now >= m.ends_at) {
            out.push_back(finish(m, id, now));
        } else if (m.state == State::kDone && now - m.done_at > s_.keep_done) {
            it = matches_.erase(it);
            continue;
        }
        ++it;
    }
    return out;
}

toy::Envelope Arena::finish(Match& m, const std::string& match_id, Clock::time_point now) {
    std::vector<std::string> present;
    for (auto& [id, p] : m.players)
        if (p.joined) present.push_back(id);
    std::string winner;
    if (!present.empty()) winner = present[std::uniform_int_distribution<std::size_t>(0, present.size() - 1)(rng_)];

    json players = json::array();
    for (auto& [id, p] : m.players) {
        p.result = !p.joined ? "no_show" : id == winner ? "win" : "loss";
        players.push_back({{"player_id", id},
                           {"result", p.result},
                           {"score", p.joined ? std::uniform_int_distribution<int>(0, 100)(rng_) : 0}});
    }
    m.state = State::kDone;
    m.done_at = now;
    auto status = present.empty() ? "abandoned" : "completed";
    auto played_ms = present.empty() ? 0 : std::chrono::duration_cast<std::chrono::milliseconds>(now - m.started_at).count();
    toy::log::info("match {} {}: winner {}", match_id, status, winner.empty() ? "-" : winner);
    return toy::Envelope::caused_by(m.allocated, "match.completed", match_id,
                                    {{"match_id", match_id},
                                     {"queue", m.queue},
                                     {"server_id", s_.server_id},
                                     {"status", status},
                                     {"duration_ms", played_ms},
                                     {"players", players}});
}

int Arena::active() {
    std::lock_guard lock(mu_);
    int n = 0;
    for (auto& [_, m] : matches_) n += m.state != State::kDone;
    return n;
}

}  // namespace gameserver
