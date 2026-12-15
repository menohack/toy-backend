#include "fleet.hpp"

#include <iterator>
#include <vector>

#include "toy/common/log.hpp"
#include "toy/common/topics.hpp"
#include "toy/store/redis.hpp"

namespace director {
namespace {

// ARGV: server_id, addr, capacity, active, boot_id, sent_ms
const std::string kHeartbeat = R"lua(
local id, addr, cap, active, boot, sent = unpack(ARGV)
local sk = 'dir:server:' .. id
local fresh = 0
if redis.call('HGET', sk, 'boot_id') ~= boot then
  -- a new server, or the same one restarted: whatever we thought it was running is gone
  for _, m in ipairs(redis.call('SMEMBERS', sk .. ':matches')) do
    redis.call('HSET', 'dir:match:' .. m, 'status', 'lost')
  end
  redis.call('DEL', sk .. ':matches')
  redis.call('HSET', sk, 'assigned', 0)
  fresh = 1
end
redis.call('HSET', sk, 'addr', addr, 'capacity', cap, 'active', active, 'boot_id', boot)
redis.call('ZADD', 'dir:servers', 'GT', sent, id)  -- GT: a late, older heartbeat can't move it back
return fresh
)lua";

// Shared by allocate and drain: puts a stored match on the least-loaded live server with room and
// outboxes match.allocated. False if no server has room.
constexpr const char* kPlace = R"lua(
local function place(match_id, alive_after, now, topic)
  local best, best_load, best_addr
  for _, id in ipairs(redis.call('ZRANGEBYSCORE', 'dir:servers', alive_after, '+inf')) do
    local s = redis.call('HMGET', 'dir:server:' .. id, 'capacity', 'assigned', 'addr')
    local cap, load = tonumber(s[1]) or 0, tonumber(s[2]) or 0
    if load < cap and (best == nil or load < best_load) then best, best_load, best_addr = id, load, s[3] end
  end
  if best == nil then return false end
  local mk = 'dir:match:' .. match_id
  local m = redis.call('HMGET', mk, 'queue', 'players', 'envelope')
  redis.call('HINCRBY', 'dir:server:' .. best, 'assigned', 1)
  redis.call('SADD', 'dir:server:' .. best .. ':matches', match_id)
  redis.call('HSET', mk, 'status', 'allocated', 'server_id', best, 'allocated_ms', now)
  redis.call('HDEL', mk, 'envelope')
  publish(topic, m[3], {match_id = match_id, queue = m[1], server_id = best, server_addr = best_addr,
                        players = cjson.decode(m[2])})
  return true
end
)lua";

// ARGV: event_id, match_id, queue, now_ms, alive_after_ms, players json, topic, envelope
// Never fails for lack of capacity: the match is parked in dir:pending (FIFO) instead, so the
// consumer never blocks on a resource that only a later message (match.completed) can free.
const std::string kAllocate = toy::redis::lua(std::string(kPlace) + R"lua(
local event_id, match_id, queue, now, alive_after, players, topic, envelope = unpack(ARGV)
if seen(event_id) then return 0 end
mark(event_id)
redis.call('HSET', 'dir:match:' .. match_id, 'status', 'pending', 'queue', queue, 'players', players,
           'envelope', envelope, 'formed_ms', now)
-- only jump straight to a server if nobody is already waiting (first come, first served)
if redis.call('LLEN', 'dir:pending') == 0 and place(match_id, alive_after, now, topic) then return 1 end
redis.call('RPUSH', 'dir:pending', match_id)
return 2
)lua");

// ARGV: alive_after_ms, now_ms, topic. Places waiting matches in order until one doesn't fit.
const std::string kDrain = toy::redis::lua(std::string(kPlace) + R"lua(
local alive_after, now, topic = unpack(ARGV)
local placed = 0
while true do
  local id = redis.call('LINDEX', 'dir:pending', 0)
  if not id then break end
  if redis.call('HGET', 'dir:match:' .. id, 'status') ~= 'pending' then
    redis.call('LPOP', 'dir:pending')
  elseif place(id, alive_after, now, topic) then
    redis.call('LPOP', 'dir:pending')
    placed = placed + 1
  else
    break
  end
end
return placed
)lua");

// ARGV: event_id, match_id, status, now_ms
const std::string kComplete = toy::redis::lua(R"lua(
local event_id, match_id, status, now = unpack(ARGV)
if seen(event_id) then return 0 end
mark(event_id)
local mk = 'dir:match:' .. match_id
local server = redis.call('HGET', mk, 'server_id')
if not server or redis.call('HGET', mk, 'status') ~= 'allocated' then return 1 end
redis.call('HSET', mk, 'status', status, 'completed_ms', now)
redis.call('EXPIRE', mk, 3600)
if redis.call('SREM', 'dir:server:' .. server .. ':matches', match_id) == 1 then
  if redis.call('HINCRBY', 'dir:server:' .. server, 'assigned', -1) < 0 then
    redis.call('HSET', 'dir:server:' .. server, 'assigned', 0)
  end
end
return 1
)lua");

// ARGV: server_id, dead_before_ms. Returns -1 if it heartbeated in the meantime, else matches lost.
const std::string kReap = R"lua(
local score = redis.call('ZSCORE', 'dir:servers', ARGV[1])
if not score or tonumber(score) >= tonumber(ARGV[2]) then return -1 end
redis.call('ZREM', 'dir:servers', ARGV[1])
local sk = 'dir:server:' .. ARGV[1]
local lost = redis.call('SMEMBERS', sk .. ':matches')
for _, m in ipairs(lost) do redis.call('HSET', 'dir:match:' .. m, 'status', 'lost') end
redis.call('DEL', sk, sk .. ':matches')
return #lost
)lua";

}  // namespace

Fleet::Fleet(const std::string& uri) : r_(uri) {}

namespace {
long long eval(sw::redis::Redis& r, const std::string& script, const std::vector<std::string>& args) {
    std::vector<std::string> keys;
    return r.eval<long long>(script, keys.begin(), keys.end(), args.begin(), args.end());
}
}  // namespace

bool Fleet::heartbeat(const Heartbeat& hb) {
    return eval(r_, kHeartbeat,
                {hb.server_id, hb.addr, std::to_string(hb.capacity), std::to_string(hb.active), hb.boot_id,
                 std::to_string(hb.sent_ms)}) == 1;
}

Fleet::Allocated Fleet::allocate(const toy::Envelope& formed, const std::string& match_id, const std::string& queue,
                                 const nlohmann::json& players, long long now_ms, long long alive_after_ms,
                                 const toy::Envelope& allocated) {
    auto rc = eval(r_, kAllocate,
                   {formed.event_id, match_id, queue, std::to_string(now_ms), std::to_string(alive_after_ms),
                    players.dump(), toy::topics::kMatchAllocated, allocated.dump()});
    return rc == 1 ? Allocated::kOk : rc == 0 ? Allocated::kDuplicate : Allocated::kQueued;
}

long long Fleet::drain(long long now_ms, long long alive_after_ms) {
    return eval(r_, kDrain, {std::to_string(alive_after_ms), std::to_string(now_ms), toy::topics::kMatchAllocated});
}

bool Fleet::complete(const toy::Envelope& event, const std::string& match_id, const std::string& status,
                     long long now_ms) {
    return eval(r_, kComplete, {event.event_id, match_id, status, std::to_string(now_ms)}) == 1;
}

int Fleet::reap(long long dead_before_ms) {
    std::vector<std::string> dead;
    r_.zrangebyscore("dir:servers", sw::redis::BoundedInterval<double>(0, dead_before_ms, sw::redis::BoundType::RIGHT_OPEN),
                     std::back_inserter(dead));
    int removed = 0;
    for (auto& id : dead) {
        auto lost = eval(r_, kReap, {id, std::to_string(dead_before_ms)});
        if (lost < 0) continue;
        ++removed;
        toy::log::warn("gameserver {} missed its heartbeats: removed, {} match(es) lost", id, lost);
    }
    return removed;
}

FleetStats Fleet::stats(long long alive_after_ms) {
    std::vector<std::string> ids;
    r_.zrangebyscore("dir:servers",
                     sw::redis::LeftBoundedInterval<double>(alive_after_ms, sw::redis::BoundType::RIGHT_OPEN),
                     std::back_inserter(ids));
    FleetStats s;
    s.pending = r_.llen("dir:pending");
    for (auto& id : ids) {
        std::vector<sw::redis::OptionalString> v;
        r_.hmget("dir:server:" + id, {"capacity", "assigned"}, std::back_inserter(v));
        ++s.servers;
        if (v.size() == 2 && v[0]) s.capacity += std::stoll(*v[0]);
        if (v.size() == 2 && v[1]) s.assigned += std::stoll(*v[1]);
    }
    return s;
}

}  // namespace director
