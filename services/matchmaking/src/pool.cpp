#include "pool.hpp"

#include <iterator>
#include <unordered_map>

#include "toy/common/topics.hpp"
#include "toy/store/redis.hpp"

namespace matchmaking {
namespace {

// ARGV: event_id, player_id, queue, ticket_id, mmr, now_ms, ttl_s, reply envelope, reply topic
const std::string kCreate = toy::redis::lua(R"lua(
local event_id, player, queue, id, mmr, now, ttl, reply, topic = unpack(ARGV)
if seen(event_id) then return 0 end
mark(event_id)
local existing = redis.call('GET', 'mm:player:' .. player)
if existing then
  local ek = 'mm:ticket:' .. existing
  if redis.call('HGET', ek, 'status') == 'searching' then
    -- one ticket at a time: answer with the one already searching
    publish(topic, reply, {status = 202, body = {ticket_id = existing, queue = redis.call('HGET', ek, 'queue'), status = 'searching'}})
    return 1
  end
end
local tk = 'mm:ticket:' .. id
redis.call('HSET', tk, 'ticket_id', id, 'player_id', player, 'queue', queue, 'mmr', mmr,
           'status', 'searching', 'created_ms', now)
redis.call('EXPIRE', tk, ttl)
redis.call('ZADD', 'mm:queue:' .. queue, mmr, id)
redis.call('SET', 'mm:player:' .. player, id, 'EX', ttl)
publish(topic, reply, {status = 202, body = {ticket_id = id, queue = queue, status = 'searching'}})
return 1
)lua");

// ARGV: event_id, player_id, ticket_id, reply envelope, reply topic
const std::string kCancel = toy::redis::lua(R"lua(
local event_id, player, id, reply, topic = unpack(ARGV)
if seen(event_id) then return 0 end
mark(event_id)
local tk = 'mm:ticket:' .. id
if redis.call('HGET', tk, 'player_id') ~= player then
  publish(topic, reply, {status = 404, body = {error = 'no such ticket'}})
  return 1
end
local status = redis.call('HGET', tk, 'status')
if status ~= 'searching' then
  publish(topic, reply, {status = 409, body = {error = 'ticket is ' .. status}})
  return 1
end
redis.call('ZREM', 'mm:queue:' .. redis.call('HGET', tk, 'queue'), id)
redis.call('HSET', tk, 'status', 'cancelled')
if redis.call('GET', 'mm:player:' .. player) == id then redis.call('DEL', 'mm:player:' .. player) end
publish(topic, reply, {status = 200, body = {ticket_id = id, status = 'cancelled'}})
return 1
)lua");

// ARGV: key, owner, ttl_ms
const std::string kLease = R"lua(
local cur = redis.call('GET', ARGV[1])
if not cur then redis.call('SET', ARGV[1], ARGV[2], 'PX', ARGV[3]) return 1 end
if cur == ARGV[2] then redis.call('PEXPIRE', ARGV[1], ARGV[3]) return 1 end
return 0
)lua";

// ARGV: queue, ticket_id, cutoff_ms
const std::string kExpire = R"lua(
local queue, id, cutoff = unpack(ARGV)
local tk = 'mm:ticket:' .. id
if redis.call('HGET', tk, 'status') ~= 'searching' then return 0 end
if tonumber(redis.call('HGET', tk, 'created_ms')) > tonumber(cutoff) then return 0 end
redis.call('ZREM', 'mm:queue:' .. queue, id)
redis.call('HSET', tk, 'status', 'expired')
local pk = 'mm:player:' .. redis.call('HGET', tk, 'player_id')
if redis.call('GET', pk) == id then redis.call('DEL', pk) end
return 1
)lua";

// ARGV: queue, match_id, now_ms, topic, envelope, ticket ids...
// The check-and-set is what makes two matchers safe: a ticket can only be matched once, even if a
// lease handoff briefly lets two instances run the same queue.
const std::string kFormMatch = toy::redis::lua(R"lua(
local queue, match_id, now, topic, envelope = ARGV[1], ARGV[2], ARGV[3], ARGV[4], ARGV[5]
for i = 6, #ARGV do
  if redis.call('HGET', 'mm:ticket:' .. ARGV[i], 'status') ~= 'searching' then return 0 end
end
local players = {}
for i = 6, #ARGV do
  local tk = 'mm:ticket:' .. ARGV[i]
  local player = redis.call('HGET', tk, 'player_id')
  redis.call('ZREM', 'mm:queue:' .. queue, ARGV[i])
  redis.call('HSET', tk, 'status', 'matched', 'match_id', match_id, 'matched_ms', now)
  if redis.call('GET', 'mm:player:' .. player) == ARGV[i] then redis.call('DEL', 'mm:player:' .. player) end
  players[#players + 1] = {player_id = player, ticket_id = ARGV[i], mmr = tonumber(redis.call('HGET', tk, 'mmr')),
                           wait_ms = tonumber(now) - tonumber(redis.call('HGET', tk, 'created_ms'))}
end
publish(topic, envelope, {match_id = match_id, queue = queue, players = players})
return 1
)lua");

// ARGV: event_id, match_id, server_addr, then pairs of ticket_id, join_token
const std::string kAllocated = toy::redis::lua(R"lua(
local event_id, match_id, addr = ARGV[1], ARGV[2], ARGV[3]
if seen(event_id) then return 0 end
mark(event_id)
for i = 4, #ARGV, 2 do
  local tk = 'mm:ticket:' .. ARGV[i]
  if redis.call('HGET', tk, 'match_id') == match_id then
    redis.call('HSET', tk, 'status', 'ready', 'server_addr', addr, 'join_token', ARGV[i + 1])
  end
end
return 1
)lua");

// ARGV: player, mmr, rev. Applies a profile.updated snapshot only if it is newer than what we have:
// idempotent and order-insensitive, so no inbox is needed.
constexpr const char* kApplyMmr = R"lua(
local have = tonumber(redis.call('HGET', 'mm:mmr_rev', ARGV[1]) or '0')
if tonumber(ARGV[3]) <= have then return 0 end
redis.call('HSET', 'mm:mmr_rev', ARGV[1], ARGV[3])
redis.call('HSET', 'mm:mmr', ARGV[1], ARGV[2])
return 1
)lua";

constexpr int kDefaultMmr = 1000;  // until the player's first profile.updated arrives

std::string field(const std::unordered_map<std::string, std::string>& m, const char* k) {
    auto it = m.find(k);
    return it == m.end() ? std::string{} : it->second;
}

}  // namespace

Pool::Pool(const std::string& uri) : r_(uri) {}

long long Pool::eval(const std::string& script, const std::vector<std::string>& args) {
    std::vector<std::string> keys;
    return r_.eval<long long>(script, keys.begin(), keys.end(), args.begin(), args.end());
}

bool Pool::create(const toy::Envelope& req, const std::string& player_id, const std::string& queue,
                  const std::string& ticket_id, int mmr, long long now_ms) {
    return eval(kCreate, {req.event_id, player_id, queue, ticket_id, std::to_string(mmr), std::to_string(now_ms),
                          std::to_string(kTicketTtlSeconds), toy::Envelope::reply(req, 0, nullptr).dump(),
                          toy::topics::kGatewayInbound}) == 1;
}

bool Pool::cancel(const toy::Envelope& req, const std::string& player_id, const std::string& ticket_id) {
    return eval(kCancel, {req.event_id, player_id, ticket_id, toy::Envelope::reply(req, 0, nullptr).dump(),
                          toy::topics::kGatewayInbound}) == 1;
}

std::optional<Ticket> Pool::get(const std::string& ticket_id) {
    std::unordered_map<std::string, std::string> h;
    r_.hgetall("mm:ticket:" + ticket_id, std::inserter(h, h.end()));
    if (h.empty()) return std::nullopt;
    Ticket t{field(h, "ticket_id"), field(h, "player_id"), field(h, "queue"), field(h, "status"),
             field(h, "match_id"),  field(h, "server_addr"), field(h, "join_token")};
    t.mmr = std::stoi(field(h, "mmr"));
    t.created_ms = std::stoll(field(h, "created_ms"));
    return t;
}

int Pool::mmr_of(const std::string& player_id) {
    auto v = r_.hget("mm:mmr", player_id);
    return v ? std::stoi(*v) : kDefaultMmr;
}

bool Pool::apply_mmr(const std::string& player_id, int mmr, long long rev) {
    return eval(kApplyMmr, {player_id, std::to_string(mmr), std::to_string(rev)}) == 1;
}

bool Pool::hold_lease(const std::string& queue, const std::string& owner, int ttl_ms) {
    return eval(kLease, {"mm:lease:" + queue, owner, std::to_string(ttl_ms)}) == 1;
}

std::vector<Ticket> Pool::searching(const std::string& queue) {
    std::vector<std::string> ids;
    r_.zrange("mm:queue:" + queue, 0, -1, std::back_inserter(ids));  // ascending MMR
    std::vector<Ticket> out;
    for (auto& id : ids) {
        auto t = get(id);
        if (!t) {
            r_.zrem("mm:queue:" + queue, id);  // ticket hash expired: drop the orphan
            continue;
        }
        if (t->status == "searching") out.push_back(std::move(*t));
    }
    return out;
}

bool Pool::expire(const std::string& queue, const std::string& ticket_id, long long cutoff_ms) {
    return eval(kExpire, {queue, ticket_id, std::to_string(cutoff_ms)}) == 1;
}

bool Pool::form_match(const std::string& queue, const std::string& match_id,
                      const std::vector<std::string>& ticket_ids, const toy::Envelope& formed, long long now_ms) {
    std::vector<std::string> args{queue, match_id, std::to_string(now_ms), toy::topics::kMatchFormed, formed.dump()};
    args.insert(args.end(), ticket_ids.begin(), ticket_ids.end());
    return eval(kFormMatch, args) == 1;
}

bool Pool::apply_allocation(const toy::Envelope& event, const std::string& match_id, const std::string& server_addr,
                            const std::vector<Assignment>& assignments) {
    std::vector<std::string> args{event.event_id, match_id, server_addr};
    for (auto& a : assignments) {
        args.push_back(a.ticket_id);
        args.push_back(a.join_token);
    }
    return eval(kAllocated, args) == 1;
}

}  // namespace matchmaking
