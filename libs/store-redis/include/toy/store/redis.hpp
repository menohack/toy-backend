#pragma once

// Redis outbox/inbox. There are no multi-key transactions with rollback, so each state change is one
// Lua script, which Redis runs atomically. A service's scripts follow these conventions:
//   outbox: redis.call('XADD', <kOutbox>, '*', 'topic', t, 'key', k, 'value', v)
//   inbox:  if not redis.call('SET', 'inbox:' .. event_id, '1', 'NX', 'EX', kInboxTtlSeconds) then return 0 end
// The relay reads the outbox stream as a consumer group, so instances split the entries. Entries a
// crashed relay read but never acked are taken over with XAUTOCLAIM after 30s idle.
// Durability: with appendfsync everysec, Redis can lose ~1s of writes. Redis-backed state must be
// rebuildable from Kafka (see DESIGN.md, Storage).

#include <stop_token>
#include <string>
#include <string_view>

#include "toy/common/kafka.hpp"

namespace toy::redis {

inline constexpr const char* kOutbox = "outbox";
inline constexpr const char* kInboxPrefix = "inbox:";
inline constexpr int kInboxTtlSeconds = 7 * 24 * 3600;

// Prepends helper functions to a service's Lua script body:
//   seen(event_id)           true if the inbox already has it
//   mark(event_id)           records it in the inbox (call only once the change is certain)
//   outbox(topic, key, value)
//   publish(topic, envelope_json, payload)
//                            the C++ side builds the envelope (ids, timestamps, causation); the
//                            script fills in a payload only it can compute, then outboxes it
std::string lua(std::string_view body);

// Publishes outbox stream entries to Kafka until stop is requested. Throws on Redis/Kafka errors.
void run_outbox_relay(std::stop_token st, const std::string& uri, kafka::Producer& producer,
                      const std::string& consumer_name);

}  // namespace toy::redis
