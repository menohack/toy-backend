#pragma once

// Postgres outbox/inbox.
//   outbox: a table written in the same transaction as the state change. The relay claims rows with
//           FOR UPDATE SKIP LOCKED, so several instances relay in parallel without double-claiming.
//           A crashed relay's locks vanish with its connection: no lease to expire.
//   inbox:  INSERT ... ON CONFLICT DO NOTHING on event_id, in the handler's transaction.

#include <stop_token>
#include <string>
#include <string_view>

#include <pqxx/pqxx>

#include "toy/common/envelope.hpp"
#include "toy/common/kafka.hpp"

namespace toy::pg {

// Creates the outbox/inbox tables, then runs the service's own idempotent DDL, in one transaction
// under an advisory lock so instances starting together don't race on CREATE TABLE.
void migrate(pqxx::connection& c, std::string_view service_sql);

void outbox_insert(pqxx::work& tx, const std::string& topic, const Envelope& e);

// True if this event_id is new (go ahead); false if it was already processed (skip).
bool inbox_try_mark(pqxx::work& tx, const std::string& event_id);

// Publishes outbox rows to Kafka until stop is requested. Throws on DB/Kafka errors (caller restarts).
void run_outbox_relay(std::stop_token st, const std::string& uri, kafka::Producer& producer);

}  // namespace toy::pg
