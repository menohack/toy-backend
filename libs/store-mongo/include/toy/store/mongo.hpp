#pragma once

// MongoDB outbox/inbox. Needs a replica set (multi-document transactions, change streams).
//   outbox: a collection written in the same transaction as the state change. A change stream wakes
//           the relay on insert, but rows are *claimed* by a query with a 30s lease, because every
//           instance's change stream sees every insert. A crashed relay's lease simply expires.
//   inbox:  a collection keyed by event_id, checked and inserted in the handler's transaction.

#include <initializer_list>
#include <stop_token>
#include <string>
#include <string_view>

#include <mongocxx/client.hpp>
#include <mongocxx/client_session.hpp>
#include <mongocxx/database.hpp>

#include "toy/common/envelope.hpp"
#include "toy/common/kafka.hpp"

namespace toy::mongo {

// Creates the process-wide driver instance. Call once in main before any client exists.
void init();

// Creates outbox, inbox and `extra` collections if missing (transactions can't create them reliably).
void ensure_collections(mongocxx::database& db, std::initializer_list<std::string_view> extra = {});

void outbox_insert(mongocxx::client_session& s, mongocxx::database& db, const std::string& topic, const Envelope& e);

// True if this event_id is new (go ahead); false if it was already processed (skip).
bool inbox_try_mark(mongocxx::client_session& s, mongocxx::database& db, const std::string& event_id);

// Publishes outbox documents to Kafka until stop is requested. Throws on DB/Kafka errors (caller restarts).
void run_outbox_relay(std::stop_token st, const std::string& uri, const std::string& db_name,
                      kafka::Producer& producer, const std::string& owner);

}  // namespace toy::mongo
