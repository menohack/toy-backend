#pragma once

// account.requests handlers. Every request carries reply_to (the gateway instance) and gets exactly
// one reply on gateway.inbound, payload {"status": <http status>, "body": {...}}.
//
// Two reply paths, by whether the request changes state:
//   state change (signup):     the reply goes in the outbox, in the same transaction as the change,
//                              so a crash can't commit the account but lose the reply (or vice versa).
//                              The inbox makes a redelivered signup a no-op: its reply already went out.
//   read-only (login, get):    reply produced directly. Nothing to keep atomic, and no DB write per read.

#include <string>

#include <pqxx/pqxx>

#include "toy/common/envelope.hpp"
#include "toy/common/kafka.hpp"

namespace account {

class Handlers {
public:
    Handlers(const std::string& pg_uri, toy::kafka::Producer& producer, std::string token_secret);

    void handle(const toy::Envelope& request);

private:
    void signup(const toy::Envelope& req);
    void login(const toy::Envelope& req);
    void get(const toy::Envelope& req);
    void reply_now(const toy::Envelope& req, int status, nlohmann::json body);
    std::string token_for(const std::string& player_id, const std::string& username) const;

    pqxx::connection db_;
    toy::kafka::Producer& producer_;
    std::string token_secret_;
};

}  // namespace account
