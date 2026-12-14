#pragma once

// echo's state: a few counters. Each store implementation does the same two atomic writes:
//   sent:     counter++ and outbox insert            (producer side)
//   received: inbox check+mark and counter++         (consumer side)

#include <map>
#include <memory>
#include <string>

#include "toy/common/envelope.hpp"

namespace echo {

class Repo {
public:
    virtual ~Repo() = default;
    virtual void record_ping_sent(const std::string& topic, const toy::Envelope& ping) = 0;
    // False if the ping was already processed (a redelivery): nothing is changed.
    virtual bool record_ping_received(const toy::Envelope& ping) = 0;
    // "sent" and "recv:<from_store>".
    virtual std::map<std::string, long long> counters() = 0;
};

// Each thread gets its own Repo: the pg and mongo connections aren't thread-safe.
std::unique_ptr<Repo> make_pg_repo(const std::string& uri);
std::unique_ptr<Repo> make_mongo_repo(const std::string& uri, const std::string& db);
std::unique_ptr<Repo> make_redis_repo(const std::string& uri);

}  // namespace echo
