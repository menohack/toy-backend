#pragma once

// Request/reply over Kafka, from the gateway's side.
//   call(): register a waiter under the request's event_id, publish the request with
//           reply_to = this instance, block until the reply arrives or the timeout passes.
//   on_reply(): called by the gateway.inbound consumer for EVERY reply (each gateway reads them all,
//           see DESIGN.md); wakes the matching waiter, or drops the reply if it isn't ours or is late.
// One HTTP worker thread blocks per in-flight request: simple, but concurrency is capped by the
// worker pool. An async server (Boost.Beast) would hold a callback instead of a thread.

#include <chrono>
#include <future>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

#include "toy/common/envelope.hpp"
#include "toy/common/kafka.hpp"

namespace gateway {

class Rpc {
public:
    Rpc(toy::kafka::Producer& producer, std::string instance, std::chrono::milliseconds timeout);

    // nullopt on timeout.
    std::optional<toy::Envelope> call(const std::string& topic, toy::Envelope request);
    void on_reply(toy::Envelope reply);

private:
    toy::kafka::Producer& producer_;
    std::string instance_;
    std::chrono::milliseconds timeout_;
    std::mutex m_;
    std::unordered_map<std::string, std::promise<toy::Envelope>> waiting_;  // by request event_id
};

}  // namespace gateway
