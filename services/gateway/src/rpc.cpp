#include "rpc.hpp"

namespace gateway {

Rpc::Rpc(toy::kafka::Producer& producer, std::string instance, std::chrono::milliseconds timeout)
    : producer_(producer), instance_(std::move(instance)), timeout_(timeout) {}

std::optional<toy::Envelope> Rpc::call(const std::string& topic, toy::Envelope request) {
    request.reply_to = instance_;
    std::future<toy::Envelope> reply;
    {
        std::lock_guard lock(m_);  // register before publishing: the reply can't beat us to the map
        reply = waiting_[request.event_id].get_future();
    }
    auto forget = [&] {
        std::lock_guard lock(m_);
        waiting_.erase(request.event_id);
    };
    try {
        producer_.produce_and_wait({{topic, request.key, request.dump()}});
    } catch (...) {
        forget();
        throw;
    }
    bool arrived = reply.wait_for(timeout_) == std::future_status::ready;
    forget();
    if (!arrived) return std::nullopt;
    return reply.get();
}

void Rpc::on_reply(toy::Envelope reply) {
    std::lock_guard lock(m_);
    auto it = waiting_.find(reply.causation_id);
    if (it == waiting_.end()) return;  // another gateway's reply, or ours after its timeout
    it->second.set_value(std::move(reply));
    waiting_.erase(it);
}

}  // namespace gateway
