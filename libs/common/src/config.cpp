#include "toy/common/config.hpp"

#include <cstdlib>
#include <stdexcept>

#include "toy/common/log.hpp"
#include "toy/common/uuid.hpp"

namespace toy {

std::string env(const char* name, const std::string& fallback) {
    const char* v = std::getenv(name);
    return (v && *v) ? std::string(v) : fallback;
}

std::string env_required(const char* name) {
    auto v = env(name);
    if (v.empty()) throw std::runtime_error(std::string("missing required env var ") + name);
    return v;
}

int env_int(const char* name, int fallback) {
    auto v = env(name);
    return v.empty() ? fallback : std::stoi(v);
}

std::string instance_id() {
    static const std::string id = [] {
        auto h = env("HOSTNAME");
        return h.empty() ? new_uuid().substr(0, 12) : h;
    }();
    return id;
}

void run_forever(std::stop_token st, const std::string& name, const std::function<void(std::stop_token)>& body) {
    log::set_thread_name(name);
    auto backoff = std::chrono::milliseconds(500);
    while (!st.stop_requested()) {
        try {
            body(st);
            backoff = std::chrono::milliseconds(500);
        } catch (const std::exception& e) {
            log::error("{} failed: {} (restarting in {}ms)", name, e.what(), backoff.count());
            sleep_for(st, backoff);
            backoff = std::min(backoff * 2, std::chrono::milliseconds(10'000));
        }
    }
}

}  // namespace toy
