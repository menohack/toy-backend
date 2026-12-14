#pragma once

#include <chrono>
#include <condition_variable>
#include <functional>
#include <mutex>
#include <stop_token>
#include <string>

namespace toy {

// Environment-variable config. Services are configured only through env (12-factor, compose-friendly).
std::string env(const char* name, const std::string& fallback = "");
std::string env_required(const char* name);  // throws if unset or empty
int env_int(const char* name, int fallback);

// Unique id for this process instance. The container hostname under compose.
std::string instance_id();

// Sleeps for `d`, waking early if a stop is requested. Returns false if stopped.
inline bool sleep_for(std::stop_token st, std::chrono::milliseconds d) {
    std::mutex m;
    std::condition_variable_any cv;
    std::unique_lock lock(m);
    return !cv.wait_for(lock, st, d, [] { return false; }) && !st.stop_requested();
}

// Runs `body` until stop is requested. Any exception is logged and the body restarts after a backoff,
// so a worker survives its database or Kafka being down at startup or restarting later.
void run_forever(std::stop_token st, const std::string& name, const std::function<void(std::stop_token)>& body);

}  // namespace toy
