#include "toy/common/log.hpp"

#include <chrono>
#include <cstdio>
#include <mutex>
#include <string>

namespace toy::log {
namespace {
std::mutex g_mutex;
thread_local std::string t_name = "main";

const char* level_name(Level l) {
    switch (l) {
        case Level::debug: return "DEBUG";
        case Level::info:  return "INFO ";
        case Level::warn:  return "WARN ";
        case Level::error: return "ERROR";
    }
    return "?";
}
}  // namespace

void set_thread_name(std::string_view name) { t_name = name; }

void write(Level level, std::string_view msg) {
    auto now = std::chrono::floor<std::chrono::milliseconds>(std::chrono::system_clock::now());
    auto line = std::format("{:%FT%T}Z {} [{}] {}\n", now, level_name(level), t_name, msg);
    std::lock_guard lock(g_mutex);
    std::fputs(line.c_str(), stderr);
}

}  // namespace toy::log
