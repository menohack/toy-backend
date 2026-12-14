#pragma once

#include <format>
#include <string_view>
#include <utility>

namespace toy::log {

enum class Level { debug, info, warn, error };

// Writes one line to stderr: "<utc time> <LEVEL> [<thread name>] message".
void write(Level level, std::string_view msg);

// Names the calling thread in log lines ("relay", "consumer", ...).
void set_thread_name(std::string_view name);

template <class... A> void info(std::format_string<A...> f, A&&... a) { write(Level::info, std::format(f, std::forward<A>(a)...)); }
template <class... A> void warn(std::format_string<A...> f, A&&... a) { write(Level::warn, std::format(f, std::forward<A>(a)...)); }
template <class... A> void error(std::format_string<A...> f, A&&... a) { write(Level::error, std::format(f, std::forward<A>(a)...)); }

}  // namespace toy::log
