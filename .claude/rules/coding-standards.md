---
paths:
  - "**/*.cpp"
  - "**/*.hpp"
  - "**/CMakeLists.txt"
---

# Coding standards

Follow these rules even where nearby code doesn't. Converting existing code is its own change.

## C++

- **Compilers.** Everything compiles on clang, gcc and MSVC, so use only the C++26 that all three have. No
  compiler extensions, and platform calls (sockets, signals) go behind one interface with a version per
  platform. The latest clang is the default. *(Not met yet: the Dockerfile builds with GCC 14 only, and
  the services use POSIX calls that MSVC lacks.)*
- **Warnings.** Code builds clean under `-Wall -Wextra`, with no `-Wno-*`, pragma or cast added just to
  silence a warning.
- **Naming.** As in the C++ standard library: `snake_case` for everything, types, constants and enum
  values included. Template parameters are `PascalCase`, macros `ALL_CAPS`. Private members end in `_`.
- **Namespaces.** Library code lives in `toy::<lib>` (`toy::kafka`, `toy::pg`). Service code lives in
  an anonymous namespace in `main.cpp`, or in a namespace named after the service (`matchmaking::`)
  when split into its own files. Close with `}  // namespace <name>`.
- **Headers.** `#pragma once`. Includes in groups separated by a blank line: standard library,
  third-party, then `toy/...`. Include what you use. A library's public headers go in
  `libs/<lib>/include/toy/<lib>/`; private ones stay in `src/`.
- **Ownership.** RAII and `std::unique_ptr`; no owning raw `new`/`delete` unless a library API
  requires it. Classes that hold a connection, socket or thread delete copy.
- **Threads.** `std::jthread` with `std::stop_token`. Long-running workers go through
  `toy::run_forever`; waits use `toy::sleep_for` so shutdown is prompt. No detached threads. State
  shared between threads is guarded by a mutex, and a comment says which.
- **Errors.** Throw on failure. Catch only where you can handle it or at a worker boundary, then log
  it and say why it is safe to continue. A Kafka handler that throws gets its message redelivered;
  make that a choice, not an accident.
- **Config.** Environment variables only, read through `toy::env`, `toy::env_int` or
  `toy::env_required`, with the default in code. Add every new variable to `docker-compose.yml`.
- **Logging.** `toy::log::info/warn/error` with `std::format` syntax; no `std::cout`/`printf`.
  Never log passwords, password hashes, tokens, admin keys or raw `account.requests` bodies.
- **Input.** Validate client input in the service that owns it and reply `400` with a reason. Trust
  only the `player_id` the gateway sets; never take a player id from the request body.
- **Data access.** SQL is parameterized; never build queries by concatenating values. Schemas are
  idempotent DDL (`CREATE ... IF NOT EXISTS`, `ADD COLUMN IF NOT EXISTS`) in the service's
  `kSchema`, applied on startup.
- **Keep logic pure where you can.** Decision rules (matching, rating, pricing) go in functions with
  no Kafka or store calls, as in `services/matchmaking/src/matcher.hpp`, so they are easy to read and
  test.
- **Service header.** Each service's `main.cpp` opens with a comment giving its role, its flow, and what it
  consumes and produces. Keep that comment true when you change the service.
- **Formatting.** 4-space indent, braces on the same line, lines under ~120 columns. There is no
  clang-format config.

## CMake

- One target per directory. Link `PRIVATE` unless the dependency appears in your public headers.
- A new library or service is added with `add_subdirectory` in the root `CMakeLists.txt`, and a
  service also gets its entry in `docker-compose.yml`.
