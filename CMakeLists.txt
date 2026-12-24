cmake_minimum_required(VERSION 3.25)
project(toy-backend LANGUAGES CXX)

# A plain flag, because Ubuntu 24.04's CMake rejects CMAKE_CXX_STANDARD 26 for GCC (3.28; it needs 3.30).
add_compile_options(-std=c++26 -Wall -Wextra -Wno-unused-parameter)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)  # the Dockerfile copies bin/<target>

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
find_package(nlohmann_json 3 REQUIRED)
pkg_check_modules(RDKAFKA REQUIRED IMPORTED_TARGET rdkafka++ rdkafka)
pkg_check_modules(PQXX REQUIRED IMPORTED_TARGET libpqxx)
pkg_check_modules(REDISPP REQUIRED IMPORTED_TARGET redis++)
pkg_check_modules(HTTPLIB REQUIRED IMPORTED_TARGET cpp-httplib)
find_package(mongocxx REQUIRED)
find_package(OpenSSL REQUIRED)

add_subdirectory(libs/common)
add_subdirectory(libs/auth)
add_subdirectory(libs/store-pg)
add_subdirectory(libs/store-mongo)
add_subdirectory(libs/store-redis)

add_subdirectory(services/echo)
add_subdirectory(services/account)
add_subdirectory(services/gateway)
add_subdirectory(services/matchmaking)
add_subdirectory(services/director)
add_subdirectory(services/gameserver)
add_subdirectory(services/profile)
add_subdirectory(services/inventory)
add_subdirectory(services/leaderboard)
add_subdirectory(services/telemetry)
add_subdirectory(services/store)
add_subdirectory(services/liveops)

add_subdirectory(tools/botclient)
add_subdirectory(tools/create-topics)
