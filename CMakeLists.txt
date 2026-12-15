cmake_minimum_required(VERSION 3.25)
project(toy_backend LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)  # the Dockerfile copies build/bin/<target>
add_compile_options(-Wall -Wextra -Wno-unused-parameter)

find_package(Threads REQUIRED)
find_package(PkgConfig REQUIRED)
find_package(nlohmann_json 3 REQUIRED)
pkg_check_modules(RDKAFKA REQUIRED IMPORTED_TARGET rdkafka++)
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

add_subdirectory(tools/botclient)
