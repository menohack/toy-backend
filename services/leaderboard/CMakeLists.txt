add_executable(leaderboard src/main.cpp)
target_link_libraries(leaderboard PRIVATE toy_common PkgConfig::REDISPP)
