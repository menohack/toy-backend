add_executable(matchmaking src/main.cpp src/pool.cpp src/matcher.cpp)
target_link_libraries(matchmaking PRIVATE toy_common toy_store_redis)
