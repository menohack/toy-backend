add_executable(director src/main.cpp src/fleet.cpp)
target_link_libraries(director PRIVATE toy_common toy_store_redis)
