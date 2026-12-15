add_executable(gameserver src/main.cpp src/arena.cpp)
target_link_libraries(gameserver PRIVATE toy_common)
