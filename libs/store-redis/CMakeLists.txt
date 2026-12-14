add_library(toy_store_redis src/redis.cpp)
target_include_directories(toy_store_redis PUBLIC include)
target_link_libraries(toy_store_redis PUBLIC toy_common PkgConfig::REDISPP)
