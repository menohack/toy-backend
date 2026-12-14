add_executable(echo
    src/main.cpp
    src/repo_pg.cpp
    src/repo_mongo.cpp
    src/repo_redis.cpp
)
target_link_libraries(echo PRIVATE toy_common toy_store_pg toy_store_mongo toy_store_redis)
