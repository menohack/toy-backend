add_executable(liveops src/main.cpp)
target_link_libraries(liveops PRIVATE toy_common toy_store_mongo)
