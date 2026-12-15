add_executable(profile src/main.cpp)
target_link_libraries(profile PRIVATE toy_common toy_store_mongo)
