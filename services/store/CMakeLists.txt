add_executable(store src/main.cpp)
target_link_libraries(store PRIVATE toy_common toy_store_pg)
