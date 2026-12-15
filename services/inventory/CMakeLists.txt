add_executable(inventory src/main.cpp)
target_link_libraries(inventory PRIVATE toy_common toy_store_pg)
