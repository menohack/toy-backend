add_executable(account src/main.cpp src/handlers.cpp)
target_link_libraries(account PRIVATE toy_common toy_auth toy_store_pg)
