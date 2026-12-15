add_executable(telemetry src/main.cpp)
target_link_libraries(telemetry PRIVATE toy_common toy_store_mongo)
