add_executable(gateway src/main.cpp src/rpc.cpp)
target_link_libraries(gateway PRIVATE toy_common toy_auth PkgConfig::HTTPLIB)
