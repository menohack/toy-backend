add_executable(botclient src/main.cpp)
target_link_libraries(botclient PRIVATE nlohmann_json::nlohmann_json PkgConfig::HTTPLIB Threads::Threads)
