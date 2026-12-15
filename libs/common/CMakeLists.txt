add_library(toy_common
    src/log.cpp
    src/config.cpp
    src/uuid.cpp
    src/envelope.cpp
    src/kafka.cpp
    src/live_config.cpp
)
target_include_directories(toy_common PUBLIC include)
target_link_libraries(toy_common PUBLIC nlohmann_json::nlohmann_json PkgConfig::RDKAFKA Threads::Threads)
