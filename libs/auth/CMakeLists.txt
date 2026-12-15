add_library(toy_auth src/token.cpp src/password.cpp src/encoding.cpp)
target_include_directories(toy_auth PUBLIC include)
target_link_libraries(toy_auth PUBLIC nlohmann_json::nlohmann_json PRIVATE OpenSSL::Crypto)
