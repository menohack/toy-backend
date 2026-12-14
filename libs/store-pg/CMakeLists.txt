add_library(toy_store_pg src/pg.cpp)
target_include_directories(toy_store_pg PUBLIC include)
target_link_libraries(toy_store_pg PUBLIC toy_common PkgConfig::PQXX)
