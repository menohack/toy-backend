add_library(toy_store_mongo src/mongo.cpp)
target_include_directories(toy_store_mongo PUBLIC include)
target_link_libraries(toy_store_mongo PUBLIC toy_common mongo::mongocxx_shared)
