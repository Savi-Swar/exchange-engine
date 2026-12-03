add_library(auction STATIC auction.cpp)
target_include_directories(auction PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/..)
target_link_libraries(auction PUBLIC exchange_warnings)
