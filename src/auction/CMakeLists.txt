add_library(auction STATIC auction.cpp)
target_include_directories(auction PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/..)
target_link_libraries(auction PUBLIC exchange_warnings)

# 7-day pacing simulation: synthetic advertisers with intraday value curves;
# reports spend vs budget per advertiser per day as JSON.
add_executable(pacing_sim pacing_sim_main.cpp)
target_link_libraries(pacing_sim PRIVATE auction)
