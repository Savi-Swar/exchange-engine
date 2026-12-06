add_executable(exchange_tests
  id_map_test.cpp
  id_history_test.cpp
  histogram_test.cpp
  order_book_test.cpp
  engine_test.cpp
  risk_test.cpp
  raft_test.cpp
  raft_log_test.cpp
  raft_host_clock_test.cpp
  state_image_test.cpp
  market_data_test.cpp
  md_udp_test.cpp
  fix_test.cpp
  auction_test.cpp
  bot_core_test.cpp
  fix_bot_test.cpp)
target_link_libraries(exchange_tests PRIVATE exchange auction raft GTest::gtest_main)
# bot_core.h is the C++ SDK's network-free part: no gRPC needed to test it.
target_include_directories(exchange_tests PRIVATE ${PROJECT_SOURCE_DIR}/sdk/cpp/include)
target_compile_definitions(exchange_tests PRIVATE EXCHANGE_FIXTURES="${PROJECT_SOURCE_DIR}/fixtures")
# -Wconversion fires inside gtest's own headers on some toolchains; keep ours strict.
target_compile_options(exchange_tests PRIVATE -Wno-sign-conversion -Wno-conversion)
include(GoogleTest)
gtest_discover_tests(exchange_tests)

# Cross-zone failover study on the simulator (deterministic; writes JSON).
add_executable(raft_zone_study raft_zone_study.cpp)
target_link_libraries(raft_zone_study PRIVATE raft)
target_compile_options(raft_zone_study PRIVATE -Wno-sign-conversion -Wno-conversion)
