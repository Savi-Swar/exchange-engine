add_executable(exchange_tests
  id_map_test.cpp
  histogram_test.cpp
  order_book_test.cpp
  engine_test.cpp
  risk_test.cpp
  raft_test.cpp
  raft_log_test.cpp
  raft_host_clock_test.cpp
  market_data_test.cpp
  md_udp_test.cpp
  fix_test.cpp
  auction_test.cpp)
target_link_libraries(exchange_tests PRIVATE exchange auction raft GTest::gtest_main)
# -Wconversion fires inside gtest's own headers on some toolchains; keep ours strict.
target_compile_options(exchange_tests PRIVATE -Wno-sign-conversion -Wno-conversion)
include(GoogleTest)
gtest_discover_tests(exchange_tests)
