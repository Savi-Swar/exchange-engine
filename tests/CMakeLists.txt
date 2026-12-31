add_executable(exchange_tests
  id_map_test.cpp
  id_history_test.cpp
  ablate_default_test.cpp
  histogram_test.cpp
  order_book_test.cpp
  engine_test.cpp
  risk_test.cpp
  raft_test.cpp
  raft_pipeline_test.cpp
  raft_outbox_test.cpp
  raft_log_test.cpp
  log_store_test.cpp
  log_store_v1_test.cpp
  raft_files_v2_test.cpp
  stage_stats_test.cpp
  raft_host_clock_test.cpp
  raft_slow_pass_test.cpp
  state_image_test.cpp
  shard_resume_test.cpp
  market_data_test.cpp
  md_udp_test.cpp
  md_log_test.cpp
  md_fanout_ring_test.cpp
  fix_test.cpp
  auction_test.cpp
  bot_core_test.cpp
  fix_bot_test.cpp
  rkv_codec_test.cpp
  rkv_client_test.cpp
  rkv_log_store_test.cpp
  handoff_test.cpp
  binary_entry_test.cpp
  cancel_slots_test.cpp
  iov_tail_test.cpp
  pass_quantile_test.cpp
  auction_entry_test.cpp
  itch_test.cpp
  itch_t2t_test.cpp
  itch_fillgrade_test.cpp
  h2h_test.cpp
  repl_client_test.cpp)
target_link_libraries(exchange_tests PRIVATE exchange auction raft rkv rkv_log_store itch h2h GTest::gtest_main)
# bot_core.h is the C++ SDK's network-free part: no gRPC needed to test it.
target_include_directories(exchange_tests PRIVATE ${PROJECT_SOURCE_DIR}/sdk/cpp/include
  # legacy/: frozen copies of code the state-image and feed tests compare against.
  ${PROJECT_SOURCE_DIR}/tests)
target_compile_definitions(exchange_tests PRIVATE EXCHANGE_FIXTURES="${PROJECT_SOURCE_DIR}/fixtures")
# The streamed reader's gzip tests (itch_fillgrade_test.cpp) need zlib, as the tools do.
find_package(ZLIB QUIET)
if(ZLIB_FOUND)
  target_compile_definitions(exchange_tests PRIVATE ITCH_HAVE_ZLIB)
  target_link_libraries(exchange_tests PRIVATE ZLIB::ZLIB)
endif()
# -Wconversion fires inside gtest's own headers on some toolchains; keep ours strict.
target_compile_options(exchange_tests PRIVATE -Wno-sign-conversion -Wno-conversion)
include(GoogleTest)
# A hung test fails in 5 minutes instead of ctest's default 1500 s. The slowest test
# under ASan+UBSan on CI takes about 30 s (Raft.ChaosKeepsSafetyInvariants, run 47661419385);
# 300 s leaves room for throttled local runs (taskpolicy -b).
gtest_discover_tests(exchange_tests PROPERTIES TIMEOUT 300)
# The book head-to-head's Liquibook arm (src/h2h/liquibook_arm.h): against the stand-in in
# tests/h2h_fake everywhere, against the real library only when the offload job passes
# EXCHANGE_H2H_LIQUIBOOK_DIR (its fetched copy at the pinned commit).
add_executable(h2h_standin_tests h2h_liquibook_test.cpp)
target_include_directories(h2h_standin_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests/h2h_fake)
target_link_libraries(h2h_standin_tests PRIVATE h2h GTest::gtest_main)
target_compile_options(h2h_standin_tests PRIVATE -Wno-sign-conversion -Wno-conversion)
gtest_discover_tests(h2h_standin_tests TEST_PREFIX "standin." PROPERTIES TIMEOUT 300)
if(EXCHANGE_H2H_LIQUIBOOK_DIR)
  add_executable(h2h_liquibook_tests h2h_liquibook_test.cpp)
  target_include_directories(h2h_liquibook_tests SYSTEM PRIVATE ${EXCHANGE_H2H_LIQUIBOOK_DIR}/src)
  target_link_libraries(h2h_liquibook_tests PRIVATE h2h GTest::gtest_main)
  target_compile_options(h2h_liquibook_tests PRIVATE -Wno-sign-conversion -Wno-conversion)
  gtest_discover_tests(h2h_liquibook_tests TEST_PREFIX "liquibook." PROPERTIES TIMEOUT 300)
endif()
# The ITCH head-to-head's adapters (src/itch_h2h) and driver, once per baseline (the
# baselines' sources define the same global names, so each needs its own program): against
# the stand-ins in tests/itch_h2h_fake everywhere, against the real CppTrader only when the
# offload job passes EXCHANGE_ITCH_H2H_CPPTRADER_DIR (its fetched copy at the pinned commit).
foreach(variant mm opt agg)
  itch_h2h_tool(itch_h2h_standin_${variant} ${variant})
  add_executable(itch_h2h_standin_${variant}_tests itch_h2h_test.cpp)
  itch_h2h_flags(itch_h2h_standin_${variant}_tests)
  foreach(t itch_h2h_standin_${variant} itch_h2h_standin_${variant}_tests)
    target_include_directories(${t} PRIVATE ${PROJECT_SOURCE_DIR}/tests/itch_h2h_fake)
    target_compile_definitions(${t} PRIVATE ITCH_H2H_STANDIN)
  endforeach()
  target_compile_definitions(itch_h2h_standin_${variant}_tests PRIVATE
    ITCH_H2H_VARIANT_HEADER="itch_h2h/variant_${variant}.h")
  target_link_libraries(itch_h2h_standin_${variant}_tests PRIVATE GTest::gtest_main)
  target_compile_options(itch_h2h_standin_${variant}_tests PRIVATE
    -Wno-sign-conversion -Wno-conversion)
  gtest_discover_tests(itch_h2h_standin_${variant}_tests TEST_PREFIX "standin_${variant}."
    PROPERTIES TIMEOUT 300)
  if(EXCHANGE_ITCH_H2H_CPPTRADER_DIR)
    add_executable(itch_h2h_cpptrader_${variant}_tests itch_h2h_test.cpp)
    itch_h2h_flags(itch_h2h_cpptrader_${variant}_tests)
    itch_h2h_real(itch_h2h_cpptrader_${variant}_tests)
    target_compile_definitions(itch_h2h_cpptrader_${variant}_tests PRIVATE
      ITCH_H2H_VARIANT_HEADER="itch_h2h/variant_${variant}.h")
    target_link_libraries(itch_h2h_cpptrader_${variant}_tests PRIVATE GTest::gtest_main)
    target_compile_options(itch_h2h_cpptrader_${variant}_tests PRIVATE
      -Wno-sign-conversion -Wno-conversion)
    # Not in ctest: the real L2 variants take about 10 GB each, so the job runs these one
    # at a time.
  endif()
endforeach()
# The simulator tests again with pipelined replication (raft_sim.h reads the
# variable): safety, loss, partitions, restarts, snapshots and durable
# acknowledgements must hold on both paths. One process, so a longer limit.
add_test(NAME RaftSimPipelined
  COMMAND exchange_tests --gtest_filter=Raft.*:RaftDurable.* --gtest_brief=1)
set_tests_properties(RaftSimPipelined PROPERTIES ENVIRONMENT "RAFT_SIM_PIPELINE=1" TIMEOUT 900)

# RaftHost (src/server/replica.h, which needs the gRPC stubs) on the rkv store
# against the in-process rkv double: built only with the gRPC server.
if(EXCHANGE_BUILD_GRPC)
  add_executable(raft_host_rkv_tests raft_host_rkv_test.cpp)
  target_link_libraries(raft_host_rkv_tests PRIVATE exchange raft rkv rkv_log_store exchange_proto
    GTest::gtest_main)
  target_include_directories(raft_host_rkv_tests PRIVATE ${PROJECT_SOURCE_DIR}/tests)
  target_compile_options(raft_host_rkv_tests PRIVATE -Wno-sign-conversion -Wno-conversion)
  gtest_discover_tests(raft_host_rkv_tests PROPERTIES TIMEOUT 300)
endif()

# Cross-zone failover study on the simulator (deterministic; writes JSON).
add_executable(raft_zone_study raft_zone_study.cpp)
target_link_libraries(raft_zone_study PRIVATE raft)
target_compile_options(raft_zone_study PRIVATE -Wno-sign-conversion -Wno-conversion)
