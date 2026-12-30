find_package(Protobuf CONFIG QUIET)
if(NOT Protobuf_FOUND)
  find_package(Protobuf REQUIRED)
endif()
find_package(gRPC CONFIG REQUIRED)
find_package(Threads REQUIRED)

set(PROTO_SRC ${CMAKE_SOURCE_DIR}/proto/exchange.proto)
set(GEN_DIR ${CMAKE_CURRENT_BINARY_DIR}/gen)
file(MAKE_DIRECTORY ${GEN_DIR})
set(GEN_SRCS ${GEN_DIR}/exchange.pb.cc ${GEN_DIR}/exchange.grpc.pb.cc)
set(GEN_HDRS ${GEN_DIR}/exchange.pb.h ${GEN_DIR}/exchange.grpc.pb.h)

if(TARGET protobuf::protoc)
  set(PROTOC $<TARGET_FILE:protobuf::protoc>)
else()
  set(PROTOC ${Protobuf_PROTOC_EXECUTABLE})
endif()
if(TARGET gRPC::grpc_cpp_plugin)
  set(GRPC_PLUGIN $<TARGET_FILE:gRPC::grpc_cpp_plugin>)
else()
  find_program(GRPC_PLUGIN grpc_cpp_plugin REQUIRED)
endif()

add_custom_command(
  OUTPUT ${GEN_SRCS} ${GEN_HDRS}
  COMMAND ${PROTOC}
          --proto_path=${CMAKE_SOURCE_DIR}/proto
          --cpp_out=${GEN_DIR}
          --grpc_out=${GEN_DIR}
          --plugin=protoc-gen-grpc=${GRPC_PLUGIN}
          ${PROTO_SRC}
  DEPENDS ${PROTO_SRC}
  COMMENT "protoc exchange.proto")

add_library(exchange_proto STATIC ${GEN_SRCS})
target_include_directories(exchange_proto SYSTEM PUBLIC ${GEN_DIR})
target_link_libraries(exchange_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)
# Generated code is not ours to keep warning-clean.
target_compile_options(exchange_proto PRIVATE -w)

# Auction service proto (separate service, same toolchain).
set(AUCTION_PROTO_SRC ${CMAKE_SOURCE_DIR}/proto/auction.proto)
set(AUCTION_GEN_SRCS ${GEN_DIR}/auction.pb.cc ${GEN_DIR}/auction.grpc.pb.cc)
set(AUCTION_GEN_HDRS ${GEN_DIR}/auction.pb.h ${GEN_DIR}/auction.grpc.pb.h)
add_custom_command(
  OUTPUT ${AUCTION_GEN_SRCS} ${AUCTION_GEN_HDRS}
  COMMAND ${PROTOC}
          --proto_path=${CMAKE_SOURCE_DIR}/proto
          --cpp_out=${GEN_DIR}
          --grpc_out=${GEN_DIR}
          --plugin=protoc-gen-grpc=${GRPC_PLUGIN}
          ${AUCTION_PROTO_SRC}
  DEPENDS ${AUCTION_PROTO_SRC}
  COMMENT "protoc auction.proto")
add_library(auction_proto STATIC ${AUCTION_GEN_SRCS})
target_include_directories(auction_proto SYSTEM PUBLIC ${GEN_DIR})
target_link_libraries(auction_proto PUBLIC gRPC::grpc++ protobuf::libprotobuf)
target_compile_options(auction_proto PRIVATE -w)

add_executable(exchange_server server_main.cpp)
target_link_libraries(exchange_server PRIVATE exchange raft rkv_log_store exchange_proto Threads::Threads)

add_executable(loadgen loadgen_main.cpp)
target_link_libraries(loadgen PRIVATE exchange exchange_proto Threads::Threads)

add_executable(fix_gateway fix_gateway_main.cpp)
target_link_libraries(fix_gateway PRIVATE exchange exchange_proto Threads::Threads)

# Auction service: exchange, reference bidder, load generator, log replay.
add_executable(auction_server ${CMAKE_SOURCE_DIR}/src/auction/auction_server_main.cpp)
target_link_libraries(auction_server PRIVATE auction auction_proto Threads::Threads)

add_executable(bidder_sim ${CMAKE_SOURCE_DIR}/src/auction/bidder_sim_main.cpp)
target_link_libraries(bidder_sim PRIVATE auction_proto Threads::Threads)
target_include_directories(bidder_sim PRIVATE ${CMAKE_SOURCE_DIR}/src)  # server/own_listener.h

add_executable(auction_loadgen ${CMAKE_SOURCE_DIR}/src/auction/auction_loadgen_main.cpp)
target_link_libraries(auction_loadgen PRIVATE auction auction_proto exchange Threads::Threads)

# Websocket market data gateway: subscribes to the shards' gRPC streams and
# fans JSON frames out to external clients (RFC 6455 by hand, no dependency).
add_executable(md_ws_gateway md_ws_gateway_main.cpp)
target_link_libraries(md_ws_gateway PRIVATE exchange exchange_proto Threads::Threads)

# Market-data fan-out benchmark: N gRPC subscribers, order send to every receipt.
add_executable(md_fanout md_fanout_main.cpp)
target_link_libraries(md_fanout PRIVATE exchange exchange_proto Threads::Threads)

# Raft peer channel arguments (channel_args.h): the one gRPC-linked unit test.
if(EXCHANGE_BUILD_TESTS)
  add_executable(peer_channel_args_test ${CMAKE_SOURCE_DIR}/tests/peer_channel_args_test.cpp)
  target_link_libraries(peer_channel_args_test PRIVATE exchange gRPC::grpc++ GTest::gtest_main)
  target_compile_options(peer_channel_args_test PRIVATE -Wno-sign-conversion -Wno-conversion)
  include(GoogleTest)
  gtest_discover_tests(peer_channel_args_test PROPERTIES TIMEOUT 60)
endif()

# Raft over plain TCP (raft_tcp.h): framing, a connection, and abort() of a send
# that does not return. Needs the generated RaftMessage, hence here.
if(EXCHANGE_BUILD_TESTS)
  add_executable(raft_tcp_test ${CMAKE_SOURCE_DIR}/tests/raft_tcp_test.cpp)
  target_link_libraries(raft_tcp_test PRIVATE exchange exchange_proto Threads::Threads GTest::gtest_main)
  target_compile_options(raft_tcp_test PRIVATE -Wno-sign-conversion -Wno-conversion)
  gtest_discover_tests(raft_tcp_test PROPERTIES TIMEOUT 60)
endif()

# The replication head-to-head's load client (src/h2h/repl_client.h): etcd's KV.Put and this
# repo's Submit through one gRPC path, and this repo's binary order entry.
add_executable(repl_h2h_client ${CMAKE_SOURCE_DIR}/src/h2h/repl_client_main.cpp)
target_link_libraries(repl_h2h_client PRIVATE exchange exchange_proto exchange_warnings Threads::Threads)
