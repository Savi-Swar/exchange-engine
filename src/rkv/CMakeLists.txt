# Client for storage-engine's rkv wire protocol (codec, blocking one-shard
# client, conformance driver). Plain C++20 and POSIX sockets: no gRPC needed.
find_package(Threads REQUIRED)
add_library(rkv STATIC codec.cpp client.cpp json.cpp)
target_include_directories(rkv PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/..)
target_link_libraries(rkv PUBLIC exchange_warnings Threads::Threads)

# The conformance-kit driver (storage-engine scripts/rkv_conformance.py --driver).
add_executable(rkv_client_driver driver_main.cpp)
target_link_libraries(rkv_client_driver PRIVATE rkv)
