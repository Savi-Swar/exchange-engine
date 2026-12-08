add_executable(mdsub mdsub_main.cpp)
target_link_libraries(mdsub PRIVATE exchange)

# Ring vs mutex handoff benchmark (no gRPC): README "Handoff: ring vs mutex".
find_package(Threads REQUIRED)
add_executable(handoff_bench handoff_bench.cpp)
target_link_libraries(handoff_bench PRIVATE exchange Threads::Threads)
