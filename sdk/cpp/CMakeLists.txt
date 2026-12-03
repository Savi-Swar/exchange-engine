# C++ SDK: header-only over the generated gRPC stubs (target exchange_proto).
find_package(Threads REQUIRED)
add_library(exchange_sdk INTERFACE)
target_include_directories(exchange_sdk INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)
target_link_libraries(exchange_sdk INTERFACE exchange exchange_proto Threads::Threads)

add_executable(sdk_mm_bot examples/mm_bot.cpp)
target_link_libraries(sdk_mm_bot PRIVATE exchange_sdk)
