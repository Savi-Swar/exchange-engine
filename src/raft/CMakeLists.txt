add_library(raft STATIC raft.cpp)
target_include_directories(raft PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/..)
target_link_libraries(raft PUBLIC exchange_warnings)
