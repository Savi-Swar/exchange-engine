# ITCH 5.0 feed handler (header-only library + the itch_handler tool). DESIGN.md 19.
add_library(itch INTERFACE)
target_include_directories(itch INTERFACE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(itch INTERFACE exchange_warnings)

add_executable(itch_handler main.cpp)
target_link_libraries(itch_handler PRIVATE itch)
# Recorded in every result JSON (build.type, build.compiler).
target_compile_definitions(itch_handler PRIVATE
  ITCH_BUILD_TYPE="${CMAKE_BUILD_TYPE}"
  ITCH_COMPILER="${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}")
find_package(Threads REQUIRED)
add_executable(itch_t2t t2t_main.cpp)
target_link_libraries(itch_t2t PRIVATE itch exchange Threads::Threads)
# Project B: truth and the fill estimators in one pass (DECISIONS.md D23-D29).
add_executable(itch_fillgrade fillgrade_main.cpp)
target_link_libraries(itch_fillgrade PRIVATE itch)
# gzip input needs zlib; without it the tool reads plain (gunzipped) files only.
find_package(ZLIB QUIET)
if(ZLIB_FOUND)
  target_compile_definitions(itch_fillgrade PRIVATE ITCH_HAVE_ZLIB)
  target_link_libraries(itch_fillgrade PRIVATE ZLIB::ZLIB)
  target_compile_definitions(itch_handler PRIVATE ITCH_HAVE_ZLIB)
  target_link_libraries(itch_handler PRIVATE ZLIB::ZLIB)
  target_compile_definitions(itch_t2t PRIVATE ITCH_HAVE_ZLIB)
  target_link_libraries(itch_t2t PRIVATE ZLIB::ZLIB)
endif()
