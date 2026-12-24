# ITCH 5.0 feed handler (header-only library + the itch_handler tool). DESIGN.md 19.
add_library(itch INTERFACE)
target_include_directories(itch INTERFACE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(itch INTERFACE exchange_warnings)

add_executable(itch_handler main.cpp)
target_link_libraries(itch_handler PRIVATE itch)
# gzip input needs zlib; without it the tool reads plain (gunzipped) files only.
find_package(ZLIB QUIET)
if(ZLIB_FOUND)
  target_compile_definitions(itch_handler PRIVATE ITCH_HAVE_ZLIB)
  target_link_libraries(itch_handler PRIVATE ZLIB::ZLIB)
endif()
