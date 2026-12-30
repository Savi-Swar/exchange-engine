# The book head-to-head (bench/predictions/2026-12-30-book-h2h.md): this repo's matching core
# against Liquibook on the same op streams. book_h2h always builds with the repo's own arms;
# the Liquibook arm only when EXCHANGE_H2H_LIQUIBOOK_DIR names a fetched copy (offload jobs
# only: scripts/book_h2h_job.sh fetches it at a pinned commit and checks its sha256).
add_library(h2h INTERFACE)
target_include_directories(h2h INTERFACE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(h2h INTERFACE exchange itch)

set(EXCHANGE_H2H_LIQUIBOOK_DIR "" CACHE PATH "Liquibook source root (offload jobs only)")
set(EXCHANGE_H2H_LIQUIBOOK_COMMIT "" CACHE STRING "Liquibook commit, recorded in the JSON")

string(TOUPPER "${CMAKE_BUILD_TYPE}" _h2h_cfg)
function(h2h_tool name)
  add_executable(${name} main.cpp ${ARGN})
  target_link_libraries(${name} PRIVATE h2h exchange_warnings)
  # Recorded in every result JSON: both arms are compiled in this one target, so these are
  # the flags of both.
  target_compile_definitions(${name} PRIVATE
    H2H_BUILD_TYPE="${CMAKE_BUILD_TYPE}"
    H2H_COMPILER="${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}"
    H2H_CXX_FLAGS="${CMAKE_CXX_FLAGS}"
    H2H_CXX_FLAGS_CONFIG="${CMAKE_CXX_FLAGS_${_h2h_cfg}}")
  find_package(ZLIB QUIET)
  if(ZLIB_FOUND)
    target_compile_definitions(${name} PRIVATE ITCH_HAVE_ZLIB)
    target_link_libraries(${name} PRIVATE ZLIB::ZLIB)
  endif()
  if(EXCHANGE_H2H_LIQUIBOOK_DIR)
    # SYSTEM: their headers' warnings do not stop -Werror; code generation flags are the same.
    target_include_directories(${name} SYSTEM PRIVATE ${EXCHANGE_H2H_LIQUIBOOK_DIR}/src)
    target_compile_definitions(${name} PRIVATE H2H_HAVE_LIQUIBOOK
      H2H_LIQUIBOOK_COMMIT="${EXCHANGE_H2H_LIQUIBOOK_COMMIT}")
  endif()
endfunction()

h2h_tool(book_h2h)
h2h_tool(book_h2h_alloc alloc_count.cpp)
target_compile_definitions(book_h2h_alloc PRIVATE H2H_COUNT_ALLOC)

# The attribution plan's ablation arms (bench/predictions/2026-12-30-book-h2h-attribution-plan.md,
# exchange/ablate.h): one diagnostic binary per mask, off by default, built only by
# scripts/book_h2h_attr_job.sh on runners. Mask 0 is the base arm (the default code, plus the
# "ablate" key in its JSON); 31 is A1..A5 together.
option(EXCHANGE_H2H_ABLATE_BUILDS "Diagnostic ablation builds of book_h2h (offload only)" OFF)
if(EXCHANGE_H2H_ABLATE_BUILDS)
  foreach(mask 0 1 2 4 8 16 32 64 128 31)
    h2h_tool(book_h2h_ablate_${mask})
    target_compile_definitions(book_h2h_ablate_${mask} PRIVATE H2H_ABLATE=${mask} H2H_ABLATE_BUILD)
  endforeach()
endif()
