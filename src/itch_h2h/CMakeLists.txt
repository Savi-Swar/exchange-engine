# The ITCH head-to-head (bench/predictions/2026-12-30-itch-h2h.md): this repo's ITCH handler
# against CppTrader's order books on the same day file. One program per baseline (mm: the L3
# MarketManager; opt, agg: its two optimized L2 benchmarks), each with this repo's arm
# compiled in. The real programs build only when EXCHANGE_ITCH_H2H_CPPTRADER_DIR names a
# fetched copy with its modules in place (offload jobs only: scripts/itch_h2h_job.sh fetches
# every repository at a pinned commit and checks its sha256). Everywhere else the same
# sources build against the stand-ins in tests/itch_h2h_fake (tests/CMakeLists.txt).
set(EXCHANGE_ITCH_H2H_CPPTRADER_DIR "" CACHE PATH "CppTrader source root (offload jobs only)")
set(EXCHANGE_ITCH_H2H_CPPTRADER_COMMIT "" CACHE STRING "CppTrader commit, recorded in the JSON")

# itch_h2h_tool(<target> <mm|opt|agg>): the caller adds where trader/ and performance/ are.
function(itch_h2h_tool name variant)
  add_executable(${name} ${PROJECT_SOURCE_DIR}/src/itch_h2h/${variant}_main.cpp)
  itch_h2h_flags(${name})
endfunction()

# Recorded in every result JSON: both arms are compiled in this one target, so these are
# the flags of both.
function(itch_h2h_flags name)
  target_link_libraries(${name} PRIVATE itch)
  string(TOUPPER "${CMAKE_BUILD_TYPE}" cfg)
  set(ipo 0)
  if(CMAKE_INTERPROCEDURAL_OPTIMIZATION)
    set(ipo 1)
  endif()
  target_compile_definitions(${name} PRIVATE
    ITCH_H2H_BUILD_TYPE="${CMAKE_BUILD_TYPE}"
    ITCH_H2H_COMPILER="${CMAKE_CXX_COMPILER_ID} ${CMAKE_CXX_COMPILER_VERSION}"
    ITCH_H2H_CXX_FLAGS="${CMAKE_CXX_FLAGS}"
    ITCH_H2H_CXX_FLAGS_CONFIG="${CMAKE_CXX_FLAGS_${cfg}}"
    ITCH_H2H_IPO=${ipo})
  find_package(ZLIB QUIET)
  if(ZLIB_FOUND)
    target_compile_definitions(${name} PRIVATE ITCH_HAVE_ZLIB)
    # The system's zlib by path, not by the name ZLIB::ZLIB: CppTrader's modules carry a
    # zlib whose own CMake file defines a target of that name.
    target_include_directories(${name} SYSTEM PRIVATE ${ZLIB_INCLUDE_DIRS})
    target_link_libraries(${name} PRIVATE ${ZLIB_LIBRARIES})
  endif()
endfunction()

# The real library: its own CMake files set its flags in its own directory scope (C++23 with
# GNU extensions, -Wall -Werror, Release's -O3 -DNDEBUG), exactly as a stand-alone build of
# it would. CPPTRADER_MODULE leaves out its examples, benchmarks and tests. SYSTEM: its
# headers' warnings do not stop this repo's -Werror; code generation flags are untouched.
function(itch_h2h_real name)
  target_include_directories(${name} SYSTEM PRIVATE ${EXCHANGE_ITCH_H2H_CPPTRADER_DIR})
  target_link_libraries(${name} PRIVATE cpptrader cppbenchmark cpp-optparse)
  # Their headers and benchmark sources are written for the standard they build with.
  set_target_properties(${name} PROPERTIES CXX_STANDARD 23 CXX_EXTENSIONS ON)
  target_compile_definitions(${name} PRIVATE
    ITCH_H2H_CPPTRADER_COMMIT="${EXCHANGE_ITCH_H2H_CPPTRADER_COMMIT}")
endfunction()

if(EXCHANGE_ITCH_H2H_CPPTRADER_DIR)
  if(CMAKE_VERSION VERSION_LESS 3.25)
    message(FATAL_ERROR "EXCHANGE_ITCH_H2H_CPPTRADER_DIR needs CMake 3.25 (add_subdirectory SYSTEM)")
  endif()
  set(CPPTRADER_MODULE Y)
  add_subdirectory(${EXCHANGE_ITCH_H2H_CPPTRADER_DIR} ${CMAKE_BINARY_DIR}/cpptrader
    EXCLUDE_FROM_ALL SYSTEM)
  foreach(variant mm opt agg)
    itch_h2h_tool(itch_h2h_${variant} ${variant})
    itch_h2h_real(itch_h2h_${variant})
  endforeach()
endif()
