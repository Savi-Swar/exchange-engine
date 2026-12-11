# Third-party archives the test build needs, by URL and SHA256, downloaded with
# retries into EXCHANGE_DEPS_CACHE (a directory). A cached archive whose hash
# matches is used as is, so CI's actions/cache and the Dockerfile's own layer
# mean a network blip cannot fail a build that already has it.
#
# In CMakeLists.txt: include(cmake/fetch_deps.cmake) then
#   exchange_fetch_dep(googletest <out-var>)  -> path of the verified archive
# Standalone (the Dockerfile's layer):
#   cmake -DEXCHANGE_DEPS_CACHE=/deps -DEXCHANGE_FETCH=googletest -P cmake/fetch_deps.cmake

set(EXCHANGE_DEP_googletest_URL
    "https://github.com/google/googletest/archive/refs/tags/v1.15.2.zip")
set(EXCHANGE_DEP_googletest_SHA256
    "f179ec217f9b3b3f3c6e8b02d3e7eda997b49e4ce26d6b235c9053bec9c0bf9f")
set(EXCHANGE_DEP_googletest_FILE "googletest-1.15.2.zip")

function(exchange_fetch_dep name out)
  set(url "${EXCHANGE_DEP_${name}_URL}")
  set(sha "${EXCHANGE_DEP_${name}_SHA256}")
  if(url STREQUAL "" OR sha STREQUAL "")
    message(FATAL_ERROR "exchange_fetch_dep: unknown dependency '${name}'")
  endif()
  set(dir "${EXCHANGE_DEPS_CACHE}")
  if(dir STREQUAL "")
    message(FATAL_ERROR "exchange_fetch_dep: EXCHANGE_DEPS_CACHE is not set")
  endif()
  file(MAKE_DIRECTORY "${dir}")
  set(dest "${dir}/${EXCHANGE_DEP_${name}_FILE}")
  if(EXISTS "${dest}")
    file(SHA256 "${dest}" have)
    if(have STREQUAL sha)
      set(${out} "${dest}" PARENT_SCOPE)
      return()
    endif()
    message(STATUS "${name}: cached archive has the wrong hash; downloading again")
    file(REMOVE "${dest}")
  endif()
  set(attempts 5)
  foreach(i RANGE 1 ${attempts})
    file(DOWNLOAD "${url}" "${dest}.part" STATUS st TLS_VERIFY ON INACTIVITY_TIMEOUT 60
         TIMEOUT 300)
    list(GET st 0 code)
    if(code EQUAL 0)
      file(SHA256 "${dest}.part" have)
      if(have STREQUAL sha)
        file(RENAME "${dest}.part" "${dest}")
        set(${out} "${dest}" PARENT_SCOPE)
        return()
      endif()
      set(st "hash ${have}, expected ${sha}")
    endif()
    file(REMOVE "${dest}.part")
    if(i LESS attempts)
      math(EXPR wait "${i} * 5")
      message(STATUS "${name}: download attempt ${i} of ${attempts} failed (${st}); retrying in ${wait} s")
      execute_process(COMMAND "${CMAKE_COMMAND}" -E sleep ${wait})
    endif()
  endforeach()
  message(FATAL_ERROR "${name}: download failed ${attempts} times (${st}): ${url}")
endfunction()

if(CMAKE_SCRIPT_MODE_FILE AND DEFINED EXCHANGE_FETCH)
  foreach(dep IN LISTS EXCHANGE_FETCH)
    exchange_fetch_dep(${dep} path)
    message(STATUS "${dep}: ${path}")
  endforeach()
endif()
