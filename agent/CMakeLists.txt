cmake_minimum_required(VERSION 3.25)
project(eventflow_agent LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)  # lets editors and clang-tidy see the exact compile flags

# e.g. -DEVENTFLOW_SANITIZE=address,undefined  or  -DEVENTFLOW_SANITIZE=thread
set(EVENTFLOW_SANITIZE "" CACHE STRING "Comma-separated sanitizers to build with")
if(EVENTFLOW_SANITIZE)
  # -fno-sanitize-recover makes any finding abort, so it fails the test instead of only printing a warning.
  add_compile_options(-fsanitize=${EVENTFLOW_SANITIZE} -fno-sanitize-recover=all -fno-omit-frame-pointer)
  add_link_options(-fsanitize=${EVENTFLOW_SANITIZE})
endif()

set(EVENTFLOW_WARNINGS -Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion -Werror)

find_package(Threads REQUIRED)

add_library(eventflow_spool
  src/admitter.cc
  src/crc32c.cc
  src/event.cc
  src/file_util.cc
  src/record.cc
  src/segment.cc
  src/spool.cc
  src/sys.cc
)
target_include_directories(eventflow_spool PUBLIC src)
target_compile_options(eventflow_spool PRIVATE ${EVENTFLOW_WARNINGS})
target_link_libraries(eventflow_spool PUBLIC Threads::Threads)

# --- Tests -----------------------------------------------------------------------------------------------------
include(FetchContent)
FetchContent_Declare(googletest
  URL https://github.com/google/googletest/releases/download/v1.15.2/googletest-1.15.2.tar.gz
  URL_HASH SHA256=7b42b4d6ed48810c5362c265a17faebe90dc2373c885e5216439d37927f02926
  DOWNLOAD_EXTRACT_TIMESTAMP TRUE
  SYSTEM  # our -Werror flags don't apply to GoogleTest's own headers
)
set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

enable_testing()
add_executable(spool_tests
  tests/admitter_test.cc
  tests/crash_test.cc
  tests/crc32c_test.cc
  tests/event_test.cc
  tests/record_test.cc
  tests/segment_test.cc
  tests/spool_test.cc
)
target_link_libraries(spool_tests PRIVATE eventflow_spool GTest::gtest_main)
target_compile_options(spool_tests PRIVATE ${EVENTFLOW_WARNINGS})

include(GoogleTest)
gtest_discover_tests(spool_tests)
