cmake_minimum_required(VERSION 3.16)
project(p2p_file_sharing CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()

set(CMAKE_CXX_FLAGS_RELEASE "-O2")
add_compile_options(-Wall -Wextra)

find_package(Threads REQUIRED)

add_library(common STATIC
  src/common/sha1.cpp
  src/common/crypto.cpp
)
target_include_directories(common PUBLIC src/common)
target_link_libraries(common PUBLIC Threads::Threads)

add_executable(tracker
  src/tracker/tracker.cpp
)
target_link_libraries(tracker PRIVATE common Threads::Threads)

add_executable(client
  src/client/client.cpp
)
target_link_libraries(client PRIVATE common Threads::Threads)

# Binaries land in build/bin so `build/tracker` and `build/client` from the
# old Makefile layout don't linger as stale, confusing artifacts.
set_target_properties(tracker client PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)
