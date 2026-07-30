cmake_minimum_required(VERSION 3.20)

project(rrs_load_client LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

find_package(Threads REQUIRED)

add_executable(rrs_load_client
    src/main.cpp
    src/SnapshotValidator.cpp
)

target_link_libraries(rrs_load_client PRIVATE Threads::Threads)

if (MSVC)
    target_compile_options(rrs_load_client PRIVATE /W4)
else()
    target_compile_options(rrs_load_client PRIVATE -Wall -Wextra -Wpedantic)
endif()
