cmake_minimum_required(VERSION 3.13)
project(udp_wrapper C)

set(CMAKE_C_STANDARD 99)
set(CMAKE_C_STANDARD_REQUIRED ON)

option(UDP_WRAPPER_THREAD_SAFE "Protect shared state with a mutex" ON)
option(UDP_WRAPPER_SIMULATION  "Compile in loss/latency simulation hooks" ON)
set(UDP_WRAPPER_MAX_DATAGRAM 1432 CACHE STRING "Maximum datagram size in bytes")

add_library(udp_wrapper STATIC src/udp_wrapper.c)
target_include_directories(udp_wrapper PUBLIC include)
target_compile_definitions(udp_wrapper PUBLIC
    UDP_WRAPPER_THREAD_SAFE=$<BOOL:${UDP_WRAPPER_THREAD_SAFE}>
    UDP_WRAPPER_SIMULATION=$<BOOL:${UDP_WRAPPER_SIMULATION}>
    UDP_WRAPPER_MAX_DATAGRAM=${UDP_WRAPPER_MAX_DATAGRAM})

# Link libraries per platform:
#   Windows : ws2_32 (Winsock). The MSVC/MinGW runtime provides the rest.
#   Linux   : pthread (when thread-safe) and libm (the test uses math.h).
if(WIN32)
    target_link_libraries(udp_wrapper PUBLIC ws2_32)
elseif(UDP_WRAPPER_THREAD_SAFE)
    find_package(Threads REQUIRED)
    target_link_libraries(udp_wrapper PUBLIC Threads::Threads)
endif()

enable_testing()
add_executable(test_udp_wrapper tests/test_udp_wrapper.c)
target_link_libraries(test_udp_wrapper PRIVATE udp_wrapper)
if(NOT WIN32)
    target_link_libraries(test_udp_wrapper PRIVATE m)
endif()
add_test(NAME udp_wrapper COMMAND test_udp_wrapper)
