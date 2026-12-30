cmake_minimum_required(VERSION 3.20)

project(coro_http_reactor VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

add_library(coro_http INTERFACE)
target_include_directories(coro_http INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/include)

find_package(Threads REQUIRED)
target_link_libraries(coro_http INTERFACE Threads::Threads)
if(WIN32)
    target_link_libraries(coro_http INTERFACE ws2_32)
endif()

enable_testing()
add_executable(coro_http_test tests/coro_http_test.cpp)
target_link_libraries(coro_http_test PRIVATE coro_http)

if(MSVC)
    target_compile_options(coro_http_test PRIVATE /W4 /WX /permissive- /EHsc)
else()
    target_compile_options(coro_http_test PRIVATE -Wall -Wextra -Wpedantic -Werror)
endif()

add_test(NAME coro_http_test COMMAND coro_http_test)
