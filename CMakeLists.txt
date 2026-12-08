cmake_minimum_required(VERSION 3.15)
project(OrderBookReconstructor)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ---------------------------------------------------------------------
# ThreadSanitizer build type (-DCMAKE_BUILD_TYPE=TSan). Defined before the
# dependencies are fetched so simdjson and gtest are instrumented too.
# ---------------------------------------------------------------------
if (CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    set(CMAKE_CXX_FLAGS_TSAN "-fsanitize=thread -g -O1 -fno-omit-frame-pointer")
    set(CMAKE_C_FLAGS_TSAN "-fsanitize=thread -g -O1 -fno-omit-frame-pointer")
    set(CMAKE_EXE_LINKER_FLAGS_TSAN "-fsanitize=thread")
    if (CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
        # Boost.Asio uses atomic_thread_fence, which TSan cannot model.
        string(APPEND CMAKE_CXX_FLAGS_TSAN " -Wno-tsan")
    endif()
endif()

# ---------------------------------------------------------------------
# 1. Fetch dependencies
# ---------------------------------------------------------------------
include(FetchContent)

# ---- Google Test ----
FetchContent_Declare(
    googletest
    GIT_REPOSITORY https://github.com/google/googletest.git
    GIT_TAG release-1.12.1
)

# ---- simdjson ----
FetchContent_Declare(
    simdjson
    GIT_REPOSITORY https://github.com/simdjson/simdjson.git
    GIT_TAG v3.13.0   # >= 3.10 needed for Clang 19+ (Apple clang on macOS)
)

# Disable simdjson tests/examples to speed up build
set(SIMDJSON_BUILD_TESTS OFF CACHE BOOL "" FORCE)
set(SIMDJSON_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)

# Make both available
FetchContent_MakeAvailable(googletest simdjson)

# ---------------------------------------------------------------------
# 2. Find Boost and OpenSSL
# ---------------------------------------------------------------------
find_package(Boost REQUIRED)

# find_library(BOOST_SYSTEM_LIBRARY NAMES boost_system REQUIRED)

find_package(OpenSSL REQUIRED)
find_package(Threads REQUIRED)

# ---------------------------------------------------------------------
# 3. Include Directories
# ---------------------------------------------------------------------
include_directories(include)
include_directories(${Boost_INCLUDE_DIRS})
# simdjson include is handled automatically by FetchContent

# ---------------------------------------------------------------------
# 4. Source Files
# ---------------------------------------------------------------------
set(SOURCES
    src/main.cpp
    src/orderbook/orderbook.cpp
    src/networking/rest_client.cpp
    src/networking/websocket_client.cpp
    src/engine/symbol_engine.cpp
    src/engine/shard.cpp
    src/engine/rest_snapshot_worker.cpp
    src/engine/snapshot_parser.cpp
    src/engine/validator.cpp
    src/engine/diff_history_buffer.cpp
    src/engine/apply_delta.cpp
    src/engine/comparebooks.cpp
    src/engine/delta_parser.cpp
    src/engine/shadow_book.cpp
    src/utils/price_parser.cpp
)


# # In CMakeLists.txt, after project() and before add_executable()
# if (CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
#     set(TSAN_FLAGS "-fsanitize=thread -g -O1 -fno-omit-frame-pointer")
#     set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${TSAN_FLAGS}")
#     set(CMAKE_EXE_LINKER_FLAGS "${CMAKE_EXE_LINKER_FLAGS} -fsanitize=thread")
# endif()



# ---------------------------------------------------------------------
# 5. Main Executable
# ---------------------------------------------------------------------
add_executable(orderbook_demo ${SOURCES})

target_link_libraries(orderbook_demo
    Boost::headers
    OpenSSL::SSL        # imported targets also carry the include dir
    OpenSSL::Crypto     # (needed for keg-only Homebrew openssl@3)
    simdjson::simdjson
    Threads::Threads
)

# ---------------------------------------------------------------------
# 6. Compiler Flags
# ---------------------------------------------------------------------
if(CMAKE_BUILD_TYPE STREQUAL "Release")
    target_compile_options(orderbook_demo PRIVATE -O3)
endif()
target_compile_options(orderbook_demo PRIVATE -Wall -Wextra)

# ---------------------------------------------------------------------
# 6b. Latency benchmark + capture tool (see benchmarks/README.md)
# ---------------------------------------------------------------------
add_executable(capture_depth
    benchmarks/capture_depth.cpp
    src/networking/websocket_client.cpp
)
target_link_libraries(capture_depth OpenSSL::SSL OpenSSL::Crypto Threads::Threads)

add_executable(bench_latency
    benchmarks/bench_latency.cpp
    src/engine/delta_parser.cpp
    src/engine/apply_delta.cpp
    src/engine/diff_history_buffer.cpp
    src/engine/shadow_book.cpp
    src/orderbook/orderbook.cpp
    src/utils/price_parser.cpp
)
target_link_libraries(bench_latency simdjson::simdjson Threads::Threads)
target_compile_options(bench_latency PRIVATE -O3)

add_executable(mem_probe
    benchmarks/mem_probe.cpp
    src/engine/delta_parser.cpp
    src/engine/apply_delta.cpp
    src/engine/snapshot_parser.cpp
    src/orderbook/orderbook.cpp
    src/utils/price_parser.cpp
)
target_link_libraries(mem_probe simdjson::simdjson)
target_compile_options(mem_probe PRIVATE -O3)

add_executable(bench_throughput
    benchmarks/bench_throughput.cpp
    src/engine/symbol_engine.cpp
    src/engine/shard.cpp
    src/engine/snapshot_parser.cpp
    src/engine/delta_parser.cpp
    src/engine/apply_delta.cpp
    src/engine/diff_history_buffer.cpp
    src/orderbook/orderbook.cpp
    src/utils/price_parser.cpp
)
target_link_libraries(bench_throughput simdjson::simdjson Threads::Threads)
target_compile_options(bench_throughput PRIVATE -O3)

# ---------------------------------------------------------------------
# 7. Windows-specific
# ---------------------------------------------------------------------
if(WIN32)
    target_link_libraries(orderbook_demo ws2_32 crypt32)
endif()

# ---------------------------------------------------------------------
# 8. Unit Tests
# ---------------------------------------------------------------------
enable_testing()
include(GoogleTest)

# ---- test_shard: symbol sharding, network-free (replays benchmarks/data) ----
add_executable(test_shard
    tests/test_shard.cpp
    src/engine/symbol_engine.cpp
    src/engine/shard.cpp
    src/engine/snapshot_parser.cpp
    src/engine/delta_parser.cpp
    src/engine/apply_delta.cpp
    src/engine/diff_history_buffer.cpp
    src/orderbook/orderbook.cpp
    src/utils/price_parser.cpp
)
target_link_libraries(test_shard GTest::gtest_main simdjson::simdjson Threads::Threads)
target_compile_definitions(test_shard PRIVATE TEST_DATA_DIR="${PROJECT_SOURCE_DIR}/benchmarks/data")
target_compile_options(test_shard PRIVATE -Wall -Wextra)
gtest_discover_tests(test_shard DISCOVERY_TIMEOUT 60)

# Older unit tests below predate the current book API (see updates.md).

# # ---- test_price_parser ----
# add_executable(test_price_parser
#     tests/test_price_parser.cpp
#     src/utils/price_parser.cpp
# )

# target_include_directories(test_price_parser PRIVATE
#     ${PROJECT_SOURCE_DIR}/include
# )

# target_link_libraries(test_price_parser
#     GTest::gtest_main
# )

# # ---- Discover tests with CTest ----
# include(GoogleTest)
# gtest_discover_tests(test_price_parser)

# # ------ test side_book --------
# add_executable(test_sidebook
#     tests/test_sidebook.cpp
#     src/orderbook/orderbook.cpp
#     include/orderbook/side_book.hpp
#     src/utils/price_parser.cpp
# )

# target_include_directories(test_sidebook PRIVATE
#     ${PROJECT_SOURCE_DIR}/include
# )

# target_link_libraries(test_sidebook
#     GTest::gtest_main
# )

# gtest_discover_tests(test_sidebook)

# # ---- test_diffhistory ----
# add_executable(test_diffhistory
#     tests/test_diffhistory.cpp
#     src/engine/diff_history_buffer.cpp
# )

# target_include_directories(test_diffhistory PRIVATE
#     ${PROJECT_SOURCE_DIR}/include
# )

# target_link_libraries(test_diffhistory
#     GTest::gtest_main
# )

# gtest_discover_tests(test_diffhistory)

# # ---- test_orderbook ----
# add_executable(test_orderbook
#     tests/test_orderbook.cpp
#     src/orderbook/orderbook.cpp
# )

# target_include_directories(test_orderbook PRIVATE
#     ${PROJECT_SOURCE_DIR}/include
# )

# target_link_libraries(test_orderbook
#     GTest::gtest_main
# )

# gtest_discover_tests(test_orderbook)

# # ---- test_applydelta ----
# add_executable(test_applydelta
#     tests/test_applydelta.cpp
#     src/orderbook/orderbook.cpp
#     src/engine/apply_delta.cpp          # <-- only these two
# )

# target_include_directories(test_applydelta PRIVATE
#     ${PROJECT_SOURCE_DIR}/include
# )

# target_link_libraries(test_applydelta
#     GTest::gtest_main
# )

# gtest_discover_tests(test_applydelta)

# # ---- test_comparebooks ----
# add_executable(test_comparebooks
#     tests/test_comparebooks.cpp
#     src/engine/comparebooks.cpp          # the implementation
#     src/orderbook/orderbook.cpp          # OrderBook is needed to build the book
# )

# target_include_directories(test_comparebooks PRIVATE
#     ${PROJECT_SOURCE_DIR}/include
# )

# target_link_libraries(test_comparebooks
#     GTest::gtest_main
# )

# gtest_discover_tests(test_comparebooks)


# ---------------------------------------------------------------------
# 9. Thread Sanitiser
# ---------------------------------------------------------------------





# ---------------------------------------------------------------------
# 10. Configuration Summary
# ---------------------------------------------------------------------
message(STATUS "==========================================")
message(STATUS "OrderBookReconstructor Configuration:")
message(STATUS "  Boost version: ${Boost_VERSION}")
message(STATUS "  OpenSSL version: ${OPENSSL_VERSION}")
message(STATUS "  simdjson built from source")
message(STATUS "  Google Test included")
message(STATUS "  Build type: ${CMAKE_BUILD_TYPE}")
message(STATUS "==========================================")