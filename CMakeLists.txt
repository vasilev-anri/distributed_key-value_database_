cmake_minimum_required(VERSION 3.25)
project(k_v_db LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

# ─────────────────────────── Sanitizers ───────────────────────────
# Before any target, so it applies to everything below.
option(KVDB_SANITIZE "Build with AddressSanitizer + UBSan" OFF)

if(KVDB_SANITIZE)
    add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
endif()

# ─────────────────────────── Dependencies ─────────────────────────
find_package(Threads REQUIRED)

find_package(PkgConfig REQUIRED)
pkg_check_modules(OPENDHT REQUIRED IMPORTED_TARGET opendht)

# ─────────────────────────── Engine core ──────────────────────────
# All engine code, compiled once; every executable links this.
add_library(kvdb_core STATIC
        src/reactor/reactor.cpp
        src/handlers/udp_handler.cpp
        src/handlers/tcp_listener.cpp
        src/handlers/tcp_connection.cpp
        src/handlers/timer_queue.cpp
        src/handlers/mailbox.cpp
        src/handlers/signal_handler.cpp
        src/dht/dht_node.cpp
        src/protocol/codec.cpp
        src/node/request_handler.cpp
        src/node/router.cpp
        src/node/replicator.cpp
        src/node/status_service.cpp
        src/cluster/membership.cpp
        src/cluster/peer_session.cpp
        src/cluster/peer_manager.cpp
)

target_include_directories(kvdb_core PUBLIC
        ${CMAKE_SOURCE_DIR}/src
)

target_compile_options(kvdb_core PUBLIC
        -Wall -Wextra -Wpedantic
)

target_link_libraries(kvdb_core PUBLIC
        Threads::Threads
        PkgConfig::OPENDHT
)

# ─────────────────────────── Main executable (the node) ───────────
add_executable(k_v_db
        main.cpp
)

target_link_libraries(k_v_db PRIVATE kvdb_core)

# ─────────────────────────── Tools ────────────────────────────────
# Command-line client
add_executable(kvcli
        tools/kvcli.cpp
)

target_link_libraries(kvcli PRIVATE kvdb_core)

# Foundation demo: echo servers, timers, mailbox, outbound connects
add_executable(engine_demo
        tools/engine_demo.cpp
)

target_link_libraries(engine_demo PRIVATE kvdb_core)

# OpenDHT discovery test with several processes
add_executable(dht_spike
        tools/dht_spike.cpp
)

target_link_libraries(dht_spike PRIVATE kvdb_core)

# ─────────────────────────── GoogleTest ────────────────────────────
include(CTest)
if(BUILD_TESTING)
    find_package(GTest CONFIG QUIET)
    if(NOT GTest_FOUND)
        include(FetchContent)

        FetchContent_Declare(
                googletest
                GIT_REPOSITORY https://github.com/google/googletest.git
                GIT_TAG v1.17.0
        )

        FetchContent_MakeAvailable(googletest)
    endif()

    # ─────────────────────────── Unit tests ───────────────────────────
    enable_testing()

    add_executable(unit_tests
            tests/unique_fd_test.cpp
            tests/protocol_test.cpp
            tests/kv_store_test.cpp
            tests/request_handler_test.cpp
            tests/membership_test.cpp
            tests/router_test.cpp
            tests/peer_session_test.cpp
            tests/response_cache_test.cpp
            tests/tcp_connection_test.cpp
            tests/status_service_test.cpp
    )

    target_link_libraries(unit_tests PRIVATE
            kvdb_core
            GTest::gtest_main
    )

    include(GoogleTest)
    gtest_discover_tests(unit_tests)
endif()
