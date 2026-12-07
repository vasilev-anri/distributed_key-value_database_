#!/usr/bin/env bash
# Isolated protocol verification. Does not start or stop existing database nodes.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p build/interop
${CXX:-g++} -std=c++23 -O1 -I../src tools/protocol_fixture.cpp \
    ../src/protocol/codec.cpp ../src/node/request_handler.cpp \
    ../src/node/status_service.cpp ../src/cluster/membership.cpp \
    -o build/interop/protocol-fixture
: >build/interop/port.txt
build/interop/protocol-fixture >build/interop/port.txt &
fixture_pid=$!
trap 'kill "$fixture_pid" 2>/dev/null || true; wait "$fixture_pid" 2>/dev/null || true' EXIT
for i in {1..50}; do
    if [[ -s build/interop/port.txt ]]; then break; fi
    sleep 0.1
done
export KVDB_TEST_PORT
KVDB_TEST_PORT=$(head -1 build/interop/port.txt)
[[ "$KVDB_TEST_PORT" =~ ^[0-9]+$ ]] || { echo 'The fixture did not start.'; exit 1; }
./gradlew test --rerun-tasks --console plain
