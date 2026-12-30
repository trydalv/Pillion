#!/bin/sh
set -eu
start_sidecar() {
    ./sidecar "$1" &
    pid=$!
    trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
    retries=15
    until ./sidecar -action=probe "$1" 2>/dev/null; do
        kill -0 "$pid" && [ "$retries" -gt 0 ] || exit 1
        retries=$((retries - 1))
        sleep 1
    done
}
stop_sidecar() {
    kill -TERM "$pid"
    wait "$pid"
    trap - EXIT
}
native_client() {
    java -cp '/bench/lib/*' bench.Compatibility "$1"
}

start_sidecar local.json
bin/transfer-sample
./verify
stop_sidecar

# A separate seven-partition topic and one group across all catalog changes.
native_client old
start_sidecar fixtures/expanded.json
bin/transfer-sample --compat upgrade
native_client new
bin/transfer-sample --compat missing-pin
stop_sidecar
start_sidecar fixtures/original.json
bin/transfer-sample --compat old-pair
stop_sidecar
start_sidecar fixtures/expanded.json
bin/transfer-sample --compat rollback
bin/transfer-sample --compat resume
stop_sidecar
native_client verify

bin/transfer-sample --lifecycle
cp -R /artifact/. /results/
echo M4_SDK_OK
