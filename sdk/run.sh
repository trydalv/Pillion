#!/bin/sh
set -eu
./sidecar local.json &
pid=$!
trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
bin/transfer-sample
./verify
kill -TERM "$pid"
wait "$pid"
trap - EXIT
bin/transfer-sample --lifecycle
cp -R /artifact/. /results/
echo M4_SDK_OK
