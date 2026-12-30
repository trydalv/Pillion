#!/bin/sh
set -eu
# Separate processes, topics and groups for the two paths.
for arm in "$@"; do
    case "$arm" in
        sdk)
            sed -e 's/m3-transfers/perf-sdk/g' -e 's/local-ledger/group-sdk/g' \
                -e "s/\"partition\"/\"$ORDERING\"/" local.json > worker.json
            ./sidecar worker.json &
            pid=$!
            trap 'kill "$pid" 2>/dev/null || true; wait "$pid" || true' EXIT
            retries=15
            until ./sidecar -action=probe worker.json 2>/dev/null; do
                kill -0 "$pid" && [ "$retries" -gt 0 ] || exit 1
                retries=$((retries - 1))
                sleep 1
            done
            ENGINE_PID="$pid" bin/worker-bench sdk
            kill -TERM "$pid"
            wait "$pid"
            trap - EXIT
            ;;
        native) bin/worker-bench native ;;
        *) exit 2 ;;
    esac
done
