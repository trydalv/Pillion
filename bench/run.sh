#!/bin/sh
set -eu
export COUNT=${COUNT:-10000} SIZE=${SIZE:-256} BATCH=${BATCH:-64}
./fixture -count "$COUNT" -size "$SIZE" > /tmp/events.bin
case "$1" in
  worker|loop|franz|confluent|franz-direct|confluent-direct) ./loop "${1%-direct}" & export GO_BENCH_PID=$! ;;
  native|load) ;;
  *) echo 'expected loop, native, franz or confluent' >&2; exit 2 ;;
esac
exec bin/m1 "$1"
