#!/bin/sh
set -eu
export COUNT=${COUNT:-10000} SIZE=${SIZE:-256} BATCH=${BATCH:-64}
./fixture -count "$COUNT" -size "$SIZE" > /tmp/events.bin
case "$1" in
  loop) ./loop & ;;
  native) ;;
  *) echo 'expected loop or native' >&2; exit 2 ;;
esac
exec bin/m1 "$1"
