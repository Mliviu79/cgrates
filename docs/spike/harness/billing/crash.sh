#!/bin/bash
# crash.sh <last seq> <kills>: while the holder applies, kills a process hard at random points and lets it come back;
# prints for each kill the applied position just before it and the one recovered. KILL picks what is killed:
# redis (default: docker kill, restarted from its append-only file), holder (kill -9 of cgr-billing, restarted by
# holder.sh) or engine (kill -9 of cgr-engine, restarted by engine.sh).
cd "$(dirname "$0")"; last=$1; kills=${2:-4}; target=${KILL:-redis}
for k in $(seq 1 "$kills"); do
  at=$(( last * (10 + (k - 1) * 80 / kills + RANDOM % (60 / kills)) / 100 ))
  until p=$(./bin/billload pos) && [ "$p" != down ] && [ "$p" -ge "$at" ]; do sleep 0.2; done
  sleep "0.$(( RANDOM % 10 ))"
  before=$(./bin/billload pos); t=$(date -u +%T.%3N)
  case $target in
    redis) docker kill cgrbill-redis >/dev/null; sleep 2; docker start cgrbill-redis >/dev/null ;;
    holder) pkill -9 -x cgr-billing ;;
    engine) pkill -9 -x cgr-engine ;;
    *) echo "KILL=$target: redis, holder or engine"; exit 1 ;;
  esac
  until after=$(./bin/billload pos) && [ "$after" != down ]; do sleep 0.2; done
  echo "kill $k ($target) at $t: position before $before, recovered $after, replay $(( before - after )) messages"
done
