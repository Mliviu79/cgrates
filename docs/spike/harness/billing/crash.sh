#!/bin/bash
# crash.sh <last seq> <kills>: while the holder applies, kills Redis hard at random points and restarts it from its
# append-only file; prints for each kill the applied position just before it and the one Redis recovered.
cd "$(dirname "$0")"; last=$1; kills=${2:-4}
for k in $(seq 1 "$kills"); do
  at=$(( last * (10 + (k - 1) * 80 / kills + RANDOM % (60 / kills)) / 100 ))
  until p=$(./bin/billload pos) && [ "$p" != down ] && [ "$p" -ge "$at" ]; do sleep 0.2; done
  sleep "0.$(( RANDOM % 10 ))"
  before=$(./bin/billload pos); docker kill cgrbill-redis >/dev/null; t=$(date -u +%T.%3N)
  sleep 2; docker start cgrbill-redis >/dev/null
  until after=$(./bin/billload pos) && [ "$after" != down ]; do sleep 0.2; done
  echo "kill $k at $t: position before $before, recovered $after, replay $(( before - after )) messages"
done
