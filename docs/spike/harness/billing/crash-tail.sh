#!/bin/bash
# crash-tail.sh <last seq> <kills> [lag seconds]: emulates a host crash under appendfsync everysec. A process kill
# loses nothing (written data is in the OS page cache), so after each kill the append-only file is cut back to the
# size it had <lag> seconds earlier: everything written in that last stretch is lost, as after a power cut.
cd "$(dirname "$0")"; last=$1; kills=${2:-4}; lag=${3:-1}
# the file Redis appends to is the manifest's last incremental file; a restart or a rewrite can start a new one
aof(){ echo "run/redis/appendonlydir/$(awk '$NF == "i" { f = $2 } END { print f }' run/redis/appendonlydir/*.manifest)"; }
( while true; do f=$(aof); echo "$(date +%s%3N) $(stat -c %s "$f") $f"; sleep 0.1; done ) > run/aofsize.log & sampler=$!
trap 'kill $sampler' EXIT
for k in $(seq 1 "$kills"); do
  at=$(( last * (10 + (k - 1) * 80 / kills + RANDOM % (60 / kills)) / 100 ))
  until p=$(./bin/billload pos) && [ "$p" != down ] && [ "$p" -ge "$at" ]; do sleep 0.2; done
  sleep "0.$(( RANDOM % 10 ))"
  before=$(./bin/billload pos); docker kill cgrbill-redis >/dev/null; now=$(date +%s%3N); t=$(date -u +%T.%3N)
  f=$(aof); full=$(stat -c %s "$f")
  # the file's size lag seconds ago; a file started since then is cut to nothing (all of it is in the lost stretch)
  keep=$(awk -v c=$(( now - lag * 1000 )) -v f="$f" '$1 <= c && $3 == f { s = $2 } END { print s + 0 }' run/aofsize.log)
  [ "$keep" -gt "$full" ] && keep=$full
  truncate -s "$keep" "$f"
  docker start cgrbill-redis >/dev/null
  until after=$(./bin/billload pos) && [ "$after" != down ]; do sleep 0.2; done
  echo "kill $k at $t: position before $before, recovered $after, replay $(( before - after )) messages; AOF cut from $full to $keep bytes"
done
