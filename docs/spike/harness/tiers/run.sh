#!/bin/bash
# run.sh <engine binary> [seconds per run] [calls list]: the tier pricing gate. Starts its OWN redis-server on
# REDIS_PORT (default 6390, AOF everysec, data in /tmp/tiers; never the dev 6379) and an engine on ports 2412-2413,
# 2480, then runs both modes (engine-priced, optimistic) at each number of calls at once, on one shared accumulator
# and on an account each. Both are stopped at the end. Results: /tmp/tiers/results.txt.
set -e
cd "$(dirname "$0")"; eng=$1; secs=${2:-10}; list=${3:-"1 10 100 1000"}
port=${REDIS_PORT:-6390}; here=$(pwd); dir=/tmp/tiers
[ "$port" = 6379 ] && { echo "refusing the dev Redis on 6379"; exit 1; }
rm -rf $dir; mkdir -p $dir/conf $dir/redis
sed "s/REDIS_PORT/$port/" engine.json > $dir/conf/engine.json
redis-server --port "$port" --dir $dir/redis --appendonly yes --appendfsync everysec --save "" --daemonize yes \
  --pidfile $dir/redis.pid --logfile $dir/redis.log
until redis-cli -p "$port" ping >/dev/null 2>&1; do sleep 0.1; done
"$eng" -config_path $dir/conf -logger "*stdout" >$dir/engine.log 2>&1 & echo $! > $dir/engine.pid
stop(){ kill "$(cat $dir/engine.pid)" 2>/dev/null || true; redis-cli -p "$port" shutdown nosave >/dev/null 2>&1 || true; }
trap stop EXIT
until (echo > /dev/tcp/127.0.0.1/2413) 2>/dev/null; do sleep 0.1; done
go build -o $dir/tiers .
cmds(){ redis-cli -p "$port" info commandstats | awk -F'[=,:]' '/^cmdstat/{s+=$3} END{print s}'; }
for topo in true false; do
  for calls in $list; do
    for mode in engine optimistic; do
      c0=$(cmds)
      line=$($dir/tiers -mode $mode -calls "$calls" -shared=$topo -duration "${secs}s" \
        -engine-pid "$(cat $dir/engine.pid)" run)
      c1=$(cmds)
      n=$(echo "$line" | sed -n 's/.*commits\/s=\([0-9]*\).*/\1/p')
      echo "$line redisCmds/commit=$(awk -v a="$c0" -v b="$c1" -v n="$n" -v s="$secs" 'BEGIN{if(n>0)printf "%.2f",(b-a)/(n*s); else print 0}')" \
        | tee -a $dir/results.txt
    done
  done
done
