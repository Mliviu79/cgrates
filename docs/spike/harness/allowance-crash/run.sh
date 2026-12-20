#!/bin/bash
# run.sh <engine binary> [kills] [calls]: an engine killed with -9 <kills> times while calls run debits with allowance
# steps against it, restarted each time; the calls retry until answered, and the end state must be exact.
# Uses Redis db 13 on 127.0.0.1:6379 (flushed) and ports 2112-2113, 2115 (msgpack-rpc), 2180.
set -e
cd "$(dirname "$0")"; eng=$1; kills=${2:-4}; calls=${3:-2000}
here=$(pwd); log=/tmp/allowance-crash; mkdir -p $log
redis-cli -n 13 flushdb >/dev/null
start(){ "$eng" -config_path "$here" -logger "*stdout" >>$log/engine.log 2>&1 & echo $! > $log/engine.pid
  until (echo > /dev/tcp/127.0.0.1/2112) 2>/dev/null; do sleep 0.1; done; }
stop(){ kill -9 "$(cat $log/engine.pid)" 2>/dev/null || true; wait "$(cat $log/engine.pid)" 2>/dev/null || true; }
trap stop EXIT
go build -o $log/allowancecrash .
start
$log/allowancecrash setup
$log/allowancecrash -calls "$calls" load & loader=$!
for k in $(seq 1 "$kills"); do
  sleep "$(( 1 + RANDOM % 3 )).$(( RANDOM % 10 ))"
  kill -0 $loader 2>/dev/null || break
  kill -9 "$(cat $log/engine.pid)"; echo "kill $k at $(date -u +%T.%3N)"; sleep 0.5; start
done
wait $loader
$log/allowancecrash -calls "$calls" check
