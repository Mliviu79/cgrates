#!/bin/bash
# The engine's own ceiling on the holder's real traffic: one holder run (prof.sh RECORD=1, host networking) records
# every engine call the holder makes; then, for each client count, a fresh Redis and engine get the calls straight:
# the account set-up in order, then the load side by side (each account's calls in order on one client). Prints
# calls/s, the engine's cores and CPU per call, and latency by method.
# usage: ./engine_ceiling.sh <label> [calls, default 1000]; REUSE=1 replays calls already recorded; WORKERS="1 4 16 64"; HOLDER_FLAGS as prof.sh.
set -u; cd "$(dirname "$0")"; label=$1; calls=${2:-1000}
export OTEL_SDK_DISABLED=true CGR_BILLING_ARCHIVE_URL='postgres://postgres:pg@127.0.0.1:25432/cgrates?sslmode=disable'
fx=run/prof-$label/engine-calls.jsonl
[ "${REUSE:-0}" = 1 ] && [ -s "$fx" ] || RECORD=1 HOSTNET=1 ./prof.sh "$label" "$calls" > "run/ceiling-$label-holder.log" 2>&1
[ -s "$fx" ] || { echo "no engine calls recorded"; exit 1; }
grep -E "whole load|cores used" "run/ceiling-$label-holder.log"
python3 - "$fx" <<'PY'
import collections, json, sys
c = collections.Counter(json.loads(l)["m"] for l in open(sys.argv[1]))
print("recorded:", ", ".join(f"{m} {n}" for m, n in c.most_common()))
PY
docker run -d --name cgrtp-pg --network host -e POSTGRES_PASSWORD=pg -e POSTGRES_DB=cgrates -e PGPORT=25432 postgres:17-alpine -c listen_addresses=127.0.0.1 >/dev/null
for i in $(seq 30); do docker exec cgrtp-pg pg_isready -U postgres -d cgrates >/dev/null 2>&1 && break; sleep 1; done; sleep 2
./bin/cgr-billing -prepare-stordb run/sql >/dev/null 2>&1 || { echo "prepare-stordb failed"; exit 1; }
for w in ${WORKERS:-1 4 16 64}; do
  docker rm -fv cgrtp-redis >/dev/null 2>&1
  docker run -d --name cgrtp-redis --network host redis:7-alpine redis-server --port 26379 --bind 127.0.0.1 --appendonly yes --appendfsync everysec >/dev/null
  sleep 1
  (./bin/cgr-engine -config_path=run/conf -logger='*stdout' > "run/ceiling-$label-engine-$w.log" 2>&1 &); sleep 4
  # the holder's money fence as it was (after the engine starts: it refuses a database with keys and no versions): the recorded calls carry its value
  python3 - "$fx" <<'PY' | while read -r k v; do docker exec cgrtp-redis redis-cli -p 26379 -n 10 SET "$k" "$v" >/dev/null; done
import json, sys
for l in open(sys.argv[1]):
    o = json.loads(l).get("p") or {}
    o = o.get("APIOpts") or {}
    if "*moneyFenceKey" in o:
        print(o["*moneyFenceKey"], o["*moneyFence"]); break
PY
  ./bin/load replay -engine-json 127.0.0.1:32012 -fixtures "$fx" -workers "$w"
  pkill -f "bin/cgr-engine -config_path=run/conf"; sleep 2
done
docker rm -fv cgrtp-redis cgrtp-pg >/dev/null 2>&1
echo "commit $(git rev-parse --short HEAD), $(nproc) cpu"
