#!/bin/bash
# Throughput benchmark of cgr-engine + cgr-billing on this host, in throwaway containers named cgrtp-* on their own
# ports (Redis 26379, NATS 24222, Postgres 25432, engine 32012/32013/32080). Results in run/results.txt.
# usage: ./bench.sh [calls per holder run, default 500]
set -u; cd "$(dirname "$0")"; here=$PWD; root=$(cd ../../../.. && pwd); calls=${1:-500}
mkdir -p bin run run/sql run/conf
CGO_ENABLED=0 go -C "$root" build -o "$here/bin/cgr-engine" ./cmd/cgr-engine
CGO_ENABLED=0 go -C "$root" build -o "$here/bin/cgr-billing" ./cmd/cgr-billing
CGO_ENABLED=0 go -C "$root" build -o "$here/bin/enginebench" ./docs/spike/harness/throughput/enginebench
CGO_ENABLED=0 go -C load build -o ../bin/load .
cp "$root"/data/storage/postgres/create_cdrs_tables.sql "$root"/data/storage/postgres/create_tariffplan_tables.sql \
  "$root"/billing/engine/postgres.sql run/sql/
out=run/results.txt; : > $out
log(){ echo "$*" | tee -a $out; }
export OTEL_SDK_DISABLED=true OTEL_METRICS_EXPORTER=none OTEL_TRACES_EXPORTER=none OTEL_LOGS_EXPORTER=none
export CGR_BILLING_ARCHIVE_URL='postgres://postgres:pg@127.0.0.1:25432/cgrates?sslmode=disable'
stop(){ pkill -f "bin/cgr-billing -nats nats://127.0.0.1:24222"; pkill -f "bin/cgr-engine -config_path=run/conf"; pkill -f "bin/load prices"; sleep 2; }
fresh(){ # name store_cdrs
  stop; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1
  docker run -d --name cgrtp-redis -p 127.0.0.1:26379:6379 redis:7-alpine redis-server --appendonly yes --appendfsync everysec >/dev/null
  docker run -d --name cgrtp-nats -p 127.0.0.1:24222:4222 nats:2.12.2-alpine3.22 -js -sd /data >/dev/null
  docker run -d --name cgrtp-pg -p 127.0.0.1:25432:5432 -e POSTGRES_PASSWORD=pg -e POSTGRES_DB=cgrates postgres:17-alpine >/dev/null
  for i in $(seq 30); do docker exec cgrtp-pg pg_isready -U postgres -d cgrates >/dev/null 2>&1 && break; sleep 1; done; sleep 2
  ./bin/cgr-billing -prepare-stordb run/sql >/dev/null 2>&1 || { log "prepare-stordb failed"; exit 1; }
  sed "s/\"store_cdrs\": true/\"store_cdrs\": $2/" engine.json > run/conf/cgrates.json
  (./bin/cgr-engine -config_path=run/conf -logger='*stdout' > run/engine-$1.log 2>&1 &); sleep 4
  ./bin/load setup >/dev/null && (./bin/load prices > run/prices.log 2>&1 &)
  (./bin/cgr-billing -nats nats://127.0.0.1:24222 -engine 127.0.0.1:32013 -redis 127.0.0.1:26379 -redis-db 10 -name throughput \
    > run/holder-$1.log 2>&1 &); sleep 3
}
holder_run(){ # name store_cdrs
  fresh "$1" "$2"
  log "$1: $(./bin/load rtt)"
  ./bin/load accounts -accounts 1000; sleep 10
  docker exec cgrtp-redis redis-cli info commandstats > run/cs0-$1.txt
  ./bin/load calls -accounts 1000 -calls $calls >/dev/null
  ./bin/load watch $((2000 + calls*24)) > run/watch-$1.log 2>&1
  docker exec cgrtp-redis redis-cli info commandstats > run/cs1-$1.txt
  log "holder $1 (store_cdrs=$2, $calls calls x 24 msgs): $(tail -1 run/watch-$1.log)"
  log "  rated records in Postgres: $(docker exec cgrtp-pg psql -U postgres -d cgrates -tAc 'select count(*) from cdrs')"
}
engine_run(){ # name
  subj=$(docker exec cgrtp-redis redis-cli -n 10 --scan --pattern 'rpf_*:text_in#0:*' | head -1 | sed 's/.*:text_in#0://')
  for w in 1 4 16 64; do log "engine $1: $(./bin/enginebench -w $w -n 8000 -subject "$subj")"; done
}
log "host: $(nproc) cpu, $(grep -m1 'model name' /proc/cpuinfo | cut -d: -f2), commit $(git -C "$root" rev-parse --short HEAD)"
holder_run stored true
engine_run stored
holder_run nostore false
engine_run nostore
stop; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1
log "done"
