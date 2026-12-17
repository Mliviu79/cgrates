#!/bin/bash
# The strict accounting ceiling: amount debits straight to the engine, no holder (load debits), on the same throwaway
# containers as prof.sh, host networking. Lines: independent accounts at several client counts, then one hot account.
# usage: ./debits.sh [debits per line, default 50000]
set -u; cd "$(dirname "$0")"; here=$PWD; root=$(cd ../../../.. && pwd); n=${1:-50000}
mkdir -p bin run/sql run/conf run/debits
CGO_ENABLED=0 go -C "$root" build -o "$here/bin/cgr-engine" ./cmd/cgr-engine
CGO_ENABLED=0 go -C "$root" build -o "$here/bin/cgr-billing" ./cmd/cgr-billing
CGO_ENABLED=0 go -C load build -o ../bin/load .
cp "$root"/data/storage/postgres/create_cdrs_tables.sql "$root"/data/storage/postgres/create_tariffplan_tables.sql \
  "$root"/billing/engine/postgres.sql run/sql/
export OTEL_SDK_DISABLED=true OTEL_METRICS_EXPORTER=none OTEL_TRACES_EXPORTER=none OTEL_LOGS_EXPORTER=none
export CGR_BILLING_ARCHIVE_URL='postgres://postgres:pg@127.0.0.1:25432/cgrates?sslmode=disable'
stop(){ pkill -f "bin/cgr-engine -config_path=run/conf"; sleep 2; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1; }
stop
docker run -d --name cgrtp-redis --network host redis:7-alpine redis-server --port 26379 --bind 127.0.0.1 --appendonly yes --appendfsync everysec >/dev/null
docker run -d --name cgrtp-nats --network host -v "$PWD/nats.conf:/etc/nats/nats.conf:ro" nats:2.12.2-alpine3.22 -c /etc/nats/nats.conf -a 127.0.0.1 -p 24222 >/dev/null
docker run -d --name cgrtp-pg --network host -e POSTGRES_PASSWORD=pg -e POSTGRES_DB=cgrates -e PGPORT=25432 postgres:17-alpine -c listen_addresses=127.0.0.1 >/dev/null
for i in $(seq 30); do docker exec cgrtp-pg pg_isready -U postgres -d cgrates >/dev/null 2>&1 && break; sleep 1; done; sleep 2
./bin/cgr-billing -prepare-stordb run/sql >/dev/null 2>&1 || { echo "prepare-stordb failed"; exit 1; }
cp engine.json run/conf/cgrates.json
(./bin/cgr-engine -config_path=run/conf -logger='*stdout' > run/debits/engine.log 2>&1 &); sleep 4
for w in 1 4 16 32; do ./bin/load debits -tenant "t-deb$w" -accounts 1000 -workers "$w" -n "$n"; done
./bin/load debits -tenant t-hot -accounts 1 -workers 16 -n "$n"
echo "commit $(git -C "$root" rev-parse --short HEAD), $(nproc) cpu"
stop
