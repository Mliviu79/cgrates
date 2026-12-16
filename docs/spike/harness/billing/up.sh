#!/bin/bash
# Throwaway Redis 7 (appendonly, everysec) and NATS with JetStream for the billing holder; cgr-engine and cgr-billing
# run on this host from bin/. Names cgrbill-*. Redis keeps its append-only file in run/redis on this host. Ports on 127.0.0.1: Redis 16379, NATS 14222, engine 22012/22013/22080.
set -eu; cd "$(dirname "$0")"; mkdir -p run
mkdir -p run/redis; docker run -d --name cgrbill-redis -p 127.0.0.1:16379:6379 -v "$PWD/run/redis:/data" redis:7-alpine redis-server --appendonly yes --appendfsync everysec >/dev/null
docker run -d --name cgrbill-nats -p 127.0.0.1:14222:4222 nats:2.12.2-alpine3.22 -js -sd /data >/dev/null
# the engine's StorDB, where the rated record writer keeps what the holder publishes
docker run -d --name cgrbill-pg -p 127.0.0.1:15432:5432 -e POSTGRES_PASSWORD=pg -e POSTGRES_DB=cgrates postgres:17-alpine >/dev/null
for i in $(seq 30); do docker exec cgrbill-pg pg_isready -U postgres -d cgrates >/dev/null 2>&1 && break; sleep 1; done; sleep 2
root=$(cd ../../../.. && pwd); mkdir -p run/sql
cp "$root"/data/storage/postgres/create_cdrs_tables.sql "$root"/data/storage/postgres/create_tariffplan_tables.sql \
  "$root"/billing/engine/postgres.sql run/sql/
CGR_BILLING_ARCHIVE_URL='postgres://postgres:pg@127.0.0.1:15432/cgrates?sslmode=disable' OTEL_SDK_DISABLED=true \
  ./bin/cgr-billing -prepare-stordb run/sql >/dev/null 2>&1
sleep 2
nb(){ docker run --rm --network host natsio/nats-box:latest nats -s nats://127.0.0.1:14222 "$@"; }
nb stream add BILLING --subjects 'billing.in.>' --storage file --defaults >/dev/null
nb kv add billing_holder --ttl 15s >/dev/null
nb kv add entitle >/dev/null
nb stream add BILLING_OUT --subjects 'billing.out.>' --storage file --defaults >/dev/null
nb stream add BILLING_RATED --subjects 'billing.rated' --storage file --retention work --discard new \
  --max-bytes 1GB --defaults >/dev/null
echo "redis, nats, postgres, streams BILLING, BILLING_OUT and BILLING_RATED, buckets billing_holder and entitle ready"
