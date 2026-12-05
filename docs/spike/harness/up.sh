#!/bin/bash
# Throwaway Redis, Postgres, NATS and cgr-engine on their own network. Names cgrspike-*.
set -eu; cd "$(dirname "$0")"; umask 077
docker network create --subnet 10.250.80.0/24 cgrspike >/dev/null
PW=$(openssl rand -hex 12); echo "CGR_DB_PASSWORD=$PW" > engine.env; echo "POSTGRES_PASSWORD=$PW" > pg.env
docker run -d --name cgrspike-redis --network cgrspike redis:7-alpine redis-server --appendonly yes >/dev/null
docker run -d --name cgrspike-pg --network cgrspike --env-file pg.env -e POSTGRES_USER=cgrates -e POSTGRES_DB=cgrates postgres:17-alpine >/dev/null
docker run -d --name cgrspike-nats --network cgrspike -p 127.0.0.1:14222:4222 nats:2.12.2-alpine3.22 -js -sd /data >/dev/null
for i in $(seq 60); do docker exec cgrspike-pg pg_isready -qh 127.0.0.1 -U cgrates && break; sleep 1; done; sleep 1
for f in create_cdrs_tables create_tariffplan_tables; do docker exec -i cgrspike-pg psql -q -U cgrates -d cgrates < src/data/storage/postgres/$f.sql >/dev/null 2>&1; done
docker run --rm --network cgrspike natsio/nats-box:latest nats -s nats://cgrspike-nats:4222 stream add CALLS --subjects 'calls.>' --storage file --defaults >/dev/null
./migrate.sh; ./engine.sh
