#!/bin/bash
# Throwaway MongoDB (single-node replica set rs0, DataDB and StorDB), NATS, cgr-engine; Redis only holds 15-failover's lease.
set -eu; cd "$(dirname "$0")"; umask 077
MONGO_IMAGE=${MONGO_IMAGE:-mongo:8}
docker network create --subnet 10.250.80.0/24 cgrspike >/dev/null
echo "CGR_DB_PASSWORD=" > engine.env
docker run -d --name cgrspike-mongo --network cgrspike "$MONGO_IMAGE" --replSet rs0 --bind_ip_all >/dev/null
for i in $(seq 60); do docker exec cgrspike-mongo mongosh --quiet --eval 'db.runCommand({ping:1}).ok' 2>/dev/null | grep -q 1 && break; sleep 1; done
docker exec cgrspike-mongo mongosh --quiet --eval 'rs.initiate({_id: "rs0", members: [{_id: 0, host: "cgrspike-mongo:27017"}]})' >/dev/null
for i in $(seq 60); do docker exec cgrspike-mongo mongosh --quiet --eval 'db.hello().isWritablePrimary' | grep -q true && break; sleep 1; done
docker run -d --name cgrspike-redis --network cgrspike redis:7-alpine >/dev/null
docker run -d --name cgrspike-nats --network cgrspike -p 127.0.0.1:14222:4222 nats:2.12.2-alpine3.22 -js -sd /data >/dev/null
sleep 1; docker run --rm --network cgrspike natsio/nats-box:latest nats -s nats://cgrspike-nats:4222 stream add CALLS --subjects 'calls.>' --storage file --defaults >/dev/null
./migrate.sh; ./engine.sh
