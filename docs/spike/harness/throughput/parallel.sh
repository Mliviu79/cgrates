#!/bin/bash
# parallel.sh N CALLS_PER_HOLDER [store_cdrs]: N holders, each on its own NATS (ports 24301..), sharing one engine,
# Redis and Postgres (bench.sh must have built bin/ and run/sql once). HOLDER=path picks another cgr-billing binary.
set -u; cd "$(dirname "$0")"; N=$1; C=$2; store=${3:-true}
export OTEL_SDK_DISABLED=true OTEL_METRICS_EXPORTER=none OTEL_TRACES_EXPORTER=none OTEL_LOGS_EXPORTER=none
export CGR_BILLING_ARCHIVE_URL='postgres://postgres:pg@127.0.0.1:25432/cgrates?sslmode=disable'
pkill -f "bin/cgr-billing -nats"; pkill -f "bin/cgr-engine -config_path=run/conf"; pkill -f "bin/load"; sleep 2
docker rm -fv $(docker ps -aq --filter name=cgrtp-) >/dev/null 2>&1
docker run -d --name cgrtp-redis -p 127.0.0.1:26379:6379 redis:7-alpine redis-server --appendonly yes --appendfsync everysec >/dev/null
docker run -d --name cgrtp-pg -p 127.0.0.1:25432:5432 -e POSTGRES_PASSWORD=pg -e POSTGRES_DB=cgrates postgres:17-alpine >/dev/null
for k in $(seq 1 $N); do docker run -d --name cgrtp-nats$k -p 127.0.0.1:$((24300+k)):4222 nats:2.12.2-alpine3.22 -js -sd /data >/dev/null; done
for i in $(seq 30); do docker exec cgrtp-pg pg_isready -U postgres -d cgrates >/dev/null 2>&1 && break; sleep 1; done; sleep 2
./bin/cgr-billing -prepare-stordb run/sql >/dev/null 2>&1 || { echo prepare failed; exit 1; }
sed "s/\"store_cdrs\": true/\"store_cdrs\": $store/" engine.json > run/conf/cgrates.json
(./bin/cgr-engine -config_path=run/conf -logger='*stdout' > run/engine-par.log 2>&1 &); sleep 4
rm -f run/holder*.log
acc=$((1000/N))
for k in $(seq 1 $N); do
  u=nats://127.0.0.1:$((24300+k))
  ./bin/load setup -nats $u >/dev/null; (./bin/load prices -nats $u > run/prices$k.log 2>&1 &)
  (${HOLDER:-./bin/cgr-billing} -nats $u -engine 127.0.0.1:32013 -redis 127.0.0.1:26379 -redis-db 10 -prefix "bh$k:" -name h$k > run/holder$k.log 2>&1 &)
done; sleep 3
for k in $(seq 1 $N); do ./bin/load accounts -nats nats://127.0.0.1:$((24300+k)) -accounts $acc -accbase $(((k-1)*acc)); done
for k in $(seq 1 $N); do until [ "$(docker exec cgrtp-redis redis-cli -n 10 get bh$k:position)" = "$((acc*2))" ]; do sleep 1; done; done
docker exec cgrtp-redis redis-cli info stats | grep total_commands_processed > run/cs0.txt
t0=$(date +%s.%N)
for k in $(seq 1 $N); do ./bin/load calls -nats nats://127.0.0.1:$((24300+k)) -accounts $acc -accbase $(((k-1)*acc)) -calls $C -start $((k*1000000)) >/dev/null & done; wait
target=$((acc*2 + C*24))
for k in $(seq 1 $N); do until [ "$(docker exec cgrtp-redis redis-cli -n 10 get bh$k:position)" = "$target" ]; do sleep 0.5; done; done
t1=$(date +%s.%N); docker exec cgrtp-redis redis-cli info stats | grep total_commands_processed > run/cs1.txt
msgs=$((N*C*24)); el=$(echo "$t1 - $t0" | bc)
echo "N=$N store=$store calls=$((N*C)) msgs=$msgs time=${el}s rate=$(echo "scale=1; $msgs/$el" | bc) msg/s calls/s=$(echo "scale=2; $N*$C/$el" | bc)"
echo "  cdrs=$(docker exec cgrtp-pg psql -U postgres -d cgrates -tAc 'select count(*) from cdrs') (expect $((N*C*42)) if 42/call)"
echo "  holder errors/refusals: $(cat run/holder*.log | grep -ciE '"level":"(ERROR|WARN)"')"
cat run/holder*.log | grep -iE '"level":"(ERROR|WARN)"' | sed 's/"time":"[^"]*",//' | cut -c1-260 | sort | uniq -c | sort -rn | head -5
a=$(cut -d: -f2 run/cs0.txt | tr -d '\r'); b=$(cut -d: -f2 run/cs1.txt | tr -d '\r'); echo "  redis commands per message (holder+engine): $(echo "scale=1; ($b-$a)/$msgs" | bc)"
