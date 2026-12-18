#!/bin/bash
# Profiles one holder run (store_cdrs true, as on the PC): msg/s, Redis round trips and commands and engine calls per
# message (from the holder's debug counters), and CPU and allocation profiles of the holder and the engine taken
# while the calls apply. Same throwaway containers and ports as bench.sh. Results in run/prof-<label>/.
# usage: ./prof.sh <label> [calls, default 1000]
# The holder publishes the rated records with each message's outcome and the rated record writer (cgr-billing
# -write-rated) keeps them in the StorDB. HOLDER_FLAGS adds holder flags, e.g. "-workers 8".
# PROF_AT and PROF_SECS: the profiles start PROF_AT seconds into the run (default 0) and last PROF_SECS (default 15); a
# goroutine dump of the holder is taken halfway through them. HOSTNET=1 runs the containers on the host network.
# GRANTS="0 1000 10000" measures grant latency with that many messages queued (doc 36 B1) instead; SAMPLES per line.
# RECORD=1 writes every engine call the holder makes to run/prof-<label>/engine-calls.jsonl (engine_ceiling.sh replays it).
# AUTHORIZE="1 16" measures a session's Authorize (line + first grant) from that many clients side by side, each
# session on its own account (with PARENT=1 all within one parent); HOLDER_FLAGS must hold -count-lines.
# FIRSTGRANTS="1 3 5 10" measures a call's first grant (priced: the models' sheets in one request) and its second, by model count;
# COLD=1 puts each call on models no call had, so no price is kept for them.
# ACCOUNTS: how many of the 1000 accounts the calls are spread over (1: one hot account). PARENT=1: every account
# is a child of one parent, charged at the wholesale card too. UNPRICED=1: no price for recording_seconds, so every
# call has one unpriced line (the exception path: a notice each).
set -u; cd "$(dirname "$0")"; here=$PWD; root=$(cd ../../../.. && pwd); label=$1; calls=${2:-1000}
out=run/prof-$label; mkdir -p bin run/sql run/conf "$out"
CGO_ENABLED=0 go -C "$root" build -o "$here/bin/cgr-engine" ./cmd/cgr-engine
CGO_ENABLED=0 go -C "$root" build -o "$here/bin/cgr-billing" ./cmd/cgr-billing
CGO_ENABLED=0 go -C load build -o ../bin/load .
cp "$root"/data/storage/postgres/create_cdrs_tables.sql "$root"/data/storage/postgres/create_tariffplan_tables.sql \
  "$root"/billing/engine/postgres.sql run/sql/
export OTEL_SDK_DISABLED=true OTEL_METRICS_EXPORTER=none OTEL_TRACES_EXPORTER=none OTEL_LOGS_EXPORTER=none
export CGR_BILLING_ARCHIVE_URL='postgres://postgres:pg@127.0.0.1:25432/cgrates?sslmode=disable'
holderflags="${HOLDER_FLAGS:-}"
# NATS_SYNC: default (JetStream's own periodic sync, as production, where the three replicas make a message durable)
# or always (a sync per message, which JetStream shares between no publishers).
natsconf=nats-defaultsync.conf; [ "${NATS_SYNC:-default}" = always ] && natsconf=nats.conf
# REDIS_MODE: everysec (default, as production), always (AOF fsync before each reply) or memory (no AOF, no snapshots).
case "${REDIS_MODE:-everysec}" in
  everysec) redispersist=(--appendonly yes --appendfsync everysec) ;;
  always) redispersist=(--appendonly yes --appendfsync always) ;;
  memory) redispersist=(--appendonly no --save "") ;;
  *) echo "REDIS_MODE: everysec, always or memory"; exit 1 ;;
esac
stop(){ pkill -f "bin/cgr-billing -nats nats://127.0.0.1:24222"; pkill -f "bin/cgr-billing -write-rated"; pkill -f "bin/cgr-engine -config_path=run/conf"; pkill -f "bin/load prices"; pkill -f "bin/load record"; sleep 2; }
stop; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1
if [ "${HOSTNET:-0}" = 1 ]; then # host networking: no docker port proxy in the path (it costs CPU on a small box)
  docker run -d --name cgrtp-redis --network host redis:7-alpine redis-server --port 26379 --bind 127.0.0.1 "${redispersist[@]}" >/dev/null
  docker run -d --name cgrtp-nats --network host -v "$PWD/$natsconf:/etc/nats/nats.conf:ro" nats:2.15.4-alpine -c /etc/nats/nats.conf -a 127.0.0.1 -p 24222 >/dev/null
  docker run -d --name cgrtp-pg --network host -e POSTGRES_PASSWORD=pg -e POSTGRES_DB=cgrates -e PGPORT=25432 postgres:17-alpine -c listen_addresses=127.0.0.1 >/dev/null
else
  docker run -d --name cgrtp-redis -p 127.0.0.1:26379:6379 redis:7-alpine redis-server "${redispersist[@]}" >/dev/null
  docker run -d --name cgrtp-nats -p 127.0.0.1:24222:4222 -v "$PWD/$natsconf:/etc/nats/nats.conf:ro" nats:2.15.4-alpine -c /etc/nats/nats.conf >/dev/null
  docker run -d --name cgrtp-pg -p 127.0.0.1:25432:5432 -e POSTGRES_PASSWORD=pg -e POSTGRES_DB=cgrates postgres:17-alpine >/dev/null
fi
for i in $(seq 30); do docker exec cgrtp-pg pg_isready -U postgres -d cgrates >/dev/null 2>&1 && break; sleep 1; done; sleep 2
./bin/cgr-billing -prepare-stordb run/sql >/dev/null 2>&1 || { echo "prepare-stordb failed"; exit 1; }
cp engine.json run/conf/cgrates.json
sed -i 's/"store_cdrs": true/"store_cdrs": false/' run/conf/cgrates.json
(./bin/cgr-engine -config_path=run/conf -logger='*stdout' > "$out/engine.log" 2>&1 &); sleep 4
pricesflag=""; [ "${UNPRICED:-0}" = 1 ] && pricesflag=-unpriced-recording
./bin/load setup >/dev/null && (./bin/load prices $pricesflag > "$out/prices.log" 2>&1 &)
engineflags="-engine 127.0.0.1:32013"
if [ "${RECORD:-0}" = 1 ]; then # the holder's engine calls go through a recorder (JSON-RPC) into $out/engine-calls.jsonl
  (./bin/load record -listen 127.0.0.1:32014 -engine-json 127.0.0.1:32012 -fixtures "$out/engine-calls.jsonl" > "$out/record.log" 2>&1 &)
  sleep 1; engineflags="-engine 127.0.0.1:32014 -engine-codec json"
fi
(./bin/cgr-billing -nats nats://127.0.0.1:24222 $engineflags -redis 127.0.0.1:26379 -redis-db 10 \
  -name throughput -debug-addr 127.0.0.1:36060 $holderflags > "$out/holder.log" 2>&1 &); sleep 3
(./bin/cgr-billing -write-rated -nats nats://127.0.0.1:24222 > "$out/writer.log" 2>&1 &)
parentflag=""; parentmsgs=0; [ "${PARENT:-0}" = 1 ] && parentflag=-parent && parentmsgs=2 # the parent account and its credit
./bin/load accounts -accounts 1000 $parentflag # returns once the holder applied them all
if [ -n "${GRANTS:-}" ]; then # grant latency with a backlog (doc 36 B1) instead of the profile: one line per backlog
  for b in $GRANTS; do for same in false true; do
    ./bin/load grants -accounts 1000 -backlog "$b" -same=$same -samples "${SAMPLES:-10}" -start $((b * 100 + ${#same} * 7)) \
      | tee -a "$out/grants.txt"
  done; done
  echo "commit $(git -C "$root" rev-parse --short HEAD), $(nproc) cpu, holder flags: $holderflags" | tee -a "$out/grants.txt"
  stop; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1; exit 0
fi
steps(){ python3 - "$1" "$2" <<'PY'
import json, sys
before = json.load(open(sys.argv[1])).get("latency_us_buckets", {}); after = json.load(open(sys.argv[2])).get("latency_us_buckets", {})
b = {}
for k, n in after.items():
    n -= before.get(k, 0)
    if n <= 0: continue
    name, top = k.rsplit(" <=", 1); b.setdefault(name, []).append((int(top), n))
for name, xs in sorted(b.items()):
    xs.sort(); tot = sum(n for _, n in xs); acc = 0; ps = {}
    for top, n in xs:
        acc += n
        for p in (50, 99):
            if p not in ps and acc >= tot * p / 100: ps[p] = top
    print(f"  {name}: n {tot}, p50 <={ps[50]} us, p99 <={ps[99]} us")
PY
}
if [ -n "${FIRSTGRANTS:-}" ]; then # a call's first grant prices it: latency by number of models, then its second grant
  for m in $FIRSTGRANTS; do
    curl -s 127.0.0.1:36060/debug/vars > "$out/vars-before-$m.json"
    ./bin/load firstgrants -models "$m" -samples "${SAMPLES:-200}" -start "$m" ${COLD:+-cold} | tee -a "$out/firstgrants.txt"
    curl -s 127.0.0.1:36060/debug/vars > "$out/vars-$m.json"
    steps "$out/vars-before-$m.json" "$out/vars-$m.json" | tee -a "$out/firstgrants.txt"
  done
  echo "commit $(git -C "$root" rev-parse --short HEAD), $(nproc) cpu, holder flags: $holderflags" | tee -a "$out/firstgrants.txt"
  stop; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1; exit 0
fi
if [ -n "${AUTHORIZE:-}" ]; then # Authorize latency (needs -count-lines in HOLDER_FLAGS): one line per client count
  for w in $AUTHORIZE; do
    curl -s 127.0.0.1:36060/debug/vars > "$out/vars-before-$w.json"
    rp=6379; [ "${HOSTNET:-0}" = 1 ] && rp=26379
    docker exec cgrtp-redis redis-cli -p "$rp" info commandstats > "$out/redis-before-$w.txt"
    # CPU of both processes while the clients ask (PROF_SECS, default 8: keep SAMPLES high enough to cover it)
    (curl -s "127.0.0.1:36060/debug/pprof/profile?seconds=${PROF_SECS:-8}" > "$out/holder-$w.cpu") &
    (curl -s "127.0.0.1:32080/debug/pprof/profile?seconds=${PROF_SECS:-8}" > "$out/engine-$w.cpu") &
    if [ "${TRACE:-0}" = 1 ]; then # execution traces of both processes, 1 s into the clients' asking
      (sleep 0.5; curl -s "127.0.0.1:32080/debug/pprof/trace?seconds=1" > "$out/engine-$w.trace") &
      (sleep 0.5; curl -s "127.0.0.1:36060/debug/pprof/trace?seconds=1" > "$out/holder-$w.trace") &
    fi
    ./bin/load authorize -workers "$w" -samples "${SAMPLES:-2000}" -start "$w" $parentflag | tee -a "$out/authorize.txt"
    wait
    curl -s 127.0.0.1:36060/debug/vars > "$out/vars-$w.json"
    docker exec cgrtp-redis redis-cli -p "$rp" info commandstats > "$out/redis-$w.txt"
    steps "$out/vars-before-$w.json" "$out/vars-$w.json" | tee -a "$out/authorize.txt"
    python3 - "$out/redis-before-$w.txt" "$out/redis-$w.txt" "${SAMPLES:-2000}" <<'PY' | tee -a "$out/authorize.txt"
import sys, re
def read(f):
    d = {}
    for line in open(f):
        m = re.match(r"cmdstat_(\S+):calls=(\d+),usec=(\d+)", line)
        if m: d[m[1]] = (int(m[2]), int(m[3]))
    return d
b, a, n = read(sys.argv[1]), read(sys.argv[2]), int(sys.argv[3])
tot = 0
for k, (c, u) in sorted(a.items()):
    c0, u0 = b.get(k, (0, 0))
    if c - c0 > 0:
        tot += c - c0
        print(f"  redis server {k}: {(c - c0) / n:.2f} per authorize, {(u - u0) / max(c - c0, 1):.1f} us each in Redis")
print(f"  redis server commands per authorize (holder + engine): {tot / n:.2f}")
PY
  done
  echo "commit $(git -C "$root" rev-parse --short HEAD), $(nproc) cpu, holder flags: $holderflags" | tee -a "$out/authorize.txt"
  stop; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1; exit 0
fi
vars(){ curl -s 127.0.0.1:36060/debug/vars | python3 -c 'import json,sys; v=json.load(sys.stdin); print(v["redis_round_trips"], v["redis_commands"], v["engine_calls"], v["memstats"]["TotalAlloc"], v["memstats"]["Mallocs"])'; }
before=$(vars)
tload=$(date +%s.%N)
./bin/load calls -accounts "${ACCOUNTS:-1000}" -calls $calls $parentflag >/dev/null
sleep 2
profat=${PROF_AT:-0}; profsecs=${PROF_SECS:-15}
(sleep "$profat"; curl -s "127.0.0.1:36060/debug/pprof/profile?seconds=$profsecs" > "$out/holder.cpu") &
(sleep "$profat"; curl -s "127.0.0.1:32080/debug/pprof/profile?seconds=$profsecs" > "$out/engine.cpu") &
(sleep $((profat + profsecs / 2)); curl -s "127.0.0.1:36060/debug/pprof/goroutine?debug=1" > "$out/holder.goroutines") &
# lock and blocking waits during the profile only, not since the holder started (setup's account messages)
(sleep "$profat"; curl -s "127.0.0.1:36060/debug/pprof/mutex?seconds=$profsecs" > "$out/holder.mutex") &
(sleep "$profat"; curl -s "127.0.0.1:36060/debug/pprof/block?seconds=$profsecs" > "$out/holder.block") &
# CPU while the holder works through the backlog: per process (cores) and the whole box (vmstat)
ticks(){ for n in "bin/cgr-billing -nats" "bin/cgr-billing -write-rated" "bin/cgr-engine" redis-server nats-server postgres; do
  t=0; for p in $(pgrep -f "$n"); do t=$((t + $(awk '{print $14 + $15}' /proc/$p/stat 2>/dev/null || echo 0))); done; echo -n "$t "; done; }
rport=6379; [ "${HOSTNET:-0}" = 1 ] && rport=26379 # inside the container: its own port, or the host's
rstats(){ docker exec cgrtp-redis redis-cli -p "$rport" info commandstats; }
rstats > "$out/redis-before.txt"
cpu0=$(ticks); t0=$(date +%s.%N); (vmstat 1 > "$out/vmstat.log" &)
./bin/load watch $((2000 + parentmsgs + calls*24)) > "$out/watch.log" 2>&1
cpu1=$(ticks); t1=$(date +%s.%N); pkill -f "vmstat 1"; rstats > "$out/redis-after.txt"
python3 - "$cpu0" "$cpu1" "$t0" "$t1" <<'PY' > "$out/cpu.txt"
import sys, os
a=list(map(int,sys.argv[1].split())); b=list(map(int,sys.argv[2].split())); s=float(sys.argv[4])-float(sys.argv[3])
hz=os.sysconf("SC_CLK_TCK")
print("cores used: " + ", ".join(f"{n} {(y-x)/hz/s:.2f}" for n,x,y in zip(["holder","writer","engine","redis","nats","postgres"],a,b)))
PY
applied=$(date +%s.%N) # the holder's position passed the last message: from here the writer's lag is measured
wait
after=$(vars)
curl -s 127.0.0.1:36060/debug/pprof/allocs > "$out/holder.allocs"; curl -s 127.0.0.1:36060/debug/vars > "$out/vars.json"
msgs=$((calls*24))
python3 - "$before" "$after" $msgs <<'PY' | tee "$out/summary.txt"
import sys
b=list(map(int,sys.argv[1].split())); a=list(map(int,sys.argv[2].split())); n=int(sys.argv[3])
d=[x-y for x,y in zip(a,b)]
print(f"messages {n}: redis round trips/msg {d[0]/n:.1f}, redis commands/msg {d[1]/n:.1f}, engine calls/msg {d[2]/n:.2f}, alloc KB/msg {d[3]/n/1024:.1f}, mallocs/msg {d[4]/n:.0f}")
PY
echo "throughput: $(tail -1 "$out/watch.log")" | tee -a "$out/summary.txt"
# the whole load: from its first message published to the holder past its last (the window above starts once it is
# all published, so a holder that kept up with the publishing leaves fewer, heavier messages in it)
python3 -c "n=$msgs; s=$t1-$tload; print(f'whole load: {n} msgs in {s:.2f} s = {n/s:.0f} msg/s')" | tee -a "$out/summary.txt"
cat "$out/cpu.txt" | tee -a "$out/summary.txt"
awk 'NR > 3 { us += $13; sy += $14; id += $15; wa += $16; n++ } END { if (n) printf "box (vmstat): us %.0f sy %.0f idle %.0f wait %.0f\n", us/n, sy/n, id/n, wa/n }' "$out/vmstat.log" | tee -a "$out/summary.txt"
python3 - "$out/vars.json" <<'PY' | tee -a "$out/summary.txt"
import json, sys
v = json.load(open(sys.argv[1]))
b = {}
for k, n in v.get("latency_us_buckets", {}).items():
    name, top = k.rsplit(" <=", 1); b.setdefault(name, []).append((int(top), n))
for name, xs in sorted(b.items()):
    xs.sort(); tot = sum(n for _, n in xs); acc = 0; ps = {}
    for top, n in xs:
        acc += n
        for p in (50, 90, 99):
            if p not in ps and acc >= tot * p / 100: ps[p] = top
    print(f"latency {name}: n {tot}, p50 <={ps[50]} us, p90 <={ps[90]} us, p99 <={ps[99]} us")
print("charging requests by type:", v.get("engine_charging_by_request_type"))
PY
# the writer's lag: until the rated records in the StorDB stop growing (3 s unchanged), from the holder's last message
cdrs=-1; last=$applied; same=0
while [ $same -lt 6 ]; do
  n=$(docker exec cgrtp-pg psql -U postgres -d cgrates -tAc "SELECT count(*) FROM cdrs")
  if [ "$n" != "$cdrs" ]; then cdrs=$n; last=$(date +%s.%N); same=0; else same=$((same+1)); fi
  sleep 0.5
done
echo "rated records in cdrs: $cdrs, writer done $(python3 -c "print(f'{max(0,$last-$applied):.1f}')") s after the holder" | tee -a "$out/summary.txt"
echo "commit $(git -C "$root" rev-parse --short HEAD), $(nproc) cpu" | tee -a "$out/summary.txt"
echo "redis ${REDIS_MODE:-everysec}, nats sync ${NATS_SYNC:-default}" | tee -a "$out/summary.txt"
stop; docker rm -fv cgrtp-redis cgrtp-nats cgrtp-pg >/dev/null 2>&1
