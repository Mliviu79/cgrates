# The harness on MongoDB

MongoDB as both DataDB and StorDB: one `mongo:8` container started as a single-node replica set `rs0` (transactions
need a replica set), default write concern `{w: "majority"}`, no authentication, on the `cgrspike` network. Redis still
runs, but only for `15-failover.py`'s lease. Every database starts empty, so the engine creates its indexes.

These files replace their namesakes in `harness/`:
- `up.sh`, `down.sh`: MongoDB in place of Redis and Postgres.
- `setconf.py`: `data_db` and `stor_db` on `cgrspike-mongo`, databases `cgrdata` and `cgrstor`, `replicaSet=rs0`.
- `15-failover.py`: counts charge rows through `CDRsV1.GetCDRsCount`, so it works on any StorDB; `ENGINE` names the
  binary under `bin/` (default `cgr-engine-fixed`).
- `speed.sh`: the spike's three 32-client rounds (authorize + initiate + terminate, the same on one account, and with
  the CDR), 60 s each, with the load client `bin/cgrload` built from the spike's `loadgen`.

```sh
W=$(mktemp -d); cp -r docs/spike/harness/. "$W"/; cp docs/spike/harness/mongo/*.sh docs/spike/harness/mongo/*.py "$W"/
ln -s "$(pwd)" "$W/src"; mkdir "$W/bin" "$W/conf"; cd "$W"
CGO_ENABLED=0 go -C src build -trimpath -o "$W/bin/cgr-engine-fixed" ./cmd/cgr-engine
CGO_ENABLED=0 go -C src build -trimpath -o "$W/bin/cgr-migrator" ./cmd/cgr-migrator
python3 setconf.py; ENGINE=cgr-engine-fixed ./up.sh; python3 1-load.py
docker rm -f cgrspike-engine
python3 15-failover.py killed 5; python3 15-failover.py paused 3
ENGINE=cgr-engine-fixed ./engine.sh; ./speed.sh
./down.sh
```

`results/baseline-*.out`: the engine with the first five fixes (`1a2836c2c`), before the transactional money write.
