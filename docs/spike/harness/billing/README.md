# Billing holder crash test

Runs cgr-engine and cgr-billing from this branch against a throwaway Redis 7 (appendonly, everysec) and a local
NATS with JetStream, publishes a known load, kills Redis while the holder applies it, and checks every balance.
Results: `docs/spike/results/billing-redis-crash.out`.

```sh
cd docs/spike/harness/billing
mkdir -p bin
CGO_ENABLED=0 go -C ../../../.. build -o "$PWD/bin/cgr-engine" ./cmd/cgr-engine
CGO_ENABLED=0 go -C ../../../.. build -o "$PWD/bin/cgr-billing" ./cmd/cgr-billing
CGO_ENABLED=0 go -C load build -o ../bin/billload .
./up.sh                                   # Redis 127.0.0.1:16379, NATS 127.0.0.1:14222, stream and bucket
./engine.sh &                             # engine on 127.0.0.1:22012/22013/22080, restarted if it exits
./bin/billload prices &                   # answers the holder's price requests, as billing-api does
./bin/billload publish -seed 1 -out run/expected.json      # prints the stream's last seq
./bin/billload watch -out run/position.log &
./holder.sh &                             # cgr-billing, restarted if it exits
./writer.sh &                             # cgr-billing -write-rated into Postgres 127.0.0.1:15432, restarted if it exits
./crash.sh <last seq> 4                   # docker kill of Redis: a process crash (KILL=holder or KILL=engine: kill -9 of either)
#   or ./crash-tail.sh <last seq> 4 1     # host crash: the AOF loses its last second
./bin/billload check -in run/expected.json
./rated.sh                                # rated records written, conflicts, rejected, pending
./bin/billload lost FROM-TO ...           # cost of the lines only inside lost stream ranges
./down.sh
```
