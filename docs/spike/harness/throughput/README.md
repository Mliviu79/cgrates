# Billing throughput benchmark

Measures how many stream messages cgr-billing applies per second against cgr-engine (Redis DataDB, Postgres StorDB,
GOB), and what the engine alone does with the holder's debit request from 1-64 parallel clients, with and without the
StorDB write of rated records. Each call is `call.answered`, 22 usage lines and `call.ended` (24 messages) over 1,000
accounts. Everything runs in throwaway containers `cgrtp-*` on ports 26379, 24222, 25432 and 32012-32080, removed at
the end.

```sh
./bench.sh 500      # calls per holder run; results in run/results.txt
```
