# TigerBeetle money-path spike

Charges customers through TigerBeetle the way the engine's DebitAmount does, and runs a call's reserve / extend /
settle / refund cycle on a child and its parent. Results: `docs/spike/results/tigerbeetle.out`.

```sh
# tigerbeetle binary from the release zip (tigerbeetle-x86_64-linux.zip)
./tigerbeetle format --cluster=0 --replica=0 --replica-count=1 p.tigerbeetle
./tigerbeetle start --addresses=3001 p.tigerbeetle &
go build -o tbbench .
./tbbench -addr 3001 -setup && ./tbbench -addr 3001 -mode setup-cycle && ./tbbench -addr 3001 -mode scarce
./tbbench -addr 3001 -clients 64 -secs 10 -base 1        # charges; -customers 1 for one hot customer
./tbbench -addr 3001 -mode cycle-shared -clients 256 -secs 10 -base 50000000
```

A charge is one linked chain: SETUP -> revenue for the amount, then balancing debits from credit 1, credit 2 and the
top-ups (each limited to what it holds) and a last balancing debit from the customer's below-zero account. Ids come
from the charge, so a charge sent again is a repeat: TigerBeetle fails the whole chain (first transfer `exists`, the
rest `linked_event_failed`) and the bench confirms the repeat by looking every id up. A chain that failed for any
other reason burns its ids (`id_already_failed`): a retry needs new ids.
