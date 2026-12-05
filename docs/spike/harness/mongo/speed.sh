#!/bin/bash
# authorize + initiate + terminate with 32 clients on 1000 accounts, 60 s, as in the spike's 9-speed.sh; needs bin/cgrload.
cd "$(dirname "$0")"
STATS=${STATS:-cgrspike-engine cgrspike-mongo}  # containers to sample
st(){ docker stats --no-stream --format '    {{.Name}} cpu {{.CPUPerc}} mem {{.MemUsage}}' $STATS | sort; }
python3 - <<'P'
from cg import *
from concurrent.futures import ThreadPoolExecutor
with ThreadPoolExecutor(16) as p: list(p.map(lambda i: account(f"lt{i}", value=100000), range(1000)))
print("1000 accounts ready")
P
run(){ echo "== $1"; shift; docker run --rm --name cgrspike-load --network cgrspike -v $PWD/bin/cgrload:/l:ro --entrypoint /l alpine:latest "$@" & sleep 30; st; echo "    PC load $(cut -d' ' -f1 /proc/loadavg)"; wait; sleep 3; }
run "32 clients, 1000 accounts" -c 32 -accounts 1000 -tag b
run "32 clients, all on one account" -c 32 -accounts 1 -tag c
run "32 clients, 1000 accounts, plus the CDR" -c 32 -accounts 1000 -tag d -cdr
python3 - <<'P'
from cg import *
tot = sum(sum(b["Value"] for b in call("APIerSv2.GetAccount", {"Tenant": "t1", "Account": f"lt{i}"})[0]["BalanceMap"]["*monetary"]) for i in range(1000))
print("money left", round(tot, 4), "spent", round(1000 * 100000 - tot, 4), "| sessions open", call("SessionSv1.GetActiveSessionsCount", {})[0],
      "| cdrs", call("CDRsV1.GetCDRsCount", {"Accounts": [f"lt{i}" for i in range(1000)]})[0])
P
st
