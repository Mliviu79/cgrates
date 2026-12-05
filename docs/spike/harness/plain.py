"""plain.py: 4,000 postpaid ProcessCDR events of 10 s from 16 clients to one engine, no fault; expects balance 86.666667."""
from cg import *
from concurrent.futures import ThreadPoolExecutor
acc = f"plain{RUN}"; call("APIerSv2.SetAccount", {"Tenant": "t1", "Account": acc})
call("APIerSv1.SetBalance", {"Tenant": "t1", "Account": acc, "BalanceType": "*monetary", "Value": 100, "Balance": {"ID": "main", "Weight": 10}})
def charge(i):
    r, e = call("SessionSv1.ProcessCDR", cgrev(ev(f"P{i}-{acc}", acc=acc, usage="10s", RequestType="*postpaid")))
    return "ok" if not e else r
N = 4000
with ThreadPoolExecutor(16) as p: res = list(p.map(charge, range(N)))
b = balance(acc)["*monetary"][0]; rows = call("CDRsV1.GetCDRsCount", {"Accounts": [acc]})[0]
print(f"  plain: {N} events, replies {dict((x, res.count(x)) for x in set(res))}, {rows} charge rows, balance {b:.6f}, expected 86.666667, charged {round((100 - b) / (10 * .02 / 60), 2)} events", flush=True)
