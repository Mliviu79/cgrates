from cg import *
show("version/status", "CoreSv1.Status", {}, lambda r: {k: r[k] for k in r if k in ("version", "NodeID", "resident_memory", "goroutines", "heap_alloc", "rss", "active_memory", "running_since")})
show("load tariff", "APIerSv1.LoadTariffPlanFromFolder", {"FolderPath": "/tp"}); time.sleep(2)
print("account", account()); print("balance", balance())
for c, u in (("voice", "1m"), ("tok_in", "1000000"), ("tok_out", "1000"), ("tts", "1000")):
    show(f"cost of {u} {c}", "APIerSv1.GetCost", {"Tenant": "t1", "Category": c, "Subject": "a1", "Destination": "call", "AnswerTime": "2026-12-04T10:00:00Z", "Usage": u}, lambda r: r.get("Cost"))
