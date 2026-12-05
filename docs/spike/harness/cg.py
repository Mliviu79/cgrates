"""JSON-RPC over HTTP helper for the CGRateS test."""
import json, subprocess, time, urllib.request, uuid
RUN = uuid.uuid4().hex[:5]
URL = "http://127.0.0.1:12080/jsonrpc"
def call(m, p, timeout=60):
    r = urllib.request.Request(URL, json.dumps({"id": 1, "method": m, "params": [p]}).encode(), {"Content-Type": "application/json"})
    d = json.load(urllib.request.urlopen(r, timeout=timeout)); return d.get("error") or d["result"], bool(d.get("error"))
def show(label, m, p, pick=None):
    r, e = call(m, p); print(f"{label}: {'ERROR ' if e else ''}{json.dumps(pick(r) if pick and not e else r)[:900]}", flush=True); return r, e
def balance(acc="a1", tnt="t1"):
    r, e = call("APIerSv2.GetAccount", {"Tenant": tnt, "Account": acc})
    if e: return r
    return {k: [round(b["Value"], 8) for b in v] for k, v in (r["BalanceMap"] or {}).items()}
def account(acc="a1", value=5.0, tnt="t1", **bal):
    call("APIerSv1.RemoveAccount", {"Tenant": tnt, "Account": acc})
    a = call("APIerSv2.SetAccount", {"Tenant": tnt, "Account": acc})
    b = call("APIerSv1.SetBalance", {"Tenant": tnt, "Account": acc, "BalanceType": "*monetary", "Value": value, "Balance": {"ID": "main", "Weight": 10, **bal}})
    return a, b
def ev(oid, acc="a1", usage=None, **f):
    now = f.pop("at", None) or time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    e = {"ToR": "*voice", "OriginID": oid, "OriginHost": "runtime", "RequestType": "*prepaid", "Tenant": "t1", "Category": "voice", "Account": acc, "Subject": acc, "Destination": "call", "SetupTime": now, "AnswerTime": now, **f}
    if usage is not None: e["Usage"] = usage
    return e
def cgrev(e, **opts): return {"Tenant": "t1", "ID": uuid.uuid4().hex, "Event": e, "APIOpts": opts}
def cdrs(oid):
    r, e = call("CDRsV1.GetCDRs", {"OriginIDs": [oid + "-" + RUN]})
    return r if e else sorted([(c["RunID"], c["ToR"], c["Usage"], c["Cost"], c["CostSource"], c["ExtraInfo"]) for c in r])
def s(oid, what, usage=None, **f):
    oid = oid + "-" + RUN; op = f.pop("opts", {}); res = f.pop("res", False); base = cgrev(ev(oid, usage=usage, **f), **op)
    m, flag = {"auth": ("AuthorizeEvent", {"GetMaxUsage": True, "AuthorizeResources": res}), "init": ("InitiateSession", {"InitSession": True, "AllocateResources": res}),
               "upd": ("UpdateSession", {"UpdateSession": True}), "term": ("TerminateSession", {"TerminateSession": True, "ReleaseResources": res}), "cdr": ("ProcessCDR", {})}[what]
    return call("SessionSv1." + m, {**flag, **base})
