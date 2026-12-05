"""One active engine chosen by a lease in Redis (SET NX PX, renewed by the holder), the other started only when it gets the lease."""
import os, sys
from cg import *
from concurrent.futures import ThreadPoolExecutor
import threading
PORT = {"A": 12080, "B": 12081}; TTL = 3000; stop = {"A": False, "B": False}; quit_ = [False]; log = []; T0 = time.time(); holder = [None]
def sh(*a): return subprocess.run(a, capture_output=True, text=True).stdout.strip()
def rc(*a): return sh("docker", "exec", "cgrspike-redis", "redis-cli", *a)
def note(x): log.append(f"{time.time()-T0:5.1f}s {x}")
def ping(p):
    try: return b"Pong" in urllib.request.urlopen(f"http://127.0.0.1:{p}/jsonrpc", b'{"id":1,"method":"CoreSv1.Ping","params":[{}]}', timeout=1).read()
    except Exception: return False
def keeper(n):
    c = "cgrspike-eng" + n; mine = False
    while not quit_[0]:
        if stop[n]: time.sleep(.1); continue
        if not mine:
            if rc("SET", "cgr-lease", n, "NX", "PX", str(TTL)) == "OK":
                mine = True; note(f"{n} has the lease, starts its engine"); sh("docker", "start", c)
        elif rc("EVAL", "if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('pexpire',KEYS[1],ARGV[2]) else return 0 end", "1", "cgr-lease", n, str(TTL)) != "1":
            mine = False; note(f"{n} lost the lease, kills its engine"); sh("docker", "kill", c)
        if mine and holder[0] != n and ping(PORT[n]): holder[0] = n; note(f"{n} answers, clients go there")
        time.sleep(.3)
def charge(i, acc):
    e = {"id": 1, "method": "SessionSv1.ProcessCDR", "params": [cgrev(ev(f"F{i}-{acc}", acc=acc, usage="10s", RequestType="*postpaid"))]}
    while True:
        try:
            d = json.load(urllib.request.urlopen(urllib.request.Request(f"http://127.0.0.1:{PORT[holder[0]]}/jsonrpc", json.dumps(e).encode(), {"Content-Type": "application/json"}), timeout=4))
            if not d.get("error") or d["error"] == "EXISTS": return 1
        except Exception: pass
        time.sleep(.2)
def once(kind, k):
    rc("DEL", "cgr-lease"); holder[0] = None; log.clear(); global T0; T0 = time.time(); quit_[0] = False; stop.update(A=False, B=False)
    for n in "AB": sh("docker", "rm", "-f", "cgrspike-eng" + n); sh("bash", "-c", f"docker create --name cgrspike-eng{n} --network cgrspike --env-file engine.env -p 127.0.0.1:{PORT[n]}:2080 -v $PWD/bin/{ENGINE}:/cgr-engine:ro -v $PWD/conf:/etc/cgrates:ro -v $PWD/tp:/tp:ro alpine:latest /cgr-engine -config_path=/etc/cgrates -logger='*stdout'")
    ta = threading.Thread(target=keeper, args="A"); ta.start(); 
    while holder[0] != "A": time.sleep(.1)
    tb = threading.Thread(target=keeper, args="B"); tb.start(); acc = f"fo{k}{kind[0]}{RUN}"
    import cg; call("APIerSv2.SetAccount", {"Tenant": "t1", "Account": acc}); call("APIerSv1.SetBalance", {"Tenant": "t1", "Account": acc, "BalanceType": "*monetary", "Value": 100, "Balance": {"ID": "main", "Weight": 10}})
    N = 4000; done = [0]; t = time.time()
    def fault():
        time.sleep(2.5 + k * .13); stop["A"] = True; note(f"A {kind}"); sh("docker", "kill" if kind == "killed" else "pause", "cgrspike-engA")
        if kind == "paused":
            while holder[0] != "B": time.sleep(.1)
            time.sleep(1); sh("docker", "unpause", "cgrspike-engA"); note("A runs again and has not looked at the lease yet"); time.sleep(.5); sh("docker", "kill", "cgrspike-engA"); note("A killed by its keeper")
    f = threading.Thread(target=fault); f.start()
    with ThreadPoolExecutor(16) as p: list(p.map(lambda i: charge(i, acc), range(N)))
    f.join(); cg.URL = f"http://127.0.0.1:{PORT[holder[0]]}/jsonrpc"; b = balance(acc)["*monetary"][0]; rows = call("CDRsV1.GetCDRsCount", {"Accounts": [acc]})[0]; cg.URL = "http://127.0.0.1:12080/jsonrpc"
    quit_[0] = True; ta.join(); tb.join(); w = round((100 - b) / (10 * .02 / 60) - N, 2); print(f"  {kind} run {k}: {N} events, {rows} charge rows, balance {b:.6f}, charged too often {w:+.1f} events | {'; '.join(x.strip() for x in log)}", flush=True)
ENGINE = os.environ.get("ENGINE", "cgr-engine-fixed")  # the binary under bin/ both engines run
kind, n = sys.argv[1], int(sys.argv[2])
for k in range(n): once(kind, k)
