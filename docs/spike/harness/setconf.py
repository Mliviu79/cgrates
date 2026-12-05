"""setconf.py key=value...: rewrite conf/cgrates.json from conf.base.json with the given options."""
import json, sys
c = json.load(open("conf.base.json")); a = dict(x.split("=", 1) for x in sys.argv[1:])
if "cache" in a: c["caches"] = {"partitions": {"*rpc_responses": {"limit": -1, "ttl": a["cache"]}}}
if "backup" in a: c["sessions"]["backup_interval"] = a["backup"]
if "maxinc" in a: c["rals"]["max_increments"] = int(a["maxinc"])
if "node" in a: c["general"]["node_id"] = a["node"]
json.dump(c, open(a.get("out", "conf/cgrates.json"), "w"), indent=1)
