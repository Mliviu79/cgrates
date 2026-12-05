"""setconf.py key=value...: conf/cgrates.json from conf.base.json with MongoDB (replica set rs0) as DataDB and StorDB."""
import json, sys
c = json.load(open("conf.base.json")); a = dict(x.split("=", 1) for x in sys.argv[1:])
mongo = {"db_type": "*mongo", "db_host": "cgrspike-mongo", "db_port": 27017, "db_user": "", "db_password": ""}
c["data_db"] = {**mongo, "db_name": "cgrdata?replicaSet=rs0"}
c["stor_db"] = {**mongo, "db_name": "cgrstor?replicaSet=rs0"}
if "cache" in a: c["caches"] = {"partitions": {"*rpc_responses": {"limit": -1, "ttl": a["cache"]}}}
if "backup" in a: c["sessions"]["backup_interval"] = a["backup"]
if "maxinc" in a: c["rals"]["max_increments"] = int(a["maxinc"])
if "node" in a: c["general"]["node_id"] = a["node"]
json.dump(c, open(a.get("out", "conf/cgrates.json"), "w"), indent=1)
