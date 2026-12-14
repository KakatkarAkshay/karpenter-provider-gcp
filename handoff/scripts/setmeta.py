import json, os, sys, time
sys.path.insert(0, os.path.dirname(__file__))
from bulk import call, BASE
zone, name, key, value = sys.argv[1:5]
_, inst = call("GET", f"{BASE}/zones/{zone}/instances/{name}")
md = inst["metadata"]
items = [i for i in md.get("items", []) if i["key"] != key] + [{"key": key, "value": value}]
t0 = time.time()
code, op = call("POST", f"{BASE}/zones/{zone}/instances/{name}/setMetadata", {"fingerprint": md["fingerprint"], "items": items})
while code < 300 and op.get("status") != "DONE":
    time.sleep(0.5); code, op = call("GET", f"{BASE}/zones/{zone}/operations/{op['name']}")
print(key, "setMetadata", code, f"{time.time()-t0:.1f}s", time.strftime("%H:%M:%S"))
