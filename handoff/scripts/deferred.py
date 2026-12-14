import json, os, sys, time
sys.path.insert(0, os.path.dirname(__file__))
from bulk import call, BASE, P, R, props
import uuid
meta = json.load(open(os.environ["PROBE_META"]))
name = "kpg-probe-deferred-1"
p = props()
p["disks"][0]["initializeParams"]["sourceImage"] = "projects/gke-node-images/global/images/gke-1366-gke1146000-cos-129-19506-625-25-c-pre"
p["disks"][0]["initializeParams"]["diskSizeGb"] = "20"
p["metadata"] = {"items": [{"key": "user-data", "value": meta["user-data"]}, {"key": "configure-sh", "value": meta["configure-sh"]},
                           {"key": "serial-port-logging-enable", "value": "true"}]}
body = {"count": "1", "minCount": "1", "perInstanceProperties": {name: {}}, "instanceProperties": p,
        "instanceFlexibilityPolicy": {"instanceSelections": {"rank-0": {"machineTypes": ["e2-small", "e2-medium"], "rank": "0"}}},
        "locationPolicy": {"locations": {f"zones/{z}": {"preference": "ALLOW"} for z in ["us-east4-a", "us-east4-b", "us-east4-c"]}}}
t0 = time.time()
code, op = call("POST", f"{BASE}/regions/{R}/instances/bulkInsert?requestId={uuid.uuid4()}", body)
print("bulkInsert", code, json.dumps(op.get("error"))[:300] if code >= 300 else "")
while op.get("status") != "DONE":
    time.sleep(1); _, op = call("GET", f"{BASE}/regions/{R}/operations/{op['name']}")
print(f"operation done at {time.time()-t0:.1f}s", json.dumps(op.get("error"))[:300] if op.get("error") else "")
_, lst = call("GET", f"{BASE}/aggregated/instances?filter=name%20eq%20{name}")
zone = [z for z, v in lst["items"].items() if v.get("instances")][0].split("/")[-1]
inst = lst["items"]["zones/" + zone]["instances"][0]
print("chosen", inst["machineType"].rsplit("/", 1)[-1], zone, f"at {time.time()-t0:.1f}s")
open(os.environ["PROBE_STATE"], "w").write(json.dumps({"zone": zone, "t0": t0}))
