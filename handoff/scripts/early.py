import json, os, sys, time, uuid, threading
sys.path.insert(0, os.path.dirname(__file__))
from bulk import call, BASE, R, props
meta = json.load(open(os.environ["PROBE_META"]))
name = "kpg-probe-early-1"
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
print("bulkInsert", code)
inst = None
while inst is None:
    _, lst = call("GET", f"{BASE}/aggregated/instances?filter=name%20eq%20{name}")
    for z, v in (lst.get("items") or {}).items():
        for i in v.get("instances", []):
            inst = i
    if inst is None: time.sleep(0.5)
zone = inst["zone"].rsplit("/", 1)[-1]
print(f"instance visible at {time.time()-t0:.1f}s status={inst['status']} type={inst['machineType'].rsplit('/',1)[-1]} zone={zone}")
items = inst["metadata"]["items"] + [{"key": "kube-env", "value": 'KUBERNETES_MASTER: "false"\nZONE: us-east4'},
                                     {"key": "kubelet-config", "value": "kind: KubeletConfiguration\napiVersion: kubelet.config.k8s.io/v1beta1\n"}]
fp = inst["metadata"]["fingerprint"]
while True:
    code, mop = call("POST", f"{BASE}/zones/{zone}/instances/{name}/setMetadata", {"fingerprint": fp, "items": items})
    print(f"setMetadata HTTP {code} at {time.time()-t0:.1f}s", json.dumps(mop.get("error"))[:200] if code >= 300 else "")
    if code < 300: break
    time.sleep(1); _, cur = call("GET", f"{BASE}/zones/{zone}/instances/{name}"); fp = cur["metadata"]["fingerprint"]
while mop.get("status") != "DONE":
    time.sleep(0.5); _, mop = call("GET", f"{BASE}/zones/{zone}/operations/{mop['name']}")
_, cur = call("GET", f"{BASE}/zones/{zone}/instances/{name}")
print(f"metadata set at {time.time()-t0:.1f}s, instance status {cur['status']}", json.dumps(mop.get("error"))[:200] if mop.get("error") else "")
while op.get("status") != "DONE":
    time.sleep(1); _, op = call("GET", f"{BASE}/regions/{R}/operations/{op['name']}")
print(f"bulk operation done at {time.time()-t0:.1f}s")
open(os.environ["PROBE_STATE"], "w").write(zone)
