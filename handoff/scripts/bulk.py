import json, os, subprocess, sys, time, urllib.request, urllib.error, uuid

P = os.environ["PROBE_PROJECT"]
R = "us-east4"
BASE = f"https://compute.googleapis.com/compute/v1/projects/{P}"
TOKEN = subprocess.check_output(["gcloud", "auth", "print-access-token"], text=True).strip()


def call(method, url, body=None):
    req = urllib.request.Request(url, method=method, data=json.dumps(body).encode() if body else None,
                                 headers={"Authorization": "Bearer " + TOKEN, "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def props(disk_type="pd-balanced"):
    return {
        "disks": [{"boot": True, "autoDelete": True, "deviceName": "boot",
                   "initializeParams": {"sourceImage": "projects/debian-cloud/global/images/family/debian-12",
                                        "diskType": disk_type, "diskSizeGb": "10"}}],
        "networkInterfaces": [{"network": f"projects/{P}/global/networks/{os.environ['PROBE_NETWORK']}",
                               "subnetwork": f"projects/{P}/regions/{R}/subnetworks/{os.environ['PROBE_SUBNET']}"}],
        "scheduling": {"provisioningModel": "SPOT", "instanceTerminationAction": "DELETE", "preemptible": True, "automaticRestart": False},
        "labels": {"purpose": "karpenter-bulk-probe"},
    }


def bulk(name, selections, zones, disk_type="pd-balanced"):
    all_zones = ["us-east4-a", "us-east4-b", "us-east4-c"]
    body = {
        "count": "1", "minCount": "1",
        "perInstanceProperties": {name: {}},
        "instanceProperties": props(disk_type),
        "instanceFlexibilityPolicy": {"instanceSelections": {
            f"rank-{i}": {"machineTypes": types, "rank": str(i)} for i, types in enumerate(selections)}},
        "locationPolicy": {"locations": {f"zones/{z}": {"preference": "ALLOW" if z in zones else "DENY"} for z in all_zones}},
    }
    t0 = time.time()
    code, op = call("POST", f"{BASE}/regions/{R}/instances/bulkInsert?requestId={uuid.uuid4()}", body)
    print(f"== {name}: HTTP {code} after {time.time()-t0:.1f}s")
    if code >= 300:
        print(json.dumps(op.get("error"), indent=1)[:2500]); return
    while op.get("status") != "DONE":
        time.sleep(1)
        _, op = call("GET", f"{BASE}/regions/{R}/operations/{op['name']}")
    print(f"   DONE after {time.time()-t0:.1f}s")
    if op.get("error"):
        print(json.dumps(op["error"], indent=1)[:3000])
    meta = op.get("instancesBulkInsertOperationMetadata")
    if meta:
        print("   perLocationStatus:", json.dumps(meta.get("perLocationStatus")))
    code, lst = call("GET", f"{BASE}/aggregated/instances?filter=name%20eq%20{name}")
    for zone, items in (lst.get("items") or {}).items():
        for inst in items.get("instances", []):
            print("   CREATED", inst["name"], inst["machineType"].rsplit("/", 1)[-1], zone)


def insert(name, machine_type, zone):
    body = props(); body["name"] = name; body["machineType"] = f"zones/{zone}/machineTypes/{machine_type}"
    body["disks"][0]["initializeParams"]["diskType"] = f"zones/{zone}/diskTypes/pd-balanced"
    t0 = time.time()
    code, op = call("POST", f"{BASE}/zones/{zone}/instances?requestId={uuid.uuid4()}", body)
    print(f"== {name}: HTTP {code} after {time.time()-t0:.1f}s")
    if code >= 300:
        print(json.dumps(op.get("error"), indent=1)[:1500]); return
    while op.get("status") != "DONE":
        time.sleep(1)
        _, op = call("GET", f"{BASE}/zones/{zone}/operations/{op['name']}")
    print(f"   DONE after {time.time()-t0:.1f}s", json.dumps(op.get("error"))[:800] if op.get("error") else "")




def bulk_raw(name, body, label):
    t0 = time.time()
    code, op = call("POST", f"{BASE}/regions/{R}/instances/bulkInsert?requestId={uuid.uuid4()}", body)
    print(f"== {label}: HTTP {code} after {time.time()-t0:.1f}s", json.dumps(op.get("error"))[:600] if code >= 300 else "")
    if code >= 300:
        return
    while op.get("status") != "DONE":
        time.sleep(1)
        _, op = call("GET", f"{BASE}/regions/{R}/operations/{op['name']}")
    print(f"   {label} DONE after {time.time()-t0:.1f}s", json.dumps(op.get("error"))[:600] if op.get("error") else "")


if __name__ == "__main__":
    exec(sys.argv[1])
