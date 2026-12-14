import datetime, json, os, subprocess, sys, time

CTX = os.environ["BENCH_CONTEXT"]
NS = "kpg-bench"


def k(*args, check=True):
    r = subprocess.run(["kubectl", "--context", CTX, *args], capture_output=True, text=True)
    if check and r.returncode:
        raise RuntimeError(r.stderr)
    return r.stdout


def kj(*args):
    out = k(*args, "-o", "json", check=False)
    return json.loads(out) if out.strip() else None


def ts(s):
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def pod_manifest(name, mode):
    selector = {"cloud.google.com/gke-nodepool": "bench-gke"} if mode.startswith("gke") else {"karpenter.sh/nodepool": "bench-karpenter"}
    taint_value = "gke" if mode.startswith("gke") else "karpenter"
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": NS},
            "spec": {"nodeSelector": selector, "terminationGracePeriodSeconds": 0,
                     "tolerations": [{"key": "bench", "value": taint_value, "effect": "NoSchedule"}],
                     "containers": [{"name": "c", "image": "registry.k8s.io/pause:3.10",
                                     "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}}}]}}


def node_ready_time(node):
    for c in node["status"].get("conditions", []):
        if c["type"] == "Ready" and c["status"] == "True":
            return ts(c["lastTransitionTime"])
    return None


def run(mode, i):
    name = f"bench-{mode}-{i}"
    subprocess.run(["kubectl", "--context", CTX, "apply", "-f", "-"], input=json.dumps(pod_manifest(name, mode)), text=True, capture_output=True, check=True)
    pod = kj("-n", NS, "get", "pod", name)
    t_pod = ts(pod["metadata"]["creationTimestamp"])
    node_name, deadline = None, time.time() + 900
    while time.time() < deadline:
        pod = kj("-n", NS, "get", "pod", name)
        node_name = pod["spec"].get("nodeName")
        if node_name:
            break
        time.sleep(2)
    node = kj("get", "node", node_name)
    t_node_created = ts(node["metadata"]["creationTimestamp"])
    t_ready = None
    while time.time() < deadline and t_ready is None:
        node = kj("get", "node", node_name)
        t_ready = node_ready_time(node)
        time.sleep(2)
    t_running = None
    while time.time() < deadline + 120 and t_running is None:
        pod = kj("-n", NS, "get", "pod", name)
        for cs in pod["status"].get("containerStatuses", []):
            if "running" in cs.get("state", {}):
                t_running = ts(cs["state"]["running"]["startedAt"])
        time.sleep(2)
    itype = node["metadata"]["labels"].get("node.kubernetes.io/instance-type")
    art = os.environ.get("BENCH_ARTIFACTS")
    if art:
        zone = node["metadata"]["labels"].get("topology.kubernetes.io/zone")
        serial = subprocess.run(["gcloud", "compute", "instances", "get-serial-port-output", node_name, "--zone", zone,
                                 "--project", os.environ["PROBE_PROJECT"]], capture_output=True, text=True).stdout
        vm = subprocess.run(["gcloud", "compute", "instances", "describe", node_name, "--zone", zone, "--project",
                             os.environ["PROBE_PROJECT"], "--format=json(creationTimestamp,lastStartTimestamp,machineType,zone)"],
                            capture_output=True, text=True).stdout
        csrs = k("get", "csr", "-o", "json", check=False)
        base = f"{art}/{name}"
        open(base + ".serial", "w").write(serial)
        open(base + ".vm.json", "w").write(vm)
        open(base + ".csr.json", "w").write(csrs)
        open(base + ".times.json", "w").write(json.dumps({"pod": t_pod, "node_created": t_node_created, "ready": t_ready, "node": node_name}))
    result = {"mode": mode, "run": i, "node": node_name, "type": itype,
              "registered_s": round(t_node_created - t_pod, 1), "ready_s": round(t_ready - t_pod, 1),
              "pod_running_s": round(t_running - t_pod, 1) if t_running else None}
    print(json.dumps(result), flush=True)
    k("-n", NS, "delete", "pod", name, "--wait=false")
    if mode.startswith("gke"):
        subprocess.run(["gcloud", "container", "clusters", "resize", os.environ["BENCH_CLUSTER"], "--node-pool", "bench-gke",
                        "--num-nodes", "0", "--region", "us-east4", "--project", os.environ["PROBE_PROJECT"], "--quiet"],
                       capture_output=True, text=True)
    gone_deadline = time.time() + 900
    while time.time() < gone_deadline and kj("get", "node", node_name):
        time.sleep(5)
    time.sleep(20)


if __name__ == "__main__":
    mode, runs = sys.argv[1], int(sys.argv[2])
    for i in range(1, runs + 1):
        run(mode, i)
