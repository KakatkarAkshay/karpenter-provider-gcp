import datetime, json, re, sys

def ts(s):
    return datetime.datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()

base = sys.argv[1]
t = json.load(open(base + ".times.json"))
vm = json.load(open(base + ".vm.json"))
start, create = ts(vm["lastStartTimestamp"]), ts(vm["creationTimestamp"])
P = t["pod"]
print("vm created +%.1f, vm started +%.1f" % (create - P, start - P))
for c in json.load(open(base + ".csr.json"))["items"]:
    created = ts(c["metadata"]["creationTimestamp"])
    if not (P - 5 < created < t["ready"] + 5):
        continue
    appr = [x for x in c["status"].get("conditions", []) if x["type"] == "Approved"]
    print("csr user=%s signer=%s created +%.1f approved +%s" % (c["spec"].get("username", "")[:50], c["spec"]["signerName"], created - P,
          "%.1f" % (ts(appr[0]["lastUpdateTime"]) - P) if appr else None))
print("node registered +%.1f, ready +%.1f" % (t["node_created"] - P, t["ready"] - P))
keys = sys.argv[2].split("|")
for line in open(base + ".serial", errors="ignore"):
    m = re.match(r"\[\s*([0-9.]+)\]", line)
    if not m or "SerialportLog" in line:
        continue
    if any(k in line for k in keys):
        up = float(m.group(1))
        print("boot %6.1f  pod+%6.1f  %s" % (up, start + up - P, line.strip()[m.end() - m.start():][:140]))
