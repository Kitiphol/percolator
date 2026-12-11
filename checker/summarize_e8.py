import json, os
rows = [("si","SI"),("serializable","Serializable"),("si-crash","SI + crashes"),("serializable-crash","Serializable + crashes"),
        ("bug-ignore-locks","SI, bug: readers ignore locks"),("bug-no-primary-check","SI + crashes, bug: no primary check")]
print("| run | committed | aborted | crashed (unknown) | anomalies found | snapshot isolation | serializable |")
print("|---|---|---|---|---|---|---|")
for f, label in rows:
    p = f"results/e8/{f}.result.json"
    if not os.path.exists(p): continue
    r = json.load(open(p)); t = r["txns"]
    an = ", ".join(f"{k}: {v}" for k, v in r["anomaly_counts"].items()) or "none"
    print(f"| {label} | {t['ok']} | {t['fail']} | {t['info']} | {an} | {r['snapshot_isolation']} | {r['serializable']} |")
