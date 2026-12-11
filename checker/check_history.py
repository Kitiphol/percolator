#!/usr/bin/env python3
"""Check a list-append history (from `listappend`) for isolation anomalies, Elle-style.

The checker does NOT trust the database. It rebuilds, from the observed lists alone:
  * the version order of every key (lists only grow and elements are unique, so the longest list
    observed is the order in which appends took effect; every other read must be a prefix of it),
  * a dependency graph between committed transactions (Adya, 1999):
      ww  T1 -> T2 : T2 appended the element right after T1's on some key   (T2 overwrote T1)
      wr  T1 -> T2 : T2 read a list whose last element T1 appended          (T2 saw T1)
      rw  T1 -> T2 : T1 read a list, T2 appended the next element           (T1 did not see T2)
and then looks for forbidden patterns:
  G1a aborted read   a read contains an element from a transaction that failed
  G0  write cycle    a cycle of ww edges only
  G1c circular info  a cycle of ww/wr edges
  G-single           a cycle with exactly one rw edge (read skew; forbidden by snapshot isolation)
  G2                 a cycle with two or more rw edges (write skew; allowed by SI, forbidden by serializability)
plus non-graph checks: garbage reads, incompatible orders, lost or partially visible transactions.
A separate, optional check (--timestamps) DOES use the database's start/commit timestamps and checks
that every read returned exactly the snapshot those timestamps promise.
Usage: check_history.py history.jsonl [--json out.json]
"""
import json, sys
from collections import defaultdict, deque

def load(path):
    txns = {}
    for line in open(path):
        if not line.strip(): continue
        r = json.loads(line)
        k = (str(r["p"]), r["start"])
        if r["type"] == "invoke":
            txns[k] = {"id": k, "ops": r["ops"], "status": "info", "commit": None, "final": False}
        elif k in txns:
            txns[k]["status"] = r["type"]
            txns[k]["commit"] = r.get("commit")
            txns[k]["final"] = bool(r.get("final"))
    return txns

def name(t):
    return f"T{t['id'][1]}" + ("(final read)" if t["final"] else "")

def check(path, use_ts=True):
    txns = load(path)
    anomalies = defaultdict(list)
    appender = {}
    for t in txns.values():
        for op in t["ops"]:
            if op[0] == "append":
                if op[2] in appender: anomalies["duplicate-element"].append(op[2])
                appender[op[2]] = t
    ok = [t for t in txns.values() if t["status"] == "ok"]

    # 1. split each committed txn's reads into external (from the database) and internal (own writes)
    ext_reads = []  # (txn, key, list)
    for t in ok:
        own = {}
        for op in t["ops"]:
            if op[0] == "append":
                own[op[1]] = op[2]
            elif op[1] in own:
                if not op[2] or op[2][-1] != own[op[1]]:
                    anomalies["internal"].append(f"{name(t)} read {op[1]}={op[2]} after appending {own[op[1]]}")
            else:
                ext_reads.append((t, op[1], op[2]))
                if len(set(op[2])) != len(op[2]): anomalies["duplicate-in-read"].append(f"{name(t)} {op[1]}={op[2]}")

    # 2. version order per key = longest list read; every read must be a prefix of it
    order = {}
    for t, k, l in ext_reads:
        if len(l) > len(order.get(k, [])): order[k] = l
    for t, k, l in ext_reads:
        if order[k][:len(l)] != l:
            anomalies["incompatible-order"].append(f"{name(t)} read {k}={l}, but another read saw {order[k]}")
    pos = {k: {e: i for i, e in enumerate(v)} for k, v in order.items()}

    # 3. every element read must come from a transaction that did not fail
    for k, v in order.items():
        for e in v:
            w = appender.get(e)
            if w is None: anomalies["garbage"].append(f"{k} contains {e}, which nobody appended")
            elif w["status"] == "fail": anomalies["G1a"].append(f"{k} contains {e} from {name(w)}, which aborted")

    # 4. atomicity and durability (needs a final read that saw every key)
    final = [t for t in ok if t["final"]]
    if final:
        for t in txns.values():
            if t["status"] == "fail": continue
            apps = [(op[1], op[2]) for op in t["ops"] if op[0] == "append"]
            seen = [e in pos.get(k, {}) for k, e in apps]
            if t["status"] == "ok" and not all(seen):
                anomalies["lost-append"].append(f"{name(t)} committed but its append(s) {[e for (k,e),s in zip(apps,seen) if not s]} are missing")
            elif t["status"] == "info" and any(seen) and not all(seen):
                anomalies["partial-visibility"].append(f"{name(t)} (crashed) is visible on some keys but not others: {apps} -> {seen}")

    # 5. dependency graph over transactions that took effect (ok, or info but observed)
    committed = {t["id"] for t in ok}
    for k, v in order.items():
        for e in v:
            if e in appender and appender[e]["status"] == "info": committed.add(appender[e]["id"])
    edges = defaultdict(lambda: defaultdict(set))  # a -> b -> {types}
    def add(a, b, typ):
        if a["id"] != b["id"] and a["id"] in committed and b["id"] in committed: edges[a["id"]][b["id"]].add(typ)
    for k, v in order.items():
        for a, b in zip(v, v[1:]):
            if a in appender and b in appender: add(appender[a], appender[b], "ww")
    for t, k, l in ext_reads:
        if l and l[-1] in appender: add(appender[l[-1]], t, "wr")
        v = order[k]
        if len(l) < len(v) and v[len(l)] in appender: add(t, appender[v[len(l)]], "rw")

    # 6. cycles
    def sccs(nodes, ok_types):
        index, low, onst, st, out, c = {}, {}, set(), [], [], [0]
        for root in nodes:
            if root in index: continue
            stack = [(root, iter(edges[root]))]
            index[root] = low[root] = c[0]; c[0] += 1; st.append(root); onst.add(root)
            while stack:
                v, it = stack[-1]
                for w in it:
                    if not (edges[v][w] & ok_types) or w not in nodes: continue
                    if w not in index:
                        index[w] = low[w] = c[0]; c[0] += 1; st.append(w); onst.add(w)
                        stack.append((w, iter(edges[w]))); break
                    elif w in onst: low[v] = min(low[v], index[w])
                else:
                    stack.pop()
                    if stack: low[stack[-1][0]] = min(low[stack[-1][0]], low[v])
                    if low[v] == index[v]:
                        comp = set()
                        while True:
                            w = st.pop(); onst.discard(w); comp.add(w)
                            if w == v: break
                        if len(comp) > 1: out.append(comp)
        return out
    def path(src, dst, nodes, ok_types):
        prev = {src: None}; q = deque([src])
        while q:
            v = q.popleft()
            if v == dst: break
            for w, ty in edges[v].items():
                if w in nodes and w not in prev and ty & ok_types: prev[w] = v; q.append(w)
        if dst not in prev: return None
        p = [dst]
        while prev[p[-1]] is not None: p.append(prev[p[-1]])
        return p[::-1]
    def show(cyc):
        parts = []
        for a, b in zip(cyc, cyc[1:]):
            parts.append(f"T{a[1]} -{'/'.join(sorted(edges[a][b]))}-> ")
        return "".join(parts) + f"T{cyc[-1][1]}"
    ALL = {"ww", "wr", "rw"}
    cyc_stats = {"G0": 0, "G1c": 0, "G-single": 0, "G2": 0}
    examples = defaultdict(list)
    for comp in sccs(committed, ALL):
        found = None
        for sub in sccs(comp, {"ww"}):
            v = next(iter(sub)); w = next(x for x in edges[v] if x in sub and "ww" in edges[v][x])
            found = ("G0", [v] + path(w, v, sub, {"ww"})); break
        if not found:
            for sub in sccs(comp, {"ww", "wr"}):
                v = next(iter(sub)); w = next(x for x in edges[v] if x in sub and edges[v][x] & {"ww", "wr"})
                found = ("G1c", [v] + path(w, v, sub, {"ww", "wr"})); break
        if not found:
            rws = [(a, b) for a in comp for b in edges[a] if b in comp and "rw" in edges[a][b]]
            for a, b in rws:
                p = path(b, a, comp, {"ww", "wr"})
                if p: found = ("G-single", [a] + p); break
        if not found:
            best = None
            for a, b in rws[:300]:
                p = path(b, a, comp, ALL)
                if p and (best is None or len(p) < len(best)): best = [a] + p
            found = ("G2", best)
        cyc_stats[found[0]] += 1
        if len(examples[found[0]]) < 3: examples[found[0]].append(f"{show(found[1])}   (component of {len(comp)} txns)")
    for typ, ex in examples.items(): anomalies[typ] = ex

    # 7. optional: do reads match the snapshot promised by the database's own timestamps?
    ts_bad = []
    if use_ts:
        cts = lambda e: appender[e]["commit"] if e in appender and appender[e]["status"] == "ok" else None
        for k, v in order.items():
            known = [cts(e) for e in v if cts(e) is not None]
            if known != sorted(known): ts_bad.append(f"{k}: version order disagrees with commit timestamps")
        for t, k, l in ext_reads:
            s = t["id"][1]
            if any((cts(e) or 0) > s for e in l): ts_bad.append(f"{name(t)} (start {s}) saw a version of {k} committed after its snapshot")
            v = order[k]
            if len(l) < len(v) and cts(v[len(l)]) is not None and cts(v[len(l)]) < s:
                ts_bad.append(f"{name(t)} (start {s}) missed {v[len(l)]} on {k}, committed at {cts(v[len(l)])} before its snapshot")
        if ts_bad: anomalies["snapshot-timestamp"] = ts_bad

    n = {s: sum(1 for t in txns.values() if t["status"] == s) for s in ("ok", "fail", "info")}
    ne = sum(len(b) for b in edges.values())
    si_bad = {"G0", "G1a", "G1c", "G-single", "garbage", "incompatible-order", "lost-append", "partial-visibility", "internal", "duplicate-element", "duplicate-in-read", "snapshot-timestamp"}
    res = {
        "history": path_arg, "txns": n, "keys": len(order), "reads_checked": len(ext_reads), "edges": ne,
        "has_final_read": bool(final), "cycle_components": cyc_stats,
        "anomaly_counts": {k: (cyc_stats[k] if k in cyc_stats else len(v)) for k, v in anomalies.items()},
        "examples": {k: v[:3] for k, v in anomalies.items()},
        "snapshot_isolation": "VALID" if not (set(anomalies) & si_bad) else "INVALID",
        "serializable": "VALID" if not anomalies else "INVALID",
    }
    return res

if __name__ == "__main__":
    path_arg = sys.argv[1]
    r = check(path_arg, use_ts="--no-timestamps" not in sys.argv)
    print(f"history: {r['txns']['ok']} committed, {r['txns']['fail']} aborted, {r['txns']['info']} unknown (crashed); "
          f"{r['reads_checked']} reads; {r['edges']} dependency edges")
    for k, v in r["anomaly_counts"].items():
        print(f"  {k:20s} {v}")
        for ex in r["examples"][k]: print(f"      e.g. {ex}")
    if not r["anomaly_counts"]: print("  no anomalies")
    print(f"snapshot isolation: {r['snapshot_isolation']}    serializable: {r['serializable']}")
    if "--json" in sys.argv: json.dump(r, open(sys.argv[sys.argv.index("--json") + 1], "w"), indent=1)
