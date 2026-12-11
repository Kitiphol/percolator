#!/usr/bin/env bash
# E3: etcd node failures under load. 3 nodes per shard. Timeline of committed transfers/s while:
#  t=8s  kill -9 the LEADER of shard A        (Raft elects a new one; brief stall, then recovers)
#  t=14s restart it                            (it rejoins as a follower)
#  t=20s kill 2 of 3 nodes of shard B          (no quorum: every txn touching B waits; nothing wrong is committed)
#  t=26s restart them                          (quorum is back; throughput recovers)
set -uo pipefail
cd "$(dirname "$0")/.."
export PERC_NODES=3 PERC_TTL_MS=1000
scripts/reset.sh >/dev/null; scripts/cluster.sh 3
./target/release/bank seed --accounts 100 --balance 1000
./target/release/bench timeline --secs 34 --clients 8 --accounts 100 > results/e3_timeline.csv &
B=$!
sleep 8;  L=$(scripts/node.sh leader 0 3); echo "t=8 shard A leader is node $L"; scripts/node.sh kill 0 $L
sleep 6;  scripts/node.sh start 0 $L
sleep 6;  L=$(scripts/node.sh leader 1 3); F=$(( (L+1) % 3 )); scripts/node.sh kill 1 $L; scripts/node.sh kill 1 $F
sleep 6;  scripts/node.sh start 1 $L; scripts/node.sh start 1 $F
wait $B
sleep 1.2
./target/release/bank audit --accounts 100 --balance 1000 | tee results/e3_audit.json
python3 - <<'PY'
rows=[l.strip().split(",") for l in open("results/e3_timeline.csv") if l.strip()]
def avg(a,b): v=[int(r[1]) for r in rows if a<=float(r[0])<b]; return sum(v)/max(1,len(v))
for name,(a,b) in {"steady (0-8s)":(1,8),"A leader killed (8-10s)":(8,10),"A recovered (10-14s)":(10,14),"B no quorum (20-26s)":(20.5,26),"B restored (28-34s)":(28,34)}.items():
    print(f"{name:28s} {avg(a,b):7.0f} txn/s")
PY
