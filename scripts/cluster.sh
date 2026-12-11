#!/usr/bin/env bash
# Start 3 data shards (A, B, C) + 1 timestamp cluster (T), each with N etcd nodes.
# Shard s, node i: client port 2379 + 1000*s + 2*i, peer port = client + 1.
# usage: scripts/cluster.sh [nodes_per_shard]   (default 1)
set -euo pipefail
N=${1:-1}
DIR=${PERC_DIR:-/tmp/perc}
mkdir -p "$DIR"
for s in 0 1 2 3; do
  peers=""
  for i in $(seq 0 $((N-1))); do
    p=$((2380 + 1000*s + 2*i)); peers="$peers,s${s}n${i}=http://127.0.0.1:$p"
  done
  peers=${peers#,}
  for i in $(seq 0 $((N-1))); do
    c=$((2379 + 1000*s + 2*i)); p=$((c + 1))
    # F-09: without auto-compaction, every old revision (hence every past TSO tick and every past
    # MVCC version) is kept forever; at the default 2GB quota etcd eventually refuses ALL writes,
    # including to /tso, which is a total outage, not just "old data piles up". This alone is not
    # garbage collection for Percolator's OWN records (rollback/write records older than the oldest
    # running transaction still need `scripts/gc.sh`; see F-09 in the report), but it is the
    # difference between "the demo can run for a day" and "etcd wedges itself in an hour".
    cmd="etcd --name s${s}n${i} --data-dir "$DIR/s${s}n${i}" \
      --listen-client-urls http://127.0.0.1:$c --advertise-client-urls http://127.0.0.1:$c \
      --listen-peer-urls http://127.0.0.1:$p --initial-advertise-peer-urls http://127.0.0.1:$p \
      --initial-cluster "$peers" --initial-cluster-token shard-$s --initial-cluster-state new \
      --auto-compaction-mode=revision --auto-compaction-retention=1000 \
      --log-level warn"
    echo "$cmd" > "$DIR/s${s}n${i}.cmd"   # scripts/node.sh start reuses it
    nohup $cmd > "$DIR/s${s}n${i}.log" 2>&1 &
    echo $! > "$DIR/s${s}n${i}.pid"
  done
done
# wait until every shard answers
for s in 0 1 2 3; do
  eps=$(for i in $(seq 0 $((N-1))); do printf "127.0.0.1:%d," $((2379 + 1000*s + 2*i)); done); eps=${eps%,}
  for t in $(seq 1 50); do
    if etcdctl --endpoints="$eps" endpoint health >/dev/null 2>&1; then break; fi; sleep 0.2
  done
done
echo "started 4 clusters x $N node(s) in $DIR"
