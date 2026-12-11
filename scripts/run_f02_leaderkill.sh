#!/usr/bin/env bash
# F-01/F-02: every crash experiment before this one ran against a SINGLE-node etcd per shard, so
# "etcd call fails" always meant "the one process is gone" (kill -9 fails fast, no reader ever
# waits on a lock whose shard is unreachable). That is NOT the failure this project's own build
# guide calls out as the interesting one: an RPC that the server actually applied, but whose
# response never reaches the client, so the client (wrongly) believes it failed and may retry.
# That requires something more than one node to go wrong: a write that lands at the old Raft
# LEADER of a real multi-node group right as that leader dies, so the apply can complete on a
# quorum before the client's connection drops.
#
# This script is real, not simulated: 3-node etcd shards, the actual Raft leader of a shard
# killed with SIGKILL (not SIGSTOP — to also exercise F-03's new RPC timeouts against a genuinely
# gone peer, not just a frozen one) at a random moment while bank workers are mid-transaction, and
# a liveness+safety audit afterwards.
#
# Honest scope: this is leader death during normal operation, which Raft already tolerates by
# design (a client's in-flight RPC can fail while a new leader is elected) — it is a stronger,
# more realistic version of E1/E2's single-node crash tests, not a true network partition,
# SIGSTOP-past-TTL, or clock-skew test. Those remain open (see the report's F-02 discussion).
set -uo pipefail
cd "$(dirname "$0")/.."
B=./target/release/bank
export PERC_TTL_MS=${PERC_TTL_MS:-2000}
export PERC_NODES=3
ACC=${ACC:-30}; BAL=${BAL:-1000}
# One round per shard, each killing a DIFFERENT shard's leader: killing 2 of 3 nodes in the SAME
# shard would drop it below quorum and wedge the test, so this deliberately never does that.
OUT=results; mkdir -p "$OUT"
scripts/reset.sh >/dev/null
scripts/cluster.sh 3 >/dev/null
$B seed --accounts $ACC --balance $BAL

leader_pid() { # $1 = shard index 0..2
  local s=$1 eps="" leader_id="" i
  for i in 0 1 2; do eps="$eps,127.0.0.1:$((2379 + 1000*s + 2*i))"; done
  eps=${eps#,}
  local out; out=$(etcdctl --endpoints="$eps" endpoint status -w json 2>/dev/null) || return 1
  leader_id=$(python3 -c "
import json,sys
data=json.loads('''$out''')
# the leader field is the same on every row once elected; take the first row's view
print(data[0]['Status']['leader'])
" 2>/dev/null)
  [ -z "$leader_id" ] && return 1
  for i in 0 1 2; do
    local c=$((2379 + 1000*s + 2*i))
    local id; id=$(etcdctl --endpoints="127.0.0.1:$c" endpoint status -w json 2>/dev/null | python3 -c "import json,sys;print(json.load(sys.stdin)[0]['Status']['header']['member_id'])" 2>/dev/null)
    if [ "$id" = "$leader_id" ]; then cat "/tmp/perc/s${s}n${i}.pid"; return 0; fi
  done
  return 1
}

for s in 0 1 2; do
  echo "== shard $s: starting workers, killing its leader mid-flight"
  $B worker --accounts $ACC --txns 40 --tasks 4 --seed $RANDOM >> "$OUT/f02_workers.jsonl" 2>/dev/null &
  WPID=$!
  sleep 0.15
  pid=$(leader_pid "$s") || { echo "  (could not find leader for shard $s, skipping kill)"; wait $WPID; continue; }
  echo "  killing shard $s leader pid=$pid"
  kill -9 "$pid" 2>/dev/null
  wait $WPID
done
echo "== final audit"
sleep 1.5
$B audit --accounts $ACC --balance $BAL | tee "$OUT/f02_final.json"
