#!/usr/bin/env bash
# E1 (bank invariant under concurrency + crashes) and E2 (crash-point table).
# For each crash point: 16 worker processes (4 at a time, 4 tasks each) crash with probability
# CRASH_RATE per transaction, while an auditor checks the total in fresh snapshots the whole time.
set -uo pipefail
cd "$(dirname "$0")/.."
B=./target/release/bank
export PERC_TTL_MS=${PERC_TTL_MS:-1000}
ACC=${ACC:-100}; BAL=${BAL:-1000}; CRASH_RATE=${CRASH_RATE:-0.02}; PROCS=${PROCS:-16}
OUT=results; mkdir -p $OUT; LOG=$OUT/crashlog.txt; : > $LOG; : > $OUT/e1_audits.jsonl; : > $OUT/e1_workers.jsonl
export PERC_CRASHLOG=$LOG
scripts/reset.sh >/dev/null; scripts/cluster.sh ${PERC_NODES:-1} >/dev/null
$B seed --accounts $ACC --balance $BAL

auditor() { while [ -f $OUT/.running ]; do $B audit --accounts $ACC --balance $BAL >> $OUT/e1_audits.jsonl; sleep 0.3; done; }
touch $OUT/.running; auditor & AUD=$!

run_point() { # $1 = crash-point flag(s); waits only for its own workers, never the auditor
  local pids=()
  for i in $(seq 1 $PROCS); do
    $B worker --accounts $ACC --txns 25 --tasks 4 $1 --crash-rate $CRASH_RATE --seed $RANDOM >> $OUT/e1_workers.jsonl 2>/dev/null &
    pids+=($!)
    if (( i % 4 == 0 )); then wait "${pids[@]}"; pids=(); fi
  done
  [ ${#pids[@]} -gt 0 ] && wait "${pids[@]}"
}
for p in ${POINTS:-after-primary-prewrite after-all-prewrites after-commit-ts after-primary-commit mid-secondaries}; do
  echo "== crash point $p"; run_point "--crash-point $p"
done
[ -z "${POINTS:-}" ] && { echo "== random crash points"; run_point "--random-point"; }
rm -f $OUT/.running; wait $AUD
sleep 1.2   # let the last abandoned locks pass their TTL
echo "== final audit"; $B audit --accounts $ACC --balance $BAL | tee $OUT/e1_final.json
echo "== crash outcomes (E2)"; $B inspect-crashes $LOG | tee $OUT/e2_table.md
python3 - <<'PY'
import json
a=[json.loads(l) for l in open("results/e1_audits.jsonl") if l.strip()]
w=[json.loads(l) for l in open("results/e1_workers.jsonl") if l.strip()]
crashes=sum(1 for l in open("results/crashlog.txt"))
s=dict(audits=len(a), audits_ok=sum(x["ok"] for x in a), worker_processes_finished=len(w),
       committed_in_finished_procs=sum(x["committed"] for x in w), conflicts=sum(x["conflicts"] for x in w),
       errors=sum(x["errors"] for x in w), crashes=crashes)
print(json.dumps(s)); json.dump(s, open("results/e1_summary.json","w"))
PY
