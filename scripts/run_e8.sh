#!/usr/bin/env bash
# E8: record histories and check them with checker/check_history.py.
# Each run: fresh clusters, PROCS list-append processes (2 at a time, 8 tasks each), optional
# crashes (CRASH_RATE), then a final read of every key once abandoned locks have expired.
# usage: scripts/run_e8.sh NAME [listappend flags...]     (env: PERC_BUG, CRASH_RATE, PROCS)
set -uo pipefail
cd "$(dirname "$0")/.."
NAME=$1; shift
OUT=results/e8; mkdir -p $OUT; H=$OUT/$NAME.jsonl; rm -f $H
export PERC_TTL_MS=${PERC_TTL_MS:-1000}
scripts/reset.sh >/dev/null; scripts/cluster.sh 1 >/dev/null
P=${PROCS:-8}
for i in $(seq 1 $P); do
  ./target/release/listappend run --history $H --proc $i --txns 60 --tasks 8 --keys 8 --crash-rate ${CRASH_RATE:-0} "$@" 2>/dev/null &
  if (( i % 2 == 0 )); then wait; fi
done
wait; sleep 1.3
./target/release/listappend final-read --history $H
echo "== $NAME ${PERC_BUG:+(bug: $PERC_BUG)} ${CRASH_RATE:+(crash rate $CRASH_RATE)}"
python3 checker/check_history.py $H --json $OUT/$NAME.result.json | tee $OUT/$NAME.txt
