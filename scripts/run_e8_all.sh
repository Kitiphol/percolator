#!/usr/bin/env bash
# All E8 runs: both isolation levels with and without crashes, then two planted bugs.
cd "$(dirname "$0")/.."
scripts/run_e8.sh si
scripts/run_e8.sh serializable --serializable
CRASH_RATE=0.03 scripts/run_e8.sh si-crash
CRASH_RATE=0.03 scripts/run_e8.sh serializable-crash --serializable
PERC_BUG=ignore-locks scripts/run_e8.sh bug-ignore-locks
PERC_BUG=no-primary-check PERC_TTL_MS=40 CRASH_RATE=0.05 PROCS=80 scripts/run_e8.sh bug-no-primary-check
python3 checker/summarize_e8.py > results/e8/summary.md; cat results/e8/summary.md
