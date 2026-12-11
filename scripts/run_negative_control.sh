#!/usr/bin/env bash
# Negative control: inject a real bug (resolvers skip the primary check) and show E1/E2 catch it.
# Writes results/negative/; run scripts/run_e1_e2.sh again afterwards to restore the normal results.
cd "$(dirname "$0")/.."
mkdir -p results/negative
PERC_BUG=no-primary-check POINTS="after-primary-commit mid-secondaries" PROCS=${PROCS:-16} CRASH_RATE=0.05 \
  scripts/run_e1_e2.sh > results/negative/output.txt 2>&1
tail -14 results/negative/output.txt
