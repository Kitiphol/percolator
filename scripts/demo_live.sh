#!/usr/bin/env bash
# 90-second live demo for the talk. Three beats, ~20s of compute in total.
#   scripts/demo_live.sh          pause between beats (press enter to advance)
#   scripts/demo_live.sh --fast   no pauses, for recording
set -e; cd "$(dirname "$0")/.."
PAUSE=1; [ "$1" = "--fast" ] && PAUSE=0
rule() { echo; printf '\033[1m%s\033[0m\n' "$*"; }
beat() { rule "$*"; [ "$PAUSE" = 1 ] && read -rp $'\033[2m(enter)\033[0m ' _ || true; }
RUN='POINTS=after-primary-commit mid-secondaries'

beat "0 · three data shards + a timestamp oracle"
scripts/reset.sh >/dev/null 2>&1; scripts/cluster.sh 1 >/tmp/demo-cluster.log 2>&1
./target/release/bank seed --accounts 100 --balance 1000 >/dev/null
echo "100 accounts x 1000 = 100000 in the system"

beat "1 · transfers, with the client killed at two commit points"
PROCS=8 POINTS="after-primary-commit mid-secondaries" CRASH_RATE=0.05 \
  scripts/run_e1_e2.sh 2>&1 | grep -E 'final audit|^\{|^\| (crash|---|after|mid)' | head -8

beat "2 · identical command, one environment variable: resolvers skip the primary check"
PERC_BUG=no-primary-check PROCS=8 POINTS="after-primary-commit mid-secondaries" CRASH_RATE=0.05 \
  scripts/run_e1_e2.sh 2>&1 | grep -E 'ATOMICITY|final audit|^\{|^\| (after|mid)' | head -8

beat "3 · write skew: two doctors, one rule, plain snapshot isolation then the serializable mode"
./target/release/skew --trials 20
./target/release/skew --trials 20 --promote

rule "done"
