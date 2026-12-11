#!/usr/bin/env bash
# 3-minute live demo: protocol tests, a crash run with its outcome table, and write skew.
set -e; cd "$(dirname "$0")/.."
step() { echo; echo "=== $* ==="; read -rp "(enter) " _; }
step "Start 3 data shards + timestamp oracle"; scripts/reset.sh; scripts/cluster.sh 1
step "Protocol tests"; ./target/release/selftest
step "Bank with crashes at every commit step (about 1 min)"; PROCS=8 scripts/run_e1_e2.sh | tail -12
step "Write skew: plain snapshot isolation, then the fix"; ./target/release/skew --trials 20; ./target/release/skew --trials 20 --promote
