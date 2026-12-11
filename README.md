# Percolator on etcd (+ serializable mode and history checker)

Atomic, snapshot-isolated transactions across three independent etcd clusters, using Google's Percolator protocol (Peng & Dabek, OSDI 2010). There is no coordinator: whoever meets an abandoned transaction finishes or undoes it by checking its primary key.

The report is `report/Percolator on etcd - Project Report.pdf`. Raw results are in `results/`.

## Requirements
- Rust 1.75+ (`rustup`)
- etcd and etcdctl 3.5.x on your PATH (https://github.com/etcd-io/etcd/releases)
- `protoc`, needed by the etcd-client crate (`apt install protobuf-compiler` / `brew install protobuf`), or set `PROTOC=/path/to/protoc`
- python3 with matplotlib (charts only)

## Quick start
```bash
cargo build --release
scripts/cluster.sh 1                  # shards A,B,C on ports 2379/3379/4379, timestamp oracle on 5379
./target/release/selftest             # 15 protocol tests -> ALL PASSED
scripts/demo.sh                       # guided 3-minute demo
scripts/reset.sh                      # stop everything, delete data
```

## Experiments
| | command | what it shows |
|---|---|---|
| E1+E2 | `PROCS=40 scripts/run_e1_e2.sh` | bank total intact under crashes; outcome per crash point |
| E3 | `scripts/run_e3.sh` | leader loss vs quorum loss (3 nodes per shard) |
| E4 | `./target/release/skew [--promote]` | write skew under SI, and the fix |
| E5 | `./target/release/bench contention` | abort rate vs hot keys |
| E6 | `./target/release/bench latency` (`PERC_PARALLEL=0` for sequential) | commit time breakdown |
| control | `scripts/run_negative_control.sh` | an injected bug is caught |
| E8 | `scripts/run_e8_all.sh` | history checker: SI shows only write skew (G2); serializable shows nothing; 2 planted bugs caught |
| E9 | `./target/release/bench isolation`, `./target/release/skew --serializable` | cost of serializable mode; write skew fixed |

Environment variables: `PERC_NODES` (nodes per shard), `PERC_TTL_MS` (lock TTL, default 3000), `PERC_PARALLEL` (default 1), `PERC_CRASHLOG`, `PERC_BUG=no-primary-check|ignore-locks`, `PERC_ISOLATION=si|serializable` (or `t.serializable = true` per transaction).

## Code map
- `src/keys.rs`: key layout `d/ l/ w/ m/ c/` and shard routing
- `src/records.rs`: lock and write records
- `src/shard.rs`: etcd client wrapper with retry
- `src/tso.rs`: timestamps from etcd revisions
- `src/txn.rs`: transaction, prewrite, commit
- `src/resolve.rs`: snapshot reads, check_txn_status, roll forward/back
- `src/faults.rs`: crash injection
- `src/bin/`: selftest, bank, skew, bench, listappend (history recorder)
- `checker/check_history.py`: Elle-style isolation checker (`python3 checker/check_history.py results/e8/si.jsonl`)
