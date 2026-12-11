//! E8: record a history for the checker (checker/check_history.py).
//! Each key holds a JSON list of integers. A transaction is 1-4 random operations:
//!   read k         -> records the list it saw
//!   append k e     -> adds a globally unique element e (implemented as read-modify-write)
//! Because every element is unique and lists only grow, the order of a key's versions can be
//! recovered from the lists themselves, without trusting the database's timestamps (Elle's idea).
//! History lines (JSONL): {"type":"invoke"|"ok"|"fail", "p", "start", "commit", "ops":[...]}
//! An invoke with no matching ok/fail (the process crashed) is "info": outcome unknown.
use clap::{Parser, Subcommand};
use percolator_etcd::faults::CrashPoint;
use percolator_etcd::{Cluster, TxnError};
use rand::{rngs::StdRng, Rng, SeedableRng};
use serde_json::{json, Value};
use std::io::Write;
use std::sync::{Arc, Mutex};

#[derive(Parser)]
struct Cli { #[command(subcommand)] cmd: Cmd }

#[derive(Subcommand)]
enum Cmd {
    /// Run random list-append transactions and append them to the history file
    Run {
        #[arg(long)] history: String,
        /// process id (makes elements unique across processes)
        #[arg(long, default_value_t = 0)] proc: u64,
        #[arg(long, default_value_t = 8)] keys: usize,
        #[arg(long, default_value_t = 8)] tasks: usize,
        #[arg(long, default_value_t = 100)] txns: usize,
        #[arg(long, default_value_t = 0.0)] crash_rate: f64,
        #[arg(long)] serializable: bool,
        /// fraction of operations that are reads (the rest are appends)
        #[arg(long, default_value_t = 0.5)] read_frac: f64,
    },
    /// Read every key in one snapshot and record it (run when everything is quiet)
    FinalRead { #[arg(long)] history: String, #[arg(long, default_value_t = 8)] keys: usize },
}

fn key(i: usize) -> String { format!("la:{i}") }

fn parse(v: Option<String>) -> Vec<u64> { v.and_then(|s| serde_json::from_str(&s).ok()).unwrap_or_default() }

struct Hist(Mutex<std::fs::File>);
impl Hist {
    fn open(path: &str) -> Self { Hist(Mutex::new(std::fs::OpenOptions::new().create(true).append(true).open(path).unwrap())) }
    // one write() per line: survives the process exiting right after (it is in the OS page cache)
    fn log(&self, v: Value) { let mut f = self.0.lock().unwrap(); f.write_all(format!("{v}\n").as_bytes()).unwrap(); }
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let cl = Cluster::connect_env().await.unwrap();
    match cli.cmd {
        Cmd::Run { history, proc, keys, tasks, txns, crash_rate, serializable, read_frac } => {
            let h = Arc::new(Hist::open(&history));
            let mut hs = Vec::new();
            for task in 0..tasks {
                let (cl, h) = (cl.clone(), h.clone());
                hs.push(tokio::spawn(async move {
                    let mut rng = StdRng::seed_from_u64(proc * 1000 + task as u64 + 7);
                    let mut next = 0u64;
                    for _ in 0..txns {
                        let mut t = match cl.begin().await { Ok(t) => t, Err(_) => continue };
                        t.serializable = serializable;
                        if rng.gen_bool(crash_rate) {
                            let all = [CrashPoint::AfterPrimaryPrewrite, CrashPoint::AfterAllPrewrites, CrashPoint::AfterCommitTs, CrashPoint::AfterPrimaryCommit, CrashPoint::MidSecondaries];
                            t.crash = Some(all[rng.gen_range(0..all.len())]);
                        }
                        let mut ops = Vec::new();
                        let n = rng.gen_range(1..=4);
                        let mut failed = false;
                        for _ in 0..n {
                            let k = key(rng.gen_range(0..keys));
                            let cur = match t.get(&k).await { Ok(v) => parse(v), Err(_) => { failed = true; break } };
                            if rng.gen_bool(read_frac) {
                                ops.push(json!(["r", k, cur]));
                            } else {
                                // element = proc * 10^9 + task * 10^6 + counter: unique everywhere
                                next += 1;
                                let e = proc * 1_000_000_000 + task as u64 * 1_000_000 + next;
                                let mut l = cur;
                                l.push(e);
                                t.put(&k, &serde_json::to_string(&l).unwrap());
                                ops.push(json!(["append", k, e]));
                            }
                        }
                        if failed { continue; } // failed while reading: never tried to commit, wrote nothing
                        let start = t.start_ts();
                        h.log(json!({"type": "invoke", "p": proc, "start": start, "ops": ops}));
                        match t.commit().await {
                            Ok(c) => h.log(json!({"type": "ok", "p": proc, "start": start, "commit": c})),
                            Err(e @ (TxnError::WriteConflict(_) | TxnError::LockConflict(_) | TxnError::Aborted | TxnError::SerializationConflict(_))) =>
                                h.log(json!({"type": "fail", "p": proc, "start": start, "error": e.to_string()})),
                            Err(_) => {} // unknown outcome (e.g. etcd unreachable): leave it as info
                        }
                    }
                }));
            }
            for x in hs { x.await.unwrap(); }
        }
        Cmd::FinalRead { history, keys } => {
            let h = Hist::open(&history);
            let t = cl.begin().await.unwrap();
            let mut ops = Vec::new();
            for i in 0..keys { ops.push(json!(["r", key(i), parse(t.get(&key(i)).await.unwrap())])); }
            h.log(json!({"type": "invoke", "p": "final", "start": t.start_ts(), "ops": ops}));
            h.log(json!({"type": "ok", "p": "final", "start": t.start_ts(), "commit": t.start_ts(), "final": true}));
        }
    }
}
