//! The bank: the end-to-end correctness test (experiments E1, E2).
//! N accounts, each starting with a balance; workers move money in 3-account transactions
//! (x pays y and z) and may crash at a chosen commit step. Money is never created or destroyed,
//! so a snapshot sum that ever differs from N*balance is a bug.
use clap::{Parser, Subcommand};
use percolator_etcd::faults::CrashPoint;
use percolator_etcd::resolve::Outcome;
use percolator_etcd::{Cluster, Transaction, TxnError};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create the accounts (one ordinary transaction)
    Seed { #[arg(long, default_value_t = 100)] accounts: usize, #[arg(long, default_value_t = 1000)] balance: i64 },
    /// Run transfers; optionally crash the whole process at a commit step
    Worker {
        #[arg(long, default_value_t = 100)] accounts: usize,
        /// transfers per task
        #[arg(long, default_value_t = 50)] txns: usize,
        /// concurrent tasks in this process (a crash kills all of them mid-flight)
        #[arg(long, default_value_t = 4)] tasks: usize,
        #[arg(long, value_enum)] crash_point: Option<CrashPoint>,
        /// pick a random crash point for each crashing transaction
        #[arg(long)] random_point: bool,
        /// probability that a transaction is set to crash
        #[arg(long, default_value_t = 0.0)] crash_rate: f64,
        #[arg(long, default_value_t = 1)] seed: u64,
        /// use Transaction::run() (F-04/F-07's safe retry+priority path) instead of one raw
        /// commit per transfer. NOT compatible with crash injection: run() would retry straight
        /// past a deliberate crash, which exists to test the ONE-SHOT atomicity invariant, not
        /// survival. Use this to actually exercise run()'s indeterminate-outcome handling and
        /// wait-die priority carrying under real contention/faults, instead of leaving that code
        /// unreachable (a gap an independent review of this project specifically flagged).
        #[arg(long)] safe_retry: bool,
    },
    /// Read every account in one snapshot (resolving locks) and check the total
    Audit { #[arg(long, default_value_t = 100)] accounts: usize, #[arg(long, default_value_t = 1000)] balance: i64 },
    /// For each crashed transaction in the crash log: what happened to each key?
    InspectCrashes { log: String },
}

fn acct(i: usize) -> String {
    format!("acct:{i:04}")
}

async fn transfer(cl: &Arc<Cluster>, rng: &mut StdRng, n: usize, crash: Option<CrashPoint>) -> Result<u64, TxnError> {
    let x = rng.gen_range(0..n);
    let mut y = rng.gen_range(0..n);
    while y == x { y = rng.gen_range(0..n); }
    let mut z = rng.gen_range(0..n);
    while z == x || z == y { z = rng.gen_range(0..n); }
    let mut t = cl.begin().await?;
    t.crash = crash;
    let bal = |s: Option<String>| s.and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
    let (vx, vy, vz) = (bal(t.get(&acct(x)).await?), bal(t.get(&acct(y)).await?), bal(t.get(&acct(z)).await?));
    let a = rng.gen_range(0..=vx.min(20));
    let b = rng.gen_range(0..=(vx - a).min(20));
    t.put(&acct(x), &(vx - a - b).to_string());
    t.put(&acct(y), &(vy + a).to_string());
    t.put(&acct(z), &(vz + b).to_string());
    t.commit().await
}

/// Same transfer, but through `Transaction::run()` — the F-04/F-07 safe-retry path (indeterminate
/// commit outcomes checked before redoing anything; the original attempt's priority carried across
/// retries for wait-die). An independent review of this project found that path was correctly
/// written but never actually called by anything, so its "fixed" status rested on code review
/// alone, not on any test or experiment. This is that missing caller. Amounts are derived from the
/// read balances (not an external RNG) because `run()` calls its closure fresh on every retry with
/// a brand-new `Transaction`, and a closure that mutates outside state across awaits that way is
/// awkward in async Rust for no real benefit here.
async fn transfer_safe(cl: &Arc<Cluster>, x: usize, y: usize, z: usize) -> Result<(), TxnError> {
    Transaction::run(cl, async move |t| {
        let bal = |s: Option<String>| s.and_then(|v| v.parse::<i64>().ok()).unwrap_or(0);
        let (vx, vy, vz) = (bal(t.get(&acct(x)).await?), bal(t.get(&acct(y)).await?), bal(t.get(&acct(z)).await?));
        let a = vx.min(20) / 2;
        let b = (vx - a).min(20) / 2;
        t.put(&acct(x), &(vx - a - b).to_string());
        t.put(&acct(y), &(vy + a).to_string());
        t.put(&acct(z), &(vz + b).to_string());
        Ok(())
    })
    .await
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt().with_env_filter(tracing_subscriber::EnvFilter::from_default_env()).init();
    let cli = Cli::parse();
    let cl = Cluster::connect_env().await.expect("connect");
    match cli.cmd {
        Cmd::Seed { accounts, balance } => {
            let mut t = cl.begin().await.unwrap();
            for i in 0..accounts { t.put(&acct(i), &balance.to_string()); }
            let c = t.commit().await.expect("seed");
            println!("seeded {accounts} accounts x {balance} at ts {c}");
        }
        Cmd::Worker { accounts, txns, tasks, crash_point, random_point, crash_rate, seed, safe_retry } => {
            assert!(!(safe_retry && (crash_point.is_some() || random_point || crash_rate > 0.0)),
                "--safe-retry retries straight past a crash point; it can't be combined with crash injection");
            let mut hs = Vec::new();
            for task in 0..tasks {
                let cl = cl.clone();
                hs.push(tokio::spawn(async move {
                    let mut rng = StdRng::seed_from_u64(seed * 1000 + task as u64);
                    let (mut ok, mut conflict, mut other) = (0u64, 0u64, 0u64);
                    for _ in 0..txns {
                        if safe_retry {
                            let x = rng.gen_range(0..accounts);
                            let mut y = rng.gen_range(0..accounts);
                            while y == x { y = rng.gen_range(0..accounts); }
                            let mut z = rng.gen_range(0..accounts);
                            while z == x || z == y { z = rng.gen_range(0..accounts); }
                            match transfer_safe(&cl, x, y, z).await {
                                Ok(()) => ok += 1,
                                Err(e) if e.is_retryable() || e.is_indeterminate() => conflict += 1,
                                Err(e) => { other += 1; tracing::error!(error = %e, "transfer_safe failed"); }
                            }
                            continue;
                        }
                        let crash = if rng.gen_bool(crash_rate) {
                            if random_point {
                                let all = [CrashPoint::AfterPrimaryPrewrite, CrashPoint::AfterAllPrewrites, CrashPoint::AfterCommitTs, CrashPoint::AfterPrimaryCommit, CrashPoint::MidSecondaries];
                                Some(all[rng.gen_range(0..all.len())])
                            } else { crash_point }
                        } else { None };
                        match transfer(&cl, &mut rng, accounts, crash).await {
                            Ok(_) => ok += 1,
                            Err(e) if e.is_retryable() => conflict += 1,
                            Err(e) => { other += 1; tracing::error!(error = %e, "transfer failed"); }
                        }
                    }
                    (ok, conflict, other)
                }));
            }
            let (mut ok, mut conflict, mut other) = (0, 0, 0);
            for h in hs { let (a, b, c) = h.await.unwrap(); ok += a; conflict += b; other += c; }
            println!("{{\"committed\":{ok},\"conflicts\":{conflict},\"errors\":{other}}}");
        }
        Cmd::Audit { accounts, balance } => {
            let t = cl.begin().await.unwrap();
            let mut sum = 0i64;
            let mut neg = 0;
            for i in 0..accounts {
                let v: i64 = t.get(&acct(i)).await.unwrap().and_then(|v| v.parse().ok()).unwrap_or(0);
                if v < 0 { neg += 1; }
                sum += v;
            }
            let mut locks = 0;
            for s in &cl.shards { locks += s.scan_prefix("l/").await.unwrap().len(); }
            let expect = accounts as i64 * balance;
            println!("{{\"snapshot\":{},\"sum\":{sum},\"expected\":{expect},\"negative\":{neg},\"locks_left_after_audit\":{locks},\"ok\":{}}}", t.start_ts(), sum == expect && neg == 0);
            if sum != expect || neg != 0 { std::process::exit(1); }
        }
        Cmd::InspectCrashes { log } => {
            let text = std::fs::read_to_string(&log).unwrap_or_default();
            // point -> (crashes, all-committed, all-rolled-back/no-trace, atomicity violations, wrong-outcome)
            let mut stats: BTreeMap<String, [u64; 5]> = BTreeMap::new();
            for line in text.lines() {
                let mut p = line.split_whitespace();
                let (Some(point), Some(start), Some(keys)) = (p.next(), p.next(), p.next()) else { continue };
                let start: u64 = start.parse().unwrap();
                let mut outs = Vec::new();
                for k in keys.split(',') {
                    // a read resolves any lock left behind; then inspect
                    let now = cl.next_ts().await.unwrap();
                    cl.read(k, now).await.unwrap();
                    outs.push(cl.outcome(k, start).await.unwrap());
                }
                let committed: Vec<_> = outs.iter().filter(|o| matches!(o, Outcome::Committed(_))).collect();
                let all_committed = committed.len() == outs.len() && committed.iter().all(|o| *o == committed[0]);
                let none_committed = committed.is_empty() && !outs.contains(&Outcome::Locked);
                let should_commit = matches!(point, "after-primary-commit" | "mid-secondaries");
                let e = stats.entry(point.to_string()).or_default();
                e[0] += 1;
                if all_committed { e[1] += 1; }
                if none_committed { e[2] += 1; }
                if !all_committed && !none_committed { e[3] += 1; eprintln!("ATOMICITY VIOLATION {line}: {outs:?}"); }
                if (should_commit && !all_committed) || (!should_commit && !none_committed) { e[4] += 1; }
            }
            println!("| crash point | crashes | all keys committed | all keys rolled back | partial (atomicity bug) | unexpected outcome |");
            println!("|---|---|---|---|---|---|");
            let mut bad = 0;
            for (k, v) in &stats {
                println!("| {k} | {} | {} | {} | {} | {} |", v[0], v[1], v[2], v[3], v[4]);
                bad += v[3] + v[4];
            }
            if bad > 0 { std::process::exit(1); }
        }
    }
}
