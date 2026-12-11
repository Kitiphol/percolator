//! E3/E5/E6 measurements.
use clap::{Parser, Subcommand};
use percolator_etcd::{Cluster, TxnError};
use rand::{rngs::StdRng, Rng, SeedableRng};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Parser)]
struct Cli { #[command(subcommand)] cmd: Cmd }

#[derive(Subcommand)]
enum Cmd {
    /// E5: throughput and abort rate vs number of hot keys
    Contention { #[arg(long, default_value = "2,5,10,100,1000")] keys: String, #[arg(long, default_value_t = 16)] clients: usize, #[arg(long, default_value_t = 8)] secs: u64 },
    /// E6: where a commit's time goes, by transaction size (no contention)
    Latency { #[arg(long, default_value = "1,2,4,8,16")] sizes: String, #[arg(long, default_value_t = 200)] reps: usize },
    /// E9: cost of serializable mode. Each txn reads `reads` keys and increments one OTHER key (the read-only keys are what validation checks)
    Isolation { #[arg(long, default_value = "100,1000")] keys: String, #[arg(long, default_value_t = 4)] reads: usize, #[arg(long, default_value_t = 16)] clients: usize, #[arg(long, default_value_t = 6)] secs: u64 },
    /// E3: committed transfers per 250 ms while the script kills/restarts etcd nodes
    Timeline { #[arg(long, default_value_t = 30)] secs: u64, #[arg(long, default_value_t = 8)] clients: usize, #[arg(long, default_value_t = 100)] accounts: usize },
}

fn pct(v: &mut Vec<f64>, p: f64) -> f64 {
    if v.is_empty() { return 0.0; }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap());
    v[((v.len() - 1) as f64 * p).round() as usize]
}

async fn transfer(cl: &Arc<Cluster>, rng: &mut StdRng, prefix: &str, n: usize) -> Result<(), TxnError> {
    let x = rng.gen_range(0..n);
    let mut y = rng.gen_range(0..n);
    while y == x { y = rng.gen_range(0..n); }
    let (kx, ky) = (format!("{prefix}:{x}"), format!("{prefix}:{y}"));
    let mut t = cl.begin().await?;
    let vx: i64 = t.get(&kx).await?.and_then(|v| v.parse().ok()).unwrap_or(0);
    let vy: i64 = t.get(&ky).await?.and_then(|v| v.parse().ok()).unwrap_or(0);
    t.put(&kx, &(vx - 1).to_string());
    t.put(&ky, &(vy + 1).to_string());
    t.commit().await.map(|_| ())
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let cl = Cluster::connect_env().await.unwrap();
    match cli.cmd {
        Cmd::Contention { keys, clients, secs } => {
            println!("| hot keys | clients | committed/s | aborted % | p50 ms | p99 ms (committed) |");
            println!("|---|---|---|---|---|---|");
            for n in keys.split(',').map(|s| s.parse::<usize>().unwrap()) {
                let prefix = format!("hot{n}");
                let ok = Arc::new(AtomicU64::new(0));
                let bad = Arc::new(AtomicU64::new(0));
                let deadline = Instant::now() + Duration::from_secs(secs);
                let mut hs = Vec::new();
                for c in 0..clients {
                    let (cl, ok, bad, prefix) = (cl.clone(), ok.clone(), bad.clone(), prefix.clone());
                    hs.push(tokio::spawn(async move {
                        let mut rng = StdRng::seed_from_u64(c as u64);
                        let mut lat = Vec::new();
                        while Instant::now() < deadline {
                            let t0 = Instant::now();
                            match transfer(&cl, &mut rng, &prefix, n).await {
                                Ok(()) => { ok.fetch_add(1, Ordering::Relaxed); lat.push(t0.elapsed().as_secs_f64() * 1e3); }
                                Err(e) if e.is_retryable() => { bad.fetch_add(1, Ordering::Relaxed); }
                                Err(e) => panic!("{e}"),
                            }
                        }
                        lat
                    }));
                }
                let mut lat = Vec::new();
                for h in hs { lat.extend(h.await.unwrap()); }
                let (o, b) = (ok.load(Ordering::Relaxed) as f64, bad.load(Ordering::Relaxed) as f64);
                println!("| {n} | {clients} | {:.0} | {:.1} | {:.1} | {:.1} |", o / secs as f64, 100.0 * b / (o + b).max(1.0), pct(&mut lat.clone(), 0.5), pct(&mut lat, 0.99));
            }
        }
        Cmd::Latency { sizes, reps } => {
            println!("| keys | shards touched (avg) | begin (TSO) | prewrite all | commit_ts (TSO) | commit primary | commit secondaries | total p50 | total p99 |");
            println!("|---|---|---|---|---|---|---|---|---|");
            for n in sizes.split(',').map(|s| s.parse::<usize>().unwrap()) {
                let mut ph = vec![Vec::new(); 5];
                let mut tot = Vec::new();
                let mut shards = 0usize;
                for r in 0..reps {
                    let keys: Vec<String> = (0..n).map(|i| format!("lat{n}:{r}:{i}")).collect();
                    let t0 = Instant::now();
                    let mut t = cl.begin().await.unwrap();
                    let t1 = Instant::now();
                    for k in &keys { t.put(k, "v"); }
                    t.prewrite_all().await.unwrap();
                    let t2 = Instant::now();
                    t.take_commit_ts().await.unwrap();
                    let t3 = Instant::now();
                    t.commit_primary().await.unwrap();
                    let t4 = Instant::now();
                    t.commit_secondaries().await;
                    let t5 = Instant::now();
                    let ms = |a: Instant, b: Instant| (b - a).as_secs_f64() * 1e3;
                    for (i, (a, b)) in [(t0, t1), (t1, t2), (t2, t3), (t3, t4), (t4, t5)].into_iter().enumerate() { ph[i].push(ms(a, b)); }
                    tot.push(ms(t0, t5));
                    let mut s: Vec<usize> = keys.iter().map(|k| percolator_etcd::keys::shard_of(k, 3)).collect();
                    s.sort(); s.dedup(); shards += s.len();
                }
                let m: Vec<String> = ph.iter_mut().map(|v| format!("{:.2}", pct(v, 0.5))).collect();
                println!("| {n} | {:.1} | {} | {:.2} | {:.2} |", shards as f64 / reps as f64, m.join(" | "), pct(&mut tot.clone(), 0.5), pct(&mut tot, 0.99));
            }
        }
        Cmd::Isolation { keys, reads, clients, secs } => {
            println!("| keys | isolation | committed/s | aborted % | of which serialization % | p50 ms | p99 ms |");
            println!("|---|---|---|---|---|---|---|");
            for n in keys.split(',').map(|s| s.parse::<usize>().unwrap()) {
                for ser in [false, true] {
                    let prefix = format!("iso{n}{}", if ser { "s" } else { "i" });
                    let (ok, bad, serb) = (Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)), Arc::new(AtomicU64::new(0)));
                    let deadline = Instant::now() + Duration::from_secs(secs);
                    let mut hs = Vec::new();
                    for c in 0..clients {
                        let (cl, ok, bad, serb, prefix) = (cl.clone(), ok.clone(), bad.clone(), serb.clone(), prefix.clone());
                        hs.push(tokio::spawn(async move {
                            let mut rng = StdRng::seed_from_u64(c as u64);
                            let mut lat = Vec::new();
                            while Instant::now() < deadline {
                                let t0 = Instant::now();
                                let r: Result<(), TxnError> = async {
                                    let mut t = cl.begin().await?;
                                    t.serializable = ser;
                                    let mut sum = 0i64;
                                    for _ in 0..reads { sum += t.get(&format!("{prefix}:{}", rng.gen_range(0..n))).await?.and_then(|v| v.parse().ok()).unwrap_or(0); }
                                    let w = format!("{prefix}:{}", rng.gen_range(0..n));
                                    let v: i64 = t.get(&w).await?.and_then(|v| v.parse().ok()).unwrap_or(0);
                                    t.put(&w, &(v + 1 + sum % 2).to_string());
                                    t.commit().await.map(|_| ())
                                }.await;
                                match r {
                                    Ok(()) => { ok.fetch_add(1, Ordering::Relaxed); lat.push(t0.elapsed().as_secs_f64() * 1e3); }
                                    Err(TxnError::SerializationConflict(_)) => { bad.fetch_add(1, Ordering::Relaxed); serb.fetch_add(1, Ordering::Relaxed); }
                                    Err(e) if e.is_retryable() => { bad.fetch_add(1, Ordering::Relaxed); }
                                    Err(e) => panic!("{e}"),
                                }
                            }
                            lat
                        }));
                    }
                    let mut lat = Vec::new();
                    for h in hs { lat.extend(h.await.unwrap()); }
                    let (o, b, sb) = (ok.load(Ordering::Relaxed) as f64, bad.load(Ordering::Relaxed) as f64, serb.load(Ordering::Relaxed) as f64);
                    println!("| {n} | {} | {:.0} | {:.1} | {:.1} | {:.1} | {:.1} |", if ser { "serializable" } else { "SI" },
                        o / secs as f64, 100.0 * b / (o + b).max(1.0), 100.0 * sb / (o + b).max(1.0), pct(&mut lat.clone(), 0.5), pct(&mut lat, 0.99));
                }
            }
        }
        Cmd::Timeline { secs, clients, accounts } => {
            let ok = Arc::new(AtomicU64::new(0));
            let deadline = Instant::now() + Duration::from_secs(secs);
            for c in 0..clients {
                let (cl, ok) = (cl.clone(), ok.clone());
                tokio::spawn(async move {
                    let mut rng = StdRng::seed_from_u64(100 + c as u64);
                    while Instant::now() < deadline {
                        if transfer(&cl, &mut rng, "acct", accounts).await.is_ok() { ok.fetch_add(1, Ordering::Relaxed); }
                    }
                });
            }
            let start = Instant::now();
            let mut last = 0;
            while Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let now = ok.load(Ordering::Relaxed);
                println!("{:.2},{}", start.elapsed().as_secs_f64(), (now - last) * 4);
                last = now;
            }
        }
    }
}
