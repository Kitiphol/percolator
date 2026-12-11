//! Runs the build guide's Part 1-4 tests against live etcd clusters (start them with scripts/cluster.sh).
use percolator_etcd::keys::{lock_key, shard_of};
use percolator_etcd::resolve::Outcome;
use percolator_etcd::{Cluster, Config, TxnError};
use std::collections::HashSet;
use std::sync::Arc;
use std::time::{Duration, Instant};

type R = Result<(), String>;

macro_rules! check {
    ($cond:expr, $($msg:tt)*) => { if !$cond { return Err(format!($($msg)*)); } };
}

/// Two key names on different shards (prefix keeps tests independent).
fn pair(prefix: &str) -> (String, String) {
    let a = format!("{prefix}:alice");
    let mut i = 0;
    loop {
        let b = format!("{prefix}:bob{i}");
        if shard_of(&a, 3) != shard_of(&b, 3) { return (a, b); }
        i += 1;
    }
}

async fn put_commit(cl: &Arc<Cluster>, kvs: &[(&str, Option<&str>)]) -> Result<u64, TxnError> {
    let mut t = cl.begin().await?;
    for (k, v) in kvs {
        match v { Some(v) => t.put(k, v), None => t.delete(k) }
    }
    t.commit().await
}

async fn no_locks(cl: &Arc<Cluster>) -> Result<bool, TxnError> {
    for s in &cl.shards {
        if !s.scan_prefix("l/").await?.is_empty() { return Ok(false); }
    }
    Ok(true)
}

async fn p1_tso(cl: Arc<Cluster>) -> R {
    let mut handles = Vec::new();
    for _ in 0..8 {
        let cl = cl.clone();
        handles.push(tokio::spawn(async move {
            let mut v = Vec::new();
            for _ in 0..1000 { v.push(cl.next_ts().await.unwrap()); }
            v
        }));
    }
    let mut all = HashSet::new();
    for h in handles {
        let v = h.await.unwrap();
        check!(v.windows(2).all(|w| w[0] < w[1]), "a task's timestamps did not strictly increase");
        for x in v { check!(all.insert(x), "duplicate timestamp {x}"); }
    }
    check!(all.len() == 8000, "expected 8000 distinct timestamps");
    Ok(())
}

async fn p2_versions(cl: Arc<Cluster>) -> R {
    let before = cl.next_ts().await.unwrap();
    let key = format!("p2:{before}:alice"); // fresh key each run
    let k = key.as_str();
    let c1 = put_commit(&cl, &[(k, Some("100"))]).await.map_err(|e| e.to_string())?;
    let mid = cl.next_ts().await.unwrap();
    let c2 = put_commit(&cl, &[(k, Some("70"))]).await.map_err(|e| e.to_string())?;
    let after = cl.next_ts().await.unwrap();
    let r = |t| { let cl = cl.clone(); async move { cl.read(k, t).await.unwrap() } };
    check!(r(before).await.is_none(), "read before first commit should be empty");
    check!(r(c1).await.as_deref() == Some("100"), "read at c1 should be 100");
    check!(r(mid).await.as_deref() == Some("100"), "read between commits should be 100");
    check!(r(c2).await.as_deref() == Some("70"), "read at c2 should be 70");
    check!(r(after).await.as_deref() == Some("70"), "read after should be 70");
    // delete, and a rolled-back write in between
    let mut t = cl.begin().await.unwrap();
    t.put(k, "999");
    t.prewrite_all().await.map_err(|e| e.to_string())?;
    cl.rollback_key(k, &t.lock_for(k)).await.unwrap();
    let after_rb = cl.next_ts().await.unwrap();
    check!(r(after_rb).await.as_deref() == Some("70"), "rollback record must be skipped (got not 70)");
    let c3 = put_commit(&cl, &[(k, None)]).await.map_err(|e| e.to_string())?;
    check!(r(c3).await.is_none(), "read after delete should be empty");
    check!(r(c3 - 1).await.as_deref() == Some("70"), "read just before delete should be 70");
    // read your own writes
    let mut t = cl.begin().await.unwrap();
    t.put(k, "5");
    check!(t.get(k).await.unwrap().as_deref() == Some("5"), "own write not visible");
    t.delete(k);
    check!(t.get(k).await.unwrap().is_none(), "own delete not visible");
    // snapshot stability
    put_commit(&cl, &[(k, Some("1"))]).await.map_err(|e| e.to_string())?;
    let reader = cl.begin().await.unwrap();
    let first = reader.get(k).await.unwrap();
    put_commit(&cl, &[(k, Some("2"))]).await.map_err(|e| e.to_string())?;
    check!(reader.get(k).await.unwrap() == first, "snapshot changed during a transaction");
    Ok(())
}

async fn p3_transfer(cl: Arc<Cluster>) -> R {
    let (a, b) = pair("p3t");
    put_commit(&cl, &[(&a, Some("100")), (&b, Some("50"))]).await.map_err(|e| e.to_string())?;
    let mut t = cl.begin().await.unwrap();
    let before_commit = t.start_ts();
    let va: i64 = t.get(&a).await.unwrap().unwrap().parse().unwrap();
    let vb: i64 = t.get(&b).await.unwrap().unwrap().parse().unwrap();
    t.put(&a, &(va - 30).to_string());
    t.put(&b, &(vb + 30).to_string());
    let c = t.commit().await.map_err(|e| e.to_string())?;
    check!(cl.read(&a, c).await.unwrap().as_deref() == Some("70"), "alice should be 70");
    check!(cl.read(&b, c).await.unwrap().as_deref() == Some("80"), "bob should be 80");
    check!(cl.read(&a, before_commit).await.unwrap().as_deref() == Some("100"), "old snapshot should still see 100");
    check!(no_locks(&cl).await.unwrap(), "locks left behind");
    Ok(())
}

async fn p3_write_conflict(cl: Arc<Cluster>) -> R {
    let k = "p3w:k";
    put_commit(&cl, &[(k, Some("0"))]).await.map_err(|e| e.to_string())?;
    let mut t1 = cl.begin().await.unwrap();
    let mut t2 = cl.begin().await.unwrap();
    t1.get(k).await.unwrap();
    t2.get(k).await.unwrap();
    t1.put(k, "t1");
    t2.put(k, "t2");
    t1.commit().await.map_err(|e| e.to_string())?;
    match t2.commit().await {
        Err(TxnError::WriteConflict(_)) => {}
        other => return Err(format!("expected WriteConflict, got {other:?}")),
    }
    check!(cl.read(k, cl.next_ts().await.unwrap()).await.unwrap().as_deref() == Some("t1"), "t1's value should win");
    Ok(())
}

async fn p3_lock_conflict_and_retry(cl: Arc<Cluster>) -> R {
    let (a, b) = pair("p3l");
    let mut t1 = cl.begin().await.unwrap();
    t1.put(&a, "1");
    t1.put(&b, "1");
    t1.prewrite_all().await.map_err(|e| e.to_string())?;
    t1.prewrite_all().await.map_err(|e| format!("prewrite retry should succeed: {e}"))?; // retry is safe
    let mut t2 = cl.begin().await.unwrap();
    t2.put(&a, "2");
    match t2.commit().await {
        Err(TxnError::LockConflict(_)) => {}
        other => return Err(format!("expected LockConflict, got {other:?}")),
    }
    t1.take_commit_ts().await.unwrap();
    t1.commit_primary().await.map_err(|e| e.to_string())?;
    t1.commit_primary().await.map_err(|e| format!("primary commit retry should succeed: {e}"))?;
    t1.commit_secondaries().await;
    check!(no_locks(&cl).await.unwrap(), "locks left behind");
    Ok(())
}

async fn p3_abort_cleanup(cl: Arc<Cluster>) -> R {
    let k1 = "p3a:1";
    let k2 = "p3a:2";
    let k3 = "p3a:3";
    put_commit(&cl, &[(k1, Some("orig"))]).await.map_err(|e| e.to_string())?;
    let mut t0 = cl.begin().await.unwrap(); // holds k2
    t0.put(k2, "t0");
    t0.prewrite_all().await.map_err(|e| e.to_string())?;
    let mut t1 = cl.begin().await.unwrap();
    t1.put(k1, "t1");
    t1.put(k2, "t1");
    t1.put(k3, "t1");
    check!(matches!(t1.commit().await, Err(TxnError::LockConflict(_))), "t1 should hit t0's lock");
    check!(cl.shard_for(k1).get(&lock_key(k1)).await.unwrap().is_none(), "t1's lock on k1 should be cleaned up");
    check!(cl.read(k1, cl.next_ts().await.unwrap()).await.unwrap().as_deref() == Some("orig"), "k1 should be unchanged");
    t0.take_commit_ts().await.unwrap();
    t0.commit_primary().await.map_err(|e| e.to_string())?;
    Ok(())
}

async fn p3_mini_bank(cl: Arc<Cluster>) -> R {
    let accts: Vec<String> = (0..10).map(|i| format!("p3b:{i}")).collect();
    let mut t = cl.begin().await.unwrap();
    for a in &accts { t.put(a, "100"); }
    t.commit().await.map_err(|e| e.to_string())?;
    let mut hs = Vec::new();
    for w in 0..8u64 {
        let (cl, accts) = (cl.clone(), accts.clone());
        hs.push(tokio::spawn(async move {
            let mut ok = 0;
            for i in 0..40u64 {
                let (x, y) = (((w * 7 + i * 3) % 10) as usize, ((w * 5 + i * 7 + 1) % 10) as usize);
                if x == y { continue; }
                let mut t = cl.begin().await.unwrap();
                let vx: i64 = t.get(&accts[x]).await.unwrap().unwrap().parse().unwrap();
                let vy: i64 = t.get(&accts[y]).await.unwrap().unwrap().parse().unwrap();
                let amt = (vx.min(7)).max(0);
                t.put(&accts[x], &(vx - amt).to_string());
                t.put(&accts[y], &(vy + amt).to_string());
                if t.commit().await.is_ok() { ok += 1; }
            }
            ok
        }));
    }
    let mut committed = 0;
    for h in hs { committed += h.await.unwrap(); }
    let r = cl.begin().await.unwrap();
    let mut sum = 0i64;
    for a in &accts { sum += r.get(a).await.unwrap().unwrap().parse::<i64>().unwrap(); }
    check!(sum == 1000, "sum is {sum}, expected 1000 ({committed} transfers committed)");
    println!("        ({committed} of 320 concurrent transfers committed, sum = {sum})");
    Ok(())
}

async fn p4_reader_waits(cl: Arc<Cluster>) -> R {
    let (a, b) = pair("p4w");
    put_commit(&cl, &[(&a, Some("100")), (&b, Some("50"))]).await.map_err(|e| e.to_string())?;
    let mut t1 = cl.begin().await.unwrap();
    t1.put(&a, "70");
    t1.put(&b, "80");
    t1.prewrite_all().await.map_err(|e| e.to_string())?;
    let reader = cl.begin().await.unwrap(); // starts after prewrite, before commit_ts
    let b2 = b.clone();
    let h = tokio::spawn(async move { let t0 = Instant::now(); let v = reader.get(&b2).await.unwrap(); (v, t0.elapsed()) });
    tokio::time::sleep(Duration::from_millis(1000)).await;
    t1.take_commit_ts().await.unwrap();
    t1.commit_primary().await.map_err(|e| e.to_string())?;
    t1.commit_secondaries().await;
    let (v, waited) = h.await.unwrap();
    check!(waited >= Duration::from_millis(800), "reader did not wait for the lock ({waited:?})");
    check!(v.as_deref() == Some("50"), "reader's snapshot predates commit_ts, expected old value 50, got {v:?}");
    Ok(())
}

async fn p4_abandoned(short: Arc<Cluster>, after_primary: bool) -> R {
    let tag = if after_primary { "p4f" } else { "p4b" };
    let (a, b) = pair(tag);
    put_commit(&short, &[(&a, Some("100")), (&b, Some("50"))]).await.map_err(|e| e.to_string())?;
    let mut t1 = short.begin().await.unwrap();
    t1.put(&a, "70");
    t1.put(&b, "80");
    t1.prewrite_all().await.map_err(|e| e.to_string())?;
    let mut c = 0;
    if after_primary {
        c = t1.take_commit_ts().await.unwrap();
        t1.commit_primary().await.map_err(|e| e.to_string())?;
    }
    let start = t1.start_ts();
    drop(t1); // the client "dies"
    tokio::time::sleep(Duration::from_millis(700)).await; // past the 500 ms TTL
    let now = short.next_ts().await.unwrap();
    let vb = short.read(&b, now).await.unwrap();
    let va = short.read(&a, now).await.unwrap();
    if after_primary {
        check!(va.as_deref() == Some("70") && vb.as_deref() == Some("80"), "expected rolled forward 70/80, got {va:?}/{vb:?}");
        check!(short.outcome(&b, start).await.unwrap() == Outcome::Committed(c), "bob should be committed at the primary's commit_ts");
    } else {
        check!(va.as_deref() == Some("100") && vb.as_deref() == Some("50"), "expected rolled back 100/50, got {va:?}/{vb:?}");
        check!(short.outcome(&a, start).await.unwrap() == Outcome::RolledBack, "primary should have a rollback record");
        check!(short.outcome(&b, start).await.unwrap() == Outcome::RolledBack, "secondary should have a rollback record");
    }
    Ok(())
}

async fn p4_zombie(short: Arc<Cluster>) -> R {
    let (a, b) = pair("p4z");
    put_commit(&short, &[(&a, Some("100")), (&b, Some("50"))]).await.map_err(|e| e.to_string())?;
    let mut t1 = short.begin().await.unwrap();
    t1.put(&a, "70");
    t1.put(&b, "80");
    t1.prewrite_all().await.map_err(|e| e.to_string())?;
    tokio::time::sleep(Duration::from_millis(700)).await; // t1 is "paused" past its TTL
    short.read(&b, short.next_ts().await.unwrap()).await.unwrap(); // a reader rolls it back
    t1.take_commit_ts().await.unwrap(); // t1 wakes up
    check!(matches!(t1.commit_primary().await, Err(TxnError::Aborted)), "late commit must be refused");
    check!(matches!(t1.prewrite_all().await, Err(TxnError::Aborted)), "late prewrite must be refused by the rollback record");
    let now = short.next_ts().await.unwrap();
    check!(short.read(&a, now).await.unwrap().as_deref() == Some("100"), "alice must be unchanged");
    Ok(())
}

async fn p4_racing_resolvers(short: Arc<Cluster>, after_primary: bool) -> R {
    let tag = if after_primary { "p4rf" } else { "p4rb" };
    let keys: Vec<String> = (0..5).map(|i| format!("{tag}:{i}")).collect();
    let mut t1 = short.begin().await.unwrap();
    for k in &keys { t1.put(k, "x"); }
    t1.prewrite_all().await.map_err(|e| e.to_string())?;
    if after_primary {
        t1.take_commit_ts().await.unwrap();
        t1.commit_primary().await.map_err(|e| e.to_string())?;
    }
    let start = t1.start_ts();
    drop(t1);
    tokio::time::sleep(Duration::from_millis(700)).await;
    let mut hs = Vec::new();
    for r in 0..16usize {
        let (cl, keys) = (short.clone(), keys.clone());
        hs.push(tokio::spawn(async move {
            let now = cl.next_ts().await.unwrap();
            for (i, k) in keys.iter().enumerate() {
                if (i + r) % 2 == 0 { cl.read(k, now).await.unwrap(); }
            }
        }));
    }
    for h in hs { h.await.unwrap(); }
    let now = short.next_ts().await.unwrap();
    for k in &keys { short.read(k, now).await.unwrap(); } // resolve anything left
    let outs: Vec<Outcome> = futures_outcomes(&short, &keys, start).await;
    let want_commit = after_primary;
    for (k, o) in keys.iter().zip(&outs) {
        let ok = if want_commit { matches!(o, Outcome::Committed(_)) } else { *o == Outcome::RolledBack };
        check!(ok, "key {k} ended {o:?}");
    }
    if want_commit {
        let first = outs[0];
        check!(outs.iter().all(|o| *o == first), "keys committed at different timestamps: {outs:?}");
    }
    Ok(())
}

async fn p5_validation(cl: Arc<Cluster>, ser: bool) -> R {
    let base = cl.next_ts().await.unwrap();
    let (a, b) = (format!("p5:{base}:a"), format!("p5:{base}:b"));
    put_commit(&cl, &[(&a, Some("1")), (&b, Some("1"))]).await.map_err(|e| e.to_string())?;
    let mut t1 = cl.begin().await.unwrap();
    t1.serializable = ser;
    t1.get(&a).await.unwrap();            // t1 reads a ...
    put_commit(&cl, &[(&a, Some("2"))]).await.map_err(|e| e.to_string())?; // ... someone changes a ...
    t1.put(&b, "0");                      // ... and t1 writes only b
    match (ser, t1.commit().await) {
        (true, Err(TxnError::SerializationConflict(k))) if k == a => {}
        (false, Ok(_)) => {}
        (_, other) => return Err(format!("serializable={ser}: unexpected {other:?}")),
    }
    // read-only transactions never need validation
    let mut r = cl.begin().await.unwrap();
    r.serializable = true;
    r.get(&a).await.unwrap();
    put_commit(&cl, &[(&a, Some("3"))]).await.map_err(|e| e.to_string())?;
    check!(r.commit().await.is_ok(), "a read-only serializable transaction must commit");
    check!(no_locks(&cl).await.unwrap(), "locks left behind");
    Ok(())
}

async fn futures_outcomes(cl: &Arc<Cluster>, keys: &[String], start: u64) -> Vec<Outcome> {
    let mut v = Vec::new();
    for k in keys { v.push(cl.outcome(k, start).await.unwrap()); }
    v
}

#[tokio::main]
async fn main() {
    let cl = Cluster::connect_env().await.expect("connect (are the clusters running?)");
    let mut short_cfg = Config::from_env();
    short_cfg.ttl_ms = 500;
    let short = Cluster::connect(short_cfg).await.expect("connect");
    let mut failed = 0;
    macro_rules! run {
        ($name:expr, $f:expr) => {{
            let t0 = Instant::now();
            match $f.await {
                Ok(()) => println!("PASS  {:<52} {:>6} ms", $name, t0.elapsed().as_millis()),
                Err(e) => { failed += 1; println!("FAIL  {:<52} {}", $name, e); }
            }
        }};
    }
    run!("P1 T2  timestamps unique and increasing (8x1000)", p1_tso(cl.clone()));
    run!("P2 T1-4 versions, deletes, rollbacks, own writes, snapshot", p2_versions(cl.clone()));
    run!("P3 T1  cross-shard transfer", p3_transfer(cl.clone()));
    run!("P3 T2  write-write conflict (lost update prevented)", p3_write_conflict(cl.clone()));
    run!("P3 T3-4 lock conflict; prewrite/commit retries safe", p3_lock_conflict_and_retry(cl.clone()));
    run!("P3 T5  abort leaves no trace", p3_abort_cleanup(cl.clone()));
    run!("P3 +   concurrent mini-bank invariant", p3_mini_bank(cl.clone()));
    run!("P4 T1  reader waits for a running commit", p4_reader_waits(cl.clone()));
    run!("P4 T2  abandoned before primary commit -> rolled back", p4_abandoned(short.clone(), false));
    run!("P4 T3  abandoned after primary commit -> rolled forward", p4_abandoned(short.clone(), true));
    run!("P4 T4  zombie commit and prewrite are refused", p4_zombie(short.clone()));
    run!("P4 T5a 16 racing resolvers, abandoned before commit", p4_racing_resolvers(short.clone(), false));
    run!("P4 T5b 16 racing resolvers, abandoned after commit", p4_racing_resolvers(short.clone(), true));
    run!("P5 T1  SI: read set NOT validated (commits)", p5_validation(cl.clone(), false));
    run!("P5 T2  serializable: overwritten read -> abort", p5_validation(cl.clone(), true));
    println!("{}", if failed == 0 { "ALL PASSED".to_string() } else { format!("{failed} FAILED") });
    std::process::exit(if failed == 0 { 0 } else { 1 });
}
