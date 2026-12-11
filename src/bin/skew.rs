//! E4: write skew. Snapshot isolation allows it; this program shows it happening, then shows the fix.
//! Rule: at least one of alice/bob must stay on call. Two doctors each read both shifts in their own
//! snapshot, see the other is on call, and go off call. A barrier makes both read before either commits.
use clap::Parser;
use percolator_etcd::{Cluster, TxnError};
use std::sync::Arc;
use tokio::sync::Barrier;

#[derive(Parser)]
struct Cli {
    #[arg(long, default_value_t = 100)] trials: usize,
    /// also write the key you only read (turns the read-write dependency into a write-write conflict)
    #[arg(long)] promote: bool,
    /// run the doctors in serializable mode (no promotion needed)
    #[arg(long)] serializable: bool,
}

async fn doctor(cl: Arc<Cluster>, me: String, other: String, promote: bool, ser: bool, bar: Arc<Barrier>) -> Result<bool, TxnError> {
    let mut t = cl.begin().await?;
    t.serializable = ser;
    let mine = t.get(&me).await?;
    let theirs = t.get(&other).await?;
    bar.wait().await; // both have read before either writes
    if mine.as_deref() == Some("1") && theirs.as_deref() == Some("1") {
        t.put(&me, "0");
        if promote { t.put(&other, theirs.as_deref().unwrap()); } // "select ... for update"
        t.commit().await?;
        return Ok(true);
    }
    Ok(false)
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let cl = Cluster::connect_env().await.unwrap();
    let (mut violations, mut both, mut one, mut aborts) = (0, 0, 0, 0);
    for i in 0..cli.trials {
        let (a, b) = (format!("skew{i}:alice"), format!("skew{i}:bob"));
        let mut t = cl.begin().await.unwrap();
        t.put(&a, "1");
        t.put(&b, "1");
        t.commit().await.unwrap();
        let bar = Arc::new(Barrier::new(2));
        let h1 = tokio::spawn(doctor(cl.clone(), a.clone(), b.clone(), cli.promote, cli.serializable, bar.clone()));
        let h2 = tokio::spawn(doctor(cl.clone(), b.clone(), a.clone(), cli.promote, cli.serializable, bar.clone()));
        let (r1, r2) = (h1.await.unwrap(), h2.await.unwrap());
        let ok = [&r1, &r2].iter().filter(|r| matches!(r, Ok(true))).count();
        aborts += [&r1, &r2].iter().filter(|r| matches!(r, Err(e) if e.is_retryable())).count();
        if ok == 2 { both += 1 } else if ok == 1 { one += 1 }
        let r = cl.begin().await.unwrap();
        let on = [r.get(&a).await.unwrap(), r.get(&b).await.unwrap()].iter().filter(|v| v.as_deref() == Some("1")).count();
        if on == 0 { violations += 1; }
    }
    println!("{{\"mode\":\"{}\",\"trials\":{},\"both_committed\":{both},\"one_committed\":{one},\"aborts\":{aborts},\"rule_violated\":{violations}}}",
        if cli.serializable { "serializable" } else if cli.promote { "SI+promote-read-to-write" } else { "plain-SI" }, cli.trials);
}
