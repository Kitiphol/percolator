//! A thin wrapper around one etcd cluster. The protocol code only uses these methods, so a
//! different store (e.g. your own Raft KV) can replace etcd later.
use crate::error::{Result, TxnError};
use etcd_client::{Client, Compare, ConnectOptions, GetOptions, SortOrder, SortTarget, Txn, TxnOp};
use std::future::Future;
use std::time::Duration;

/// Fixes F-03: with no options, `Client::connect` never times out a stuck connection or a
/// stalled call, so a paused (SIGSTOPped) or black-holed etcd node hangs every caller
/// indefinitely (confirmed: a bank audit hung 45s+ against a stopped node with no error).
/// These defaults bound both the initial connection and every subsequent RPC.
fn connect_options() -> ConnectOptions {
    let ms = |k: &str, d: u64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
    ConnectOptions::new()
        .with_connect_timeout(Duration::from_millis(ms("PERC_CONNECT_TIMEOUT_MS", 2000)))
        .with_timeout(Duration::from_millis(ms("PERC_RPC_TIMEOUT_MS", 3000)))
        .with_keep_alive(Duration::from_secs(5), Duration::from_secs(3))
        .with_keep_alive_while_idle(true)
}

#[derive(Clone, Debug)]
pub struct Kv {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub mod_rev: i64,
    pub create_rev: i64,
}

#[derive(Clone)]
pub struct Shard {
    client: Client,
    pub name: String,
}

impl Shard {
    pub async fn connect(name: &str, endpoints: &[String]) -> Result<Self> {
        let client = Client::connect(endpoints, Some(connect_options())).await?;
        Ok(Shard { client, name: name.to_string() })
    }

    /// Retry transient errors (e.g. while the shard elects a new leader). Safe because every
    /// protocol step re-checks its conditions and recognises its own earlier success.
    ///
    /// Bounded two ways (F-03/F-08): each individual call is capped by the connection's own
    /// `with_timeout` (so a paused node fails fast instead of hanging), and the whole retry loop
    /// gives up after a wall-clock budget, not just a try count, so it can't quietly run past a
    /// transaction's own lock TTL. Giving up this way is `Timeout`, not `Etcd`: the caller must
    /// treat it as "don't know what happened", not "definitely didn't happen" (see F-04).
    async fn retry<T, F, Fut>(&self, f: F) -> Result<T>
    where
        F: Fn(Client) -> Fut,
        Fut: Future<Output = std::result::Result<T, etcd_client::Error>>,
    {
        let budget = Duration::from_millis(
            std::env::var("PERC_RETRY_BUDGET_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(20_000),
        );
        let deadline = tokio::time::Instant::now() + budget;
        let mut delay = Duration::from_millis(50);
        let mut last = None;
        let mut first = true;
        loop {
            if !first && tokio::time::Instant::now() >= deadline {
                break;
            }
            first = false;
            match f(self.client.clone()).await {
                Ok(v) => return Ok(v),
                Err(e) => {
                    tracing::debug!(shard = %self.name, error = %e, "etcd call failed, retrying");
                    last = Some(e);
                    tokio::time::sleep(delay.min(deadline.saturating_duration_since(tokio::time::Instant::now())))
                        .await;
                    delay = (delay * 2).min(Duration::from_millis(500));
                }
            }
        }
        match last {
            Some(e) => Err(e.into()),
            None => Err(TxnError::Timeout(format!("shard {} unreachable within {:?}", self.name, budget))),
        }
    }

    pub async fn get(&self, key: &str) -> Result<Option<Kv>> {
        let key = key.to_string();
        let resp = self.retry(|mut c| { let k = key.clone(); async move { c.get(k, None).await } }).await?;
        Ok(resp.kvs().first().map(to_kv))
    }

    /// Keys in [start, end), newest (largest) first, at most `limit`.
    pub async fn range_desc(&self, start: &str, end: &str, limit: i64) -> Result<Vec<Kv>> {
        let (s, e) = (start.to_string(), end.to_string());
        let resp = self
            .retry(|mut c| {
                let (s, e) = (s.clone(), e.clone());
                async move {
                    let opts = GetOptions::new()
                        .with_range(e)
                        .with_sort(SortTarget::Key, SortOrder::Descend)
                        .with_limit(limit);
                    c.get(s, Some(opts)).await
                }
            })
            .await?;
        Ok(resp.kvs().iter().map(to_kv).collect())
    }

    /// All keys with a prefix (used by tools and tests).
    pub async fn scan_prefix(&self, prefix: &str) -> Result<Vec<Kv>> {
        let p = prefix.to_string();
        let resp = self
            .retry(|mut c| { let p = p.clone(); async move { c.get(p, Some(GetOptions::new().with_prefix())).await } })
            .await?;
        Ok(resp.kvs().iter().map(to_kv).collect())
    }

    /// One atomic etcd transaction: if every compare holds, apply `then`. Returns whether it applied.
    pub async fn txn(&self, when: Vec<Compare>, then: Vec<TxnOp>) -> Result<bool> {
        let resp = self
            .retry(|mut c| {
                let t = Txn::new().when(when.clone()).and_then(then.clone());
                async move { c.txn(t).await }
            })
            .await?;
        Ok(resp.succeeded())
    }

    /// Plain put; returns the revision assigned to the write.
    pub async fn put(&self, key: &str, value: &[u8]) -> Result<i64> {
        let (k, v) = (key.to_string(), value.to_vec());
        let resp = self.retry(|mut c| { let (k, v) = (k.clone(), v.clone()); async move { c.put(k, v, None).await } }).await?;
        Ok(resp.header().map(|h| h.revision()).unwrap_or(0))
    }
}

fn to_kv(kv: &etcd_client::KeyValue) -> Kv {
    Kv { key: kv.key().to_vec(), value: kv.value().to_vec(), mod_rev: kv.mod_revision(), create_rev: kv.create_revision() }
}
