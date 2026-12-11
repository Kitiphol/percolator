use crate::error::Result;
use crate::keys::shard_of;
use crate::shard::Shard;
use crate::txn::Transaction;
use crate::tso::next_ts;
use std::sync::Arc;

pub const NUM_SHARDS: usize = 3;

#[derive(Clone, Debug)]
pub struct Config {
    /// etcd nodes per shard (1 while developing, 3 for failure experiments)
    pub nodes: usize,
    /// lock time-to-live: after this, a reader may treat the lock's transaction as abandoned
    pub ttl_ms: u64,
    /// prewrite/commit secondaries concurrently (Percolator does); PERC_PARALLEL=0 for one at a time
    pub parallel: bool,
    /// default isolation for new transactions: PERC_ISOLATION=si (default) or serializable
    pub serializable: bool,
}

impl Config {
    pub fn from_env() -> Self {
        let get = |k: &str, d: u64| std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d);
        Config { nodes: get("PERC_NODES", 1) as usize, ttl_ms: get("PERC_TTL_MS", 3000), parallel: get("PERC_PARALLEL", 1) != 0,
            serializable: std::env::var("PERC_ISOLATION").map(|v| v.starts_with("ser")).unwrap_or(false) }
    }
    /// Shard s (0..=2 data shards, 3 = timestamp cluster), node i: client port 2379 + 1000*s + 2*i
    pub fn endpoints(&self, s: usize) -> Vec<String> {
        (0..self.nodes).map(|i| format!("http://127.0.0.1:{}", 2379 + 1000 * s + 2 * i)).collect()
    }
}

/// Connections to every shard plus the timestamp oracle. Cheap to share via Arc.
pub struct Cluster {
    pub shards: Vec<Shard>,
    pub tso: Shard,
    pub cfg: Config,
}

impl Cluster {
    pub async fn connect(cfg: Config) -> Result<Arc<Cluster>> {
        let mut shards = Vec::new();
        for s in 0..NUM_SHARDS {
            shards.push(Shard::connect(&format!("shard-{}", (b'A' + s as u8) as char), &cfg.endpoints(s)).await?);
        }
        let tso = Shard::connect("tso", &cfg.endpoints(NUM_SHARDS)).await?;
        Ok(Arc::new(Cluster { shards, tso, cfg }))
    }

    pub async fn connect_env() -> Result<Arc<Cluster>> {
        Self::connect(Config::from_env()).await
    }

    pub fn shard_for(&self, key: &str) -> &Shard {
        &self.shards[shard_of(key, self.shards.len())]
    }

    pub async fn next_ts(&self) -> Result<u64> {
        next_ts(&self.tso).await
    }

    pub async fn begin(self: &Arc<Self>) -> Result<Transaction> {
        let start_ts = self.next_ts().await?;
        Ok(Transaction::new(self.clone(), start_ts))
    }
}
