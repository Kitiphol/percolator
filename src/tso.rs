//! Timestamp oracle: every write to an etcd cluster gets a new, strictly increasing revision,
//! so "write to /tso and use the response's revision" yields unique, increasing timestamps.
use crate::error::Result;
use crate::shard::Shard;

pub async fn next_ts(tso: &Shard) -> Result<u64> {
    let rev = tso.put("/tso", b"").await?;
    Ok(rev as u64)
}
