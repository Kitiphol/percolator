//! Key layout inside each shard. Timestamps are zero-padded so byte order == numeric order.
//!
//! d/{key}/{start_ts}   data written by transaction start_ts
//! l/{key}              lock: {primary, start_ts, expires_at_ms, kind}
//! w/{key}/{ts}         write record: at commit_ts -> {start_ts, Put|Delete}; at start_ts -> Rollback
//! m/{key}              latest commit_ts of the key (lets prewrite detect newer commits with one compare)
//! c/{primary}/{start_ts}  status: the transaction committed at commit_ts (only on the primary's shard)

pub fn ts(t: u64) -> String {
    format!("{:020}", t)
}

/// Hex-encode user keys so a user key can never contain '/' and collide with another key's prefix.
pub fn enc(user_key: &str) -> String {
    hex::encode(user_key)
}

pub fn data_key(k: &str, start_ts: u64) -> String {
    format!("d/{}/{}", enc(k), ts(start_ts))
}
pub fn lock_key(k: &str) -> String {
    format!("l/{}", enc(k))
}
pub fn write_prefix(k: &str) -> String {
    format!("w/{}/", enc(k))
}
pub fn write_key(k: &str, t: u64) -> String {
    format!("w/{}/{}", enc(k), ts(t))
}
pub fn meta_key(k: &str) -> String {
    format!("m/{}", enc(k))
}
pub fn status_key(primary: &str, start_ts: u64) -> String {
    format!("c/{}/{}", enc(primary), ts(start_ts))
}

pub fn parse_ts(bytes: &[u8]) -> u64 {
    std::str::from_utf8(bytes).ok().and_then(|s| s.parse().ok()).unwrap_or(0)
}

/// Timestamp at the end of a write key ("w/<hex>/<20 digits>").
pub fn ts_of_write_key(key: &[u8]) -> u64 {
    let s = std::str::from_utf8(key).unwrap_or("");
    s.rsplit('/').next().and_then(|t| t.parse().ok()).unwrap_or(0)
}

/// Fixed hash (FNV-1a, 64-bit). Never Rust's default hasher: it is randomized per process,
/// so two clients would disagree about which shard owns a key.
pub fn shard_of(k: &str, n: usize) -> usize {
    let mut h: u64 = 0xcbf29ce484222325;
    for b in k.as_bytes() {
        h ^= *b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    (h % n as u64) as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn timestamps_sort_numerically() {
        assert!(write_key("x", 99) < write_key("x", 100));
        assert!(ts(9) < ts(10));
    }
    #[test]
    fn encoded_prefixes_do_not_overlap() {
        let a = write_prefix("a");
        let ab = write_prefix("a/b");
        assert!(!ab.starts_with(&a) && !a.starts_with(&ab));
    }
    #[test]
    fn routing_is_stable() {
        assert_eq!(shard_of("acct:001", 3), shard_of("acct:001", 3));
        let counts = (0..3000).fold([0; 3], |mut c, i| { c[shard_of(&format!("k{i}"), 3)] += 1; c });
        assert!(counts.iter().all(|&c| c > 800), "{counts:?}");
    }
}
