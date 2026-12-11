//! F-09: nothing else in this project ever deletes a version, a rollback record, or a status
//! record, and every timestamp ever issued is one more write to `/tso` that etcd keeps forever.
//! At the default 2GB quota, etcd eventually refuses ALL writes — including to `/tso` — which is
//! a total outage, not just "old data piles up". `scripts/cluster.sh` now turns on etcd's own
//! auto-compaction (bounds *etcd's* history), but that does not free Percolator's own superseded
//! versions and rollback records, which is what this tool is for.
//!
//! What it deletes, per shard, for a caller-supplied `--safe-point` timestamp:
//! - every ROLLBACK write record (`w/<key>/<start_ts>` of kind Rollback) with ts < safe_point:
//!   once a transaction's own TTL has long passed, nothing will ever consult it again.
//! - every PUT/DELETE write record with ts < safe_point that is NOT the newest such record for its
//!   key: a snapshot read at any ts >= safe_point will never need an older version, because the
//!   newest surviving version (ts < safe_point, kept) already answers it.
//! - the `d/<key>/<start_ts>` data key that went with a deleted PUT record.
//!
//! What it deliberately does NOT do, and why this is a course-project tool, not TiKV's GC:
//! - no safe-point computation. The caller must prove no live transaction's start_ts is below
//!   safe_point (e.g. "nothing has been running for longer than the TTL, so use now - TTL").
//!   Running this with a safe_point inside a live transaction's snapshot silently breaks that
//!   transaction's reads. The report's F-09 section explains what a real safe-point service
//!   (tracking every open transaction, as TiDB's PD does) would need instead.
//! - no deletion of status (`c/`) records: they are small, one per transaction, and distinguishing
//!   "safe to forget" needs the same safe-point reasoning, so they are left for the same future
//!   work rather than deleted on a weaker argument.
//! - default is a dry run. Pass --apply to actually delete anything.
use clap::Parser;
use percolator_etcd::keys::ts_of_write_key;
use percolator_etcd::records::{WriteKind, WriteRecord};
use percolator_etcd::Cluster;
use std::collections::BTreeMap;

#[derive(Parser)]
struct Cli {
    /// delete rollback records, and superseded versions, with ts strictly below this
    #[arg(long)] safe_point: u64,
    /// actually delete; default is a dry run that only reports counts
    #[arg(long)] apply: bool,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let cl = Cluster::connect_env().await.expect("connect");
    let mut kept = 0usize;
    let mut deleted_versions = 0usize;
    let mut deleted_rollbacks = 0usize;
    let mut deleted_data = 0usize;

    for shard in &cl.shards {
        let all = shard.scan_prefix("w/").await.expect("scan");
        // group by the hex-encoded user key embedded in "w/<hex>/<ts>"
        let mut by_key: BTreeMap<String, Vec<(u64, WriteRecord)>> = BTreeMap::new();
        for kv in &all {
            let s = String::from_utf8_lossy(&kv.key);
            let hexkey = s.splitn(3, '/').nth(1).unwrap_or("").to_string();
            if let Some(rec) = WriteRecord::from_bytes(&kv.value) {
                by_key.entry(hexkey).or_default().push((ts_of_write_key(&kv.key), rec));
            }
        }
        for (hexkey, mut versions) in by_key {
            versions.sort_by_key(|(t, _)| *t);
            // The index of the newest *Put/Delete* version with ts < safe_point: it must survive,
            // since it is the answer to any snapshot read whose start_ts sits in
            // [this version's ts, safe_point). Rollback records must NOT count here even though
            // they are entries in the same w/<key>/ namespace: a reader always skips them to find
            // the latest real value (see `get_committed`), so a rollback that happens to sit, by
            // timestamp, between the true latest commit and the safe point is not "newer data" —
            // counting it as such was a real bug caught while testing this tool: it made the
            // actual last commit look superseded and deleted it, silently losing a live value.
            let newest_below = versions
                .iter()
                .enumerate()
                .rev()
                .find(|(_, (t, rec))| *t < cli.safe_point && rec.kind != WriteKind::Rollback)
                .map(|(i, _)| i);
            for (i, (t, rec)) in versions.iter().enumerate() {
                let is_rollback = rec.kind == WriteKind::Rollback;
                let is_superseded_version = !is_rollback && Some(i) != newest_below && *t < cli.safe_point;
                let removable_rollback = is_rollback && *t < cli.safe_point;
                if !(is_superseded_version || removable_rollback) {
                    kept += 1;
                    continue;
                }
                if is_rollback { deleted_rollbacks += 1; } else { deleted_versions += 1; }
                if cli.apply {
                    let key = hex_decode_key(&hexkey);
                    let wkey = percolator_etcd::keys::write_key(&key, *t);
                    shard.txn(vec![], vec![etcd_client::TxnOp::delete(wkey, None)]).await.expect("delete write record");
                    if rec.kind == WriteKind::Put {
                        let dkey = percolator_etcd::keys::data_key(&key, rec.start_ts);
                        shard.txn(vec![], vec![etcd_client::TxnOp::delete(dkey, None)]).await.expect("delete data");
                        deleted_data += 1;
                    }
                }
            }
        }
    }
    println!(
        "{} kept, {} superseded versions {}, {} rollback records {}, {} data keys {} (safe_point={})",
        kept,
        deleted_versions,
        if cli.apply { "deleted" } else { "would delete" },
        deleted_rollbacks,
        if cli.apply { "deleted" } else { "would delete" },
        deleted_data,
        if cli.apply { "deleted" } else { "would delete" },
        cli.safe_point,
    );
    if !cli.apply {
        println!("(dry run; pass --apply to actually delete)");
    }
}

fn hex_decode_key(hexkey: &str) -> String {
    let bytes = hex::decode(hexkey).unwrap_or_default();
    String::from_utf8(bytes).unwrap_or_default()
}
