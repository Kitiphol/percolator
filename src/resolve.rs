//! Reads that meet locks, and coordinator-free recovery: the primary key decides every transaction.
use crate::cluster::Cluster;
use crate::error::Result;
use crate::keys::*;
use crate::records::{now_ms, Lock, WriteKind, WriteRecord};
use etcd_client::{Compare, CompareOp, TxnOp};
use std::time::Duration;

#[derive(Debug, PartialEq, Eq)]
pub enum Status {
    Committed(u64),
    RolledBack,
    Running,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Resolved {
    Done,
    StillRunning,
}

/// What happened to transaction start_ts on one key (for tools and tests).
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum Outcome {
    Committed(u64),
    RolledBack,
    Locked,
    NoTrace,
}

impl Cluster {
    /// Snapshot read: resolve any lock at or below read_ts, then read the newest committed version.
    pub async fn read(&self, key: &str, read_ts: u64) -> Result<Option<String>> {
        let mut backoff = Duration::from_millis(5);
        loop {
            let lock = self.shard_for(key).get(&lock_key(key)).await?.and_then(|kv| Lock::from_bytes(&kv.value));
            let bug_ignore_locks = std::env::var("PERC_BUG").as_deref() == Ok("ignore-locks");
            match lock {
                // PERC_BUG=ignore-locks: negative control for the history checker (readers skip
                // locks, so they can miss a write that commits below their snapshot)
                Some(l) if l.start_ts <= read_ts && !bug_ignore_locks => {
                    if self.resolve(key, &l).await? == Resolved::StillRunning {
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_millis(500));
                    }
                }
                _ => return self.get_committed(key, read_ts).await,
            }
        }
    }

    /// Newest committed value visible at read_ts. Ignores locks (callers handle them).
    pub async fn get_committed(&self, key: &str, read_ts: u64) -> Result<Option<String>> {
        let shard = self.shard_for(key);
        let start = write_prefix(key);
        let mut end = write_key(key, read_ts + 1); // exclusive end: includes a write at exactly read_ts
        loop {
            let page = shard.range_desc(&start, &end, 16).await?;
            for kv in &page {
                match WriteRecord::from_bytes(&kv.value) {
                    Some(WriteRecord { kind: WriteKind::Rollback, .. }) => continue,
                    Some(WriteRecord { kind: WriteKind::Delete, .. }) => return Ok(None),
                    Some(WriteRecord { kind: WriteKind::Put, start_ts }) => {
                        let d = shard.get(&data_key(key, start_ts)).await?;
                        return Ok(d.map(|kv| String::from_utf8_lossy(&kv.value).into_owned()));
                    }
                    None => continue,
                }
            }
            if page.len() < 16 {
                return Ok(None);
            }
            end = String::from_utf8_lossy(&page.last().expect("non-empty").key).into_owned();
        }
    }

    pub async fn is_rolled_back(&self, key: &str, start_ts: u64) -> Result<bool> {
        let kv = self.shard_for(key).get(&write_key(key, start_ts)).await?;
        Ok(matches!(kv.and_then(|kv| WriteRecord::from_bytes(&kv.value)), Some(WriteRecord { kind: WriteKind::Rollback, .. })))
    }

    /// Ask the primary what happened to transaction start_ts.
    pub async fn check_txn_status(&self, primary: &str, start_ts: u64) -> Result<Status> {
        let p = self.shard_for(primary);
        // Bounded, not an unconditional loop: the one state this can otherwise spin on forever is a
        // write record present with neither a status record nor a rollback kind, which the
        // protocol never produces on its own. We want a clear error here, not a hang, if that ever
        // happens (see the write_key guard just below, and the report's F-10 discussion).
        for _ in 0..20 {
            if let Some(c) = p.get(&status_key(primary, start_ts)).await? {
                return Ok(Status::Committed(parse_ts(&c.value)));
            }
            if self.is_rolled_back(primary, start_ts).await? {
                return Ok(Status::RolledBack);
            }
            let lock_kv = p.get(&lock_key(primary)).await?;
            match lock_kv.as_ref().and_then(|kv| Lock::from_bytes(&kv.value)) {
                Some(l) if l.start_ts == start_ts && l.expires_at_ms > now_ms() => return Ok(Status::Running),
                Some(l) if l.start_ts == start_ts => {
                    // abandoned: roll back the primary itself (compare-and-delete; leaves a rollback record)
                    if self.rollback_key(primary, &l).await? {
                        return Ok(Status::RolledBack);
                    }
                }
                _ => {
                    // No lock of this transaction on the primary and no status: it never prewrote the
                    // primary, or it was cleaned up. Block any late prewrite with a rollback record, but only
                    // if the primary's lock key is unchanged since we looked and it never committed.
                    let rev = lock_kv.map(|kv| kv.mod_rev).unwrap_or(0);
                    let ok = p
                        .txn(
                            vec![
                                Compare::mod_revision(lock_key(primary), CompareOp::Equal, rev),
                                Compare::create_revision(status_key(primary, start_ts), CompareOp::Equal, 0),
                                // same F-10 guard as rollback_key: never overwrite a real write record
                                Compare::create_revision(write_key(primary, start_ts), CompareOp::Equal, 0),
                            ],
                            vec![TxnOp::put(write_key(primary, start_ts), WriteRecord::rollback(start_ts), None)],
                        )
                        .await?;
                    if ok {
                        return Ok(Status::RolledBack);
                    }
                }
            }
            // a compare failed: something changed under us; look again
        }
        Err(crate::error::TxnError::Other(format!(
            "check_txn_status({primary}, {start_ts}): gave up after 20 attempts without resolving; \
             this points at a write record present with neither a status nor a rollback marker, \
             which should be unreachable — see F-10"
        )))
    }

    /// If `lock` is still on `key`: remove it and its data, and leave a rollback record.
    /// F-10: the rollback write is guarded by `create_revision(write_key) == 0` so it can never
    /// overwrite an existing write record. Without this, a timestamp reused after the TSO goes
    /// backwards could let a rollback silently erase a real commit at that same (start_ts) slot.
    pub async fn rollback_key(&self, key: &str, lock: &Lock) -> Result<bool> {
        self.shard_for(key)
            .txn(
                vec![
                    Compare::value(lock_key(key), CompareOp::Equal, lock.to_bytes()),
                    Compare::create_revision(write_key(key, lock.start_ts), CompareOp::Equal, 0),
                ],
                vec![
                    TxnOp::delete(lock_key(key), None),
                    TxnOp::delete(data_key(key, lock.start_ts), None),
                    TxnOp::put(write_key(key, lock.start_ts), WriteRecord::rollback(lock.start_ts), None),
                ],
            )
            .await
    }

    /// If `lock` is still on `key`: make its write visible at commit_ts (same shape as a commit).
    pub async fn roll_forward(&self, key: &str, lock: &Lock, commit_ts: u64) -> Result<bool> {
        let rec = WriteRecord { start_ts: lock.start_ts, kind: lock.kind };
        self.shard_for(key)
            .txn(
                vec![Compare::value(lock_key(key), CompareOp::Equal, lock.to_bytes())],
                vec![
                    TxnOp::put(write_key(key, commit_ts), rec.to_bytes(), None),
                    TxnOp::put(meta_key(key), ts(commit_ts), None),
                    TxnOp::delete(lock_key(key), None),
                ],
            )
            .await
    }

    pub async fn resolve(&self, key: &str, lock: &Lock) -> Result<Resolved> {
        // Negative control for the experiments: PERC_BUG=no-primary-check makes a resolver roll back
        // any expired secondary lock WITHOUT asking the primary. The crash tests must catch this.
        if key != lock.primary && lock.expires_at_ms <= now_ms() && std::env::var("PERC_BUG").as_deref() == Ok("no-primary-check") {
            self.rollback_key(key, lock).await?;
            return Ok(Resolved::Done);
        }
        match self.check_txn_status(&lock.primary, lock.start_ts).await? {
            Status::Committed(c) => {
                self.roll_forward(key, lock, c).await?;
                Ok(Resolved::Done)
            }
            Status::RolledBack => {
                self.rollback_key(key, lock).await?;
                Ok(Resolved::Done)
            }
            Status::Running => Ok(Resolved::StillRunning),
        }
    }

    /// Serializable validation for one key: true if no transaction other than `own_start`
    /// committed a write to `key` with commit_ts in (start_ts, commit_ts), and none can still do so.
    /// Order matters: the lock is checked BEFORE the write records. A writer's commit replaces its
    /// lock by a write record in one etcd Txn, so a writer we miss in the lock check (already
    /// committed) is visible in the record scan that follows; a writer that prewrites after the
    /// lock check takes its commit_ts later still, so above ours.
    ///
    /// `priority` (F-07) is what decides "older" below; it is `start_ts` on a first attempt, but a
    /// caller using `Transaction::run()` carries its ORIGINAL start_ts here across retries, so a
    /// transaction that keeps losing to contention is judged by how long it has really been trying,
    /// not by the fresh (younger) start_ts each retry happens to get. Without that, "older waits,
    /// younger aborts" would judge every retry as the youngest party and could abort it forever.
    pub async fn read_unchanged(&self, key: &str, start_ts: u64, commit_ts: u64, priority: u64) -> Result<bool> {
        let shard = self.shard_for(key);
        if let Some(l) = shard.get(&lock_key(key)).await?.and_then(|kv| Lock::from_bytes(&kv.value)) {
            if l.start_ts < commit_ts {
                let mut backoff = Duration::from_millis(2);
                loop {
                    match self.check_txn_status(&l.primary, l.start_ts).await? {
                        Status::Committed(c) if c < commit_ts => return Ok(false),
                        Status::Committed(_) | Status::RolledBack => break,
                        // Still running: it may already hold a commit_ts below ours, so we cannot
                        // decide yet. Older waits for younger; younger aborts. Waits only point from
                        // older to younger, so they cannot form a cycle (no deadlock), and of two
                        // validating transactions that block each other exactly one survives.
                        Status::Running if l.start_ts > priority => {
                            tokio::time::sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_millis(100));
                        }
                        Status::Running => return Ok(false),
                    }
                }
            }
        }
        let start = write_key(key, start_ts + 1);
        let mut end = write_key(key, commit_ts);
        loop {
            let page = shard.range_desc(&start, &end, 16).await?;
            for kv in &page {
                match WriteRecord::from_bytes(&kv.value) {
                    Some(WriteRecord { kind: WriteKind::Rollback, .. }) | None => continue,
                    Some(_) => return Ok(false),
                }
            }
            if page.len() < 16 {
                return Ok(true);
            }
            end = String::from_utf8_lossy(&page.last().expect("non-empty").key).into_owned();
        }
    }

    /// Inspect what transaction start_ts left on `key` (does not change anything).
    pub async fn outcome(&self, key: &str, start_ts: u64) -> Result<Outcome> {
        let shard = self.shard_for(key);
        if let Some(l) = shard.get(&lock_key(key)).await?.and_then(|kv| Lock::from_bytes(&kv.value)) {
            if l.start_ts == start_ts {
                return Ok(Outcome::Locked);
            }
        }
        for kv in shard.scan_prefix(&write_prefix(key)).await? {
            if let Some(r) = WriteRecord::from_bytes(&kv.value) {
                if r.start_ts == start_ts {
                    return Ok(match r.kind {
                        WriteKind::Rollback => Outcome::RolledBack,
                        _ => Outcome::Committed(ts_of_write_key(&kv.key)),
                    });
                }
            }
        }
        Ok(Outcome::NoTrace)
    }
}
