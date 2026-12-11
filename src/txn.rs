//! The client-side transaction: buffered writes, snapshot reads, and the two-phase commit.
use crate::cluster::Cluster;
use crate::error::{Result, TxnError};
use crate::faults::{crash_now, CrashPoint};
use crate::keys::*;
use crate::records::{now_ms, Lock, WriteKind, WriteRecord};
use crate::resolve::Resolved;
use etcd_client::{Compare, CompareOp, TxnOp};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::Arc;

pub struct Transaction {
    cl: Arc<Cluster>,
    start_ts: u64,
    /// Buffered writes. None = delete. BTreeMap gives a deterministic key order (primary = first key).
    writes: BTreeMap<String, Option<String>>,
    /// Crash injection for experiments.
    pub crash: Option<CrashPoint>,
    expires_at_ms: u64,
    commit_ts: Option<u64>,
    /// Serializable mode: validate the read set at commit (see validate_reads).
    pub serializable: bool,
    /// Keys read from storage (not from our own buffer).
    reads: Mutex<BTreeSet<String>>,
    /// F-07: who counts as "older" in wait-die (see `Cluster::read_unchanged`). Defaults to
    /// start_ts, but `run()` carries a retry's ORIGINAL start_ts here across attempts. Without
    /// this, every retry gets a fresh, younger start_ts and so is always treated as the younger
    /// party — "older waits, younger aborts" then aborts the same logical request forever under
    /// steady contention instead of it eventually winning as the oldest, which is the entire
    /// starvation-freedom argument for wait-die.
    priority: u64,
}

fn kind_of(v: &Option<String>) -> WriteKind {
    if v.is_some() { WriteKind::Put } else { WriteKind::Delete }
}

impl Transaction {
    pub(crate) fn new(cl: Arc<Cluster>, start_ts: u64) -> Self {
        let serializable = cl.cfg.serializable;
        Transaction { cl, start_ts, writes: BTreeMap::new(), crash: None, expires_at_ms: 0, commit_ts: None,
            serializable, reads: Mutex::new(BTreeSet::new()), priority: start_ts }
    }

    pub fn start_ts(&self) -> u64 {
        self.start_ts
    }
    /// F-07: mark this attempt as a retry of an earlier one, so wait-die judges its age by the
    /// first attempt's start_ts, not this attempt's (necessarily younger) one.
    pub fn set_priority(&mut self, original_start_ts: u64) {
        self.priority = original_start_ts;
    }
    pub fn commit_ts(&self) -> Option<u64> {
        self.commit_ts
    }
    pub fn keys(&self) -> Vec<String> {
        self.writes.keys().cloned().collect()
    }

    /// Snapshot read at start_ts. Reads our own buffered writes first.
    pub async fn get(&self, key: &str) -> Result<Option<String>> {
        if let Some(v) = self.writes.get(key) {
            return Ok(v.clone());
        }
        self.reads.lock().unwrap().insert(key.to_string());
        self.cl.read(key, self.start_ts).await
    }

    pub fn put(&mut self, key: &str, value: &str) {
        self.writes.insert(key.to_string(), Some(value.to_string()));
    }
    pub fn delete(&mut self, key: &str) {
        self.writes.insert(key.to_string(), None);
    }

    fn primary(&self) -> Option<&String> {
        self.writes.keys().next()
    }

    /// Public enough for a caller holding a half-finished commit to ask "what actually happened",
    /// without reaching into private fields. See `run()` below for the safe way to use it.
    pub fn primary_key(&self) -> Option<String> {
        self.primary().cloned()
    }

    /// One lock value per key: same primary and start_ts, each key's own kind.
    pub fn lock_for(&self, key: &str) -> Lock {
        Lock {
            primary: self.primary().cloned().unwrap_or_default(),
            start_ts: self.start_ts,
            expires_at_ms: self.expires_at_ms,
            kind: kind_of(&self.writes[key]),
        }
    }

    fn maybe_crash(&self, point: CrashPoint) {
        if self.crash == Some(point) {
            crash_now(point, self.start_ts, &self.keys());
        }
    }

    /// Full commit: prewrite all keys (primary first), take commit_ts, commit primary, commit secondaries.
    /// Returns commit_ts. Read-only transactions commit trivially.
    pub async fn commit(mut self) -> Result<u64> {
        if self.writes.is_empty() {
            return Ok(self.start_ts);
        }
        self.prewrite_all().await?;
        self.maybe_crash(CrashPoint::AfterAllPrewrites);
        let commit_ts = self.take_commit_ts().await?;
        if self.serializable {
            if let Err(e) = self.validate_reads().await {
                for k in self.keys() {
                    let _ = self.cl.rollback_key(&k, &self.lock_for(&k)).await;
                }
                return Err(e);
            }
        }
        self.maybe_crash(CrashPoint::AfterCommitTs);
        self.commit_primary().await?;
        self.maybe_crash(CrashPoint::AfterPrimaryCommit);
        self.commit_secondaries().await;
        Ok(commit_ts)
    }

    // ---------- the individual steps (public so tests can stop between them) ----------

    /// Phase 1: the primary first, then the secondaries (concurrently unless PERC_PARALLEL=0).
    /// On failure, rolls back whatever this transaction already prewrote.
    pub async fn prewrite_all(&mut self) -> Result<()> {
        if self.expires_at_ms == 0 {
            // set once, so retrying prewrite_all produces byte-identical locks (recognised as our own)
            self.expires_at_ms = now_ms() + self.cl.cfg.ttl_ms;
        }
        let keys = self.keys();
        let mut result = self.prewrite_one(&keys[0]).await;
        if result.is_ok() {
            self.maybe_crash(CrashPoint::AfterPrimaryPrewrite);
            if self.cl.cfg.parallel {
                let rs = futures::future::join_all(keys[1..].iter().map(|k| self.prewrite_one(k))).await;
                result = rs.into_iter().collect::<Result<Vec<()>>>().map(|_| ());
            } else {
                for k in &keys[1..] {
                    result = self.prewrite_one(k).await;
                    if result.is_err() { break; }
                }
            }
        }
        if let Err(e) = result {
            // compare-and-delete on our exact lock value: a no-op on keys we never locked
            for k in &keys {
                let _ = self.cl.rollback_key(k, &self.lock_for(k)).await;
            }
            return Err(e);
        }
        Ok(())
    }

    async fn prewrite_one(&self, k: &str) -> Result<()> {
        let value = self.writes[k].clone();
        self.prewrite_key(k, value.as_deref(), &self.lock_for(k)).await
    }

    /// commit_ts must be taken AFTER every prewrite succeeded (see the build guide, Part 3).
    pub async fn take_commit_ts(&mut self) -> Result<u64> {
        let c = self.cl.next_ts().await?;
        self.commit_ts = Some(c);
        Ok(c)
    }

    /// Serializable mode. Snapshot isolation reads at start_ts but writes at commit_ts; anything
    /// another transaction committed in between to a key we only READ is invisible to us, which is
    /// exactly what allows write skew. Here we check that no such write exists, for every key read
    /// but not written. If none exists, our reads would have been the same at commit_ts, so the
    /// whole transaction behaves as if it ran instantly at commit_ts: commit_ts order is a serial order.
    /// Runs after commit_ts is taken (so any writer that could still commit below it already holds
    /// its lock) and before the primary commit (so we can still abort).
    pub async fn validate_reads(&self) -> Result<()> {
        let c = self.commit_ts.ok_or_else(|| TxnError::Other("no commit_ts".into()))?;
        let to_check: Vec<String> =
            self.reads.lock().unwrap().iter().filter(|k| !self.writes.contains_key(*k)).cloned().collect();
        let checks = to_check.iter().map(|k| self.cl.read_unchanged(k, self.start_ts, c, self.priority));
        for (k, ok) in to_check.iter().zip(futures::future::join_all(checks).await) {
            if !ok? {
                return Err(TxnError::SerializationConflict(k.clone()));
            }
        }
        Ok(())
    }

    pub fn read_set(&self) -> Vec<String> {
        self.reads.lock().unwrap().iter().cloned().collect()
    }

    /// Phase 2a: the commit point of the whole transaction.
    pub async fn commit_primary(&self) -> Result<()> {
        let p = self.primary().cloned().ok_or_else(|| TxnError::Other("no writes".into()))?;
        let c = self.commit_ts.ok_or_else(|| TxnError::Other("no commit_ts".into()))?;
        self.commit_key(&p, &self.lock_for(&p), c, true).await
    }

    /// Phase 2b: after the primary committed, secondaries cannot fail the transaction;
    /// any we don't reach are rolled forward by readers.
    pub async fn commit_secondaries(&self) {
        let c = match self.commit_ts { Some(c) => c, None => return };
        let keys = self.keys();
        let secondaries = &keys[1..];
        if self.crash == Some(CrashPoint::MidSecondaries) && secondaries.len() >= 2 {
            self.commit_secondary(&secondaries[0], c).await; // commit some, then die
            self.maybe_crash(CrashPoint::MidSecondaries);
        }
        if self.cl.cfg.parallel {
            futures::future::join_all(secondaries.iter().map(|k| self.commit_secondary(k, c))).await;
        } else {
            for k in secondaries { self.commit_secondary(k, c).await; }
        }
    }

    async fn commit_secondary(&self, k: &str, c: u64) {
        if let Err(e) = self.commit_key(k, &self.lock_for(k), c, false).await {
            tracing::warn!(key = %k, error = %e, "secondary commit failed; readers will roll it forward");
        }
    }

    async fn prewrite_key(&self, key: &str, value: Option<&str>, lock: &Lock) -> Result<()> {
        let shard = self.cl.shard_for(key);
        let lock_bytes = lock.to_bytes();
        let mut resolved_once = false;
        loop {
            // 1. write-write conflict: did anyone commit this key at or after our snapshot?
            let meta = shard.get(&meta_key(key)).await?;
            let (meta_rev, latest_commit) = meta.as_ref().map(|kv| (kv.mod_rev, parse_ts(&kv.value))).unwrap_or((0, 0));
            if latest_commit >= self.start_ts {
                return Err(TxnError::WriteConflict(key.to_string()));
            }
            // 2. atomically: no lock, no commit since step 1, and we were not rolled back
            let when = vec![
                Compare::create_revision(lock_key(key), CompareOp::Equal, 0),
                Compare::mod_revision(meta_key(key), CompareOp::Equal, meta_rev),
                Compare::create_revision(write_key(key, self.start_ts), CompareOp::Equal, 0),
            ];
            let mut then = vec![TxnOp::put(lock_key(key), lock_bytes.clone(), None)];
            if let Some(v) = value {
                then.push(TxnOp::put(data_key(key, self.start_ts), v, None));
            }
            if shard.txn(when, then).await? {
                return Ok(());
            }
            // 3. diagnose
            match shard.get(&lock_key(key)).await? {
                Some(l) if l.value == lock_bytes => return Ok(()), // our own earlier attempt succeeded
                Some(l) => {
                    let other = Lock::from_bytes(&l.value).ok_or_else(|| TxnError::Other("bad lock".into()))?;
                    // someone else is mid-transaction; if it was abandoned, clean it up once and retry
                    if !resolved_once && matches!(self.cl.resolve(key, &other).await?, Resolved::Done) {
                        resolved_once = true;
                        continue;
                    }
                    return Err(TxnError::LockConflict(key.to_string()));
                }
                None => {
                    if self.cl.is_rolled_back(key, self.start_ts).await? {
                        return Err(TxnError::Aborted);
                    }
                    if !resolved_once {
                        resolved_once = true; // a lock vanished between our steps; look once more
                        continue;
                    }
                    return Err(TxnError::WriteConflict(key.to_string()));
                }
            }
        }
    }

    /// Run `f` to build and commit a transaction, retrying conflicts and — the F-04 fix — handling
    /// an indeterminate primary-commit outcome *safely* rather than just retrying blind: on
    /// `Indeterminate` we ask the primary what happened before deciding whether `f`'s effect still
    /// needs to run. This is the one safe place to put "retry on failure" logic; doing it ad hoc at
    /// the call site is exactly how a network blip turns into a double transfer.
    pub async fn run<F, T>(cl: &std::sync::Arc<crate::cluster::Cluster>, mut f: F) -> Result<T>
    where
        F: AsyncFnMut(&mut Transaction) -> Result<T>,
    {
        use crate::resolve::Status;
        let mut delay = std::time::Duration::from_millis(20);
        let mut priority: Option<u64> = None; // F-07: set after the first attempt, kept thereafter
        for _ in 0..10u32 {
            let mut txn = cl.begin().await?;
            if let Some(p) = priority {
                txn.set_priority(p);
            } else {
                priority = Some(txn.start_ts());
            }
            let value = match f(&mut txn).await {
                Ok(v) => v,
                Err(e) if e.is_retryable() => {
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(std::time::Duration::from_millis(500));
                    continue;
                }
                Err(e) => return Err(e),
            };
            match txn.commit().await {
                Ok(_) => return Ok(value),
                Err(TxnError::Indeterminate { start_ts, primary, reason }) => {
                    match cl.check_txn_status(&primary, start_ts).await {
                        Ok(Status::Committed(_)) => return Ok(value), // it DID commit; don't redo it
                        Ok(Status::RolledBack) => {} // confirmed not applied; safe to retry below
                        Ok(Status::Running) | Err(_) => {
                            // still can't tell; surface it rather than guess either way
                            return Err(TxnError::Indeterminate { start_ts, primary, reason });
                        }
                    }
                }
                Err(e) if e.is_retryable() => {}
                Err(e) => return Err(e),
            }
            tokio::time::sleep(delay).await;
            delay = (delay * 2).min(std::time::Duration::from_millis(500));
        }
        Err(TxnError::Other("run(): gave up after 10 attempts".into()))
    }

    async fn commit_key(&self, key: &str, lock: &Lock, commit_ts: u64, is_primary: bool) -> Result<()> {
        let shard = self.cl.shard_for(key);
        let rec = WriteRecord { start_ts: self.start_ts, kind: lock.kind };
        let when = vec![Compare::value(lock_key(key), CompareOp::Equal, lock.to_bytes())];
        let mut then = vec![
            TxnOp::put(write_key(key, commit_ts), rec.to_bytes(), None),
            TxnOp::put(meta_key(key), ts(commit_ts), None),
            TxnOp::delete(lock_key(key), None),
        ];
        if is_primary {
            then.push(TxnOp::put(status_key(key, self.start_ts), ts(commit_ts), None));
        }
        // F-04: if this call itself fails (timeout/transport error, not just "lock already gone"),
        // we do NOT know whether the write applied before the failure arrived. For the primary —
        // the one key whose write record is the whole transaction's commit point — guessing wrong
        // either way is unsafe: treating an applied commit as failed can make a caller redo it
        // (e.g. transfer money twice); treating a failed call as committed loses it silently. So we
        // ask the primary itself what happened instead of trusting the error. Only if that
        // follow-up *also* fails do we give up and say so honestly, as `Indeterminate`.
        let applied = match shard.txn(when, then).await {
            Ok(applied) => applied,
            Err(e) if is_primary => {
                return match shard.get(&status_key(key, self.start_ts)).await {
                    Ok(Some(_)) => Ok(()), // it did commit; the error was just a lost ack
                    Ok(None) => Err(e),    // confirmed: never committed, the original error stands
                    Err(_) => Err(TxnError::Indeterminate {
                        start_ts: self.start_ts,
                        primary: key.to_string(),
                        reason: format!("commit call failed ({e}) and the follow-up status check also failed"),
                    }),
                };
            }
            Err(e) => return Err(e), // secondaries: readers roll forward regardless (see below)
        };
        if applied {
            return Ok(());
        }
        // Our lock is gone. Either our earlier attempt (or a resolver) already finished this key, or
        // (primary only) we were rolled back.
        if is_primary {
            match shard.get(&status_key(key, self.start_ts)).await? {
                Some(_) => Ok(()),
                None => Err(TxnError::Aborted),
            }
        } else {
            match shard.get(&write_key(key, commit_ts)).await? {
                Some(_) => Ok(()),
                None => {
                    tracing::error!(key, start_ts = self.start_ts, "secondary neither locked nor committed after primary commit");
                    Err(TxnError::Other(format!("secondary {key} lost")))
                }
            }
        }
    }
}
