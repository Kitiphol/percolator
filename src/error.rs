use thiserror::Error;

#[derive(Debug, Error)]
pub enum TxnError {
    /// Someone committed a write to one of our keys after our start_ts (would be a lost update).
    #[error("write conflict on {0}")]
    WriteConflict(String),
    /// Another transaction holds a lock on one of our keys and is still running.
    #[error("lock conflict on {0}")]
    LockConflict(String),
    /// We were rolled back by someone else (our lock disappeared before our primary committed).
    #[error("transaction aborted")]
    Aborted,
    /// Serializable mode: a key we read was overwritten between our start_ts and commit_ts.
    #[error("serialization conflict on {0}")]
    SerializationConflict(String),
    /// The primary commit's outcome could not be confirmed (e.g. ran out of retries mid-call).
    /// The transaction may or may not have committed. NOT safe to blindly retry: call
    /// `Transaction::outcome_of` (or `Cluster::check_txn_status`) with `start_ts`/`primary` first.
    #[error("indeterminate outcome for txn start_ts={start_ts} (primary {primary}): {reason}")]
    Indeterminate { start_ts: u64, primary: String, reason: String },
    /// An RPC did not complete within its deadline. Unlike `Etcd`, this means we do not know
    /// whether the call applied: see `Indeterminate` for what commit() does with this.
    #[error("timed out waiting for {0}")]
    Timeout(String),
    #[error("etcd error: {0}")]
    Etcd(#[from] etcd_client::Error),
    #[error("encoding error: {0}")]
    Serde(#[from] serde_json::Error),
    #[error("{0}")]
    Other(String),
}

impl TxnError {
    /// Conflicts mean "retry with a new transaction"; the database is unchanged.
    pub fn is_retryable(&self) -> bool {
        matches!(self, TxnError::WriteConflict(_) | TxnError::LockConflict(_) | TxnError::Aborted | TxnError::SerializationConflict(_))
    }
    /// The call may have applied even though we got an error back. A caller must check the
    /// outcome (not just retry) before deciding whether to redo the transaction's effect.
    pub fn is_indeterminate(&self) -> bool {
        matches!(self, TxnError::Indeterminate { .. } | TxnError::Timeout(_))
    }
}

pub type Result<T> = std::result::Result<T, TxnError>;
