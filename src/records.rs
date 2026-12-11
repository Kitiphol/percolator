use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriteKind {
    Put,
    Delete,
    Rollback,
}

/// Stored at w/{key}/{ts}.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct WriteRecord {
    pub start_ts: u64,
    pub kind: WriteKind,
}

/// Stored at l/{key}. The serialized bytes are compared exactly, so field order is fixed.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub struct Lock {
    pub primary: String,
    pub start_ts: u64,
    pub expires_at_ms: u64,
    /// Put or Delete: lets a reader roll this key forward without asking the (dead) client.
    pub kind: WriteKind,
}

impl Lock {
    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("lock serializes")
    }
    pub fn from_bytes(b: &[u8]) -> Option<Lock> {
        serde_json::from_slice(b).ok()
    }
}

impl WriteRecord {
    pub fn to_bytes(&self) -> Vec<u8> {
        serde_json::to_vec(self).expect("record serializes")
    }
    pub fn from_bytes(b: &[u8]) -> Option<WriteRecord> {
        serde_json::from_slice(b).ok()
    }
    pub fn rollback(start_ts: u64) -> Vec<u8> {
        WriteRecord { start_ts, kind: WriteKind::Rollback }.to_bytes()
    }
}

pub fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after 1970")
        .as_millis() as u64
}
