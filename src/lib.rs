//! Percolator-style cross-shard transactions on top of independent etcd clusters.
//!
//! Layering: each shard is an etcd cluster (replicated by Raft, atomic within itself).
//! This crate adds atomic, snapshot-isolated transactions *across* shards.
pub mod error;
pub mod keys;
pub mod records;
pub mod shard;
pub mod tso;
pub mod cluster;
pub mod txn;
pub mod resolve;
pub mod faults;

pub use cluster::{Cluster, Config};
pub use error::TxnError;
pub use txn::Transaction;
