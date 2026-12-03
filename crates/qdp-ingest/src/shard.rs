//! Fixed-domain deterministic horizontal sharding for stateless `qdp-ingest` workers.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::{IngestError, StreamKey};

pub const SHARD_HASH_DOMAIN: &str = "qdp.shard.v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShardAssignment {
    pub shard_id: u32,
    pub total_shards: u32,
}

impl ShardAssignment {
    /// Boundary ②: enforces `total_shards >= 1` and `shard_id < total_shards`.
    pub fn try_new(shard_id: u32, total_shards: u32) -> Result<Self, IngestError> {
        if total_shards == 0 || shard_id >= total_shards {
            return Err(IngestError::InvalidShardConfig {
                shard_id,
                total_shards,
            });
        }
        Ok(Self {
            shard_id,
            total_shards,
        })
    }
    pub fn single_node() -> Self {
        Self {
            shard_id: 0,
            total_shards: 1,
        }
    }
    pub fn owns(&self, venue: &str, symbol: &str) -> bool {
        shard_for(venue, symbol, self.total_shards).is_ok_and(|s| s == self.shard_id)
    }
    pub fn filter_keys<'a>(&self, keys: impl IntoIterator<Item = &'a StreamKey>) -> Vec<StreamKey> {
        keys.into_iter()
            .filter(|k| self.owns(&k.venue, &k.symbol))
            .cloned()
            .collect()
    }
}

/// Cross-process, cross-platform deterministic shard router backed by SHA-256.
pub fn shard_for(venue: &str, symbol: &str, total_shards: u32) -> Result<u32, IngestError> {
    if total_shards == 0 {
        return Err(IngestError::InvalidShardConfig {
            shard_id: 0,
            total_shards,
        });
    }
    let mut h = Sha256::new();
    h.update(format!("{SHARD_HASH_DOMAIN}:{venue}\0{symbol}").as_bytes());
    let d = h.finalize();
    let raw = u64::from_le_bytes([d[0], d[1], d[2], d[3], d[4], d[5], d[6], d[7]]);
    Ok((raw % u64::from(total_shards)) as u32)
}
