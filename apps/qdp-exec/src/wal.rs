//! Durable `fsync`-backed Intent Write-Ahead Log (`IntentWal`) with deterministic
//! `client_order_id` generation, crash recovery replay, and explicit compaction.

use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

use qdp_strategy::StopLossHint;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::ExecError;
use crate::venue::OrderSide;

/// Leg classification for deterministic order intent identity.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderLegKind {
    Direct,
    CloseFlip,
    OpenFlip,
    Flatten,
    HardKillFlatten,
}

/// Persisted lifecycle status of an order intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum IntentStatus {
    Pending,
    Filled,
    Rejected,
    Cancelled,
}

impl IntentStatus {
    pub fn is_terminal(self) -> bool {
        !matches!(self, Self::Pending)
    }
}

/// One durable order intent record persisted before remote venue submission.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderIntentRecord {
    pub client_order_id: String,
    pub rebalance_id: String,
    pub symbol: String,
    pub leg_kind: OrderLegKind,
    pub side: OrderSide,
    pub quantity: f64,
    pub reduce_only: bool,
    #[serde(default)]
    pub stop_loss: Option<StopLossHint>,
    pub status: IntentStatus,
    pub venue_order_id: Option<String>,
    pub updated_at_secs: i64,
}

/// Deterministic idempotent `client_order_id` derived from rebalance identity, symbol, leg, side,
/// and quantized integer lot count.
pub fn deterministic_client_order_id(
    rebalance_id: &str,
    symbol: &str,
    leg_kind: OrderLegKind,
    side: OrderSide,
    quantized_lots: u64,
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(b"qdp-exec-intent/v1\0");
    hasher.update(rebalance_id.as_bytes());
    hasher.update(b"\0");
    hasher.update(symbol.as_bytes());
    hasher.update(b"\0");
    hasher.update(format!("{leg_kind:?}:{side:?}:{quantized_lots}").as_bytes());
    let digest = hex::encode(hasher.finalize());
    format!("qdp-{}", &digest[..24])
}

/// Syncs the parent directory of `path` so file creation and atomic renames are durable across
/// power loss (POSIX directory entry fsync).
pub(crate) fn sync_parent_dir(path: &Path) -> Result<(), ExecError> {
    if let Some(parent) = path.parent()
        && !parent.as_os_str().is_empty()
    {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}

/// Atomically writes JSON to `path` via `<path>.<ext>.tmp` -> `sync_all` -> `rename` -> parent
/// directory `sync_all`.
pub(crate) fn atomic_write_json<T: Serialize>(
    path: &Path,
    value: &T,
    ext: &str,
) -> Result<(), ExecError> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let tmp = path.with_extension(ext);
    {
        let mut f = OpenOptions::new()
            .create(true)
            .truncate(true)
            .write(true)
            .open(&tmp)?;
        f.write_all(&serde_json::to_vec(value)?)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, path)?;
    sync_parent_dir(path)?;
    Ok(())
}

/// Append-only `fsync`-durable Intent WAL with crash-recovery index and explicit compaction.
#[derive(Debug)]
pub struct IntentWal {
    path: PathBuf,
    records: BTreeMap<String, OrderIntentRecord>,
}

impl IntentWal {
    /// Opens or creates the WAL file at `path`, replaying all existing records into memory.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut records = BTreeMap::new();
        if path.exists() {
            let mut raw = Vec::new();
            File::open(&path)?.read_to_end(&mut raw)?;
            let mut valid_end = 0usize;
            let mut offset = 0usize;
            let mut line_no = 0usize;
            let mut truncated_tail = false;

            while offset < raw.len() {
                line_no += 1;
                let rel_nl = raw[offset..].iter().position(|&b| b == b'\n');
                let (slice, next_offset, has_newline) = match rel_nl {
                    Some(pos) => (&raw[offset..offset + pos], offset + pos + 1, true),
                    None => (&raw[offset..], raw.len(), false),
                };
                let is_last = next_offset == raw.len();
                let line_str = std::str::from_utf8(slice);
                let trimmed = line_str.map(str::trim);
                if matches!(trimmed, Ok("")) {
                    offset = next_offset;
                    valid_end = offset;
                    continue;
                }
                match trimmed
                    .ok()
                    .filter(|_| has_newline)
                    .and_then(|s| serde_json::from_str::<OrderIntentRecord>(s).ok())
                {
                    Some(rec) => {
                        records.insert(rec.client_order_id.clone(), rec);
                        offset = next_offset;
                        valid_end = offset;
                    }
                    None if is_last && !has_newline => {
                        // Confirmed mid-write tear (no terminating newline): recover durable prefix.
                        truncated_tail = true;
                        break;
                    }
                    None => {
                        // Complete newline-terminated corrupt record: fail-closed and preserve the
                        // original WAL file untouched as forensic evidence.
                        return Err(ExecError::Wal(format!(
                            "corrupt committed WAL record at line {line_no}"
                        )));
                    }
                }
            }
            if truncated_tail {
                let file = OpenOptions::new().write(true).open(&path)?;
                file.set_len(valid_end as u64)?;
                file.sync_all()?;
            }
        } else {
            let file = OpenOptions::new().create(true).append(true).open(&path)?;
            file.sync_all()?;
            sync_parent_dir(&path)?;
        }
        Ok(Self { path, records })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn get(&self, client_order_id: &str) -> Option<&OrderIntentRecord> {
        self.records.get(client_order_id)
    }

    /// Returns true if a terminal `Filled` `reduce_only` intent for `symbol` was recorded at or
    /// after `since_secs` (confirming a prior opening was lawfully closed).
    pub fn has_filled_close_since(&self, symbol: &str, since_secs: i64) -> bool {
        self.records.values().any(|r| {
            r.symbol == symbol
                && r.reduce_only
                && r.status == IntentStatus::Filled
                && r.updated_at_secs >= since_secs
        })
    }

    /// Returns all intents still in `Pending` state (e.g. after timeout or process crash).
    pub fn pending_intents(&self) -> Vec<OrderIntentRecord> {
        self.records
            .values()
            .filter(|r| !r.status.is_terminal())
            .cloned()
            .collect()
    }

    /// Durably records a new `Pending` intent before sending it to the venue.
    /// If the same `client_order_id` already exists in the WAL, returns the existing record
    /// without duplicating or overwriting its status.
    pub fn record_pending(
        &mut self,
        record: OrderIntentRecord,
    ) -> Result<OrderIntentRecord, ExecError> {
        if let Some(existing) = self.records.get(&record.client_order_id) {
            return Ok(existing.clone());
        }
        self.append_and_fsync(&record)?;
        self.records
            .insert(record.client_order_id.clone(), record.clone());
        Ok(record)
    }

    /// Durably re-arms a previously `Rejected`/`Cancelled` intent back to `Pending` before retry.
    pub fn rearm_pending(
        &mut self,
        client_order_id: &str,
        updated_at_secs: i64,
    ) -> Result<OrderIntentRecord, ExecError> {
        self.mark_terminal(
            client_order_id,
            IntentStatus::Pending,
            None,
            updated_at_secs,
        )
    }

    /// Durably transitions an existing intent to a new status with `fsync`.
    pub fn mark_terminal(
        &mut self,
        client_order_id: &str,
        status: IntentStatus,
        venue_order_id: Option<String>,
        updated_at_secs: i64,
    ) -> Result<OrderIntentRecord, ExecError> {
        let mut rec = self
            .records
            .get(client_order_id)
            .cloned()
            .ok_or_else(|| ExecError::Wal(format!("unknown intent `{client_order_id}`")))?;
        rec.status = status;
        if venue_order_id.is_some() {
            rec.venue_order_id = venue_order_id;
        }
        rec.updated_at_secs = updated_at_secs;
        self.append_and_fsync(&rec)?;
        self.records
            .insert(client_order_id.to_string(), rec.clone());
        Ok(rec)
    }

    /// Retention & cleanup: atomically compacts the WAL on disk, keeping only non-terminal
    /// (`Pending`) intents so the state file never grows unboundedly.
    pub fn compact(&mut self) -> Result<usize, ExecError> {
        let retained: BTreeMap<String, OrderIntentRecord> = self
            .records
            .iter()
            .filter(|(_, r)| !r.status.is_terminal())
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        let removed = self.records.len().saturating_sub(retained.len());

        let tmp_path = self.path.with_extension("wal.tmp");
        {
            let mut tmp = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp_path)?;
            for rec in retained.values() {
                let line = serde_json::to_string(rec)?;
                writeln!(tmp, "{line}")?;
            }
            tmp.sync_all()?;
        }
        fs::rename(&tmp_path, &self.path)?;
        sync_parent_dir(&self.path)?;
        self.records = retained;
        Ok(removed)
    }

    fn append_and_fsync(&self, record: &OrderIntentRecord) -> Result<(), ExecError> {
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        let line = serde_json::to_string(record)?;
        writeln!(file, "{line}")?;
        file.sync_all()?;
        Ok(())
    }
}
