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
    #[serde(default)]
    pub filled_qty: Option<f64>,
    #[serde(default)]
    pub pre_order_qty: Option<f64>,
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
    order_seq: BTreeMap<String, u64>,
    next_seq: u64,
}

impl IntentWal {
    /// Opens or creates the WAL file at `path`, replaying all existing records into memory.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut records = BTreeMap::new();
        let mut order_seq = BTreeMap::new();
        let mut next_seq = 1u64;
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
                        order_seq.insert(rec.client_order_id.clone(), next_seq);
                        next_seq += 1;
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
        Ok(Self {
            path,
            records,
            order_seq,
            next_seq,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn get(&self, client_order_id: &str) -> Option<&OrderIntentRecord> {
        self.records.get(client_order_id)
    }

    /// Returns true only when subsequent (strictly higher WAL append sequence) opposite-side
    /// `reduce_only` `Filled` intents for the same symbol sum to at least `required_qty`
    /// (the confirmed executed quantity of the opening), proving its exposure was extinguished.
    pub fn has_subsequent_full_close(
        &self,
        opening_client_order_id: &str,
        required_qty: f64,
    ) -> bool {
        let (Some(opening), Some(&open_seq)) = (
            self.records.get(opening_client_order_id),
            self.order_seq.get(opening_client_order_id),
        ) else {
            return false;
        };
        let target_qty = if required_qty > 0.0 && required_qty.is_finite() {
            required_qty
        } else {
            opening.quantity
        };
        let closed_qty: f64 = self
            .records
            .iter()
            .filter(|(cid, rec)| {
                rec.symbol == opening.symbol
                    && rec.reduce_only
                    && rec.side != opening.side
                    && matches!(rec.status, IntentStatus::Filled | IntentStatus::Cancelled)
                    && self.order_seq.get(*cid).is_some_and(|&s| s > open_seq)
            })
            .map(|(_, rec)| {
                rec.filled_qty
                    .unwrap_or(if rec.status == IntentStatus::Filled {
                        rec.quantity
                    } else {
                        0.0
                    })
            })
            .sum();
        closed_qty + 1e-9 >= target_qty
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
        self.order_seq
            .insert(record.client_order_id.clone(), self.next_seq);
        self.next_seq += 1;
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
        self.mark_terminal_with_filled(
            client_order_id,
            status,
            venue_order_id,
            None,
            updated_at_secs,
        )
    }

    /// Durably transitions an existing intent to a new status and optional executed quantity.
    pub fn mark_terminal_with_filled(
        &mut self,
        client_order_id: &str,
        status: IntentStatus,
        venue_order_id: Option<String>,
        filled_qty: Option<f64>,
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
        if filled_qty.is_some() {
            rec.filled_qty = filled_qty;
        }
        rec.updated_at_secs = updated_at_secs;
        self.append_and_fsync(&rec)?;
        self.order_seq
            .insert(client_order_id.to_string(), self.next_seq);
        self.next_seq += 1;
        self.records
            .insert(client_order_id.to_string(), rec.clone());
        Ok(rec)
    }

    /// Retention & cleanup: atomically compacts the WAL on disk, keeping non-terminal intents and
    /// subsequent filled `reduce_only` closes needed to prove pending opening closure in causal order.
    pub fn compact(&mut self) -> Result<usize, ExecError> {
        let mut pending_min: BTreeMap<&str, u64> = BTreeMap::new();
        for (cid, r) in &self.records {
            if !r.status.is_terminal() && !r.reduce_only && r.stop_loss.is_some() {
                let s = self.order_seq.get(cid).copied().unwrap_or(0);
                let cur = pending_min.entry(r.symbol.as_str()).or_insert(s);
                *cur = (*cur).min(s);
            }
        }
        let mut kept: Vec<(u64, String, OrderIntentRecord)> = self
            .records
            .iter()
            .filter_map(|(cid, r)| {
                let s = self.order_seq.get(cid).copied().unwrap_or(0);
                let keep_close = r.reduce_only
                    && (r.status == IntentStatus::Filled
                        || (r.status == IntentStatus::Cancelled
                            && r.filled_qty.unwrap_or(0.0) > 1e-9))
                    && pending_min.get(r.symbol.as_str()).is_some_and(|&m| s > m);
                (!r.status.is_terminal() || keep_close).then(|| (s, cid.clone(), r.clone()))
            })
            .collect();
        kept.sort_by_key(|(s, _, _)| *s);
        let removed = self.records.len().saturating_sub(kept.len());

        let tmp_path = self.path.with_extension("wal.tmp");
        {
            let mut tmp = OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .open(&tmp_path)?;
            for (_, _, rec) in &kept {
                writeln!(tmp, "{}", serde_json::to_string(rec)?)?;
            }
            tmp.sync_all()?;
        }
        fs::rename(&tmp_path, &self.path)?;
        sync_parent_dir(&self.path)?;
        self.records.clear();
        self.order_seq.clear();
        for (idx, (_, cid, rec)) in kept.into_iter().enumerate() {
            self.order_seq.insert(cid.clone(), idx as u64);
            self.records.insert(cid, rec);
        }
        self.next_seq = self.order_seq.len() as u64;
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
