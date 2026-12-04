//! Dual-order lossless RLE for SEC endpoint snapshots and the sparse-partition
//! "latest version" reader. Each group keeps the union of receive-order turning points
//! `r_s`, partition-order turning points `p_s` and strictly-better-visibility representatives
//! `ex`, computed for `(ws, ep, mode)` and again for `(ws, ep)`; the per-group JSON invariant
//! hashes must be identical before and after or the compaction fails closed.

use std::collections::{BTreeMap, BTreeSet, HashSet};

use chrono::NaiveDate;
use qdp_core::TimestampUs;

use crate::{EtlError, py_json_dumps, sha256_hex};

/// One `bronze.sec_submissions` row `(ws, mode, ep, d, ts, req, sha)`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SecRow {
    pub ws: String,
    pub mode: String,
    pub ep: String,
    /// Research `partition_date`.
    pub d: NaiveDate,
    /// `_utc_key(received_at)`: `YYYY-MM-DD HH:MM:SS.ffffff` UTC, ordered as a string.
    pub ts: Option<String>,
    pub req: String,
    pub sha: String,
}

pub fn utc_key(ts: TimestampUs) -> Option<String> {
    Some(
        ts.to_datetime_utc()?
            .format("%Y-%m-%d %H:%M:%S%.6f")
            .to_string(),
    )
}

impl SecRow {
    /// Visibility rank: non-live `(0, "")`, live with `ts` `(1, ts)`, live without `(2, "")`.
    fn vis(&self) -> (u8, &str) {
        match (self.mode == "live", &self.ts) {
            (false, _) => (0, ""),
            (true, Some(ts)) => (1, ts),
            (true, None) => (2, ""),
        }
    }
    fn visible(&self, observed_before: Option<&str>) -> bool {
        match (self.vis(), observed_before) {
            ((0, _), _) | (_, None) => true,
            ((1, ts), Some(cut)) => ts < cut,
            _ => false,
        }
    }
    fn r_key(&self) -> (bool, &Option<String>, NaiveDate, &str, &str, &str) {
        (
            self.ts.is_some(),
            &self.ts,
            self.d,
            &self.mode,
            &self.req,
            &self.sha,
        )
    }
    fn p_key(&self) -> (NaiveDate, bool, &Option<String>, &str, &str, &str) {
        (
            self.d,
            self.ts.is_some(),
            &self.ts,
            &self.mode,
            &self.req,
            &self.sha,
        )
    }
}

fn turning_points<'a>(sorted: &[&'a SecRow]) -> Vec<&'a SecRow> {
    let mut out: Vec<&SecRow> = Vec::new();
    for r in sorted {
        if out.last().is_none_or(|l| l.sha != r.sha) {
            out.push(r);
        }
    }
    out
}

/// `_rle_pair`: returns `(r_s, p_s, ex)` for one group.
fn rle_pair<'a>(items: &[&'a SecRow]) -> [Vec<&'a SecRow>; 3] {
    let mut r = items.to_vec();
    r.sort_by(|a, b| a.r_key().cmp(&b.r_key()));
    let mut p = items.to_vec();
    p.sort_by(|a, b| a.p_key().cmp(&b.p_key()));
    let mut ex = Vec::new();
    let mut best: Option<&SecRow> = None;
    for (i, row) in p.iter().enumerate() {
        let new_run = i == 0 || p[i - 1].sha != row.sha;
        if new_run || best.is_some_and(|b| row.vis() < b.vis()) {
            best = Some(row);
            ex.push(*row);
        }
    }
    [turning_points(&r), turning_points(&p), ex]
}

type Groups<'a> = BTreeMap<(String, String, String), Vec<&'a SecRow>>;

fn groups(rows: &[SecRow]) -> Groups<'_> {
    let mut g: Groups = BTreeMap::new();
    for r in rows {
        for mode in [r.mode.clone(), "*".into()] {
            g.entry((r.ws.clone(), r.ep.clone(), mode))
                .or_default()
                .push(r);
        }
    }
    g
}

fn shas(rows: &[&SecRow]) -> Vec<String> {
    rows.iter().map(|r| r.sha.clone()).collect()
}

/// Per-group invariant hashes: `[ws, mode, ep, sorted unique shas, r_s, p_s]` per mode and
/// `[ws, "*", ep, r_s, p_s]` across modes, serialized exactly like Python `json.dumps`.
pub fn invariant_hashes(rows: &[SecRow]) -> Result<BTreeMap<String, String>, EtlError> {
    let mut out = BTreeMap::new();
    for ((ws, ep, mode), items) in groups(rows) {
        let [r_s, p_s, _] = rle_pair(&items);
        let line = if mode == "*" {
            py_json_dumps(&(&ws, "*", &ep, shas(&r_s), shas(&p_s)))?
        } else {
            let all: BTreeSet<&str> = items.iter().map(|r| r.sha.as_str()).collect();
            py_json_dumps(&(&ws, &mode, &ep, all, shas(&r_s), shas(&p_s)))?
        };
        out.insert(format!("{ws}|{mode}|{ep}"), sha256_hex(line.as_bytes()));
    }
    Ok(out)
}

#[derive(Debug, Clone, PartialEq)]
pub struct RleOutcome {
    pub retained: Vec<SecRow>,
    /// `(ws, partition_date)` whose retained row count dropped below the original.
    pub sparse: BTreeSet<(String, NaiveDate)>,
    pub invariants: BTreeMap<String, String>,
}

/// Fails closed unless every group's invariant hash is identical before and after; returns
/// the post-compaction hashes.
pub fn verify_invariants(
    before: &[SecRow],
    after: &[SecRow],
) -> Result<BTreeMap<String, String>, EtlError> {
    let (b, a) = (invariant_hashes(before)?, invariant_hashes(after)?);
    match b.keys().chain(a.keys()).find(|k| b.get(*k) != a.get(*k)) {
        Some(k) => Err(EtlError::RleInvariantMismatch(k.clone())),
        None => Ok(a),
    }
}

/// Compresses `rows` with the dual-order state machine; the invariant hashes (which cover
/// every distinct content per group) must match or nothing is returned for commit.
pub fn rle_compress(rows: &[SecRow]) -> Result<RleOutcome, EtlError> {
    let mut keep: HashSet<&SecRow> = HashSet::new();
    for ((_, ep, mode), items) in groups(rows) {
        // Same-day content conflicts must stay visible to readers: refuse to compact them.
        let mut per_day: BTreeMap<NaiveDate, &str> = BTreeMap::new();
        for r in items.iter().filter(|_| mode == "*") {
            if *per_day.entry(r.d).or_insert(&r.sha) != r.sha {
                return Err(EtlError::SameDayConflict(ep, r.d));
            }
        }
        keep.extend(rle_pair(&items).into_iter().flatten());
    }
    let retained: Vec<SecRow> = rows.iter().filter(|r| keep.contains(r)).cloned().collect();
    let invariants = verify_invariants(rows, &retained)?;
    let dropped = rows.iter().filter(|r| !keep.contains(r));
    let sparse = dropped.map(|r| (r.ws.clone(), r.d)).collect();
    Ok(RleOutcome {
        retained,
        sparse,
        invariants,
    })
}

/// SEC bronze table with sparse-partition markers and the `sec_versions` point reader.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SecVersionTable {
    pub rows: Vec<SecRow>,
    pub sparse: BTreeSet<(String, NaiveDate)>,
}

impl SecVersionTable {
    /// Latest version of `ep` as of `day`: the largest `partition_date <= day`, then the
    /// smallest `received_at` within it; live rows are visible only when
    /// `received_at < observed_before`. Two contents on that day are a conflict.
    pub fn latest(
        &self,
        ws: &str,
        ep: &str,
        mode: Option<&str>,
        day: NaiveDate,
        observed_before: Option<&str>,
    ) -> Result<Option<&SecRow>, EtlError> {
        let visible: Vec<&SecRow> = self
            .rows
            .iter()
            .filter(|r| r.ws == ws && r.ep == ep && r.d <= day && mode.is_none_or(|m| m == r.mode))
            .filter(|r| r.visible(observed_before))
            .collect();
        let Some(last) = visible.iter().map(|r| r.d).max() else {
            return Ok(None);
        };
        let same_day: Vec<&SecRow> = visible.into_iter().filter(|r| r.d == last).collect();
        if same_day.iter().any(|r| r.sha != same_day[0].sha) {
            return Err(EtlError::SameDayConflict(ep.to_owned(), last));
        }
        Ok(same_day
            .into_iter()
            .min_by(|a, b| a.p_key().cmp(&b.p_key())))
    }

    /// Writes (replaces) partition `(ws, d)`. The next sparse partition after `d` is first
    /// materialized with the versions it inherits from its predecessor, so a `D1 -> D3 -> D2`
    /// backfill cannot make D3 read D2's content.
    pub fn write_partition(
        &mut self,
        ws: &str,
        d: NaiveDate,
        rows: Vec<SecRow>,
        sparse: bool,
    ) -> Result<(), EtlError> {
        let next = self
            .sparse
            .iter()
            .find(|(w, s)| w == ws && *s > d)
            .map(|(_, s)| *s);
        if let Some(next) = next {
            let keys: BTreeSet<(String, String)> = self
                .rows
                .iter()
                .filter(|r| r.ws == ws && r.d < next)
                .map(|r| (r.ep.clone(), r.mode.clone()))
                .collect();
            let mut copies = Vec::new();
            for (ep, mode) in keys {
                if let Some(prev) = self
                    .latest(ws, &ep, Some(&mode), next, None)?
                    .filter(|r| r.d < next)
                {
                    copies.push(SecRow {
                        d: next,
                        ..prev.clone()
                    });
                }
            }
            self.rows.extend(copies);
            self.sparse.remove(&(ws.to_owned(), next));
        }
        self.rows.retain(|r| !(r.ws == ws && r.d == d));
        self.rows.extend(rows);
        if sparse {
            self.sparse.insert((ws.to_owned(), d));
        } else {
            self.sparse.remove(&(ws.to_owned(), d));
        }
        Ok(())
    }

    /// Runs [`rle_compress`] and swaps in the retained rows and sparse markers.
    pub fn apply_rle(&mut self) -> Result<RleOutcome, EtlError> {
        let outcome = rle_compress(&self.rows)?;
        self.rows.clone_from(&outcome.retained);
        self.sparse.extend(outcome.sparse.iter().cloned());
        Ok(outcome)
    }
}
