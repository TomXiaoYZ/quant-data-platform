//! Zero-credential Flight `DoPut`: per-row validated, bounded-memory, all-or-nothing table appends.

use crate::{AccessError as AE, AccessGateway};
use arrow::array::{Array, AsArray, RecordBatch};
use arrow::compute::cast;
use arrow::datatypes::{DataType as DT, Float32Type, Float64Type, SchemaRef};
use futures::{Stream, StreamExt};
use qdp_lake::{
    CommitOp, LakeCommitter, LakeError, ParquetWriteOptions, RollingPartitionedWriter,
    SqlLakeCommitter, WriterRole, arrow_schema,
};
use serde::Serialize;
use std::collections::BTreeMap;

/// Table property naming the event-time column checked against the PIT column (`available_at`).
pub const EVENT_TIME_COL_PROP: &str = "qdp.event_time_col";
const ROLES: [WriterRole; 6] = [
    WriterRole::Runner,
    WriterRole::Worker,
    WriterRole::Control,
    WriterRole::Ingest,
    WriterRole::Etl,
    WriterRole::Maintainer,
];

/// Result of one committed `DoPut`, returned as JSON `PutResult.app_metadata`.
#[derive(Debug, Clone, Serialize)]
pub struct PutOutcome {
    pub table_fqn: String,
    pub branch: String,
    pub snapshot_id: Option<i64>,
    pub rows: u64,
    pub files: usize,
}

fn inv(m: impl Into<String>) -> AE {
    AE::InvalidArgument(m.into())
}
fn lake_err(e: LakeError) -> AE {
    match e {
        LakeError::TemporalViolation { row } => inv(format!("bitemporal violation at row {row}")),
        LakeError::InvalidBatch(m) | LakeError::InvalidDecimal(m) => inv(m),
        LakeError::InvalidRefName(m) => inv(m),
        LakeError::UnauthorizedWriter { .. } => AE::PermissionDenied("writer".into()),
        other => AE::Internal(other.to_string()),
    }
}
fn ident_ok(s: &str) -> bool {
    !s.is_empty() && s.len() <= 128 && s.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}
/// Only `main` and `wap/ext/{1-64 [A-Za-z0-9_-]}` audit branches accept external writes.
fn branch_ok(b: &str) -> bool {
    b == "main"
        || b.strip_prefix("wap/ext/").is_some_and(|s| {
            (1..=64).contains(&s.len())
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || c == b'_' || c == b'-')
        })
}
/// Exact column-set / type match plus non-null and finite-number checks on every row; returns the
/// batch re-laid onto the table schema (column order, field ids, timestamp zone).
fn check_batch(b: &RecordBatch, want: &SchemaRef) -> Result<RecordBatch, AE> {
    let (sc, mut cols) = (b.schema(), Vec::with_capacity(want.fields().len()));
    if sc.fields().len() != want.fields().len() {
        return Err(inv("column set mismatch"));
    }
    for f in want.fields() {
        let i = sc
            .index_of(f.name())
            .map_err(|_| inv(format!("missing column `{}`", f.name())))?;
        let (c, got) = (b.column(i), sc.field(i).data_type());
        let ok = match (got, f.data_type()) {
            (DT::Timestamp(u1, _), DT::Timestamp(u2, _)) => u1 == u2,
            (g, w) => g == w,
        };
        if !ok {
            return Err(inv(format!(
                "column `{}` type {got} incompatible",
                f.name()
            )));
        }
        if c.null_count() > 0 {
            return Err(inv(format!("null in column `{}`", f.name())));
        }
        let finite = match got {
            DT::Float64 => c
                .as_primitive::<Float64Type>()
                .values()
                .iter()
                .all(|v| v.is_finite()),
            DT::Float32 => c
                .as_primitive::<Float32Type>()
                .values()
                .iter()
                .all(|v| v.is_finite()),
            _ => true,
        };
        if !finite {
            return Err(inv(format!("non-finite value in column `{}`", f.name())));
        }
        cols.push(cast(c, f.data_type()).map_err(|e| inv(e.to_string()))?);
    }
    RecordBatch::try_new(want.clone(), cols).map_err(|e| inv(e.to_string()))
}

impl AccessGateway {
    /// Streams `batches` into `path = [table]` or `[table, branch]`: every row is validated before it
    /// is written; any violation or stream error deletes all staged files and commits nothing.
    pub async fn put_stream<S>(
        &self,
        who: &str,
        path: &[String],
        batches: S,
    ) -> Result<PutOutcome, AE>
    where
        S: Stream<Item = Result<RecordBatch, AE>> + Send,
    {
        let (table, branch) = match path {
            [t] => (t.as_str(), "main"),
            [t, b] => (t.as_str(), b.as_str()),
            _ => return Err(inv("descriptor path must be [table] or [table, branch]")),
        };
        if !branch_ok(branch) {
            return Err(inv("branch must be `main` or `wap/ext/<name>`"));
        }
        let cat = self.2.catalog_name.clone();
        let parts: Vec<&str> = table.split('.').collect();
        let parts = match parts.as_slice() {
            [c, rest @ ..] if *c == cat && rest.len() >= 2 => rest.to_vec(),
            _ => parts,
        };
        if parts.len() < 2 || !parts.iter().all(|p| ident_ok(p)) {
            return Err(inv("bad table name"));
        }
        let short = parts.join(".");
        let granted = self.2.writers.get(who).is_some_and(|s| s.contains(&short));
        if !granted {
            return Err(AE::PermissionDenied("no write grant".into()));
        }
        let fqn = format!("{cat}.{short}");
        let (ns, t) = short.rsplit_once('.').unwrap_or_default();
        let own = (self.resolve_owner((&cat, ns, t)).await?)
            .ok_or_else(|| AE::UnownedTable(fqn.clone()))?;
        let role = (ROLES.into_iter().find(|r| r.as_str() == own.table_owner))
            .ok_or_else(|| AE::UnownedTable(fqn.clone()))?;
        let lake = SqlLakeCommitter::from_pool(self.0.pool().clone(), &cat, "");
        let (_, meta) = lake.load_table(&short).await.map_err(lake_err)?;
        let want = arrow_schema(meta.current_schema()).map_err(lake_err)?;
        let ev = (meta.properties().get(EVENT_TIME_COL_PROP).cloned())
            .unwrap_or_else(|| "event_time".into());
        for c in [&ev, &own.pit_time_col] {
            want.index_of(c)
                .map_err(|_| inv(format!("table lacks bitemporal column `{c}`")))?;
        }
        let opts = ParquetWriteOptions {
            bitemporal: Some((ev, own.pit_time_col.clone())),
            target_file_size_bytes: self.2.put_target_file_bytes,
            ..ParquetWriteOptions::default()
        };
        let mut w =
            RollingPartitionedWriter::try_new(lake.registry(), &meta, &opts).map_err(lake_err)?;
        let mut st = std::pin::pin!(batches);
        let mut res = Ok(());
        while let Some(item) = st.next().await {
            res = match item {
                Ok(b) => match check_batch(&b, &want) {
                    Ok(b) => w.write(&b).await.map_err(lake_err),
                    Err(e) => Err(e),
                },
                Err(e) => Err(e),
            };
            if res.is_err() {
                break;
            }
        }
        let staged = w.close().await.map_err(lake_err)?;
        let rows = staged.iter().map(|f| f.record_count()).sum::<u64>();
        let cleanup = async |files: &[iceberg::spec::DataFile]| {
            for f in files {
                let _ = lake.file_io().delete(f.file_path()).await;
            }
        };
        if let Err(e) = res {
            cleanup(&staged).await;
            return Err(e);
        }
        if staged.is_empty() {
            return Err(inv("empty put"));
        }
        // Files carry partition values of the spec loaded above; refuse to commit them under another.
        // (The in-CAS spec guard is crate-private to qdp-lake; this narrows the race to the CAS itself.)
        let spec = meta.default_partition_spec_id();
        let now = lake
            .load_table(&short)
            .await
            .map(|(_, m)| m.default_partition_spec_id());
        if now.as_ref().ok() != Some(&spec) {
            cleanup(&staged).await;
            return Err(inv("partition spec changed during put"));
        }
        let files = staged.len();
        let op = CommitOp::FastAppend {
            branch: branch.into(),
            added_files: staged.clone(),
            properties_patch: BTreeMap::new(),
        };
        match lake.commit(role, &short, op).await {
            Ok(c) => Ok(PutOutcome {
                table_fqn: fqn,
                branch: branch.into(),
                snapshot_id: c.snapshot_id,
                rows,
                files,
            }),
            Err(e) => {
                cleanup(&staged).await;
                Err(lake_err(e))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn put_targets_only_main_or_wap_ext_branches() {
        assert!(branch_ok("main") && branch_ok("wap/ext/run-1_a"));
        for b in [
            "dev",
            "wap/ext/",
            "wap/ext/../main",
            "wap/int/x",
            "wap/ext/a b",
        ] {
            assert!(!branch_ok(b), "{b}");
        }
        assert!(ident_ok("bars_1d") && !ident_ok("a-b") && !ident_ok(""));
    }
}
