//! Shared bench fixtures: a fresh catalog per scenario (SQLite WAL file or a dedicated PostgreSQL
//! database created from the admin URL and dropped afterwards), `file://` warehouses inside one
//! `TempDir`, and the minute-bar Iceberg table / batch builders used by the lake scenarios.

use super::BenchResult;
use arrow::array::{
    ArrayRef, AsArray, Date32Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::Int64Type;
use qdp_catalog::{AccessClass, CatalogDbConfig, CatalogStore, TableOwner};
use qdp_core::LicenseClass;
use qdp_lake::iceberg::spec::{
    DataFile, MAIN_BRANCH, NestedField, PrimitiveType, Schema, SortOrder, TableMetadata, Transform,
    Type,
};
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_query::QueryEngine;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub(crate) const DAY_US: i64 = 86_400_000_000;
pub(crate) const MIN_US: i64 = 60_000_000;
pub(crate) const PART: [(&str, Transform); 1] = [("partition_date", Transform::Identity)];

/// Per-run catalog provisioning; every scenario asks for its own tagged catalog.
pub(crate) struct Db {
    admin: Option<String>,
    _tmp: tempfile::TempDir,
    root: PathBuf,
    created: Mutex<Vec<String>>,
}

impl Db {
    pub fn new(admin: Option<String>) -> BenchResult<Self> {
        let tmp = tempfile::Builder::new().prefix("qdp-bench-").tempdir()?;
        let root = tmp.path().canonicalize()?;
        Ok(Self {
            admin,
            _tmp: tmp,
            root,
            created: Mutex::new(Vec::new()),
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn warehouse(&self, tag: &str) -> String {
        format!("file://{}/{tag}", self.root.display())
    }

    /// A migrated catalog store plus its URL (for stateless re-connects).
    pub async fn catalog(&self, tag: &str) -> BenchResult<(CatalogStore, String)> {
        let url = match &self.admin {
            None => format!("sqlite://{}/{tag}.db?mode=rwc", self.root.display()),
            Some(admin_url) => {
                let name = format!("qdp_bench_{tag}_{}", std::process::id());
                self.created
                    .lock()
                    .map_err(|_| "poisoned")?
                    .push(name.clone());
                admin_sql(admin_url, &[&format!("CREATE DATABASE {name}")]).await?;
                with_database(admin_url, &name)
            }
        };
        let cfg = CatalogDbConfig::new(url.clone()).max_connections(32);
        let cfg = cfg.acquire_timeout(Duration::from_secs(30));
        let store = CatalogStore::from_pool(cfg.connect().await?);
        store.run_migrations().await?;
        Ok((store, url))
    }

    /// Drops every PostgreSQL database this run created; the `TempDir` goes with `self`.
    pub async fn cleanup(&self) {
        let names = self.created.lock().map(|mut v| std::mem::take(&mut *v));
        let drops: Vec<String> = (names.unwrap_or_default().iter())
            .map(|n| format!("DROP DATABASE IF EXISTS {n} WITH (FORCE)"))
            .collect();
        if let Some(admin_url) = &self.admin {
            let refs: Vec<&str> = drops.iter().map(String::as_str).collect();
            let _ = admin_sql(admin_url, &refs).await;
        }
    }
}

/// Swaps only the database path of a PostgreSQL URL, keeping its query options (TLS etc.).
fn with_database(url: &str, db: &str) -> String {
    let (head, query) = url.split_once('?').map_or((url, ""), |(h, q)| (h, q));
    let auth = head.find("://").map_or(0, |i| i + 3);
    let base = head[auth..].find('/').map_or(head, |i| &head[..auth + i]);
    let sep = if query.is_empty() { "" } else { "?" };
    format!("{base}/{db}{sep}{query}")
}

/// Raw DDL on a short-lived PostgreSQL admin connection (`CREATE` / `DROP DATABASE`).
async fn admin_sql(admin_url: &str, stmts: &[&str]) -> BenchResult<()> {
    if stmts.is_empty() {
        return Ok(());
    }
    let admin = CatalogStore::connect(admin_url).await?;
    let qdp_catalog::CatalogPool::Postgres(pg) = admin.pool() else {
        return Err("bench admin URL must be PostgreSQL".into());
    };
    for sql in stmts {
        sqlx::raw_sql(sql).execute(pg).await?;
    }
    admin.close().await;
    Ok(())
}

/// Registers `fqn` as owned by `role`; ingest stream tables use the `available_at_us` PIT column.
pub(crate) async fn own(
    store: &CatalogStore,
    fqn: &str,
    role: WriterRole,
    access_class: AccessClass,
) -> BenchResult<()> {
    let pit = if role == WriterRole::Ingest {
        "available_at_us"
    } else {
        "available_at"
    };
    let o = TableOwner {
        table_fqn: fqn.into(),
        table_owner: role.as_str().into(),
        access_class,
        pit_time_col: pit.into(),
        license_class: LicenseClass::SyntheticPublic,
    };
    Ok(store.register_table_owner(&o).await?)
}

/// 1-minute bar schema partitioned by `partition_date` (identity).
pub(crate) fn bar_schema() -> BenchResult<Schema> {
    use PrimitiveType::{Date, Double, Long, String as Str, Timestamptz};
    let f = |id, n, t| Arc::new(NestedField::optional(id, n, Type::Primitive(t)));
    let fields = [
        f(1, "id", Long),
        f(2, "symbol", Str),
        f(3, "partition_date", Date),
        f(4, "event_time", Timestamptz),
        f(5, "available_at", Timestamptz),
        f(6, "open", Double),
        f(7, "high", Double),
        f(8, "low", Double),
        f(9, "close", Double),
        f(10, "volume", Double),
    ];
    Ok(Schema::builder().with_fields(fields).build()?)
}

/// xorshift64 step (deterministic synthetic prices; no third-party market data).
pub(crate) fn xorshift(x: &mut u64) -> u64 {
    *x ^= *x << 13;
    *x ^= *x >> 7;
    *x ^= *x << 17;
    *x
}

/// `n` synthetic minute bars of `sym` on `day` (days since epoch) from 09:30, ids from `id0`.
pub(crate) fn bars(day: i32, sym: &str, id0: i64, n: usize, seed: u64) -> BenchResult<RecordBatch> {
    let start = i64::from(day) * DAY_US + 34_200_000_000;
    let ev: Vec<i64> = (0..n as i64).map(|i| start + i * MIN_US).collect();
    let mut x = seed | 1;
    let px: Vec<f64> = (0..n)
        .map(|_| 100.0 + (xorshift(&mut x) % 1_000_000) as f64 / 10_000.0)
        .collect();
    let ts = |off: i64| -> ArrayRef {
        let a = TimestampMicrosecondArray::from_iter_values(ev.iter().map(|t| t + off));
        Arc::new(a.with_timezone("+00:00"))
    };
    let f =
        |k: f64| -> ArrayRef { Arc::new(Float64Array::from_iter_values(px.iter().map(|p| p * k))) };
    let cols: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from_iter_values(id0..id0 + n as i64)),
        Arc::new(StringArray::from_iter_values(std::iter::repeat_n(sym, n))),
        Arc::new(Date32Array::from_iter_values(std::iter::repeat_n(day, n))),
        ts(0),
        ts(MIN_US),
        f(1.0),
        f(1.001),
        f(0.999),
        f(1.0005),
        f(1_000.0),
    ];
    Ok(RecordBatch::try_new(arrow_schema(&bar_schema()?)?, cols)?)
}

pub(crate) fn write_opts() -> ParquetWriteOptions {
    ParquetWriteOptions {
        bitemporal: Some(("event_time".into(), "available_at".into())),
        sort_columns: vec!["event_time".into()],
        ..Default::default()
    }
}

pub(crate) fn append(added_files: Vec<DataFile>) -> CommitOp {
    CommitOp::FastAppend {
        branch: MAIN_BRANCH.into(),
        added_files,
        properties_patch: BTreeMap::new(),
    }
}

/// A partitioned minute-bar table owned by `qdp-worker` in a fresh catalog.
pub(crate) struct Lake {
    pub store: CatalogStore,
    pub c: SqlLakeCommitter,
    pub fqn: &'static str,
}

impl Lake {
    pub async fn new(db: &Db, tag: &str, fqn: &'static str) -> BenchResult<Self> {
        let (store, _) = db.catalog(tag).await?;
        own(&store, fqn, WriterRole::Worker, AccessClass::Metered).await?;
        let c = SqlLakeCommitter::from_pool(store.pool().clone(), "qdp", &db.warehouse(tag));
        let (sc, ord) = (bar_schema()?, SortOrder::unsorted_order());
        c.create_table_with_sort_order(WriterRole::Worker, fqn, sc, &PART, ord, BTreeMap::new())
            .await?;
        Ok(Self { store, c, fqn })
    }

    pub async fn meta(&self) -> BenchResult<(String, TableMetadata)> {
        Ok(self.c.load_table(self.fqn).await?)
    }

    pub async fn write(&self, meta: &TableMetadata, b: &RecordBatch) -> BenchResult<DataFile> {
        Ok(write_data_file(meta, b, &write_opts()).await?)
    }

    pub async fn commit(&self, op: CommitOp) -> BenchResult<Option<i64>> {
        let r = self.c.commit(WriterRole::Worker, self.fqn, op).await?;
        Ok(r.snapshot_id)
    }
}

/// Size in bytes of a `file://` object (metadata.json, data files).
pub(crate) fn file_size(uri: &str) -> BenchResult<u64> {
    let p = uri.strip_prefix("file://").ok_or("not a file:// uri")?;
    Ok(std::fs::metadata(p)?.len())
}

/// A query engine spilling under the run's temp root.
pub(crate) fn engine(db: &Db, tag: &str) -> BenchResult<QueryEngine> {
    let dir = db.root().join(format!("spill-{tag}"));
    std::fs::create_dir_all(&dir)?;
    let cfg = qdp_query::QueryEngineConfig::with_spill_dir(dir);
    let resolver = qdp_catalog::ObjectStoreResolver::new();
    Ok(QueryEngine::try_new(cfg, resolver)?)
}

/// Runs `sql` against the current `main` snapshot of `lake`, registered as table `t`.
pub(crate) async fn query(
    eng: &QueryEngine,
    lake: &Lake,
    q: &str,
) -> BenchResult<Vec<RecordBatch>> {
    let (loc, _) = lake.meta().await?;
    let sel = qdp_query::SnapshotSelector::Main;
    let ctx = eng.new_session();
    ctx.register_table("t", eng.iceberg_table_provider(lake.fqn, &loc, &sel).await?)?;
    let stream = eng.execute_sql(&ctx, q, None).await?;
    Ok(futures::TryStreamExt::try_collect(stream).await?)
}

/// All `Int64` values of column `col` across `batches`.
pub(crate) fn i64s(batches: &[RecordBatch], col: usize) -> BenchResult<Vec<i64>> {
    let mut out = Vec::new();
    for b in batches {
        let c = b.column(col).as_primitive_opt::<Int64Type>();
        out.extend_from_slice(c.ok_or("not Int64")?.values());
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn with_database_keeps_query_options() {
        let f = super::with_database;
        let tls = "postgres://u@h:5/postgres?sslmode=verify-full&sslrootcert=/etc/ca.pem";
        let want = "postgres://u@h:5/b?sslmode=verify-full&sslrootcert=/etc/ca.pem";
        assert_eq!(f(tls, "b"), want);
        assert_eq!(f("postgres://u@h/postgres", "b"), "postgres://u@h/b");
        assert_eq!(f("postgres://u@h", "b"), "postgres://u@h/b");
    }
}
