//! M0-2d maintenance lifecycle tests: compaction+sort, manifest rewrite, expiry, orphan GC & auth.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::*;
use arrow::compute::{cast, concat_batches, sort_to_indices, take_record_batch};
use arrow::datatypes::DataType;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use bytes::Bytes;
use chrono::{Duration as ChronoDuration, Utc};
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::reader::{FileReader, SerializedFileReader};
use qdp_catalog::{AccessClass, CatalogStore, LineageEdge, LineageNode, TableOwner, with_backend};
use qdp_core::{LicenseClass, TimestampUs};
use qdp_lake::iceberg::TableIdent;
use qdp_lake::iceberg::spec::*;
use qdp_lake::iceberg::table::StaticTable;
use qdp_lake::*;
use serde_json::json;
use sha2::{Digest, Sha256};
use tempfile::TempDir;
use uuid::Uuid;

const TABLE: &str = "silver.equity_bar_1d";
const D1: i32 = 20_787;
const D2: i32 = 20_788;
const PART: [(&str, Transform); 1] = [("partition_date", Transform::Identity)];
type Bar = (i64, &'static str, i32, f64);

struct Lake {
    _tmp: TempDir,
    wh: String,
    store: CatalogStore,
    c: SqlLakeCommitter,
}

impl Lake {
    async fn new(db: Option<&str>, wh: Option<String>) -> Self {
        let tmp = TempDir::new().expect("tmp");
        let root = tmp.path().canonicalize().expect("canon");
        let wh = wh.unwrap_or_else(|| format!("file://{}/wh", root.display()));
        let sq = format!("sqlite://{}?mode=rwc", root.join("cat.db").display());
        let url = db.unwrap_or(&sq);
        let c = SqlLakeCommitter::connect(url, "qdp", &wh)
            .await
            .expect("connect");
        let store = CatalogStore::from_pool(c.pool().clone());
        store.run_migrations().await.expect("migrations");
        let owner = TableOwner {
            table_fqn: TABLE.into(),
            table_owner: "qdp-worker".into(),
            access_class: AccessClass::Metered,
            pit_time_col: "available_at".into(),
            license_class: LicenseClass::SyntheticPublic,
        };
        store.register_table_owner(&owner).await.expect("owner");
        Self {
            _tmp: tmp,
            wh,
            store,
            c,
        }
    }
    fn m(&self) -> LakeMaintainer {
        self.c.maintainer()
    }
    async fn load(&self) -> (String, TableMetadata) {
        self.c.load_table(TABLE).await.expect("load")
    }
    async fn create(&self, ord: Option<SortOrder>, props: &[(&str, &str)]) -> TableMetadata {
        let p = props.iter().map(|&(k, v)| (k.into(), v.into())).collect();
        let o = ord.unwrap_or_else(SortOrder::unsorted_order);
        let c = &self.c;
        c.create_table_with_sort_order(WriterRole::Worker, TABLE, schema(), &PART, o, p)
            .await
            .expect("create");
        self.load().await.1
    }
    async fn commit(&self, role: WriterRole, op: CommitOp) -> Result<CommittedSnapshot, LakeError> {
        self.c.commit(role, TABLE, op).await
    }
    async fn append(&self, meta: &TableMetadata, bars: &[Bar]) -> (DataFile, i64) {
        let f = write_bars(meta, bars).await;
        let d = self.commit(WriterRole::Worker, app(vec![f.clone()])).await;
        (f, d.expect("app").snapshot_id.expect("snap"))
    }
    async fn put_raw(&self, uri: &str, data: &'static [u8]) {
        let out = self.c.file_io().new_output(uri).expect("o");
        out.write(Bytes::from_static(data)).await.expect("w");
    }
    async fn has(&self, uri: &str) -> bool {
        self.c.file_io().exists(uri).await.expect("ex")
    }
}

async fn pg_db(tag: &str) -> Option<(CatalogStore, String)> {
    let url = std::env::var("QDP_TEST_PG_URL").ok()?;
    let admin = CatalogStore::connect(&url).await.expect("pg");
    let db = format!("qdp_maint_{tag}");
    for sql in [
        format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)"),
        format!("CREATE DATABASE {db}"),
    ] {
        admin.execute_sql(&sql).await.expect("pg");
    }
    let base = url.rsplit_once('/').expect("db").0;
    Some((admin, format!("{base}/{db}")))
}

async fn drop_pg(pg: Option<(CatalogStore, String)>, tag: &str) {
    if let Some((admin, _)) = pg {
        let sql = format!("DROP DATABASE IF EXISTS qdp_maint_{tag} WITH (FORCE)");
        admin.execute_sql(&sql).await.expect("drop");
        admin.close().await;
    }
}

fn schema() -> Schema {
    use PrimitiveType::{Date, Double, Long, String as Str, Timestamptz};
    let f = |id, n, t| Arc::new(NestedField::new(id, n, Type::Primitive(t), true));
    let fs = [
        f(1, "id", Long),
        f(2, "symbol", Str),
        f(3, "partition_date", Date),
        f(4, "event_time", Timestamptz),
        f(5, "available_at", Timestamptz),
        f(6, "close", Double),
    ];
    Schema::builder().with_fields(fs).build().expect("schema")
}

fn to_batch(bars: &[Bar]) -> RecordBatch {
    let ev = |b: &Bar| i64::from(b.2) * 86_400_000_000 + b.0 * 1_000_000;
    let ts = |off: i64| {
        let a = TimestampMicrosecondArray::from_iter_values(bars.iter().map(|b| ev(b) + off));
        Arc::new(a.with_timezone("+00:00"))
    };
    let cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from_iter_values(bars.iter().map(|b| b.0))),
        Arc::new(StringArray::from_iter_values(bars.iter().map(|b| b.1))),
        Arc::new(Date32Array::from_iter_values(bars.iter().map(|b| b.2))),
        ts(0),
        ts(60_000_000),
        Arc::new(Float64Array::from_iter_values(bars.iter().map(|b| b.3))),
    ];
    RecordBatch::try_new(arrow_schema(&schema()).expect("arrow"), cols).expect("batch")
}

async fn write_bars(meta: &TableMetadata, bars: &[Bar]) -> DataFile {
    let bitemporal = Some(("event_time".into(), "available_at".into()));
    let opts = ParquetWriteOptions {
        bitemporal,
        ..Default::default()
    };
    write_data_file(meta, &to_batch(bars), &opts)
        .await
        .expect("write")
}

fn app(added_files: Vec<DataFile>) -> CommitOp {
    CommitOp::FastAppend {
        branch: MAIN_BRANCH.into(),
        added_files,
        properties_patch: BTreeMap::new(),
    }
}

fn ow(day: i32, validation: OverwriteValidation, f: DataFile) -> CommitOp {
    let m = BTreeMap::from([("partition_date".into(), Literal::date(day))]);
    let partition_filter = PartitionPredicate { any_of: vec![m] };
    CommitOp::OverwritePartitions {
        branch: MAIN_BRANCH.into(),
        partition_filter,
        validation,
        replacement_files: vec![f],
        properties_patch: BTreeMap::new(),
    }
}

fn is_unauth<T>(r: Result<T, LakeError>) {
    assert!(matches!(r, Err(LakeError::UnauthorizedWriter { .. })));
}

fn digest(batches: &[RecordBatch]) -> serde_json::Value {
    let all = concat_batches(&batches[0].schema(), batches).expect("cat");
    let ord = sort_to_indices(all.column(0), None, None).expect("sort");
    let sorted = take_record_batch(&all, &ord).expect("take");
    let opts = FormatOptions::default().with_null("");
    let mut hashes = serde_json::Map::new();
    for (f, col) in sorted.schema().fields().iter().zip(sorted.columns()) {
        let c = match f.data_type() {
            DataType::Timestamp(..) => cast(col, &DataType::Int64).expect("ts"),
            _ => col.clone(),
        };
        let fmt = ArrayFormatter::try_new(c.as_ref(), &opts).expect("fmt");
        let s: Vec<_> = (0..c.len()).map(|i| fmt.value(i).to_string()).collect();
        let h = format!("{:x}", Sha256::digest(s.join("\n")));
        hashes.insert(f.name().clone(), json!(h));
    }
    json!({ "rows": sorted.num_rows(), "hashes": hashes })
}

async fn read_rust(ptr: &str, snap: Option<i64>) -> Vec<RecordBatch> {
    let io = ObjectStoreRegistry::shared().file_io();
    let id = TableIdent::from_strs(["silver", "equity_bar_1d"]).expect("id");
    let tbl = StaticTable::from_metadata_file(ptr, id, io)
        .await
        .expect("tbl");
    let sc = snap.map_or_else(|| tbl.scan(), |s| tbl.scan().snapshot_id(s));
    let stream = sc.build().expect("s").to_arrow().await.expect("a");
    stream.try_collect().await.expect("c")
}

const PY_READER: &str = r#"
import hashlib, json, sys, duckdb, pyarrow as pa
from pyiceberg.table import StaticTable
u, con = sys.argv[1], duckdb.connect()
con.execute("SET enable_progress_bar = false; INSTALL iceberg; LOAD iceberg;")
def d(t):
    t = t.sort_by("id")
    h = {}
    for n in t.column_names:
        c = t.column(n).cast(pa.int64()) if pa.types.is_timestamp(t.column(n).type) else t.column(n)
        h[n] = hashlib.sha256("\n".join("" if v is None else str(v) for v in c.to_pylist()).encode()).hexdigest()
    return {"rows": t.num_rows, "hashes": h}
p = u.removeprefix("file://")
print(json.dumps({"pyiceberg": d(StaticTable.from_metadata(u).scan().to_arrow()), "duckdb": d(con.execute(f"SELECT * FROM iceberg_scan('{p}')").to_arrow_table())}))
"#;

fn run_py(ptr: &str) -> serde_json::Value {
    let spec = "run --no-project --quiet --managed-python --python 3.12 \
                --with pyiceberg==0.12.0 --with pyarrow==26.0.1 \
                --with duckdb==2.0.1 --with numpy==2.5.5 python -c";
    let out = Command::new("uv")
        .args(spec.split_whitespace())
        .args([PY_READER, ptr])
        .output()
        .expect("uv");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("json")
}

async fn live_meta(meta: &TableMetadata) -> (Vec<DataFile>, HashMap<String, (i64, i64, i64)>) {
    let io = ObjectStoreRegistry::shared().file_io();
    let (mut files, mut inh) = (Vec::new(), HashMap::new());
    for mf in manifest_files(&io, meta.current_snapshot().expect("snap"))
        .await
        .expect("mfs")
    {
        for e in manifest_entries(&io, &mf).await.expect("es") {
            if e.status != ManifestStatus::Deleted {
                let seq = e.sequence_number.unwrap_or(mf.sequence_number);
                let fseq = e.file_sequence_number.unwrap_or(seq);
                let sid = e.snapshot_id.unwrap_or(mf.added_snapshot_id);
                inh.insert(e.data_file.file_path().into(), (sid, seq, fseq));
                files.push(e.data_file.clone());
            }
        }
    }
    (files, inh)
}

fn check_sorted_parquet(df: &DataFile) {
    assert!(df.lower_bounds().contains_key(&1) && df.upper_bounds().contains_key(&2));
    let p = df.file_path().trim_start_matches("file://");
    let rd = SerializedFileReader::new(std::fs::File::open(p).expect("open")).expect("rd");
    let sc = rd.metadata().row_group(0).sorting_columns().expect("sort");
    assert!(!sc[0].descending && sc[0].nulls_first && sc[1].descending && !sc[1].nulls_first);
    let f = std::fs::File::open(p).expect("open");
    let rdr = ParquetRecordBatchReaderBuilder::try_new(f)
        .expect("b")
        .build()
        .expect("r");
    let pbs: Vec<_> = rdr.map(|r| r.expect("rb")).collect();
    let one = concat_batches(&pbs[0].schema(), &pbs).expect("cat");
    let ids = one.column(0).as_primitive::<arrow::datatypes::Int64Type>();
    let sym = one.column(1).as_string::<i32>();
    let ks: Vec<_> = (0..one.num_rows())
        .map(|i| (sym.value(i), ids.value(i)))
        .collect();
    assert!(
        ks.windows(2)
            .all(|w| w[0].0 < w[1].0 || (w[0].0 == w[1].0 && w[0].1 >= w[1].1))
    );
}

#[tokio::test]
async fn compaction_and_manifest_rewrite_preserve_exact_rows_and_sort_order() {
    let lake = Lake::new(None, None).await;
    let sf = |source_id, direction, null_order| SortField {
        source_id,
        transform: Transform::Identity,
        direction,
        null_order,
    };
    let order = SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(sf(2, SortDirection::Ascending, NullOrder::First))
        .with_sort_field(sf(1, SortDirection::Descending, NullOrder::Last))
        .build(&schema())
        .expect("order");
    let meta = lake.create(Some(order), &[]).await;

    let mut all = Vec::new();
    let chunks: [&[Bar]; 6] = [
        &[(30, "SYM-C", D1, 10.0), (10, "SYM-A", D1, 11.0)],
        &[(20, "SYM-B", D1, 12.0), (40, "SYM-A", D1, 13.0)],
        &[(50, "SYM-B", D1, 14.0), (5, "SYM-C", D1, 15.0)],
        &[(103, "SYM-B", D2, 20.0), (101, "SYM-A", D2, 21.0)],
        &[(104, "SYM-A", D2, 22.0), (102, "SYM-C", D2, 23.0)],
        &[(105, "SYM-B", D2, 24.0), (100, "SYM-C", D2, 25.0)],
    ];
    for chunk in chunks {
        all.extend_from_slice(chunk);
        lake.append(&meta, chunk).await;
    }
    let want_comp = digest(&[to_batch(&all)]);
    let o = RewriteDataFilesOptions::with_target_file_size(16 << 20);
    let m = lake.m();
    let comp = m
        .rewrite_data_files(WriterRole::Maintainer, TABLE, &o)
        .await
        .expect("comp");
    assert_eq!(comp.partitions_rewritten, 2);
    assert_eq!((comp.rewritten_files_count, comp.added_files_count), (6, 2));

    let after = lake.load().await.1;
    let (live_files, _) = live_meta(&after).await;
    assert_eq!(live_files.len(), 2);
    live_files.iter().for_each(check_sorted_parquet);

    for extra in [&[(60, "SYM-A", D1, 16.0)][..], &[(106, "SYM-C", D2, 26.0)]] {
        all.extend_from_slice(extra);
        lake.append(&after, extra).await;
    }
    let want_final = digest(&[to_batch(&all)]);
    let want_inh = live_meta(&lake.load().await.1).await.1;
    let ro = RewriteManifestsOptions::default();
    let mr = m
        .rewrite_manifests(WriterRole::Maintainer, TABLE, &ro)
        .await
        .expect("mr");
    assert!(mr.added_manifests_count == 1 && mr.rewritten_manifests_count >= 3);

    let (ptr, post) = lake.load().await;
    let snap = post.current_snapshot().expect("snap");
    assert_eq!(snap.summary().operation.as_str(), "replace");
    let mfs = manifest_files(lake.c.file_io(), snap).await.expect("mfs");
    assert_eq!(mfs.len(), 1);
    for e in manifest_entries(lake.c.file_io(), &mfs[0])
        .await
        .expect("es")
    {
        assert_eq!(e.status, ManifestStatus::Existing);
    }
    assert_eq!(live_meta(&post).await.1, want_inh);
    assert_eq!(digest(&read_rust(&ptr, None).await), want_final);
    let ext = run_py(&ptr);
    assert_eq!(
        (&ext["pyiceberg"], &ext["duckdb"]),
        (&want_final, &want_final)
    );
    assert_eq!(digest(&read_rust(&ptr, comp.snapshot_id).await), want_comp);
}

#[tokio::test]
async fn expire_snapshots_preserves_tags_branches_and_lineage_pins_and_bounds_metadata() {
    let lake = Lake::new(None, None).await;
    let props = [("write.metadata.previous-versions-max", "8")];
    let meta = lake.create(None, &props).await;
    let mut ids = Vec::new();
    for i in 0..16_i64 {
        let bar = [(i, "SYM-A", D1, 10.0 + i as f64)];
        ids.push(lake.append(&meta, &bar).await.1);
    }
    let (s_br, s_tag, s_unref, s_exp, s_lin1, s_lin2, s_pin) =
        (ids[1], ids[2], ids[3], ids[4], ids[5], ids[6], ids[7]);
    let tag = |n: &str, snapshot_id, max_ref_age_ms| CommitOp::SetSnapshotTag {
        tag_name: n.into(),
        snapshot_id,
        max_ref_age_ms,
    };
    let ops = [
        tag("release-v1", s_tag, 86_400_000),
        tag("ephemeral-tag", s_exp, 1_000),
        CommitOp::CreateBranch {
            branch: "audit/pinned".into(),
            snapshot_id: s_br,
        },
    ];
    for op in ops {
        lake.commit(WriterRole::Worker, op).await.expect("ref");
    }
    let ws = Uuid::new_v4();
    let node = |k: &str, id: String| LineageNode { kind: k.into(), id };
    let edge = LineageEdge {
        workspace_id: ws,
        src: node("snapshot", format!("{TABLE}@{s_lin1}")),
        dst: node("trial", "trial-1".into()),
        relation: "evaluated_on".into(),
        run_id: Some("r1".into()),
        metadata_json: json!({}),
    };
    lake.store.record_lineage_edge(&edge).await.expect("edge");
    with_backend!(lake.c, |pool, c| {
        let ts = c::ts(TimestampUs::from_datetime_utc(Utc::now())).expect("ts");
        let sql = "INSERT INTO lineage_edges (workspace_id, src_kind, src_id, dst_kind, dst_id, \
                   relation, valid_from_snapshot, metadata_json, created_at) \
                   VALUES ($1, 'table', $2, 'receipt', 'r1', 'read_from', $3, '{}', $4)";
        sqlx::query(sql)
            .bind(c::uid(ws))
            .bind(TABLE)
            .bind(s_lin2)
            .bind(ts)
            .execute(pool)
            .await
            .expect("range");
    });

    let opts = ExpireSnapshotsOptions {
        max_snapshot_age_ms: 60_000,
        min_snapshots_to_keep: 2,
        pinned_snapshot_ids: HashSet::from([s_pin]),
        previous_versions_max: None,
        now_ms: Some(lake.load().await.1.last_updated_ms() + 10_000_000),
    };
    let rep = lake
        .m()
        .expire_snapshots(WriterRole::Maintainer, TABLE, &opts)
        .await
        .expect("exp");
    assert_eq!(rep.expired_refs, vec!["ephemeral-tag"]);
    assert!(
        rep.expired_snapshot_ids.contains(&s_unref) && rep.expired_snapshot_ids.contains(&s_exp)
    );

    let (ptr, post) = lake.load().await;
    assert!(post.metadata_log().len() <= 8);
    let raw = lake
        .c
        .file_io()
        .new_input(&ptr)
        .expect("in")
        .read()
        .await
        .expect("rd");
    assert!(raw.len() < 128 * 1024);
    for keep in [s_tag, s_br, s_lin1, s_lin2, s_pin, ids[14], ids[15]] {
        assert!(
            post.snapshot_by_id(keep).is_some() && !read_rust(&ptr, Some(keep)).await.is_empty()
        );
    }
    assert!(post.snapshot_by_id(s_unref).is_none() && post.snapshot_by_id(s_exp).is_none());
    assert!(post.snapshot_for_ref("release-v1").is_some());
    assert!(post.snapshot_for_ref("audit/pinned").is_some());
    assert!(post.snapshot_for_ref("ephemeral-tag").is_none());

    // Setting previous_versions_max on a fresh table with nothing to expire must still persist it;
    // repeating with the same value must be a true no-op, and later appends must inherit the bound.
    let fresh = Lake::new(None, None).await;
    let fm = fresh.create(None, &[]).await;
    let pin3 = ExpireSnapshotsOptions {
        previous_versions_max: Some(3),
        ..Default::default()
    };
    let r1 = fresh
        .m()
        .expire_snapshots(WriterRole::Maintainer, TABLE, &pin3)
        .await
        .expect("persist previous_versions_max");
    assert_eq!(r1.attempts, 1);
    let m1 = fresh.load().await.1;
    assert_eq!(
        m1.properties()
            .get("write.metadata.previous-versions-max")
            .map(String::as_str),
        Some("3")
    );
    let r2 = fresh
        .m()
        .expire_snapshots(WriterRole::Maintainer, TABLE, &pin3)
        .await
        .expect("idempotent no-op");
    assert_eq!(
        (r2.attempts, r2.metadata_location),
        (0, r1.metadata_location)
    );
    for i in 0..5_i64 {
        fresh
            .append(&fm, &[(i, "SYM-A", D1, 10.0 + i as f64)])
            .await;
    }
    assert!(fresh.load().await.1.metadata_log().len() <= 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn orphan_gc_respects_grace_period_dry_run_and_never_deletes_live_files() {
    let pg = pg_db("orphan_gc").await;
    let mut legs: Vec<(Option<String>, Option<String>)> = vec![(None, None)];
    if let Ok(ep) = std::env::var("QDP_TEST_S3_ENDPOINT") {
        let bkt = std::env::var("QDP_TEST_S3_BUCKET").expect("QDP_TEST_S3_BUCKET");
        let s3 = AmazonS3Builder::from_env()
            .with_endpoint(ep)
            .with_allow_http(true)
            .with_bucket_name(&bkt)
            .build()
            .expect("s3");
        let base = format!("s3://{bkt}");
        ObjectStoreRegistry::shared()
            .register(&base, Arc::new(s3))
            .expect("reg");
        let pfx = format!("s3://{bkt}/qdp-m-{}", Uuid::new_v4());
        legs.push((pg.as_ref().map(|(_, u)| u.clone()), Some(pfx)));
    }
    for (db, wh) in legs {
        let lake = Lake::new(db.as_deref(), wh).await;
        let meta = lake.create(None, &[]).await;
        let (f1, s1) = lake.append(&meta, &[(1, "SYM-A", D1, 10.0)]).await;
        let f2 = write_bars(&meta, &[(2, "SYM-B", D1, 20.0)]).await;
        let op = ow(D1, OverwriteValidation::Since(Some(s1)), f2.clone());
        lake.commit(WriterRole::Worker, op).await.expect("ow");

        let now_ms = Some(lake.load().await.1.last_updated_ms() + 10_000);
        let exp = ExpireSnapshotsOptions {
            max_snapshot_age_ms: 0,
            now_ms,
            ..Default::default()
        };
        let m = lake.m();
        m.expire_snapshots(WriterRole::Maintainer, TABLE, &exp)
            .await
            .expect("exp");

        let old = format!("{}/data/stray-old.parquet", meta.location());
        let sib = format!("{}_sibling/keep.bin", meta.location());
        lake.put_raw(&old, b"old").await;
        lake.put_raw(&sib, b"sib").await;

        let gc_run = |older_than, dry_run, now| {
            let m = lake.m();
            async move {
                let o = RemoveOrphanFilesOptions {
                    older_than,
                    dry_run,
                    allow_short_retention: false,
                    now,
                };
                m.remove_orphan_files(WriterRole::Maintainer, TABLE, &o)
                    .await
            }
        };
        let bad = gc_run(Duration::from_secs(60), false, None).await;
        assert!(matches!(bad, Err(LakeError::UnsafeRetention { .. })));

        let prot = gc_run(DEFAULT_ORPHAN_RETENTION, false, None)
            .await
            .expect("g");
        assert!(prot.deleted_files.is_empty() && prot.skipped_within_grace_period >= 2);

        tokio::time::sleep(Duration::from_secs(2)).await;
        let mid = Utc::now();
        tokio::time::sleep(Duration::from_secs(2)).await;
        let fresh = format!("{}/data/in-flight.parquet", meta.location());
        lake.put_raw(&fresh, b"new").await;

        let future = Some(mid + ChronoDuration::hours(72));
        let dry = gc_run(DEFAULT_ORPHAN_RETENTION, true, future)
            .await
            .expect("dry");
        let f1_p = f1.file_path().to_owned();
        assert!(dry.dry_run && dry.deleted_files.is_empty() && dry.orphan_files.contains(&old));
        assert!(dry.orphan_files.contains(&f1_p) && !dry.orphan_files.contains(&fresh));
        assert!(lake.has(&old).await);

        let gc = gc_run(DEFAULT_ORPHAN_RETENTION, false, future)
            .await
            .expect("gc");
        assert!(gc.deleted_files.contains(&old) && gc.deleted_files.contains(&f1_p));
        assert!(gc.reclaimed_bytes > 0 && !lake.has(&old).await && !lake.has(&f1_p).await);
        assert!(lake.has(&fresh).await && lake.has(&sib).await && lake.has(f2.file_path()).await);

        let ptr = lake.load().await.0;
        let want = digest(&[to_batch(&[(2, "SYM-B", D1, 20.0)])]);
        assert_eq!(digest(&read_rust(&ptr, None).await), want);
        if lake.wh.starts_with("s3://") {
            let (st, rt) = ObjectStoreRegistry::shared()
                .resolve(&lake.wh)
                .expect("res");
            let objs: Vec<_> = st.list(Some(&rt)).try_collect().await.expect("list");
            for o in objs {
                st.delete(&o.location).await.expect("del");
            }
        }
        lake.c.close().await;
    }
    drop_pg(pg, "orphan_gc").await;
}

type Ev = (i64, Option<i64>, String, String, i64, i64, i64, i32);

#[tokio::test]
async fn maintainer_role_authorization_and_commit_events_audit_trail() {
    let pg = pg_db("auth_audit").await;
    for url in std::iter::once(None).chain(pg.as_ref().map(|(_, u)| Some(u.clone()))) {
        let lake = Lake::new(url.as_deref(), None).await;
        let (m, mr_r) = (lake.m(), WriterRole::Maintainer);
        is_unauth(
            lake.c
                .create_table(mr_r, TABLE, schema(), &PART, BTreeMap::new())
                .await,
        );

        let meta = lake.create(None, &[]).await;
        let f1 = write_bars(&meta, &[(1, "SYM-A", D1, 10.0)]).await;
        let f2 = write_bars(&meta, &[(2, "SYM-B", D1, 11.0)]).await;
        for op in [
            app(vec![f1.clone()]),
            ow(D1, OverwriteValidation::Unchecked, f1.clone()),
        ] {
            is_unauth(lake.commit(mr_r, op).await);
        }
        let eo = ExpireSnapshotsOptions::default();
        is_unauth(m.expire_snapshots(WriterRole::Runner, TABLE, &eo).await);
        is_unauth(m.expire_snapshots(mr_r, "gold.missing", &eo).await);

        let s1 = lake
            .commit(WriterRole::Worker, app(vec![f1.clone()]))
            .await
            .expect("a1");
        let s2 = lake
            .commit(WriterRole::Worker, app(vec![f2]))
            .await
            .expect("a2");
        let co = RewriteDataFilesOptions::with_target_file_size(16 << 20);
        let comp = m.rewrite_data_files(mr_r, TABLE, &co).await.expect("comp");
        let (_, s4) = lake.append(&meta, &[(3, "SYM-C", D2, 12.0)]).await;
        let ro = RewriteManifestsOptions::default();
        let mr = m.rewrite_manifests(mr_r, TABLE, &ro).await.expect("mr");

        let evs: Vec<Ev> = with_backend!(lake.c, |pool| {
            let sql = "SELECT snapshot_id, parent_snapshot_id, operation, writer_id, \
                       added_rows, added_files, added_bytes, cas_attempts \
                       FROM table_commit_events WHERE table_fqn = $1 ORDER BY event_id";
            sqlx::query_as(sql)
                .bind(TABLE)
                .fetch_all(pool)
                .await
                .expect("events")
        });
        let want = [
            (
                s1.snapshot_id.expect("s1"),
                None,
                "append",
                "qdp-worker",
                1,
                1,
            ),
            (
                s2.snapshot_id.expect("s2"),
                s1.snapshot_id,
                "append",
                "qdp-worker",
                1,
                1,
            ),
            (
                comp.snapshot_id.expect("c"),
                s2.snapshot_id,
                "replace",
                "qdp-maintainer",
                2,
                1,
            ),
            (s4, comp.snapshot_id, "append", "qdp-worker", 1, 1),
            (
                mr.snapshot_id.expect("m"),
                Some(s4),
                "replace",
                "qdp-maintainer",
                0,
                0,
            ),
        ];
        assert_eq!(evs.len(), want.len());
        for (g, w) in evs.iter().zip(want) {
            assert_eq!((g.0, g.1, g.2.as_str(), g.3.as_str(), g.4, g.5), w);
            assert!(g.7 >= 1);
        }
        assert_eq!(evs[0].6, f1.file_size_in_bytes() as i64);
        assert_eq!((evs[2].6, evs[4].6), (comp.added_bytes as i64, 0));
        lake.c.close().await;
    }
    drop_pg(pg, "auth_audit").await;
}
