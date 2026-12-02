//! M0-4 integration contract tests for `qdp-query`.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    Array, Date32Array, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    StructArray, TimestampMicrosecondArray,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Fields, Schema as ArrowSchema, TimeUnit};
use arrow::util::display::{ArrayFormatter, FormatOptions};
use chrono::{Datelike, NaiveDate, TimeZone, Utc};
use datafusion::catalog::TableProvider;
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{col as df_col, lit as df_lit};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion::physical_plan::{ExecutionPlan, displayable, empty::EmptyExec};
use futures::TryStreamExt;
use iceberg::spec::{
    DataContentType, DataFileBuilder, DataFileFormat, Datum, FieldSummary, ManifestContentType,
    ManifestFile, NestedField, PartitionSpec, PrimitiveType, Schema, SortOrder, Struct, StructType,
    TableMetadata, Transform, Type,
};
use qdp_catalog::{AccessClass, CatalogStore, ObjectStoreResolver, TableOwner};
use qdp_core::LicenseClass;
use qdp_lake::{
    CommitOp, LakeCommitter, ParquetWriteOptions, SqlLakeCommitter, WriterRole, arrow_schema,
    write_data_file,
};
use qdp_query::{
    AsofJoinConfig, AsofSortMergeExec, CacheConfig, ExecutionBackend, FieldIdExprAdapterFactory,
    MetadataCache, QueryEngine, QueryEngineConfig, QueryError, ScanTask, SnapshotSelector,
    cast_decimal_half_up, data_file_may_match, decode_single_value, manifest_may_match,
    validate_read_only_sql,
};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const TABLE: &str = "silver.equity_bar_1m";

fn d32(y: i32, m: u32, d: u32) -> i32 {
    NaiveDate::from_ymd_opt(y, m, d)
        .expect("d")
        .num_days_from_ce()
        - 719_163
}

fn bar_schema() -> Schema {
    use PrimitiveType::{Date, Decimal, Double, Long, String as Str, Timestamptz};
    let f = |id, n, t| Arc::new(NestedField::new(id, n, Type::Primitive(t), true));
    Schema::builder()
        .with_fields([
            f(1, "id", Long),
            f(2, "symbol", Str),
            f(3, "partition_date", Date),
            f(4, "event_time", Timestamptz),
            f(5, "available_at", Timestamptz),
            f(6, "close", Double),
            f(
                7,
                "notional",
                Decimal {
                    precision: 18,
                    scale: 4,
                },
            ),
        ])
        .build()
        .expect("schema")
}

fn bar_batch(day: i32, sym: &str, base_id: i64, n: usize, price: f64) -> RecordBatch {
    let day_us = i64::from(day) * 86_400_000_000;
    let ev: Vec<i64> = (0..n as i64)
        .map(|i| day_us + (34_200 + i * 60) * 1_000_000)
        .collect();
    let av: Vec<i64> = ev.iter().map(|t| t + 60_000_000).collect();
    let cls: Vec<f64> = (0..n).map(|i| price + i as f64 * 0.01).collect();
    let not: Vec<i128> = cls.iter().map(|p| (p * 10_000.0).round() as i128).collect();
    RecordBatch::try_new(
        arrow_schema(&bar_schema()).expect("arrow"),
        vec![
            Arc::new(Int64Array::from_iter_values(
                (0..n as i64).map(|i| base_id + i),
            )),
            Arc::new(StringArray::from(vec![sym; n])),
            Arc::new(Date32Array::from(vec![day; n])),
            Arc::new(TimestampMicrosecondArray::from(ev).with_timezone("+00:00")),
            Arc::new(TimestampMicrosecondArray::from(av).with_timezone("+00:00")),
            Arc::new(Float64Array::from(cls)),
            Arc::new(
                Decimal128Array::from(not)
                    .with_precision_and_scale(18, 4)
                    .expect("dec"),
            ),
        ],
    )
    .expect("batch")
}

async fn setup_lake() -> (TempDir, SqlLakeCommitter, TableMetadata) {
    let tmp = TempDir::new().expect("tmp");
    let root = tmp.path().canonicalize().expect("canon");
    let wh = format!("file://{}/wh", root.display());
    let db = format!("sqlite://{}?mode=rwc", root.join("cat.db").display());
    let c = SqlLakeCommitter::connect(&db, "qdp", &wh)
        .await
        .expect("connect");
    let store = CatalogStore::from_pool(c.pool().clone());
    store.run_migrations().await.expect("mig");
    let owner = TableOwner {
        table_fqn: TABLE.into(),
        table_owner: "qdp-worker".into(),
        access_class: AccessClass::Open,
        pit_time_col: "available_at".into(),
        license_class: LicenseClass::SyntheticPublic,
    };
    store.register_table_owner(&owner).await.expect("owner");
    let part = [("partition_date", Transform::Identity)];
    c.create_table_with_sort_order(
        WriterRole::Worker,
        TABLE,
        bar_schema(),
        &part,
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .expect("create");
    let (_, meta) = c.load_table(TABLE).await.expect("load");
    (tmp, c, meta)
}

fn rows_hash(batches: &[RecordBatch]) -> (usize, String) {
    if batches.is_empty() {
        return (0, hex_sha(&[]));
    }
    let m = concat_batches(&batches[0].schema(), batches).expect("concat");
    let opts = FormatOptions::default().with_null("NULL");
    let fmts: Vec<_> = m
        .columns()
        .iter()
        .map(|c| ArrayFormatter::try_new(c.as_ref(), &opts).expect("f"))
        .collect();
    let mut rows: Vec<String> = (0..m.num_rows())
        .map(|r| {
            fmts.iter()
                .map(|f| f.value(r).to_string())
                .collect::<Vec<_>>()
                .join("|")
        })
        .collect();
    rows.sort();
    (rows.len(), hex_sha(rows.join("\n").as_bytes()))
}

fn hex_sha(data: &[u8]) -> String {
    Sha256::digest(data)
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

fn sum_spills(plan: &Arc<dyn ExecutionPlan>) -> (usize, usize) {
    let (mut c, mut b) = plan.metrics().map_or((0, 0), |m| {
        (m.spill_count().unwrap_or(0), m.spilled_bytes().unwrap_or(0))
    });
    for ch in plan.children() {
        let (cc, cb) = sum_spills(ch);
        c += cc;
        b += cb;
    }
    (c, b)
}

async fn run_sql(
    eng: &QueryEngine,
    ctx: &datafusion::prelude::SessionContext,
    sql: &str,
) -> Vec<RecordBatch> {
    eng.execute_sql(ctx, sql, None)
        .await
        .expect("exec")
        .try_collect()
        .await
        .expect("col")
}

#[tokio::test]
async fn three_level_pruning_and_l1_cache_hit_ratio_meet_slo() {
    let (tmp, committer, mut meta) = setup_lake().await;
    let engine = QueryEngine::try_new(
        QueryEngineConfig::with_spill_dir(tmp.path().join("spill")),
        ObjectStoreResolver::new(),
    )
    .expect("eng");
    // Empty table with no first snapshot scans as 0 rows on Main.
    let (init_loc, _) = committer.load_table(TABLE).await.expect("init");
    let ep = engine
        .iceberg_table_provider(TABLE, &init_loc, &SnapshotSelector::Main)
        .await
        .expect("empty");
    let ectx = engine.new_session();
    ectx.register_table("bars", ep).expect("reg");
    let eb = run_sql(&engine, &ectx, "SELECT COUNT(*) FROM bars").await;
    assert_eq!(
        eb[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64")
            .value(0),
        0
    );
    let syms = ["AAPL", "GOOG", "MSFT", "TSLA"];
    let opts = ParquetWriteOptions {
        bitemporal: Some(("event_time".into(), "available_at".into())),
        sort_columns: vec!["event_time".into()],
        ..Default::default()
    };
    let (mut snap_2020, mut next_id) = (0i64, 1i64);
    for (yi, year) in (2016..=2025).enumerate() {
        let mut files = Vec::new();
        for (si, sym) in syms.iter().enumerate() {
            let b = bar_batch(
                d32(year, 6, 15),
                sym,
                next_id,
                600,
                100.0 + yi as f64 * 10.0 + si as f64 * 25.0,
            );
            next_id += 600;
            files.push(write_data_file(&meta, &b, &opts).await.expect("write"));
        }
        let op = CommitOp::FastAppend {
            branch: "main".into(),
            added_files: files,
            properties_patch: BTreeMap::new(),
        };
        let snap = committer
            .commit(WriterRole::Worker, TABLE, op)
            .await
            .expect("commit");
        if year == 2020 {
            snap_2020 = snap.snapshot_id.expect("snap");
            let tag = CommitOp::SetSnapshotTag {
                tag_name: "release_2020".into(),
                snapshot_id: snap_2020,
                max_ref_age_ms: 86_400_000,
            };
            committer
                .commit(WriterRole::Worker, TABLE, tag)
                .await
                .expect("tag");
            let br = CommitOp::CreateBranch {
                branch: "research_2020".into(),
                snapshot_id: snap_2020,
            };
            committer
                .commit(WriterRole::Worker, TABLE, br)
                .await
                .expect("branch");
        }
        meta = committer.load_table(TABLE).await.expect("reload").1;
    }
    let (meta_loc, _) = committer.load_table(TABLE).await.expect("final");
    let sql = "SELECT symbol, partition_date, close, notional FROM bars \
               WHERE partition_date = DATE '2023-06-15' AND symbol = 'MSFT' AND notional >= CAST(220.0000 AS DECIMAL(18,4))";

    // Cold single-symbol single-day query: 3-level pruning & read amplification <= 3.0x.
    let before = engine.metrics_snapshot();
    let p = engine
        .iceberg_table_provider(TABLE, &meta_loc, &SnapshotSelector::Main)
        .await
        .expect("p");
    let ctx = engine.new_session();
    ctx.register_table("bars", p).expect("reg");
    let cold = run_sql(&engine, &ctx, sql).await;
    assert_eq!(cold.iter().map(RecordBatch::num_rows).sum::<usize>(), 600);
    let d = engine.metrics_snapshot().delta_since(&before);
    assert_eq!(
        (
            d.manifests_kept,
            d.manifests_pruned,
            d.data_files_kept,
            d.data_files_pruned
        ),
        (1, 9, 1, 3)
    );
    let amp = d.object_store_bytes_read as f64 / d.kept_bytes as f64;
    assert!(
        d.object_store_bytes_read > 0 && amp <= 3.0,
        "read amp {amp:.2}x > 3.0x (read={} kept={})",
        d.object_store_bytes_read,
        d.kept_bytes
    );

    // Warm query on fresh isolated session: L1 hit ratio >= 95%.
    let before_w = engine.metrics_snapshot();
    let pw = engine
        .iceberg_table_provider(TABLE, &meta_loc, &SnapshotSelector::Main)
        .await
        .expect("pw");
    let wctx = engine.new_session();
    wctx.register_table("bars", pw).expect("reg");
    let warm = run_sql(&engine, &wctx, sql).await;
    assert_eq!(rows_hash(&cold), rows_hash(&warm));
    let wd = engine.metrics_snapshot().delta_since(&before_w);
    assert!(
        wd.l1_hit_ratio() >= 0.95,
        "hit ratio {:.2}% < 95%",
        wd.l1_hit_ratio() * 100.0
    );

    let cast_b = run_sql(
        &engine,
        &wctx,
        "SELECT COUNT(*) FROM bars WHERE CAST(event_time AS DATE) = DATE '2023-06-15'",
    )
    .await;
    assert_eq!(
        cast_b[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64")
            .value(0),
        2_400
    );

    // Snapshot time travel: Main (10y) vs SnapshotId / Tag / Branch (5y).
    for (sel, exp) in [
        (SnapshotSelector::Main, 24_000i64),
        (SnapshotSelector::SnapshotId(snap_2020), 12_000),
        (SnapshotSelector::Tag("release_2020".into()), 12_000),
        (SnapshotSelector::Branch("research_2020".into()), 12_000),
    ] {
        let tp = engine
            .iceberg_table_provider(TABLE, &meta_loc, &sel)
            .await
            .expect("tp");
        let sctx = engine.new_session();
        sctx.register_table("bars", tp).expect("reg");
        let b = run_sql(&engine, &sctx, "SELECT COUNT(*) FROM bars").await;
        let got = b[0]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("i64")
            .value(0);
        assert_eq!(got, exp, "selector {sel:?}");
    }

    // Appendix D BE signed Decimal128 & LE Timestamptz decoding + field-id evolution + bounded L1 eviction.
    let dec_b = Datum::decimal_from_str("-12345.6789")
        .expect("dec")
        .to_bytes()
        .expect("b");
    assert_eq!(
        decode_single_value(
            &dec_b,
            &PrimitiveType::Decimal {
                precision: 18,
                scale: 4
            }
        ),
        Some(ScalarValue::Decimal128(Some(-123_456_789), 18, 4))
    );
    let ts_b = Datum::timestamptz_micros(1_700_000_000_123_456)
        .to_bytes()
        .expect("ts");
    assert_eq!(
        decode_single_value(&ts_b, &PrimitiveType::Timestamptz),
        Some(ScalarValue::TimestampMicrosecond(
            Some(1_700_000_000_123_456),
            Some("+00:00".into())
        ))
    );

    let fid_meta =
        |id: &str| std::collections::HashMap::from([("PARQUET:field_id".into(), id.into())]);
    let phys = Arc::new(ArrowSchema::new(vec![
        Field::new("old_px", DataType::Float64, true).with_metadata(fid_meta("6")),
    ]));
    let logi = Arc::new(ArrowSchema::new(vec![
        Field::new("close_px", DataType::Float64, true).with_metadata(fid_meta("6")),
        Field::new("old_px", DataType::Int64, true).with_metadata(fid_meta("99")),
    ]));
    let ad = FieldIdExprAdapterFactory.create(logi, phys).expect("ad");
    assert_eq!(
        ad.rewrite(Arc::new(Column::new("close_px", 0)))
            .expect("rw")
            .to_string(),
        "old_px@0"
    );
    assert!(
        ad.rewrite(Arc::new(Column::new("old_px", 1)))
            .expect("rw")
            .to_string()
            .contains("NULL")
    );
    let nf = |n, dt, id| Field::new(n, dt, true).with_metadata(fid_meta(id));
    let p_bk = Fields::from(vec![
        nf("price", DataType::Int64, "11"),
        nf("tag", DataType::Utf8, "13"),
    ]);
    let l_bk = Fields::from(vec![
        nf("price", DataType::Int64, "12"),
        nf("label", DataType::Utf8, "13"),
    ]);
    let ps = Arc::new(ArrowSchema::new(vec![nf(
        "book",
        DataType::Struct(p_bk.clone()),
        "10",
    )]));
    let ls = Arc::new(ArrowSchema::new(vec![nf(
        "book",
        DataType::Struct(l_bk),
        "10",
    )]));
    let cols: Vec<Arc<dyn Array>> = vec![
        Arc::new(Int64Array::from(vec![999])),
        Arc::new(StringArray::from(vec!["alpha"])),
    ];
    let rb = RecordBatch::try_new(
        Arc::clone(&ps),
        vec![Arc::new(
            StructArray::try_new(p_bk, cols, None).expect("sa"),
        )],
    )
    .expect("rb");
    let sad = FieldIdExprAdapterFactory.create(ls, ps).expect("sad");
    let out_arr = sad
        .rewrite(Arc::new(Column::new("book", 0)))
        .expect("rw")
        .evaluate(&rb)
        .expect("ev")
        .into_array(1)
        .expect("a");
    let out_sa = out_arr.as_any().downcast_ref::<StructArray>().expect("sa");
    assert!(out_sa.column(0).is_null(0));
    assert_eq!(
        out_sa
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("s")
            .value(0),
        "alpha"
    );
    let rl = |id, n| {
        Arc::new(NestedField::required(
            id,
            n,
            Type::Primitive(PrimitiveType::Long),
        ))
    };
    let bk_t = Type::Struct(StructType::new(vec![rl(3, "id")]));
    let bk_f = Arc::new(NestedField::required(2, "book", bk_t));
    let n_sc = Schema::builder()
        .with_fields([rl(1, "id"), bk_f])
        .build()
        .expect("nsc");
    let n_sp = PartitionSpec::builder(n_sc.clone())
        .with_spec_id(0)
        .add_partition_field("book.id", "book_id", Transform::Identity)
        .expect("pf")
        .build()
        .expect("sp");
    let b5 = Datum::long(5).to_bytes().expect("b5");
    let fs5 = FieldSummary {
        contains_null: false,
        contains_nan: None,
        lower_bound: Some(b5.clone()),
        upper_bound: Some(b5),
    };
    let mf = ManifestFile {
        manifest_path: "file:///tmp/m.avro".into(),
        manifest_length: 1,
        partition_spec_id: 0,
        content: ManifestContentType::Data,
        sequence_number: 1,
        min_sequence_number: 1,
        added_snapshot_id: 1,
        added_files_count: Some(1),
        existing_files_count: Some(0),
        deleted_files_count: Some(0),
        added_rows_count: Some(1),
        existing_rows_count: Some(0),
        deleted_rows_count: Some(0),
        partitions: Some(vec![fs5]),
        key_metadata: None,
        first_row_id: None,
    };
    let f7 = [df_col("id").eq(df_lit(7i64))];
    assert!(manifest_may_match(&mf, &n_sp, &n_sc, &f7));
    // M1: IEEE-754 -0.0/+0.0 equality and NaN bounds must never falsely prune DataFiles.
    let fp_sc = Schema::builder()
        .with_fields([Arc::new(NestedField::optional(
            1,
            "f",
            Type::Primitive(PrimitiveType::Double),
        ))])
        .build()
        .expect("fpsc");
    let mk_fp_df = |lo: f64, hi: f64, nan_cnt: u64| {
        DataFileBuilder::default()
            .content(DataContentType::Data)
            .file_path("file:///tmp/fp.parquet".into())
            .file_format(DataFileFormat::Parquet)
            .partition(Struct::empty())
            .record_count(1)
            .file_size_in_bytes(128)
            .lower_bounds(std::collections::HashMap::from([(1, Datum::double(lo))]))
            .upper_bounds(std::collections::HashMap::from([(1, Datum::double(hi))]))
            .null_value_counts(std::collections::HashMap::from([(1, 0u64)]))
            .nan_value_counts(std::collections::HashMap::from([(1, nan_cnt)]))
            .build()
            .expect("df")
    };
    let df_neg0 = mk_fp_df(-0.0, -0.0, 0);
    assert!(data_file_may_match(
        &df_neg0,
        None,
        &fp_sc,
        &[df_col("f").eq(df_lit(0.0_f64))]
    ));
    assert!(data_file_may_match(
        &df_neg0,
        None,
        &fp_sc,
        &[df_col("f").gt_eq(df_lit(0.0_f64))]
    ));
    let df_pos0 = mk_fp_df(0.0, 0.0, 0);
    assert!(data_file_may_match(
        &df_pos0,
        None,
        &fp_sc,
        &[df_col("f").eq(df_lit(-0.0_f64))]
    ));
    assert!(data_file_may_match(
        &df_pos0,
        None,
        &fp_sc,
        &[df_col("f").lt_eq(df_lit(-0.0_f64))]
    ));
    let df_nan = mk_fp_df(f64::NAN, f64::NAN, 1);
    assert!(data_file_may_match(
        &df_nan,
        None,
        &fp_sc,
        &[df_col("f").eq(df_lit(1.0_f64))]
    ));
    assert!(data_file_may_match(
        &df_nan,
        None,
        &fp_sc,
        &[df_col("f").lt(df_lit(1.0_f64))]
    ));
    assert!(data_file_may_match(
        &df_nan,
        None,
        &fp_sc,
        &[df_col("f").gt(df_lit(1.0_f64))]
    ));
    // M2: Float partition summary with contains_null=true, contains_nan=None, no bounds is not all-null.
    let fp_sp = PartitionSpec::builder(fp_sc.clone())
        .with_spec_id(0)
        .add_partition_field("f", "f_part", Transform::Identity)
        .expect("fp_pf")
        .build()
        .expect("fp_sp");
    let mut mf_fp = mf.clone();
    mf_fp.partitions = Some(vec![FieldSummary {
        contains_null: true,
        contains_nan: None,
        lower_bound: None,
        upper_bound: None,
    }]);
    assert!(manifest_may_match(
        &mf_fp,
        &fp_sp,
        &fp_sc,
        &[df_col("f").is_not_null()]
    ));
    assert!(manifest_may_match(
        &mf_fp,
        &fp_sp,
        &fp_sc,
        &[df_col("f").eq(df_lit(f64::NAN))]
    ));
    mf_fp.partitions = Some(vec![FieldSummary {
        contains_null: true,
        contains_nan: Some(false),
        lower_bound: None,
        upper_bound: None,
    }]);
    assert!(!manifest_may_match(
        &mf_fp,
        &fp_sp,
        &fp_sc,
        &[df_col("f").is_not_null()]
    ));
    let c_cfg = CacheConfig {
        max_entries: 2,
        max_bytes: 1 << 20,
    };
    let small = MetadataCache::new(c_cfg, Arc::clone(engine.metrics()));
    let tm = Arc::new(meta);
    for k in ["tm:1", "tm:2", "tm:3"] {
        small.put(k, Arc::clone(&tm), 100);
    }
    assert_eq!(small.entry_count(), 2);
    assert!(
        small.get::<TableMetadata>("tm:1").is_none()
            && small.get::<TableMetadata>("tm:3").is_some()
    );
}

#[tokio::test]
async fn asof_sort_merge_exec_matches_window_oracle_and_spills_under_64mb() {
    let tmp = TempDir::new().expect("tmp");
    let mut cfg = QueryEngineConfig::with_spill_dir(tmp.path().join("spill"));
    cfg.memory_limit_bytes = 64 << 20;
    cfg.target_partitions = 2;
    let engine = QueryEngine::try_new(cfg, ObjectStoreResolver::new()).expect("eng");
    let ctx = engine.new_session();

    // Unsorted multi-symbol edge cases: equal ts, missing, duplicate right ts, unmatched symbols.
    let ls = Arc::new(ArrowSchema::new(vec![
        Field::new("symbol", DataType::Utf8, true),
        Field::new("trade_id", DataType::Int64, false),
        Field::new(
            "event_time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
    ]));
    let rs = Arc::new(ArrowSchema::new(vec![
        Field::new("symbol", DataType::Utf8, true),
        Field::new(
            "quote_time",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("seq", DataType::Int64, true),
        Field::new("bid", DataType::Float64, false),
    ]));
    let opt_s = |xs: &[&str]| {
        Arc::new(StringArray::from_iter(
            xs.iter().map(|s| (!s.is_empty()).then_some(*s)),
        ))
    };
    let ts_u = |v: Vec<i64>| Arc::new(TimestampMicrosecondArray::from(v)) as Arc<dyn Array>;
    let lb = RecordBatch::try_new(
        Arc::clone(&ls),
        vec![
            opt_s(&["MSFT", "AAPL", "AAPL", "", "AAPL", "GOOG", "MSFT", "AAPL"]),
            Arc::new(Int64Array::from(vec![6, 3, 1, 8, 4, 5, 7, 2])),
            ts_u(vec![500, 200, 50, 100, 350, 100, 100, 100]),
        ],
    )
    .expect("l");
    let rb = RecordBatch::try_new(
        Arc::clone(&rs),
        vec![
            opt_s(&["AAPL", "", "MSFT", "AAPL", "AAPL", "AAPL", "TSLA", "AAPL"]),
            ts_u(vec![200, 50, 250, 100, 200, 200, 50, 300]),
            Arc::new(Int64Array::from(vec![
                Some(20),
                Some(99),
                Some(1),
                Some(10),
                Some(30),
                None,
                Some(1),
                Some(40),
            ])),
            Arc::new(Float64Array::from(vec![
                150.2, 888.0, 310.0, 150.1, 150.3, 150.9, 999.0, 150.4,
            ])),
        ],
    )
    .expect("r");
    let (lt, rt) = (
        Arc::new(MemTable::try_new(ls, vec![vec![lb]]).expect("l")),
        Arc::new(MemTable::try_new(rs, vec![vec![rb]]).expect("r")),
    );
    ctx.register_table("trades", lt).expect("reg");
    ctx.register_table("quotes", rt).expect("reg");
    let lp = ctx
        .table("trades")
        .await
        .expect("t")
        .create_physical_plan()
        .await
        .expect("lp");
    let rp = ctx
        .table("quotes")
        .await
        .expect("q")
        .create_physical_plan()
        .await
        .expect("rp");
    let mut acfg = AsofJoinConfig::new(vec!["symbol".into()], "event_time", "quote_time");
    acfg.right_tie_breakers = vec!["seq".into()];
    let p = Arc::new(AsofSortMergeExec::try_new(lp, rp, acfg).expect("asof"));
    let opt = engine.optimize_physical_plan(&ctx, p).expect("opt");
    assert!(
        displayable(opt.as_ref())
            .indent(true)
            .to_string()
            .contains("SortExec")
    );
    let got: Vec<RecordBatch> = engine
        .execute_plan(&ctx, opt, None)
        .expect("exec")
        .try_collect()
        .await
        .expect("col");

    let oracle_sql = "WITH r AS (SELECT t.symbol, t.trade_id, t.event_time, q.symbol AS right_symbol, \
        q.quote_time AS right_quote_time, q.seq AS right_seq, q.bid AS right_bid, \
        ROW_NUMBER() OVER (PARTITION BY t.symbol, t.trade_id ORDER BY q.quote_time DESC, q.seq DESC) AS rn \
        FROM trades t LEFT JOIN quotes q ON t.symbol = q.symbol AND q.quote_time <= t.event_time) \
        SELECT symbol, trade_id, event_time, right_symbol, right_quote_time, right_seq, right_bid FROM r WHERE rn = 1";
    let oracle = run_sql(&engine, &ctx, oracle_sql).await;
    assert_eq!(rows_hash(&got), rows_hash(&oracle));
    // L2: reject mismatched partition_keys DataType and incompatible right_available_at_col type.
    let bad_l = Arc::new(EmptyExec::new(Arc::new(ArrowSchema::new(vec![
        Field::new("k", DataType::Int32, false),
        Field::new("ts", DataType::Int64, false),
    ]))));
    let bad_r = Arc::new(EmptyExec::new(Arc::new(ArrowSchema::new(vec![
        Field::new("k", DataType::Int64, false),
        Field::new("rts", DataType::Int64, false),
        Field::new("av", DataType::Utf8, false),
    ]))));
    assert!(
        AsofSortMergeExec::try_new(
            Arc::clone(&bad_l) as Arc<dyn ExecutionPlan>,
            Arc::clone(&bad_r) as Arc<dyn ExecutionPlan>,
            AsofJoinConfig::new(vec!["k".into()], "ts", "rts"),
        )
        .is_err()
    );
    let mut bad_av_cfg = AsofJoinConfig::new(vec![], "ts", "rts");
    bad_av_cfg.right_available_at_col = Some("av".into());
    assert!(AsofSortMergeExec::try_new(bad_l, bad_r, bad_av_cfg).is_err());

    // Delayed available_at retention & distinct right batches sharing column-0 Arc.
    let f64i = |n: &str| Field::new(n, DataType::Int64, false);
    let fstr = |n: &str| Field::new(n, DataType::Utf8, false);
    let i64a = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as Arc<dyn Array>;
    let dls = Arc::new(ArrowSchema::new(vec![fstr("sym"), f64i("ts")]));
    let drs = Arc::new(ArrowSchema::new(vec![
        fstr("sym"),
        f64i("rts"),
        Field::new("av", DataType::Int64, true),
        f64i("val"),
    ]));
    let sh: Arc<dyn Array> = Arc::new(StringArray::from(vec!["A"]));
    let dlb = RecordBatch::try_new(
        Arc::clone(&dls),
        vec![
            Arc::new(StringArray::from(vec!["A", "A", "A"])),
            i64a(vec![10, 20, 30]),
        ],
    )
    .expect("dl");
    let drb0 = RecordBatch::try_new(
        Arc::clone(&drs),
        vec![
            Arc::clone(&sh),
            i64a(vec![5]),
            Arc::new(Int64Array::from(vec![None])) as Arc<dyn Array>,
            i64a(vec![999]),
        ],
    )
    .expect("dr0");
    let drb1 = RecordBatch::try_new(
        Arc::clone(&drs),
        vec![
            Arc::clone(&sh),
            i64a(vec![5]),
            i64a(vec![15]),
            i64a(vec![101]),
        ],
    )
    .expect("dr1");
    let drb2 = RecordBatch::try_new(
        Arc::clone(&drs),
        vec![sh, i64a(vec![25]), i64a(vec![25]), i64a(vec![202])],
    )
    .expect("dr2");
    let dctx = engine.new_session();
    dctx.register_table(
        "dl",
        Arc::new(MemTable::try_new(dls, vec![vec![dlb]]).expect("m")),
    )
    .expect("r");
    dctx.register_table(
        "dr",
        Arc::new(MemTable::try_new(drs, vec![vec![drb0, drb1, drb2]]).expect("m")),
    )
    .expect("r");
    let dlp = dctx
        .table("dl")
        .await
        .expect("dl")
        .create_physical_plan()
        .await
        .expect("p");
    let drp = dctx
        .table("dr")
        .await
        .expect("dr")
        .create_physical_plan()
        .await
        .expect("p");
    let mut dcfg = AsofJoinConfig::new(vec!["sym".into()], "ts", "rts");
    dcfg.right_available_at_col = Some("av".into());
    let plan = Arc::new(AsofSortMergeExec::try_new(dlp, drp, dcfg).expect("a"));
    let dopt = engine.optimize_physical_plan(&dctx, plan).expect("opt");
    let dgot: Vec<RecordBatch> = engine
        .execute_plan(&dctx, dopt, None)
        .expect("e")
        .try_collect()
        .await
        .expect("c");
    let mut vals = Vec::new();
    for b in &dgot {
        vals.extend(
            b.column(5)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("i64"),
        );
    }
    assert_eq!(vals, vec![None, Some(101), Some(202)]);

    // 64 MiB FairSpillPool spill + > 10,000 rows streaming with zero truncation & zero OOM.
    let sctx = engine.new_session();
    let pad = "X".repeat(512);
    let (n_l, n_r) = (100_000usize, 60_000usize);
    let mk_s = |t: &str, p: &str| {
        Arc::new(ArrowSchema::new(vec![
            Field::new("sym", DataType::Utf8, false),
            Field::new(t, DataType::Int64, false),
            Field::new(p, DataType::Utf8, false),
        ]))
    };
    let (bls, brs) = (mk_s("ts", "payload"), mk_s("rts", "rpad"));
    let mk =
        |schema: &Arc<ArrowSchema>, total: usize, step: usize, mult: usize| -> Vec<RecordBatch> {
            (0..total)
                .step_by(step)
                .map(|s| {
                    let syms: Vec<String> =
                        (s..s + step).map(|i| format!("S{:02}", i % 16)).collect();
                    let ts: Vec<i64> = (s..s + step).map(|i| ((total - i) * mult) as i64).collect();
                    RecordBatch::try_new(
                        Arc::clone(schema),
                        vec![
                            Arc::new(StringArray::from(syms)),
                            Arc::new(Int64Array::from(ts)),
                            Arc::new(StringArray::from(vec![pad.as_str(); step])),
                        ],
                    )
                    .expect("b")
                })
                .collect()
        };
    sctx.register_table(
        "bl",
        Arc::new(MemTable::try_new(Arc::clone(&bls), vec![mk(&bls, n_l, 2_000, 10)]).expect("m")),
    )
    .expect("reg");
    sctx.register_table(
        "br",
        Arc::new(MemTable::try_new(Arc::clone(&brs), vec![mk(&brs, n_r, 2_000, 15)]).expect("m")),
    )
    .expect("reg");
    let lp = sctx
        .table("bl")
        .await
        .expect("bl")
        .create_physical_plan()
        .await
        .expect("lp");
    let rp = sctx
        .table("br")
        .await
        .expect("br")
        .create_physical_plan()
        .await
        .expect("rp");
    let big = engine
        .optimize_physical_plan(
            &sctx,
            Arc::new(
                AsofSortMergeExec::try_new(
                    lp,
                    rp,
                    AsofJoinConfig::new(vec!["sym".into()], "ts", "rts"),
                )
                .expect("a"),
            ),
        )
        .expect("opt");
    let mut st = engine
        .execute_plan(&sctx, Arc::clone(&big), None)
        .expect("exec");
    let mut rows = 0usize;
    while let Some(b) = st.try_next().await.expect("next") {
        rows += b.num_rows();
    }
    assert_eq!(rows, n_l);
    let (spills, spilled_b) = sum_spills(&big);
    assert!(
        spills > 0 && spilled_b > 0,
        "expected disk spill (spills={spills}, bytes={spilled_b})"
    );
}

#[tokio::test]
async fn scan_task_sharding_roundtrip_and_embedded_backend_parity() {
    let (tmp, committer, meta) = setup_lake().await;
    let opts = ParquetWriteOptions {
        bitemporal: Some(("event_time".into(), "available_at".into())),
        ..Default::default()
    };
    let mut files = Vec::new();
    for (i, sym) in ["AAPL", "GOOG", "MSFT", "NVDA", "META", "AMZN"]
        .iter()
        .enumerate()
    {
        let b = bar_batch(
            d32(2025, 3, 10 + i as u32),
            sym,
            1 + i as i64 * 250,
            250,
            120.0 + i as f64,
        );
        files.push(write_data_file(&meta, &b, &opts).await.expect("w"));
    }
    let op = CommitOp::FastAppend {
        branch: "main".into(),
        added_files: files,
        properties_patch: BTreeMap::new(),
    };
    committer
        .commit(WriterRole::Worker, TABLE, op)
        .await
        .expect("commit");
    let (meta_loc, _) = committer.load_table(TABLE).await.expect("load");
    let engine = QueryEngine::try_new(
        QueryEngineConfig::with_spill_dir(tmp.path().join("spill")),
        ObjectStoreResolver::new(),
    )
    .expect("eng");
    let p = engine
        .iceberg_table_provider(TABLE, &meta_loc, &SnapshotSelector::Main)
        .await
        .expect("p");
    let ctx = engine.new_session();
    ctx.register_table("bars", Arc::clone(&p) as Arc<dyn TableProvider>)
        .expect("reg");
    let base = run_sql(
        &engine,
        &ctx,
        "SELECT id, symbol, partition_date, close, notional FROM bars",
    )
    .await;

    let tasks = p
        .plan_scan_tasks(Some(&[0, 1, 2, 5, 6]), &[])
        .await
        .expect("tasks");
    assert_eq!(tasks.len(), 6);
    let rt: Vec<ScanTask> = tasks
        .iter()
        .map(|t| ScanTask::from_json_bytes(&t.to_json_bytes().expect("s")).expect("d"))
        .collect();
    assert_eq!(tasks, rt);
    let rep: Vec<RecordBatch> = engine
        .embedded_backend()
        .execute_tasks(rt.clone())
        .await
        .expect("exec")
        .try_collect()
        .await
        .expect("c");
    assert_eq!(rows_hash(&base), rows_hash(&rep));

    // External ScanTask validation boundary checks.
    let mut b1 = rt[0].clone();
    b1.file_path = "file:///tmp/wh/../secret.parquet".into();
    let mut b2 = rt[0].clone();
    b2.file_path = "file:///tmp/wh/%2e%2e/secret.parquet".into();
    let mut b3 = rt[0].clone();
    b3.snapshot_id = 0;
    let mut b4 = rt[0].clone();
    b4.projection_field_ids.clear();
    let mut b5 = rt[0].clone();
    b5.row_groups = Some(vec![0]);
    for bad in [b1, b2, b3, b4, b5] {
        assert!(matches!(
            bad.validate(),
            Err(QueryError::InvalidScanTask(_))
        ));
    }
}

#[tokio::test]
async fn sql_guard_and_half_up_ny_calendar_udfs_contract() {
    let tmp = TempDir::new().expect("tmp");
    let engine = QueryEngine::try_new(
        QueryEngineConfig::with_spill_dir(tmp.path().join("spill")),
        ObjectStoreResolver::new(),
    )
    .expect("eng");
    let ctx = engine.new_session();

    for ok in [
        "SELECT 1 AS a",
        "WITH t AS (SELECT 42 AS x) SELECT x FROM t",
        "EXPLAIN SELECT 1",
        "SELECT 1 UNION ALL SELECT 2",
    ] {
        validate_read_only_sql(ok).expect(ok);
    }
    for bad in [
        "",
        "SELECT 1; SELECT 2",
        "SELECT 1; DROP TABLE bars",
        "CREATE TABLE e (a INT)",
        "CREATE EXTERNAL TABLE e STORED AS PARQUET LOCATION '/tmp/x'",
        "DROP TABLE bars",
        "ALTER TABLE bars ADD COLUMN x INT",
        "INSERT INTO bars VALUES (1)",
        "UPDATE bars SET close = 0",
        "DELETE FROM bars",
        "TRUNCATE TABLE bars",
        "COPY (SELECT 1) TO '/tmp/out.parquet'",
        "SET datafusion.execution.batch_size = 10",
        "EXPLAIN INSERT INTO bars VALUES (1)",
        "SELECT 1 INTO s",
    ] {
        assert!(
            matches!(
                validate_read_only_sql(bad),
                Err(QueryError::ReadOnlyViolation(_))
            ),
            "{bad}"
        );
    }
    assert!(matches!(
        engine.execute_sql(&ctx, "DROP TABLE bars", None).await,
        Err(QueryError::ReadOnlyViolation(_))
    ));

    for &(v, s, exp) in &[
        (0.005, 2, 1i128),
        (-0.005, 2, -1),
        (1.005, 2, 101),
        (-1.005, 2, -101),
        (2.675, 2, 268),
        (-2.675, 2, -268),
        (35.855, 2, 3586),
        (-35.855, 2, -3586),
        (0.145, 2, 15),
        (-0.145, 2, -15),
        (1.255, 2, 126),
        (-1.255, 2, -126),
        (100.0000005, 6, 100_000_001),
        (-100.0000005, 6, -100_000_001),
        (-0.0, 2, 0),
    ] {
        assert_eq!(cast_decimal_half_up(v, 18, s).expect("hu"), exp);
    }
    let vals: Vec<f64> = (-100..=100)
        .map(|k| k as f64 + if k >= 0 { 0.005 } else { -0.005 })
        .collect();
    let exps: Vec<i128> = (-100..=100)
        .map(|k| i128::from(k) * 100 + if k >= 0 { 1 } else { -1 })
        .collect();
    let vs = Arc::new(ArrowSchema::new(vec![Field::new(
        "v",
        DataType::Float64,
        false,
    )]));
    let vb = RecordBatch::try_new(vs, vec![Arc::new(Float64Array::from(vals))]).expect("vb");
    let mt = Arc::new(MemTable::try_new(vb.schema(), vec![vec![vb]]).expect("mt"));
    ctx.register_table("mid", mt).expect("reg");
    let out = run_sql(
        &engine,
        &ctx,
        "SELECT qdp_cast_decimal_half_up(v, 18, 2) FROM mid",
    )
    .await;
    let mut got = Vec::new();
    for b in &out {
        got.extend(
            b.column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .expect("d")
                .iter()
                .flatten(),
        );
    }
    assert_eq!(got, exps);
    for (v, p, s) in [
        (1.0, 0, 0),
        (1.0, 39, 2),
        (1.0, 10, -1),
        (f64::NAN, 18, 2),
        (999.99, 4, 2),
    ] {
        assert!(matches!(
            cast_decimal_half_up(v, p, s),
            Err(QueryError::InvalidDecimal(_))
        ));
    }
    let utc = |y, m, d, hh, mm, ss| {
        Utc.with_ymd_and_hms(y, m, d, hh, mm, ss)
            .single()
            .expect("u")
            .timestamp_micros()
    };
    let cases = [
        (utc(2025, 1, 15, 21, 0, 0), d32(2025, 1, 15)),
        (utc(2025, 1, 15, 21, 0, 1), d32(2025, 1, 16)),
        (utc(2025, 7, 15, 20, 0, 0), d32(2025, 7, 15)),
        (utc(2025, 7, 15, 20, 0, 1), d32(2025, 7, 16)),
        (utc(2025, 1, 17, 21, 5, 0), d32(2025, 1, 21)),
        (utc(2025, 7, 3, 17, 0, 0), d32(2025, 7, 3)),
        (utc(2025, 7, 3, 17, 0, 1), d32(2025, 7, 7)),
        (utc(2025, 1, 9, 15, 0, 0), d32(2025, 1, 10)),
    ];
    let t_dt = DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()));
    let ts_a = TimestampMicrosecondArray::from_iter_values(cases.iter().map(|c| c.0))
        .with_timezone("+00:00");
    let ts_s = Arc::new(ArrowSchema::new(vec![Field::new("ts", t_dt, false)]));
    let tb = RecordBatch::try_new(ts_s, vec![Arc::new(ts_a)]).expect("tb");
    let cmt = Arc::new(MemTable::try_new(tb.schema(), vec![vec![tb]]).expect("mt"));
    ctx.register_table("cal", cmt).expect("reg");
    let cout = run_sql(&engine, &ctx, "SELECT qdp_ny_trading_day(ts) FROM cal").await;
    fn d32_col(b: &RecordBatch) -> &Date32Array {
        b.column(0).as_any().downcast_ref().expect("d")
    }
    let mut gdays = Vec::new();
    for b in &cout {
        gdays.extend(d32_col(b).iter().flatten());
    }
    assert_eq!(gdays, cases.iter().map(|c| c.1).collect::<Vec<_>>());
    let ns_q = "SELECT qdp_ny_trading_day(CAST('2025-07-15T20:00:00.000000001Z' AS TIMESTAMP))";
    let ns_b = run_sql(&engine, &ctx, ns_q).await;
    assert_eq!(d32_col(&ns_b[0]).value(0), d32(2025, 7, 16));
    // L4: untyped SQL NULL literals return typed all-null arrays.
    let n_dec = run_sql(
        &engine,
        &ctx,
        "SELECT qdp_cast_decimal_half_up(NULL, 18, 2)",
    )
    .await;
    assert_eq!(n_dec[0].column(0).data_type(), &DataType::Decimal128(18, 2));
    assert!(n_dec[0].column(0).is_null(0));
    let n_day = run_sql(&engine, &ctx, "SELECT qdp_ny_trading_day(NULL)").await;
    assert_eq!(n_day[0].column(0).data_type(), &DataType::Date32);
    assert!(n_day[0].column(0).is_null(0));
}
