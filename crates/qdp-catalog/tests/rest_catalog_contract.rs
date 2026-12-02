//! 只读 Apache Iceberg REST Catalog 与 `IcebergSqlCatalog` 端到端契约测试（SQLite + PG16 双后端）。

use std::collections::{BTreeMap, HashMap};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::compute::concat_batches;
use arrow::util::display::{ArrayFormatter, FormatOptions};
use futures::TryStreamExt;
use parquet::file::properties::WriterProperties;
use qdp_catalog::iceberg::arrow::schema_to_arrow_schema;
use qdp_catalog::iceberg::io::FileIO;
use qdp_catalog::iceberg::spec::{
    DataContentType, DataFileFormat, FormatVersion, MAIN_BRANCH, ManifestListWriter,
    ManifestWriterBuilder, NestedField, Operation, PrimitiveType, Schema as IcebergSchema,
    Snapshot, SortOrder, Struct, Summary, TableMetadataBuilder, Type, UnboundPartitionSpec,
};
use qdp_catalog::iceberg::writer::file_writer::ParquetWriterBuilder;
use qdp_catalog::iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use qdp_catalog::iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use qdp_catalog::iceberg::{
    Catalog, ErrorKind, MetadataLocation, NamespaceIdent, TableCreation, TableIdent,
};
use qdp_catalog::{
    AccessClass, CatalogAccessMode, CatalogDbConfig, CatalogStore, FLIGHT_SQL_ENDPOINT_HEADER,
    IcebergSqlCatalog, ObjectStoreResolver, RestCatalogConfig, TableOwner, rest_catalog_router,
};
use qdp_core::LicenseClass;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

const CATALOG: &str = "qdp";
const PREFIX: &str = "qdp";
const FLIGHT_EP: &str = "grpc+tls://flight.qdp.internal:8815";

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = tempfile::tempdir().expect("tempdir");
    let url = format!("sqlite://{}", dir.path().join("rest_catalog.db").display());
    let sqlite = CatalogStore::connect(&url).await.expect("sqlite connect");
    sqlite.run_migrations().await.expect("sqlite migrations");
    check(&sqlite).await;
    sqlite.close().await;

    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        eprintln!("QDP_TEST_PG_URL unset: PostgreSQL leg of `{test}` skipped");
        return;
    };
    let db = format!("qdp_rest_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg url db");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_db = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_db).await.expect("drop stale");
    admin
        .execute_sql(&format!("CREATE DATABASE {db}"))
        .await
        .expect("create db");
    let cfg = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10));
    let pg = CatalogStore::from_pool(cfg.connect().await.expect("pg connect"));
    assert_eq!(pg.backend_name(), "postgres");
    pg.run_migrations().await.expect("pg migrations");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_db).await.expect("drop db");
    admin.close().await;
}

struct TestServer {
    base_url: String,
    handle: JoinHandle<()>,
}
impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn spawn_server(catalog: IcebergSqlCatalog, warehouse: &str) -> TestServer {
    let router = rest_catalog_router(
        catalog,
        RestCatalogConfig::new(PREFIX, warehouse, FLIGHT_EP),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    TestServer {
        base_url: format!("http://{addr}"),
        handle,
    }
}

async fn get_json(http: &Client, url: &str) -> (StatusCode, Value) {
    let resp = http.get(url).send().await.expect("http get");
    let status = resp.status();
    let body = resp.json().await.expect("json body");
    (status, body)
}

async fn seed_table(
    store: &CatalogStore,
    wh: &std::path::Path,
    ns: &[&str],
    name: &str,
    rows: &[(i64, &str, f64)],
    owner: Option<(&str, AccessClass)>,
) -> String {
    let ns_sql = ns.join(".");
    let dir = wh.join(ns_sql.replace('.', "_")).join(name);
    std::fs::create_dir_all(&dir).expect("mkdir");
    let loc = format!("file://{}", dir.display());
    let io = FileIO::new_with_fs();
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![
            NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long)).into(),
            NestedField::required(2, "symbol", Type::Primitive(PrimitiveType::String)).into(),
            NestedField::required(3, "close", Type::Primitive(PrimitiveType::Double)).into(),
        ])
        .build()
        .expect("schema");
    let base = TableMetadataBuilder::new(
        schema.clone(),
        UnboundPartitionSpec::builder().build(),
        SortOrder::unsorted_order(),
        loc.clone(),
        FormatVersion::V2,
        HashMap::from([("qdp.fixture".into(), "m0-3c".into())]),
    )
    .expect("meta builder")
    .build()
    .expect("base meta")
    .metadata;

    let arrow_schema = Arc::new(schema_to_arrow_schema(&schema).expect("arrow schema"));
    let batch = RecordBatch::try_new(
        arrow_schema,
        vec![
            Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))) as ArrayRef,
            Arc::new(StringArray::from_iter_values(rows.iter().map(|r| r.1))) as ArrayRef,
            Arc::new(Float64Array::from_iter_values(rows.iter().map(|r| r.2))) as ArrayRef,
        ],
    )
    .expect("batch");
    let pq = ParquetWriterBuilder::new(WriterProperties::default(), Arc::new(schema));
    let mut writer = RollingFileWriterBuilder::new(
        pq,
        64 << 20,
        io.clone(),
        DefaultLocationGenerator::new(&base).expect("loc gen"),
        DefaultFileNameGenerator::new("part".into(), None, DataFileFormat::Parquet),
    )
    .build();
    writer.write(&None, &batch).await.expect("write parquet");
    let files = writer.close().await.expect("close parquet");

    let (snap_id, seq) = (1_001_i64, 1_i64);
    let m_path = format!("{loc}/metadata/snap-{snap_id}-m0.avro");
    let mut mw = ManifestWriterBuilder::new(
        io.new_output(&m_path).expect("m out"),
        Some(snap_id),
        base.current_schema().clone(),
        (**base.default_partition_spec()).clone(),
    )
    .build_v2_data();
    for mut b in files {
        let df = b
            .content(DataContentType::Data)
            .partition(Struct::empty())
            .partition_spec_id(0)
            .build()
            .expect("df");
        mw.add_file(df, seq).expect("add df");
    }
    let m_file = mw.write_manifest_file().await.expect("write manifest");
    let l_path = format!("{loc}/metadata/snap-{snap_id}.avro");
    let l_out = io
        .new_output(&l_path)
        .expect("l out")
        .writer()
        .await
        .expect("l writer");
    let mut mlw = ManifestListWriter::v2(l_out, snap_id, None, seq);
    mlw.add_manifests(vec![m_file].into_iter()).expect("add m");
    mlw.close().await.expect("close list");

    let snap = Snapshot::builder()
        .with_snapshot_id(snap_id)
        .with_sequence_number(seq)
        .with_timestamp_ms(base.last_updated_ms() + 1)
        .with_manifest_list(l_path)
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: HashMap::new(),
        })
        .with_schema_id(0)
        .build();
    let meta = TableMetadataBuilder::new_from_metadata(base, None)
        .set_branch_snapshot(snap, MAIN_BRANCH)
        .expect("main")
        .build()
        .expect("meta")
        .metadata;
    let meta_loc = MetadataLocation::try_new_with_metadata(&meta).expect("meta loc");
    meta.write_to(&io, &meta_loc).await.expect("write meta");
    let uri = meta_loc.to_string();

    store
        .execute_sql(&format!(
            "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, iceberg_type) \
             VALUES ('{CATALOG}', '{ns_sql}', '{name}', '{uri}', 'TABLE')"
        ))
        .await
        .expect("insert table");
    if let Some((fqn, access_class)) = owner {
        store
            .register_table_owner(&TableOwner {
                table_fqn: fqn.into(),
                table_owner: "qdp-etl".into(),
                access_class,
                pit_time_col: "available_at".into(),
                license_class: LicenseClass::SyntheticPublic,
            })
            .await
            .expect("register owner");
    }
    uri
}

fn column_hashes(batches: &[RecordBatch]) -> BTreeMap<String, String> {
    let schema = batches[0].schema();
    let all = concat_batches(&schema, batches).expect("concat");
    schema
        .fields()
        .iter()
        .enumerate()
        .map(|(i, f)| {
            let fmt = ArrayFormatter::try_new(all.column(i).as_ref(), &FormatOptions::default())
                .expect("fmt");
            let mut h = Sha256::new();
            for row in 0..all.num_rows() {
                h.update(fmt.value(row).to_string().as_bytes());
                h.update(b"\n");
            }
            let hex: String = h.finalize().iter().map(|b| format!("{b:02x}")).collect();
            (f.name().clone(), hex)
        })
        .collect()
}

async fn run_pyiceberg(script: &str, args: &[&str]) -> Value {
    let script = script.to_owned();
    let args: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
    let out = tokio::task::spawn_blocking(move || {
        Command::new("uv")
            .args(["run", "--no-project", "--quiet", "--managed-python"])
            .args(["--python", "3.12", "--with", "pyiceberg==0.12.0"])
            .args(["--with", "pyarrow==26.0.1", "python", "-c", &script])
            .args(&args)
            .output()
            .expect("spawn uv")
    })
    .await
    .expect("join uv");
    assert!(
        out.status.success(),
        "pyiceberg failed:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).expect("py json")
}

fn assert_no_secrets(v: &Value) {
    const BAD: [&str; 8] = [
        "secret",
        "credential",
        "token",
        "password",
        "access_key",
        "aws",
        "s3.",
        "gcs.",
    ];
    match v {
        Value::Object(map) => {
            for (k, child) in map {
                let low = k.to_ascii_lowercase();
                assert!(!BAD.iter().any(|b| low.contains(b)), "secret key `{k}`");
                assert_no_secrets(child);
            }
        }
        Value::Array(arr) => arr.iter().for_each(assert_no_secrets),
        _ => {}
    }
}

#[tokio::test]
async fn open_tables_roundtrip_via_pyiceberg_rest_catalog_and_iceberg_trait() {
    on_every_backend("open_roundtrip", async |store| {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path().canonicalize().expect("canon");
        let wh = format!("file://{}", root.display());
        let rows = [(1, "XNYS", 101.25), (2, "XNAS", 205.5), (3, "BIN", 98500.75)];
        seed_table(
            store,
            &root,
            &["reference", "us"],
            "calendars",
            &rows,
            Some(("qdp.reference.us.calendars", AccessClass::Open)),
        )
        .await;
        seed_table(
            store,
            &root,
            &["reference", "us"],
            "symbols",
            &[(10, "AAPL", 190.0)],
            Some(("qdp.reference.us.symbols", AccessClass::Open)),
        )
        .await;
        store
            .execute_sql(
                "INSERT INTO iceberg_namespace_properties VALUES ('qdp', 'reference.us', 'owner', 'qdp-etl')",
            )
            .await
            .expect("ns props");

        let catalog = IcebergSqlCatalog::new(store.clone(), CATALOG, ObjectStoreResolver::new());
        let srv = spawn_server(catalog.clone(), &wh).await;
        let http = Client::new();
        let base = &srv.base_url;

        let (st, cfg) = get_json(&http, &format!("{base}/v1/config")).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!((&cfg["defaults"]["prefix"], &cfg["overrides"]["prefix"]), (&json!(PREFIX), &json!(PREFIX)));
        assert_eq!(cfg["defaults"]["warehouse"], wh);
        assert_no_secrets(&cfg);

        assert_eq!(http.head(format!("{base}/v1/{PREFIX}/namespaces/reference%1Fus")).send().await.expect("head").status(), StatusCode::OK);
        let (st, err) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/missing")).await;
        assert_eq!((st, err["error"]["type"].as_str()), (StatusCode::NOT_FOUND, Some("NoSuchNamespaceException")));
        for bad in [
            format!("{base}/v1/{PREFIX}/namespaces/reference%1F%1Fus"),
            format!("{base}/v1/{PREFIX}/namespaces/reference%1Fus/tables?pageSize=0"),
            format!("{base}/v1/{PREFIX}/namespaces/reference%1Fus/tables?pageToken=bad"),
        ] {
            let (st, err) = get_json(&http, &bad).await;
            assert_eq!((st, err["error"]["type"].as_str()), (StatusCode::BAD_REQUEST, Some("BadRequestException")));
        }

        let (_, p1) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/reference%1Fus/tables?pageSize=1")).await;
        let tok = p1["next-page-token"].as_str().expect("token");
        let (_, p2) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/reference%1Fus/tables?pageSize=1&pageToken={tok}")).await;
        assert_eq!((&p1["identifiers"][0]["name"], &p2["identifiers"][0]["name"]), (&json!("calendars"), &json!("symbols")));
        assert!(p2.get("next-page-token").is_none());

        let (st, loaded) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/reference%1Fus/tables/calendars")).await;
        assert_eq!((st, &loaded["config"]), (StatusCode::OK, &json!({})));
        assert_no_secrets(&loaded["config"]);
        let head_t = http.head(format!("{base}/v1/{PREFIX}/namespaces/reference%1Fus/tables/calendars")).send().await.expect("head t");
        assert_eq!(head_t.status(), StatusCode::OK);
        assert!(head_t.bytes().await.expect("empty").is_empty());

        let ns = NamespaceIdent::from_strs(["reference", "us"]).expect("ns");
        let ident = TableIdent::new(ns.clone(), "calendars".into());
        assert_eq!(catalog.list_namespaces(None).await.expect("roots"), vec![NamespaceIdent::new("reference".into())]);
        assert_eq!(catalog.list_namespaces(Some(&NamespaceIdent::new("reference".into()))).await.expect("child"), vec![ns.clone()]);
        assert!(catalog.namespace_exists(&ns).await.expect("ns ex"));
        assert_eq!(catalog.get_namespace(&ns).await.expect("get ns").properties().get("owner").map(String::as_str), Some("qdp-etl"));
        assert!(catalog.table_exists(&ident).await.expect("tbl ex"));
        let batches: Vec<RecordBatch> = catalog.load_table(&ident).await.expect("load").scan().build().expect("scan").to_arrow().await.expect("arrow").try_collect().await.expect("collect");
        let rust_hashes = column_hashes(&batches);
        assert_eq!(catalog.create_namespace(&ns, HashMap::new()).await.expect_err("ro").kind(), ErrorKind::FeatureUnsupported);
        assert_eq!(catalog.drop_table(&ident).await.expect_err("ro").kind(), ErrorKind::FeatureUnsupported);

        let py_script = r#"
import hashlib, json, sys
from pyiceberg.catalog.rest import RestCatalog
cat = RestCatalog("qdp", uri=sys.argv[1])
tbl = cat.load_table(("reference", "us", "calendars")).scan().to_arrow()
hashes = {c: hashlib.sha256("".join(f"{v}\n" for v in tbl[c].to_pylist()).encode()).hexdigest() for c in tbl.column_names}
print(json.dumps({
    "top": [list(n) for n in cat.list_namespaces()],
    "sub": [list(n) for n in cat.list_namespaces(("reference",))],
    "props": cat.load_namespace_properties(("reference", "us")),
    "tables": [list(t) for t in cat.list_tables(("reference", "us"))],
    "exists": cat.table_exists(("reference", "us", "calendars")),
    "hashes": hashes,
}))
"#;
        let py = run_pyiceberg(py_script, &[base]).await;
        assert_eq!(py["top"], json!([["reference"]]));
        assert_eq!(py["sub"], json!([["reference", "us"]]));
        assert_eq!(py["props"]["owner"], "qdp-etl");
        assert_eq!(py["tables"], json!([["reference", "us", "calendars"], ["reference", "us", "symbols"]]));
        assert_eq!(py["exists"], json!(true));
        let py_hashes: BTreeMap<String, String> = serde_json::from_value(py["hashes"].clone()).expect("hashes");
        assert_eq!(py_hashes, rust_hashes);
    })
    .await;
}

#[tokio::test]
async fn metered_and_protected_tables_enforce_403_gateway_redirect_and_list_filtering() {
    on_every_backend("access_tiers", async |store| {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path().canonicalize().expect("canon");
        let wh = format!("file://{}", root.display());
        let rows = [(1, "BTCUSDT", 50_000.0)];
        for (tbl, cls) in [
            ("ref_calendar", Some(("qdp.research.equities.ref_calendar", AccessClass::Open))),
            ("bars_1m", Some(("qdp.research.equities.bars_1m", AccessClass::Metered))),
            ("holdout_bars", Some(("qdp.research.equities.holdout_bars", AccessClass::Protected))),
            ("orphan_unowned", None),
        ] {
            seed_table(store, &root, &["research", "equities"], tbl, &rows, cls).await;
        }
        // 兼容 qdp-lake 唯一单段两段 FQN（silver.equity_bar_1d）与重叠/含点命名防越权回归。
        seed_table(store, &root, &["silver"], "equity_bar_1d", &rows, Some(("silver.equity_bar_1d", AccessClass::Open))).await;
        seed_table(store, &root, &["qdp", "research", "equities"], "ref_calendar", &rows, None).await;
        seed_table(store, &root, &["research"], "equities.ref_calendar", &rows, None).await;

        let open_cat = IcebergSqlCatalog::new(store.clone(), CATALOG, ObjectStoreResolver::new());
        let trusted_cat = open_cat.clone().with_access_mode(CatalogAccessMode::InternalTrusted);
        let srv = spawn_server(trusted_cat.clone(), &wh).await;
        let http = Client::new();
        let base = &srv.base_url;

        let (_, listed) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/research%1Fequities/tables")).await;
        let names: Vec<&str> = listed["identifiers"].as_array().expect("arr").iter().map(|x| x["name"].as_str().expect("n")).collect();
        assert_eq!(names, vec!["bars_1m", "ref_calendar"]);

        for blocked in ["bars_1m", "holdout_bars", "orphan_unowned"] {
            let url = format!("{base}/v1/{PREFIX}/namespaces/research%1Fequities/tables/{blocked}");
            let r = http.get(&url).send().await.expect("get");
            assert_eq!(r.status(), StatusCode::FORBIDDEN);
            assert_eq!(r.headers().get(FLIGHT_SQL_ENDPOINT_HEADER).and_then(|v| v.to_str().ok()), Some(FLIGHT_EP));
            let body: Value = r.json().await.expect("403 json");
            assert_eq!((&body["error"]["code"], &body["error"]["type"]), (&json!(403), &json!("AccessViaGateway")));
            assert!(body["error"]["message"].as_str().expect("msg").contains(FLIGHT_EP));

            let h = http.head(&url).send().await.expect("head");
            assert_eq!(h.status(), StatusCode::FORBIDDEN);
            assert_eq!(h.headers().get(FLIGHT_SQL_ENDPOINT_HEADER).and_then(|v| v.to_str().ok()), Some(FLIGHT_EP));
            assert!(h.bytes().await.expect("empty").is_empty());
        }
        let (st, err) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/research%1Fequities/tables/none")).await;
        assert_eq!((st, err["error"]["type"].as_str()), (StatusCode::NOT_FOUND, Some("NoSuchTableException")));
        let (_, overlap_list) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/qdp%1Fresearch%1Fequities/tables")).await;
        assert_eq!(overlap_list["identifiers"], json!([]));
        let (st, overlap_err) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/qdp%1Fresearch%1Fequities/tables/ref_calendar")).await;
        assert_eq!((st, overlap_err["error"]["type"].as_str()), (StatusCode::FORBIDDEN, Some("AccessViaGateway")));
        let (_, dotted_list) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/research/tables")).await;
        assert_eq!(dotted_list["identifiers"], json!([]));
        let (st, dotted_err) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/research/tables/equities.ref_calendar")).await;
        assert_eq!((st, dotted_err["error"]["type"].as_str()), (StatusCode::FORBIDDEN, Some("AccessViaGateway")));
        let (st, _) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/silver/tables/equity_bar_1d")).await;
        assert_eq!(st, StatusCode::OK);

        let py_script = r#"
import json, sys
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import ForbiddenError
cat = RestCatalog("qdp", uri=sys.argv[1])
errs = {}
for t in ("bars_1m", "holdout_bars", "orphan_unowned"):
    try:
        cat.load_table(("research", "equities", t))
        errs[t] = "UNEXPECTED_OK"
    except ForbiddenError as e:
        errs[t] = str(e)
print(json.dumps({"listed": [t[-1] for t in cat.list_tables(("research", "equities"))], "errs": errs}))
"#;
        let py = run_pyiceberg(py_script, &[base]).await;
        assert_eq!(py["listed"], json!(["bars_1m", "ref_calendar"]));
        for t in ["bars_1m", "holdout_bars", "orphan_unowned"] {
            let msg = py["errs"][t].as_str().expect("msg");
            assert!(msg.contains("AccessViaGateway") && msg.contains(FLIGHT_EP), "{t}: {msg}");
        }

        let ns = NamespaceIdent::from_strs(["research", "equities"]).expect("ns");
        assert_eq!(open_cat.list_tables(&ns).await.expect("open"), vec![TableIdent::new(ns.clone(), "ref_calendar".into())]);
        for t in ["bars_1m", "holdout_bars", "orphan_unowned"] {
            let id = TableIdent::new(ns.clone(), t.into());
            assert!(!open_cat.table_exists(&id).await.expect("ex"));
            assert_eq!(open_cat.load_table(&id).await.expect_err("deny").kind(), ErrorKind::PreconditionFailed);
        }
        assert_eq!(trusted_cat.list_tables(&ns).await.expect("all").len(), 4);
        assert!(trusted_cat.load_table(&TableIdent::new(ns, "holdout_bars".into())).await.is_ok());
    })
    .await;
}

#[tokio::test]
async fn all_rest_mutation_endpoints_reject_with_405_and_preserve_catalog_state() {
    on_every_backend("mutations_405", async |store| {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path().canonicalize().expect("canon");
        let wh = format!("file://{}", root.display());
        let meta_uri = seed_table(store, &root, &["ref"], "cal", &[(1, "XNYS", 1.0)], Some(("qdp.ref.cal", AccessClass::Open))).await;
        store
            .execute_sql("INSERT INTO iceberg_namespace_properties VALUES ('qdp', 'ref', 'owner', 'qdp-etl')")
            .await
            .expect("prop");

        let catalog = IcebergSqlCatalog::new(store.clone(), CATALOG, ObjectStoreResolver::new());
        let srv = spawn_server(catalog.clone(), &wh).await;
        let http = Client::new();
        let routes = [
            (Method::POST, format!("/v1/{PREFIX}/namespaces")),
            (Method::DELETE, format!("/v1/{PREFIX}/namespaces/ref")),
            (Method::POST, format!("/v1/{PREFIX}/namespaces/ref/properties")),
            (Method::POST, format!("/v1/{PREFIX}/namespaces/ref/tables")),
            (Method::POST, format!("/v1/{PREFIX}/namespaces/ref/tables/cal")),
            (Method::DELETE, format!("/v1/{PREFIX}/namespaces/ref/tables/cal")),
            (Method::POST, format!("/v1/{PREFIX}/namespaces/ref/register")),
            (Method::POST, format!("/v1/{PREFIX}/tables/rename")),
            (Method::POST, format!("/v1/{PREFIX}/transactions/commit")),
            (Method::POST, "/v1/transactions/commit".into()),
            (Method::POST, format!("/v1/{PREFIX}/namespaces/ref/views")),
            (Method::POST, format!("/v1/{PREFIX}/namespaces/ref/views/v1")),
            (Method::DELETE, format!("/v1/{PREFIX}/namespaces/ref/views/v1")),
            (Method::POST, format!("/v1/{PREFIX}/namespaces/ref/register-view")),
            (Method::POST, format!("/v1/{PREFIX}/views/rename")),
            (Method::GET, format!("/v1/{PREFIX}/namespaces/ref/tables/cal/credentials")),
        ];
        for (method, path) in routes {
            let r = http.request(method.clone(), format!("{}{path}", srv.base_url)).json(&json!({})).send().await.expect("req");
            assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
            let body: Value = r.json().await.expect("405");
            assert_eq!((&body["error"]["code"], &body["error"]["type"]), (&json!(405), &json!("ReadOnlyCatalogException")));
        }

        assert_eq!(store.query_i64("SELECT COUNT(*) FROM iceberg_tables").await.expect("t"), 1);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM iceberg_namespace_properties").await.expect("p"), 1);
        assert_eq!(store.query_i64("SELECT COUNT(*) FROM catalog_table_owners").await.expect("o"), 1);
        let ident = TableIdent::new(NamespaceIdent::new("ref".into()), "cal".into());
        assert_eq!(catalog.load_table(&ident).await.expect("load").metadata_location(), Some(meta_uri.as_str()));
        let create = catalog
            .create_table(
                &NamespaceIdent::new("ref".into()),
                TableCreation::builder()
                    .name("new_t".into())
                    .schema(IcebergSchema::builder().build().expect("s"))
                    .build(),
            )
            .await;
        assert_eq!(create.expect_err("ro").kind(), ErrorKind::FeatureUnsupported);
    })
    .await;
}

#[tokio::test]
async fn security_error_sanitization_and_control_char_rejection() {
    on_every_backend("security_sanitize", async |store| {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path().canonicalize().expect("canon");
        let wh = format!("file://{}", root.display());
        let missing = format!("file://{}/missing_meta.json", root.display());

        let bad_open_cases = [
            ("trav_raw", "file:///warehouse/../../etc/passwd"),
            ("trav_pct", "file:///warehouse/%2e%2e/%2e%2e/etc/passwd"),
            ("trav_s3", "s3://bucket/a/../b/v1.metadata.json"),
            ("missing_file", missing.as_str()),
            ("empty_loc", ""),
        ];
        for (tbl, loc) in bad_open_cases {
            store
                .execute_sql(&format!(
                    "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, iceberg_type) \
                     VALUES ('{CATALOG}', 'sec', '{tbl}', '{loc}', 'TABLE')"
                ))
                .await
                .expect("insert bad open");
            store
                .register_table_owner(&TableOwner {
                    table_fqn: format!("{CATALOG}.sec.{tbl}"),
                    table_owner: "qdp-etl".into(),
                    access_class: AccessClass::Open,
                    pit_time_col: "available_at".into(),
                    license_class: LicenseClass::SyntheticPublic,
                })
                .await
                .expect("register open");
        }
        // 未就绪的 NULL metadata_location 受计量表：listTables 过滤，但 loadTable 必须 fail-closed 返 403 而非 404。
        store
            .execute_sql(&format!(
                "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, metadata_location, iceberg_type) \
                 VALUES ('{CATALOG}', 'sec', 'null_metered', NULL, 'TABLE')"
            ))
            .await
            .expect("insert null metered");
        store
            .register_table_owner(&TableOwner {
                table_fqn: format!("{CATALOG}.sec.null_metered"),
                table_owner: "qdp-etl".into(),
                access_class: AccessClass::Metered,
                pit_time_col: "available_at".into(),
                license_class: LicenseClass::InternalResearchOnly,
            })
            .await
            .expect("register metered");

        let catalog = IcebergSqlCatalog::new(store.clone(), CATALOG, ObjectStoreResolver::new());
        let srv = spawn_server(catalog.clone(), &wh).await;
        let http = Client::new();
        let base = &srv.base_url;

        // 空/NULL metadata_location 记录不得出现在 listTables 中。
        let (_, listed) = get_json(&http, &format!("{base}/v1/{PREFIX}/namespaces/sec/tables")).await;
        let listed_names: Vec<&str> = listed["identifiers"]
            .as_array()
            .expect("arr")
            .iter()
            .map(|x| x["name"].as_str().expect("name"))
            .collect();
        assert!(!listed_names.contains(&"empty_loc"));
        assert!(!listed_names.contains(&"null_metered"));

        // 1. 路径遍历（含 file:// 折叠前与 %2e%2e）、缺失文件与空 metadata_location 统一返回脱敏 500。
        let host_root = root.display().to_string();
        for (tbl, _) in bad_open_cases {
            let (st, body) = get_json(
                &http,
                &format!("{base}/v1/{PREFIX}/namespaces/sec/tables/{tbl}"),
            )
            .await;
            assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR, "open {tbl}");
            assert_eq!(
                (&body["error"]["code"], &body["error"]["type"]),
                (&json!(500), &json!("InternalServerError"))
            );
            let msg = body["error"]["message"].as_str().expect("msg");
            for leaked in [host_root.as_str(), "/etc/passwd", "missing_meta.json", "os error", "s3://bucket"] {
                assert!(!msg.contains(leaked), "leaked `{leaked}` in 500 msg: {msg}");
            }
        }
        // NULL metadata_location 的 metered 表先经 fail-closed 权限门禁返 403。
        let (st, m_err) = get_json(
            &http,
            &format!("{base}/v1/{PREFIX}/namespaces/sec/tables/null_metered"),
        )
        .await;
        assert_eq!(
            (st, m_err["error"]["type"].as_str()),
            (StatusCode::FORBIDDEN, Some("AccessViaGateway"))
        );

        // 2. NUL (%00) 与控制字符 (%0A / %07) 在 SQLite 与 PG16 双后端一致返回 400 BadRequestException。
        for bad_url in [
            format!("{base}/v1/{PREFIX}/namespaces/sec%00bad"),
            format!("{base}/v1/{PREFIX}/namespaces/sec%0Abad"),
            format!("{base}/v1/{PREFIX}/namespaces/sec%07bad"),
            format!("{base}/v1/{PREFIX}/namespaces/sec%00bad/tables"),
            format!("{base}/v1/{PREFIX}/namespaces?parent=sec%00bad"),
            format!("{base}/v1/{PREFIX}/namespaces?parent=sec%0Abad"),
            format!("{base}/v1/{PREFIX}/namespaces/sec/tables/cal%00bad"),
            format!("{base}/v1/{PREFIX}/namespaces/sec/tables/cal%0Abad"),
            format!("{base}/v1/{PREFIX}/namespaces/sec/tables/cal%07bad"),
        ] {
            let (st, err) = get_json(&http, &bad_url).await;
            assert_eq!(
                (st, err["error"]["code"].as_u64(), err["error"]["type"].as_str()),
                (StatusCode::BAD_REQUEST, Some(400), Some("BadRequestException")),
                "url={bad_url} body={err}"
            );
        }

        // 3. 空 prefix 配置时 /v1/config 的 endpoints 不含 {prefix} 且与实际无前缀路由一致。
        let unprefixed = rest_catalog_router(catalog, RestCatalogConfig::new("", &wh, FLIGHT_EP));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let h = tokio::spawn(async move {
            let _ = axum::serve(listener, unprefixed).await;
        });
        let (st, cfg) = get_json(&http, &format!("http://{addr}/v1/config")).await;
        assert_eq!(st, StatusCode::OK);
        let eps = cfg["endpoints"].as_array().expect("endpoints");
        assert!(eps.iter().all(|e| !e.as_str().expect("ep").contains("{prefix}")));
        let (st, ns_list) = get_json(&http, &format!("http://{addr}/v1/namespaces")).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ns_list["namespaces"], json!([["sec"]]));
        h.abort();
    })
    .await;
}
