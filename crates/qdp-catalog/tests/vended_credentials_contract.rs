//! M1-5 `open` 级湖表短期只读 Vended Credentials 契约与攻防集成测试。

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode as AxumStatus};
use axum::routing::post;
use axum::{Json, Router};
use bytes::Bytes;
use chrono::Utc;
use futures::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::memory::InMemory;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use qdp_catalog::iceberg::spec::{
    FormatVersion, NestedField, PrimitiveType, Schema as IcebergSchema, SortOrder,
    TableMetadataBuilder, Type, UnboundPartitionSpec,
};
use qdp_catalog::{
    ACCESS_DELEGATION_HEADER, AccessClass, CatalogDbConfig, CatalogError, CatalogStore,
    ConnectorRegistration, CredentialRequest, CredentialVendor, DEFAULT_CREDENTIAL_TTL,
    FLIGHT_SQL_ENDPOINT_HEADER, GcsDownscopedConfig, GcsDownscopedVendor, IcebergSqlCatalog,
    LineageEdge, LineageNode, LocalFsPassthroughVendor, MAX_CREDENTIAL_TTL_SECS,
    ObjectStoreResolver, RestCatalogConfig, S3StsConfig, S3StsCredentialVendor, SchemeRouterVendor,
    TableOwner, ValidatedTableLocation, VendedCredentials, rest_catalog_router, validate_ttl,
};
use qdp_core::LicenseClass;
use reqwest::{Client, Method, StatusCode};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use uuid::Uuid;

const CATALOG: &str = "qdp";
const PREFIX: &str = "qdp";
const FLIGHT_EP: &str = "grpc+tls://flight.qdp.internal:8815";

struct TestServer {
    base_url: String,
    handle: JoinHandle<()>,
}
impl Drop for TestServer {
    fn drop(&mut self) {
        self.handle.abort();
    }
}

async fn spawn_router(router: Router) -> TestServer {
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

async fn on_every_backend(test: &str, check: impl AsyncFn(&CatalogStore)) {
    let dir = tempfile::tempdir().expect("dir");
    let url = format!("sqlite://{}", dir.path().join("v.db").display());
    let sq = CatalogStore::connect(&url).await.expect("sqlite");
    sq.run_migrations().await.expect("sqlite mig");
    check(&sq).await;
    sq.close().await;
    let Ok(pg_url) = std::env::var("QDP_TEST_PG_URL") else {
        return;
    };
    let db = format!("qdp_vend_it_{test}");
    let (base, _) = pg_url.rsplit_once('/').expect("pg");
    let admin = CatalogStore::connect(&pg_url).await.expect("pg admin");
    let drop_db = format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)");
    admin.execute_sql(&drop_db).await.expect("drop");
    let create = format!("CREATE DATABASE {db}");
    admin.execute_sql(&create).await.expect("create");
    let cfg = CatalogDbConfig::new(format!("{base}/{db}"))
        .max_connections(4)
        .acquire_timeout(Duration::from_secs(10));
    let pg = CatalogStore::from_pool(cfg.connect().await.expect("pg"));
    pg.run_migrations().await.expect("pg mig");
    check(&pg).await;
    pg.close().await;
    admin.execute_sql(&drop_db).await.expect("drop");
    admin.close().await;
}

fn minimal_meta(location: &str) -> Bytes {
    let field = NestedField::required(1, "id", Type::Primitive(PrimitiveType::Long));
    let schema = IcebergSchema::builder()
        .with_schema_id(0)
        .with_fields(vec![field.into()])
        .build()
        .expect("schema");
    let spec = UnboundPartitionSpec::builder().build();
    let meta = TableMetadataBuilder::new(
        schema,
        spec,
        SortOrder::unsorted_order(),
        location.to_owned(),
        FormatVersion::V2,
        HashMap::new(),
    )
    .expect("builder")
    .build()
    .expect("meta")
    .metadata;
    Bytes::from(serde_json::to_vec(&meta).expect("json"))
}

async fn reg_table(
    store: &CatalogStore,
    ns: &str,
    name: &str,
    meta_loc: &str,
    owner: Option<(AccessClass, LicenseClass)>,
) {
    let sql = format!(
        "INSERT INTO iceberg_tables (catalog_name, table_namespace, table_name, \
         metadata_location, iceberg_type) VALUES ('{CATALOG}', '{ns}', '{name}', '{meta_loc}', 'TABLE')"
    );
    store.execute_sql(&sql).await.expect("insert");
    if let Some((access_class, license_class)) = owner {
        let own = TableOwner {
            table_fqn: format!("{CATALOG}.{ns}.{name}"),
            table_owner: "qdp-etl".into(),
            access_class,
            pit_time_col: "available_at".into(),
            license_class,
        };
        store.register_table_owner(&own).await.expect("owner");
    }
}

async fn get_json(
    http: &Client,
    url: &str,
    hdr: Option<&str>,
) -> (StatusCode, Option<String>, Value) {
    let mut req = http.get(url);
    if let Some(h) = hdr {
        req = req.header(ACCESS_DELEGATION_HEADER, h);
    }
    let resp = req.send().await.expect("get");
    let ep = resp
        .headers()
        .get(FLIGHT_SQL_ENDPOINT_HEADER)
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let st = resp.status();
    (st, ep, resp.json().await.expect("json"))
}

struct CountingVendor {
    calls: Arc<AtomicUsize>,
    inner: Arc<dyn CredentialVendor>,
}
#[async_trait]
impl CredentialVendor for CountingVendor {
    async fn vend(&self, req: &CredentialRequest) -> Result<VendedCredentials, CatalogError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.vend(req).await
    }
}

#[tokio::test]
async fn double_gate_blocks_metered_protected_unowned_and_export_disallowed_tables() {
    on_every_backend("double_gate", async |store| {
        let dir = tempfile::tempdir().expect("dir");
        let root = dir.path().canonicalize().expect("canon");
        let wh = format!("file://{}", root.display());
        let fixtures = [
            (
                "open_ok",
                Some((AccessClass::Open, LicenseClass::SyntheticPublic)),
            ),
            (
                "open_lic_no_export",
                Some((AccessClass::Open, LicenseClass::InternalResearchOnly)),
            ),
            (
                "open_conn_no_export",
                Some((AccessClass::Open, LicenseClass::SyntheticPublic)),
            ),
            (
                "metered_tbl",
                Some((AccessClass::Metered, LicenseClass::SyntheticPublic)),
            ),
            (
                "protected_tbl",
                Some((AccessClass::Protected, LicenseClass::SyntheticPublic)),
            ),
            ("unowned_tbl", None),
        ];
        for (name, owner) in fixtures {
            let tdir = root.join("gate").join(name);
            let mdir = tdir.join("metadata");
            std::fs::create_dir_all(&mdir).expect("mkdir");
            let mpath = mdir.join("v1.metadata.json");
            let bytes = minimal_meta(&format!("file://{}", tdir.display()));
            std::fs::write(&mpath, bytes).expect("write");
            let mloc = format!("file://{}", mpath.display());
            reg_table(store, "gate", name, &mloc, owner).await;
        }
        let ws = Uuid::from_u128(0x1111_2222_3333_4444_5555_6666_7777_8888);
        let conn = ConnectorRegistration {
            connector_id: "vendor-no-export".into(),
            workspace_id: ws,
            kind: "batch".into(),
            plugin_entrypoint: "qdp.connectors.closed".into(),
            license_class: LicenseClass::PersonalNonRedistributable,
            terms_url: None,
            export_allowed: false,
            config_json: json!({}),
            enabled: true,
        };
        store.register_connector(&conn).await.expect("conn");
        let edge = LineageEdge {
            workspace_id: ws,
            src: LineageNode::new("connector", "vendor-no-export"),
            dst: LineageNode::new("table", "qdp.gate.open_conn_no_export"),
            relation: "ingests".into(),
            run_id: None,
            metadata_json: json!({}),
        };
        store.record_lineage_edge(&edge).await.expect("edge");

        let calls = Arc::new(AtomicUsize::new(0));
        let vendor = Arc::new(CountingVendor {
            calls: Arc::clone(&calls),
            inner: Arc::new(LocalFsPassthroughVendor),
        });
        let cat = IcebergSqlCatalog::new(store.clone(), CATALOG, ObjectStoreResolver::new());
        let cfg = RestCatalogConfig::new(PREFIX, &wh, FLIGHT_EP).with_credential_vendor(vendor);
        let srv = spawn_router(rest_catalog_router(cat, cfg)).await;
        let (http, base) = (Client::new(), &srv.base_url);

        let (_, _, cfg_j) = get_json(&http, &format!("{base}/v1/config"), None).await;
        let eps = cfg_j["endpoints"].as_array().expect("eps");
        let cred_ep = json!("GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials");
        assert!(eps.contains(&cred_ep));
        let ok_url = format!("{base}/v1/{PREFIX}/namespaces/gate/tables/open_ok");
        for m in [Method::POST, Method::PUT, Method::DELETE] {
            let r = http
                .request(m, format!("{ok_url}/credentials"))
                .send()
                .await
                .expect("mut");
            assert_eq!(r.status(), StatusCode::METHOD_NOT_ALLOWED);
        }

        // 1. metered / protected / 无主表：100% 返 403 AccessViaGateway，0 次调用 vendor。
        for tbl in ["metered_tbl", "protected_tbl", "unowned_tbl"] {
            let u = format!("{base}/v1/{PREFIX}/namespaces/gate/tables/{tbl}");
            for (p, h) in [
                (u.clone(), Some("vended-credentials")),
                (format!("{u}/credentials"), None),
            ] {
                let (st, ep, b) = get_json(&http, &p, h).await;
                assert_eq!(st, StatusCode::FORBIDDEN);
                assert_eq!(ep.as_deref(), Some(FLIGHT_EP));
                assert_eq!(b["error"]["type"], "AccessViaGateway");
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // 2. open 且 export_allowed = false：无委派 200 零密钥；委派或 /credentials 返 403。
        for tbl in ["open_lic_no_export", "open_conn_no_export"] {
            let u = format!("{base}/v1/{PREFIX}/namespaces/gate/tables/{tbl}");
            let (st, _, pb) = get_json(&http, &u, None).await;
            assert_eq!(st, StatusCode::OK);
            assert_eq!(pb["config"], json!({}));
            assert!(pb.get("storage-credentials").is_none());
            for (p, h) in [
                (u.clone(), Some("vended-credentials")),
                (format!("{u}/credentials"), None),
            ] {
                let (st, _, b) = get_json(&http, &p, h).await;
                assert_eq!(st, StatusCode::FORBIDDEN);
                assert_eq!(b["error"]["type"], "ForbiddenException");
            }
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);

        // 3. 未知委派模式返 400；合法逗号协商放行 file:// 直通且零密钥。
        for bad in ["remote-signing", "unknown-mode", ""] {
            let (st, _, b) = get_json(&http, &ok_url, Some(bad)).await;
            assert_eq!(st, StatusCode::BAD_REQUEST);
            assert_eq!(b["error"]["type"], "BadRequestException");
        }
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        let (st, _, b) = get_json(&http, &ok_url, Some("remote-signing, vended-credentials")).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(b["config"], json!({}));
        assert!(b.get("storage-credentials").is_none());
        let (st, _, cb) = get_json(&http, &format!("{ok_url}/credentials"), None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(cb["storage-credentials"], json!([]));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
    })
    .await;
}

#[derive(Clone, Default)]
struct MockS3Sts {
    fail: Arc<AtomicBool>,
    body: Arc<Mutex<Option<String>>>,
    auth: Arc<Mutex<Option<String>>>,
}

async fn mock_s3_sts(
    State(st): State<MockS3Sts>,
    headers: HeaderMap,
    body: String,
) -> (AxumStatus, String) {
    *st.body.lock().expect("lock") = Some(body);
    let auth = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    *st.auth.lock().expect("lock") = auth;
    if st.fail.load(Ordering::SeqCst) {
        return (
            AxumStatus::INTERNAL_SERVER_ERROR,
            "AWS_SECRET_CANARY".into(),
        );
    }
    let exp = (Utc::now() + chrono::Duration::seconds(900)).to_rfc3339();
    let xml = format!(
        "<AssumeRoleResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\">\
         <AssumeRoleResult><Credentials><AccessKeyId>TEST_MOCK</AccessKeyId>\
         <SecretAccessKey>sec&amp;key</SecretAccessKey><SessionToken>tok-mock</SessionToken>\
         <Expiration>{exp}</Expiration></Credentials></AssumeRoleResult></AssumeRoleResponse>"
    );
    (AxumStatus::OK, xml)
}

#[tokio::test]
async fn minio_sts_vended_credentials_allow_target_prefix_read_and_deny_sibling_or_write() {
    // Part A：本地模拟 S3 STS 契约（SigV4、Session Policy、XML 实体解码、TTL 钳位与脱敏）。
    let mst = MockS3Sts::default();
    let msrv = spawn_router(
        Router::new()
            .route("/", post(mock_s3_sts))
            .with_state(mst.clone()),
    )
    .await;
    let mcfg = S3StsConfig {
        sts_endpoint: msrv.base_url.clone(),
        region: "us-east-1".into(),
        access_key_id: "AKIA_BASE".into(),
        secret_access_key: "AWS_SECRET_CANARY".into(),
        session_token: None,
        role_arn: "arn:aws:iam::000000000000:role/qdp-ro".into(),
        role_session_prefix: "qdp".into(),
        s3_endpoint: Some("http://127.0.0.1:9000".into()),
        path_style_access: true,
    };
    assert!(!format!("{mcfg:?}").contains("AWS_SECRET_CANARY"));
    let mvendor = S3StsCredentialVendor::new(mcfg).expect("vendor");
    let loc = ValidatedTableLocation::parse_and_verify(
        "s3://qdp-ci-lake/wh/open_tbl",
        "s3://qdp-ci-lake/wh/open_tbl/metadata/v1.metadata.json",
    )
    .expect("loc");
    let now_ms = Utc::now().timestamp_millis();
    let req = CredentialRequest {
        table_ident: "ref.open_tbl".into(),
        location: loc.clone(),
        ttl: DEFAULT_CREDENTIAL_TTL,
    };
    let v = mvendor.vend(&req).await.expect("vend");
    assert_eq!(v.config["s3.access-key-id"], "TEST_MOCK");
    assert_eq!(v.config["s3.secret-access-key"], "sec&key");
    let exp_ms: i64 = v.config["s3.session-token-expires-at-ms"]
        .parse()
        .expect("ms");
    assert!(exp_ms > now_ms && exp_ms <= now_ms + 905_000);
    let auth = mst.auth.lock().expect("auth").clone().expect("hdr");
    assert!(auth.starts_with("AWS4-HMAC-SHA256 Credential=AKIA_BASE/"));
    let raw_body = mst.body.lock().expect("body").clone().expect("form");
    let params: HashMap<_, _> = url::form_urlencoded::parse(raw_body.as_bytes())
        .into_owned()
        .collect();
    let pol: Value = serde_json::from_str(&params["Policy"]).expect("policy");
    assert_eq!(
        pol["Statement"][0]["Resource"],
        json!(["arn:aws:s3:::qdp-ci-lake/wh/open_tbl/*"])
    );
    let pfx_cond = &pol["Statement"][1]["Condition"]["StringLike"]["s3:prefix"];
    assert_eq!(pfx_cond, &json!(["wh/open_tbl/*", "wh/open_tbl/"]));
    mst.fail.store(true, Ordering::SeqCst);
    let err = mvendor.vend(&req).await.expect_err("fail");
    assert!(!err.to_string().contains("AWS_SECRET_CANARY"));

    // Part B：真实 MinIO STS 端到端攻防实测（CI 必须运行，零跳过）。
    let Ok(endpoint) = std::env::var("QDP_TEST_S3_ENDPOINT") else {
        assert!(
            std::env::var_os("CI").is_none(),
            "QDP_TEST_S3_ENDPOINT must be set in CI"
        );
        return;
    };
    let bucket = std::env::var("QDP_TEST_S3_BUCKET").expect("QDP_TEST_S3_BUCKET");
    let ak = std::env::var("AWS_ACCESS_KEY_ID").expect("AWS_ACCESS_KEY_ID");
    let sk = std::env::var("AWS_SECRET_ACCESS_KEY").expect("AWS_SECRET_ACCESS_KEY");
    let region = std::env::var("AWS_DEFAULT_REGION").unwrap_or_else(|_| "us-east-1".into());
    let mk_s3 = |ep: &str, reg: &str, key: &str, sec: &str, tok: Option<&str>| {
        let mut b = AmazonS3Builder::new()
            .with_endpoint(ep)
            .with_allow_http(true)
            .with_virtual_hosted_style_request(false)
            .with_bucket_name(&bucket)
            .with_region(reg)
            .with_access_key_id(key)
            .with_secret_access_key(sec);
        if let Some(t) = tok {
            b = b.with_token(t);
        }
        b.build().expect("s3")
    };
    let admin = Arc::new(mk_s3(&endpoint, &region, &ak, &sk, None));

    let run = Uuid::new_v4();
    let target_pfx = format!("m1-5-{run}/open_tbl");
    let sibling_pfx = format!("m1-5-{run}/open_tbl_extra");
    let other_pfx = format!("m1-5-{run}/other_tbl");
    let target_loc = format!("s3://{bucket}/{target_pfx}");
    let meta_key = format!("{target_pfx}/metadata/v1.metadata.json");
    let data_key = format!("{target_pfx}/data/part-0.parquet");
    let sib_key = format!("{sibling_pfx}/secret.parquet");
    let other_key = format!("{other_pfx}/secret.parquet");
    let data_bytes = Bytes::from_static(b"PAR1-QDP-OPEN-TABLE-DATA-PAR1");
    for (k, b) in [
        (&meta_key, minimal_meta(&target_loc)),
        (&data_key, data_bytes.clone()),
        (&sib_key, Bytes::from_static(b"SIBLING")),
        (&other_key, Bytes::from_static(b"OTHER")),
    ] {
        admin
            .put(&ObjectPath::from(k.as_str()), b.into())
            .await
            .expect("put");
    }

    let dir = tempfile::tempdir().expect("dir");
    let db = format!("sqlite://{}", dir.path().join("minio.db").display());
    let store = CatalogStore::connect(&db).await.expect("sqlite");
    store.run_migrations().await.expect("mig");
    let meta_uri = format!("s3://{bucket}/{meta_key}");
    let open_own = Some((AccessClass::Open, LicenseClass::SyntheticPublic));
    reg_table(&store, "public", "open_tbl", &meta_uri, open_own).await;

    let resolver = ObjectStoreResolver::new();
    resolver
        .register(&format!("s3://{bucket}"), admin.clone())
        .expect("reg");
    let s3_cfg = S3StsConfig {
        sts_endpoint: endpoint.clone(),
        region: region.clone(),
        access_key_id: ak,
        secret_access_key: sk,
        session_token: None,
        role_arn: "arn:aws:iam::000000000000:role/qdp-open-readonly".into(),
        role_session_prefix: "qdp-ro".into(),
        s3_endpoint: Some(endpoint),
        path_style_access: true,
    };
    let s3v = Arc::new(S3StsCredentialVendor::new(s3_cfg).expect("s3 vendor"));
    let router_v = Arc::new(SchemeRouterVendor::new().with_s3(s3v));
    let wh = format!("s3://{bucket}/m1-5-{run}");
    let cfg = RestCatalogConfig::new(PREFIX, wh, FLIGHT_EP).with_credential_vendor(router_v);
    let srv = spawn_router(rest_catalog_router(
        IcebergSqlCatalog::new(store.clone(), CATALOG, resolver),
        cfg,
    ))
    .await;
    let http = Client::new();
    let tbl_u = format!(
        "{}/v1/{PREFIX}/namespaces/public/tables/open_tbl",
        srv.base_url
    );
    let (st, _, load_r) = get_json(&http, &tbl_u, Some("vended-credentials")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(load_r["storage-credentials"][0]["prefix"], target_loc);
    let (st, _, ref_r) = get_json(&http, &format!("{tbl_u}/credentials"), None).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ref_r["storage-credentials"][0]["prefix"], target_loc);

    let sc = &load_r["storage-credentials"][0]["config"];
    let vended_s3 = mk_s3(
        sc["s3.endpoint"].as_str().expect("ep"),
        sc["s3.region"].as_str().expect("reg"),
        sc["s3.access-key-id"].as_str().expect("ak"),
        sc["s3.secret-access-key"].as_str().expect("sk"),
        Some(sc["s3.session-token"].as_str().expect("tok")),
    );

    // 目标前缀 GET/LIST 成功；兄弟前缀 open_tbl_extra / 其他表 / 桶根 / PUT / DELETE 全拒绝。
    let p = |k: &str| ObjectPath::from(k);
    let got = vended_s3.get(&p(&data_key)).await.expect("GET");
    assert_eq!(got.bytes().await.expect("b"), data_bytes);
    let t_pfx = p(&format!("{target_pfx}/"));
    let t_list: Vec<_> = vended_s3.list(Some(&t_pfx)).try_collect().await.expect("L");
    assert!(t_list.len() >= 2);
    assert!(vended_s3.get(&p(&sib_key)).await.is_err());
    let s_pfx = p(&format!("{sibling_pfx}/"));
    assert!(
        vended_s3
            .list(Some(&s_pfx))
            .try_collect::<Vec<_>>()
            .await
            .is_err()
    );
    assert!(vended_s3.get(&p(&other_key)).await.is_err());
    assert!(vended_s3.list(None).try_collect::<Vec<_>>().await.is_err());
    let hack = p(&format!("{target_pfx}/data/hack.parquet"));
    assert!(
        vended_s3
            .put(&hack, Bytes::from_static(b"x").into())
            .await
            .is_err()
    );
    assert!(vended_s3.delete(&p(&data_key)).await.is_err());

    for k in [meta_key, data_key, sib_key, other_key] {
        let _ = admin.delete(&ObjectPath::from(k)).await;
    }
    store.close().await;
}

#[derive(Clone, Default)]
struct MockGcsSts {
    fail: Arc<AtomicBool>,
    calls: Arc<AtomicUsize>,
    expires_in: Arc<Mutex<Option<u64>>>,
    req: Arc<Mutex<Option<Value>>>,
}

async fn mock_gcs_sts(
    State(st): State<MockGcsSts>,
    Json(body): Json<Value>,
) -> (AxumStatus, Json<Value>) {
    st.calls.fetch_add(1, Ordering::SeqCst);
    *st.req.lock().expect("lock") = Some(body);
    if st.fail.load(Ordering::SeqCst) {
        return (
            AxumStatus::BAD_GATEWAY,
            Json(json!({ "error": "failed with GCS_BASE_TOKEN_CANARY" })),
        );
    }
    let mut ok = json!({
        "access_token": "mock-tok",
        "issued_token_type": "urn:ietf:params:oauth:token-type:access_token",
        "token_type": "Bearer"
    });
    if let Some(secs) = *st.expires_in.lock().expect("exp") {
        ok["expires_in"] = json!(secs);
    }
    (AxumStatus::OK, Json(ok))
}

#[tokio::test]
async fn gcs_downscoped_cab_and_dangerous_prefix_rejection_contract() {
    assert!(validate_ttl(Duration::ZERO).is_err());
    assert!(validate_ttl(Duration::from_secs(MAX_CREDENTIAL_TTL_SECS + 1)).is_err());
    assert!(validate_ttl(Duration::from_millis(MAX_CREDENTIAL_TTL_SECS * 1000 + 1)).is_err());
    assert_eq!(validate_ttl(Duration::from_secs(600)).expect("600s"), 600);

    let m_s3 = "s3://qdp-bucket/wh/open_tbl/metadata/v1.metadata.json";
    let m_gs = "gs://qdp-bucket/wh/open_tbl/metadata/v1.metadata.json";
    let self_bad = [
        "s3://qdp-bucket/wh/../s",
        "s3://qdp-bucket/wh/%2e%2e/s",
        "s3://qdp-bucket/wh/t*",
        "s3://qdp-bucket/wh/t?",
        "gs://qdp-bucket/wh/t'x",
        "gs://qdp-bucket/wh/t${x}",
    ];
    for bad in self_bad {
        let meta = format!("{bad}/metadata/v1.metadata.json");
        assert!(
            ValidatedTableLocation::parse_and_verify(bad, &meta).is_err(),
            "{bad}"
        );
    }
    let mismatch = [
        ("s3://qdp-bucket", m_s3),
        ("s3://qdp-bucket/", m_s3),
        ("gs://qdp-bucket/", m_gs),
        ("s3://qdp-bucket/wh", m_s3),
        ("s3://qdp-bucket/wh/other_tbl", m_s3),
        ("s3://other-bucket/wh/open_tbl", m_s3),
        ("gs://qdp-bucket/wh/open_tbl", m_s3),
    ];
    for (bad, meta) in mismatch {
        assert!(
            ValidatedTableLocation::parse_and_verify(bad, meta).is_err(),
            "{bad}"
        );
    }

    // 含空格表路径须与 ObjectStoreScheme::parse 一致解码后再拼入策略前缀。
    let spaced = ValidatedTableLocation::parse_and_verify(
        "s3://qdp-bucket/wh/open table",
        "s3://qdp-bucket/wh/open table/metadata/v1.metadata.json",
    )
    .expect("spaced");
    assert_eq!(spaced.prefix(), "wh/open table");

    let mst = MockGcsSts::default();
    *mst.expires_in.lock().expect("exp") = Some(600);
    let sts = spawn_router(
        Router::new()
            .route("/v1/token", post(mock_gcs_sts))
            .with_state(mst.clone()),
    )
    .await;
    let mem = Arc::new(InMemory::new());
    let ok_m = ObjectPath::from("wh/open_gcs/metadata/v1.metadata.json");
    let sp_m = ObjectPath::from("wh/spoofed_gcs/metadata/v1.metadata.json");
    mem.put(
        &ok_m,
        minimal_meta("gs://qdp-open-bucket/wh/open_gcs").into(),
    )
    .await
    .expect("put");
    mem.put(&sp_m, minimal_meta("gs://qdp-open-bucket/wh").into())
        .await
        .expect("put spoof");

    let dir = tempfile::tempdir().expect("dir");
    let db = format!("sqlite://{}", dir.path().join("gcs.db").display());
    let store = CatalogStore::connect(&db).await.expect("sqlite");
    store.run_migrations().await.expect("mig");
    let pub_own = Some((AccessClass::Open, LicenseClass::PublicRedistributable));
    reg_table(
        &store,
        "public",
        "open_gcs",
        "gs://qdp-open-bucket/wh/open_gcs/metadata/v1.metadata.json",
        pub_own,
    )
    .await;
    reg_table(
        &store,
        "public",
        "spoofed_gcs",
        "gs://qdp-open-bucket/wh/spoofed_gcs/metadata/v1.metadata.json",
        pub_own,
    )
    .await;

    let resolver = ObjectStoreResolver::new();
    resolver.register("gs://qdp-open-bucket", mem).expect("reg");
    let gcfg = GcsDownscopedConfig::new(
        format!("{}/v1/token", sts.base_url),
        "GCS_BASE_TOKEN_CANARY",
    );
    assert!(!format!("{gcfg:?}").contains("GCS_BASE_TOKEN_CANARY"));
    let gvendor = Arc::new(GcsDownscopedVendor::new(gcfg).expect("gcs vendor"));
    let cfg = RestCatalogConfig::new(PREFIX, "gs://qdp-open-bucket/wh", FLIGHT_EP)
        .with_credential_vendor(gvendor)
        .with_credential_ttl(Duration::from_secs(600));
    let srv = spawn_router(rest_catalog_router(
        IcebergSqlCatalog::new(store.clone(), CATALOG, resolver),
        cfg,
    ))
    .await;
    let http = Client::new();

    let before_ms = Utc::now().timestamp_millis();
    let ok_u = format!(
        "{}/v1/{PREFIX}/namespaces/public/tables/open_gcs",
        srv.base_url
    );
    let (st, _, body) = get_json(&http, &ok_u, Some("vended-credentials")).await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(body["config"]["gcs.oauth2.token"], "mock-tok");
    assert_eq!(
        body["storage-credentials"][0]["prefix"],
        "gs://qdp-open-bucket/wh/open_gcs"
    );
    let exp_ms: i64 = body["config"]["gcs.oauth2.token-expires-at"]
        .as_str()
        .expect("exp")
        .parse()
        .expect("i64");
    assert!(exp_ms > before_ms && exp_ms <= before_ms + 605_000);

    let sent = mst.req.lock().expect("req").clone().expect("sent");
    assert_eq!(
        sent["grant_type"],
        "urn:ietf:params:oauth:grant-type:token-exchange"
    );
    let cab: Value = serde_json::from_str(sent["options"].as_str().expect("opt")).expect("cab");
    let rule = &cab["accessBoundary"]["accessBoundaryRules"][0];
    assert_eq!(
        rule["availableResource"],
        "//storage.googleapis.com/projects/_/buckets/qdp-open-bucket"
    );
    assert_eq!(
        rule["availablePermissions"],
        json!(["inRole:roles/storage.objectViewer"])
    );
    let expr = rule["availabilityCondition"]["expression"]
        .as_str()
        .expect("expr");
    assert!(expr.contains(
        "resource.name.startsWith('projects/_/buckets/qdp-open-bucket/objects/wh/open_gcs/')"
    ));
    assert!(expr.contains(
        "api.getAttribute('storage.googleapis.com/objectListPrefix', '').startsWith('wh/open_gcs/')"
    ));

    // Confused Deputy 攻击返脱敏 500 且 0 次调用 STS；上游报错 500 绝不泄漏基础令牌。
    let calls_before = mst.calls.load(Ordering::SeqCst);
    let sp_u = format!(
        "{}/v1/{PREFIX}/namespaces/public/tables/spoofed_gcs/credentials",
        srv.base_url
    );
    let (st, _, _) = get_json(&http, &sp_u, None).await;
    assert_eq!(
        (st, mst.calls.load(Ordering::SeqCst)),
        (StatusCode::INTERNAL_SERVER_ERROR, calls_before)
    );

    // 上游返回超期 expires_in(3600 > 600) 或省略 expires_in 且无受信任源过期时间时 fail-closed；
    // 省略 expires_in 且配置了 <= TTL 的受信任源过期时间时放行。
    for bad_exp in [Some(3600), None] {
        *mst.expires_in.lock().expect("exp") = bad_exp;
        let (st, _, _) = get_json(&http, &format!("{ok_u}/credentials"), None).await;
        assert_eq!(st, StatusCode::INTERNAL_SERVER_ERROR, "exp={bad_exp:?}");
    }
    let src_exp = Utc::now() + chrono::Duration::seconds(300);
    let user_cfg = GcsDownscopedConfig::new(format!("{}/v1/token", sts.base_url), "tok")
        .with_subject_token_expires_at(src_exp);
    let user_v = GcsDownscopedVendor::new(user_cfg).expect("user vendor");
    let gs_loc = ValidatedTableLocation::parse_and_verify(
        "gs://qdp-open-bucket/wh/open_gcs",
        "gs://qdp-open-bucket/wh/open_gcs/metadata/v1.metadata.json",
    )
    .expect("gs loc");
    let uv = user_v
        .vend(&CredentialRequest {
            table_ident: "public.open_gcs".into(),
            location: gs_loc,
            ttl: Duration::from_secs(600),
        })
        .await
        .expect("omitted expires_in ok with trusted src_exp");
    assert_eq!(uv.expires_at_ms, Some(src_exp.timestamp_millis()));

    mst.fail.store(true, Ordering::SeqCst);
    let fail_r = http
        .get(format!("{ok_u}/credentials"))
        .send()
        .await
        .expect("fail");
    assert_eq!(fail_r.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let txt = fail_r.text().await.expect("txt");
    assert!(!txt.contains("GCS_BASE_TOKEN_CANARY"));
    let fj: Value = serde_json::from_str(&txt).expect("500 json");
    assert_eq!(fj["error"]["type"], "InternalServerError");
    assert_eq!(fj["error"]["message"], "Catalog backend error.");
    store.close().await;
}
