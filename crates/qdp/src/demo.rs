//! Zero-Docker, pure-lakehouse 3-second demo (`qdp demo`) with zero `apps/*` dependencies.
//!
//! Initializes an embedded SQLite Unity Catalog, `file://` Apache Iceberg v2 5-layer tables
//! (`raw`, `bronze`, `silver`, `gold`, `feature`) populated 100% from the deterministic
//! `qdp-ingest` synthetic cross-asset generator, starts a bounded background real-time stream
//! sealing WAL segments into Iceberg, and serves the lakehouse HTTP API (`/healthz`, `/api/v1/*`,
//! `/iceberg/*`, `/mcp`) with graceful shutdown and automatic temp-dir cleanup.

use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType as DT, Field, Schema as ArrowSchema, TimeUnit};
use chrono::Utc;
use ed25519_dalek::SigningKey;
use object_store::ObjectStoreExt;
use qdp_access::{AccessGateway, FlightServerHandle, GatewayConfig, spawn_flight_server};
use qdp_api::{
    PlatformApiBuilder, PlatformApiConfig, PlatformServerHandle, RouteExtension, RuntimeHealth,
    spawn_platform_server,
};
use qdp_catalog::iceberg::spec::{
    ManifestStatus, NestedField, PrimitiveType, Schema as IceSchema, SortOrder, Type,
};
use qdp_catalog::{
    AccessClass, CatalogDbConfig, CatalogStore, LineageEdge, LineageNode, ObjectStoreResolver,
    StreamTableSpec, TableOwner, WalSegment, encode_wal_segment,
};
use qdp_core::{LicenseClass, SessionKind, TimestampUs};
use qdp_ingest::{
    CorporateActionEvent, CorporateActionKind, DEFAULT_SYNTHETIC_SEED, PERP_BAR_US,
    PlantedSignalBenchmark, SyntheticBar, SyntheticConfig, SyntheticMarketDataset,
    SyntheticStreamCursor, generate_synthetic_market,
};
use qdp_lake::{
    CommitOp, ExpireSnapshotsOptions, LakeCommitter, LakeError, LakeMaintainer,
    ParquetWriteOptions, RemoveOrphanFilesOptions, RewriteManifestsOptions, SqlLakeCommitter,
    StreamWalCompactor, WriterRole, arrow_schema, create_stream_table, manifest_entries,
    manifest_files, write_data_file,
};
use qdp_query::{QueryEngine, QueryEngineConfig};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::RuntimeError;

pub const DEMO_CATALOG_NAME: &str = "qdp";
pub const DEMO_BEARER_TOKEN: &str = "qdp-demo-bearer";
pub const DEMO_PRINCIPAL: &str = "demo-researcher";
pub const DEMO_WORKSPACE_ID: Uuid = Uuid::from_u128(0x0195_d300_0000_7000_8000_0000_0000_0042);
pub const DEMO_SUBDIR: &str = ".qdp-demo-data";
pub const DEMO_OWNER_FILE: &str = ".qdp-demo-owner.json";
const DEMO_OWNER_TAG: &str = "qdp-synthetic-demo-v1";

pub const TABLE_RAW_PERP_TICKS: &str = "raw.synthetic_perp_ticks";
pub const TABLE_BRONZE_CORP_ACTIONS: &str = "bronze.synthetic_corporate_actions";
pub const TABLE_SILVER_PERP_BARS: &str = "silver.synthetic_perp_bars_8h";
pub const TABLE_GOLD_EQUITY_BARS: &str = "gold.synthetic_equity_bars_1d";
pub const TABLE_FEATURE_PLANTED_SIGNALS: &str = "feature.synthetic_planted_signals";

pub const DEMO_FIVE_LAYER_TABLES: [&str; 5] = [
    TABLE_RAW_PERP_TICKS,
    TABLE_BRONZE_CORP_ACTIONS,
    TABLE_SILVER_PERP_BARS,
    TABLE_GOLD_EQUITY_BARS,
    TABLE_FEATURE_PLANTED_SIGNALS,
];

/// Configuration for `qdp demo` (and the lakehouse base of `apps/qdp-demo`).
#[derive(Debug, Clone)]
pub struct DemoConfig {
    pub data_dir: Option<PathBuf>,
    pub bind: SocketAddr,
    pub seed: u64,
    pub once: bool,
    pub reset: bool,
    pub stream_interval: Duration,
    pub max_stream_ticks: u64,
    /// Grace period before expiring superseded snapshots and deleting unreferenced files
    /// (defaults to 300s to protect unexpired `AccessGateway` Flight SQL query tickets).
    pub orphan_grace: Duration,
}

impl Default for DemoConfig {
    fn default() -> Self {
        Self {
            data_dir: None,
            bind: ([127, 0, 0, 1], 8080).into(),
            seed: DEFAULT_SYNTHETIC_SEED,
            once: false,
            reset: false,
            stream_interval: Duration::from_secs(1),
            max_stream_ticks: 240,
            orphan_grace: Duration::from_secs(300),
        }
    }
}

/// CLI parse result for `qdp demo`.
#[derive(Debug)]
pub enum DemoCliAction {
    Run(DemoConfig),
    PrintAndExit(String),
}

impl DemoConfig {
    /// Parses CLI arguments after `demo` (external boundary validation).
    pub fn from_args<I, S>(args: I) -> Result<DemoCliAction, RuntimeError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut cfg = Self::default();
        let mut it = args.into_iter().map(|s| s.as_ref().to_owned());
        while let Some(arg) = it.next() {
            match arg.as_str() {
                "--help" | "-h" => {
                    return Ok(DemoCliAction::PrintAndExit(
                        "qdp demo [--data-dir <PATH>] [--bind <ADDR>] [--seed <U64>] [--once] [--reset]"
                            .into(),
                    ));
                }
                "--once" => cfg.once = true,
                "--reset" => cfg.reset = true,
                _ => {
                    let (fl, val) = match arg.split_once('=') {
                        Some((k, v)) => (k.to_owned(), v.to_owned()),
                        None => {
                            let v = it.next().ok_or_else(|| {
                                RuntimeError::InvalidCli(format!("missing value for `{arg}`"))
                            })?;
                            (arg, v)
                        }
                    };
                    match fl.as_str() {
                        "--data-dir" => {
                            if val.trim().is_empty() {
                                return Err(RuntimeError::InvalidCli(
                                    "--data-dir must not be empty".into(),
                                ));
                            }
                            cfg.data_dir = Some(PathBuf::from(val));
                        }
                        "--bind" => {
                            cfg.bind = val.parse().map_err(|_| {
                                RuntimeError::InvalidCli(format!("bad --bind `{val}`"))
                            })?;
                        }
                        "--seed" => {
                            cfg.seed = val.parse().map_err(|_| {
                                RuntimeError::InvalidCli(format!("bad --seed `{val}`"))
                            })?;
                        }
                        _ => {
                            return Err(RuntimeError::InvalidCli(format!(
                                "unknown demo flag `{fl}`"
                            )));
                        }
                    }
                }
            }
        }
        Ok(DemoCliAction::Run(cfg))
    }
}

/// Summary of an initialized 5-layer synthetic demo lakehouse.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DemoLakehouseSummary {
    pub seed: u64,
    pub catalog_name: String,
    pub warehouse_uri: String,
    pub tables: Vec<String>,
    pub perp_bar_rows: usize,
    pub equity_bar_rows: usize,
    pub corporate_action_rows: usize,
    pub decoy_signal_count: usize,
    pub holdout_cutoff_us: i64,
    pub bootstrap_ms: u64,
}

/// Bootstrapped SQLite Unity Catalog + `file://` Iceberg v2 5-layer lakehouse.
///
/// Reused directly by both pure-lakehouse `qdp demo` and full-suite `apps/qdp-demo`.
pub struct DemoLakehouse {
    pub config: DemoConfig,
    pub data_dir: PathBuf,
    pub warehouse_uri: String,
    pub store: CatalogStore,
    pub resolver: ObjectStoreResolver,
    pub gateway: AccessGateway,
    pub health: RuntimeHealth,
    pub signing_key: SigningKey,
    pub summary: DemoLakehouseSummary,
    pub benchmark: PlantedSignalBenchmark,
    pub stream_cursor: SyntheticStreamCursor,
    pub ticks_emitted: Arc<AtomicU64>,
    next_wal_seq: i64,
    _temp_dir: Option<TempDir>,
}

impl DemoLakehouse {
    /// Initializes (or reopens an already-initialized persistent) SQLite catalog,
    /// 5-layer Iceberg v2 tables, lineage graph, and AccessGateway.
    pub async fn bootstrap(cfg: DemoConfig) -> Result<Self, RuntimeError> {
        let t0 = Instant::now();
        let (data_dir, temp_dir) = prepare_data_dir(&cfg)?;
        let wh_dir = data_dir.join("warehouse");
        let spill_dir = data_dir.join("spill");
        std::fs::create_dir_all(&wh_dir)?;
        std::fs::create_dir_all(&spill_dir)?;
        let wh_canon = wh_dir.canonicalize()?;
        let warehouse_uri = format!("file://{}", wh_canon.display());
        let db_path = data_dir.join("catalog.db");
        let catalog_url = format!("sqlite://{}?mode=rwc", db_path.display());

        let pool = CatalogDbConfig::new(&catalog_url).connect().await?;
        let store = CatalogStore::from_pool(pool);
        store.run_migrations().await?;

        let resolver = ObjectStoreResolver::new();
        let committer =
            SqlLakeCommitter::from_pool(store.pool().clone(), DEMO_CATALOG_NAME, &warehouse_uri);

        // Generate 100% deterministic 2-year cross-asset dataset (0 bytes external data).
        let syn_cfg = SyntheticConfig::with_seed(cfg.seed);
        let dataset = generate_synthetic_market(&syn_cfg);
        let holdout_cutoff_us = compute_holdout_cutoff(&dataset);

        // Reopen existing persistent catalog only when initialization completed cleanly
        // (`.qdp-demo-seed` marker matches `cfg.seed` AND all 5 demo tables exist).
        let seed_file = data_dir.join(".qdp-demo-seed");
        let mut ticks_init: u64 = 1;
        let mut next_wal_seq: i64 = 2;
        if let Ok((_, raw_meta)) = committer.load_table(TABLE_RAW_PERP_TICKS).await {
            let persisted_seed = std::fs::read_to_string(&seed_file)
                .ok()
                .and_then(|s| s.trim().parse::<u64>().ok());
            let mut all_five_present = true;
            for fqn in DEMO_FIVE_LAYER_TABLES {
                if committer.load_table(fqn).await.is_err() {
                    all_five_present = false;
                    break;
                }
            }
            match persisted_seed {
                Some(s) if s == cfg.seed && all_five_present => {}
                Some(s) if s != cfg.seed => {
                    store.close().await;
                    return Err(RuntimeError::InvalidCli(format!(
                        "existing --data-dir was initialized with seed {s}, got {} (pass --reset to reinitialize)",
                        cfg.seed
                    )));
                }
                _ => {
                    store.close().await;
                    return Err(RuntimeError::InvalidCli(
                        "incomplete demo initialization detected in --data-dir (pass --reset to reinitialize)"
                            .into(),
                    ));
                }
            }
            let hw =
                qdp_catalog::wal_high_watermark(raw_meta.current_snapshot().map(|s| s.as_ref()));
            let pending = store
                .wal_segments_after(TABLE_RAW_PERP_TICKS, hw, Some(1024))
                .await?;
            let max_seq = pending.iter().map(|s| s.seq).max().unwrap_or(hw).max(1);
            ticks_init = max_seq as u64;
            next_wal_seq = max_seq + 1;
        } else {
            seed_five_layer_tables(&store, &committer, &resolver, &warehouse_uri, &dataset).await?;
            seed_lineage_graph(&store).await?;
            std::fs::write(&seed_file, cfg.seed.to_string())?;
        }

        let (signing_key, ticket_mac_key) = deterministic_demo_keys(cfg.seed);
        let engine = QueryEngine::try_new(
            QueryEngineConfig::with_spill_dir(&spill_dir),
            resolver.clone(),
        )?;
        let mut gcfg = GatewayConfig::new(DEMO_CATALOG_NAME, signing_key.clone(), ticket_mac_key)
            .with_basic_credential("demo", "demo", DEMO_PRINCIPAL, DEMO_BEARER_TOKEN);
        gcfg.holdout_cutoff_us = Some(holdout_cutoff_us);
        let gateway = AccessGateway::new(store.clone(), engine, gcfg);

        let health = RuntimeHealth::default();
        health.set_role("serve", true, true);
        health.set_role("ingest", true, true);
        health.set_role("query", true, true);

        let summary = DemoLakehouseSummary {
            seed: cfg.seed,
            catalog_name: DEMO_CATALOG_NAME.into(),
            warehouse_uri: warehouse_uri.clone(),
            tables: DEMO_FIVE_LAYER_TABLES.iter().map(|s| (*s).into()).collect(),
            perp_bar_rows: dataset.perp_bars.len(),
            equity_bar_rows: dataset.equity_bars.len(),
            corporate_action_rows: dataset.corporate_actions.len(),
            decoy_signal_count: dataset.benchmark.decoy_signals.len(),
            holdout_cutoff_us,
            bootstrap_ms: t0.elapsed().as_millis() as u64,
        };

        // Drop large historical vectors now that Parquet files are persisted to keep idle RSS low.
        let benchmark = dataset.benchmark;
        let mut stream_cursor = dataset.stream_cursor;
        for _ in 1..ticks_init {
            let _ = stream_cursor.next_perp_tick();
        }

        Ok(Self {
            config: cfg,
            data_dir,
            warehouse_uri,
            store,
            resolver,
            gateway,
            health,
            signing_key,
            summary,
            benchmark,
            stream_cursor,
            ticks_emitted: Arc::new(AtomicU64::new(ticks_init)),
            next_wal_seq,
            _temp_dir: temp_dir,
        })
    }

    /// Spawns the bounded background real-time synthetic stream task sealing WAL segments into Iceberg.
    pub fn spawn_stream_task(&mut self, cancel: CancellationToken) -> JoinHandle<()> {
        let store = self.store.clone();
        let resolver = self.resolver.clone();
        let wh = self.warehouse_uri.clone();
        let health = self.health.clone();
        let ticks_emitted = self.ticks_emitted.clone();
        let interval = self.config.stream_interval;
        let max_ticks = self.config.max_stream_ticks;
        let orphan_grace = self.config.orphan_grace;
        let mut cursor = self.stream_cursor.clone();
        let mut wal_seq = self.next_wal_seq;

        tokio::spawn(async move {
            let committer =
                SqlLakeCommitter::from_pool(store.pool().clone(), DEMO_CATALOG_NAME, &wh);
            let compactor = StreamWalCompactor::new(committer, WriterRole::Ingest);
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // Skip immediate first tick since bootstrap already committed tick #1.
            ticker.tick().await;

            loop {
                tokio::select! {
                    () = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let bars = cursor.next_perp_tick();
                        let seq = wal_seq;
                        wal_seq += 1;
                        match write_and_compact_stream_tick(
                            &store,
                            &resolver,
                            &compactor,
                            &wh,
                            seq,
                            &bars,
                        )
                        .await
                        {
                            Ok(()) => {
                                match prune_stream_window(
                                    &store,
                                    &resolver,
                                    &wh,
                                    max_ticks.max(1) as usize,
                                    orphan_grace,
                                )
                                .await
                                {
                                    Ok(_) => health.set_role("ingest", true, true),
                                    Err(err) => health.set_role_with_note(
                                        "ingest",
                                        true,
                                        false,
                                        Some(format!("window maintenance failed: {err}")),
                                    ),
                                }
                                ticks_emitted.fetch_add(1, Ordering::Relaxed);
                            }
                            Err(err) => health.set_role_with_note(
                                "ingest",
                                true,
                                false,
                                Some(format!("stream tick failed: {err}")),
                            ),
                        }
                    }
                }
            }
        })
    }

    pub fn ticks_emitted(&self) -> u64 {
        self.ticks_emitted.load(Ordering::Relaxed)
    }
}

/// Running pure-lakehouse `qdp demo` runtime (zero `apps/*` dependencies).
pub struct DemoRuntime {
    pub lakehouse: DemoLakehouse,
    pub server: PlatformServerHandle,
    pub flight: FlightServerHandle,
    stream_task: JoinHandle<()>,
    cancel: CancellationToken,
}

impl DemoRuntime {
    pub async fn start(
        cfg: DemoConfig,
        extensions: Vec<Arc<dyn RouteExtension>>,
        cancel: CancellationToken,
    ) -> Result<Self, RuntimeError> {
        let mut lakehouse = DemoLakehouse::bootstrap(cfg).await?;
        let flight = spawn_flight_server(
            lakehouse.gateway.clone(),
            SocketAddr::new(lakehouse.config.bind.ip(), 0),
        )
        .await?;
        let mut api_cfg = PlatformApiConfig::new(
            DEMO_CATALOG_NAME,
            &lakehouse.warehouse_uri,
            flight.flight_uri(),
        );
        api_cfg.default_workspace_id = DEMO_WORKSPACE_ID;
        api_cfg.research_holdout_cutoff_us = Some(lakehouse.summary.holdout_cutoff_us);

        let mut builder = PlatformApiBuilder::new(
            lakehouse.store.clone(),
            lakehouse.resolver.clone(),
            lakehouse.gateway.clone(),
            api_cfg,
        )
        .with_health(lakehouse.health.clone());
        for ext in extensions {
            builder = builder.with_extension(ext);
        }
        let router = builder.build()?;
        let server =
            match spawn_platform_server(router, lakehouse.config.bind, cancel.clone()).await {
                Ok(srv) => srv,
                Err(err) => {
                    flight.shutdown().await;
                    lakehouse.store.close().await;
                    return Err(err.into());
                }
            };
        let stream_task = lakehouse.spawn_stream_task(cancel.clone());
        Ok(Self {
            lakehouse,
            server,
            flight,
            stream_task,
            cancel,
        })
    }

    pub fn base_url(&self) -> String {
        self.server.base_url()
    }

    pub fn addr(&self) -> SocketAddr {
        self.server.addr
    }

    pub fn flight_addr(&self) -> SocketAddr {
        self.flight.addr
    }

    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        self.flight.trigger_shutdown();
        self.server.shutdown().await;
        self.flight.shutdown().await;
        let _ = self.stream_task.await;
        self.lakehouse.store.close().await;
    }
}

/// CLI entrypoint for `qdp demo ...`.
pub async fn cli_main(args: &[String]) -> ExitCode {
    let cfg = match DemoConfig::from_args(args) {
        Ok(DemoCliAction::PrintAndExit(msg)) => {
            println!("{msg}");
            return ExitCode::SUCCESS;
        }
        Ok(DemoCliAction::Run(cfg)) => cfg,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let once = cfg.once;
    let t0 = Instant::now();
    let cancel = CancellationToken::new();
    let rt = match DemoRuntime::start(cfg, Vec::new(), cancel.clone()).await {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("demo startup failed: {err}");
            return ExitCode::FAILURE;
        }
    };
    let ready_ms = t0.elapsed().as_millis();
    let rss_mb = current_rss_bytes().map_or(0.0, |b| (b as f64) / (1024.0 * 1024.0));
    println!(
        "qdp demo ready in {ready_ms} ms | url={} | tables={} | rss={rss_mb:.1} MB",
        rt.base_url(),
        rt.lakehouse.summary.tables.len(),
    );
    if once {
        rt.shutdown().await;
        return ExitCode::SUCCESS;
    }
    wait_shutdown_signal().await;
    rt.shutdown().await;
    ExitCode::SUCCESS
}

/// Measures current process Resident Set Size (RSS) in bytes using 100% safe Rust (no `unsafe`).
pub fn current_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            for line in status.lines() {
                if let Some(rest) = line.strip_prefix("VmRSS:") {
                    let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
                    return Some(kb * 1024);
                }
            }
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        let pid = std::process::id().to_string();
        let out = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &pid])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let kb: u64 = String::from_utf8(out.stdout).ok()?.trim().parse().ok()?;
        Some(kb * 1024)
    }
}

fn prepare_data_dir(cfg: &DemoConfig) -> Result<(PathBuf, Option<TempDir>), RuntimeError> {
    if let Some(root) = &cfg.data_dir {
        if root.exists() && !root.is_dir() {
            return Err(RuntimeError::InvalidCli(format!(
                "--data-dir `{}` exists and is not a directory",
                root.display()
            )));
        }
        std::fs::create_dir_all(root)?;
        let owned = root.join(DEMO_SUBDIR);
        let owner_marker = owned.join(DEMO_OWNER_FILE);
        if owned.exists() {
            let valid_owner = std::fs::read_to_string(&owner_marker)
                .ok()
                .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
                .and_then(|v| v.get("owner").and_then(|o| o.as_str()).map(str::to_owned))
                .is_some_and(|tag| tag == DEMO_OWNER_TAG);
            if !valid_owner {
                return Err(RuntimeError::InvalidCli(format!(
                    "refusing to adopt or reset existing `{}` without valid `{DEMO_OWNER_FILE}` ownership marker",
                    owned.display()
                )));
            }
            if cfg.reset {
                std::fs::remove_dir_all(&owned)?;
            }
        }
        let created_fresh = !owned.exists();
        std::fs::create_dir_all(&owned)?;
        let probe = owned.join(".qdp-write-probe");
        std::fs::write(&probe, b"ok")?;
        let _ = std::fs::remove_file(&probe);
        if created_fresh {
            std::fs::write(
                &owner_marker,
                serde_json::to_vec(&json!({ "owner": DEMO_OWNER_TAG, "seed": cfg.seed }))
                    .unwrap_or_default(),
            )?;
        }
        Ok((owned, None))
    } else {
        let tmp = TempDir::new()?;
        let owned = tmp.path().join(DEMO_SUBDIR);
        std::fs::create_dir_all(&owned)?;
        std::fs::write(
            owned.join(DEMO_OWNER_FILE),
            serde_json::to_vec(&json!({ "owner": DEMO_OWNER_TAG, "seed": cfg.seed }))
                .unwrap_or_default(),
        )?;
        Ok((owned, Some(tmp)))
    }
}

/// Enforces a bounded sliding window over both WAL segments and the `raw.synthetic_perp_ticks`
/// Iceberg v2 table: drops oldest live Parquet files beyond `max_window`, compacts manifests,
/// expires superseded snapshots/metadata log entries, and removes unreferenced orphan files.
async fn prune_stream_window(
    store: &CatalogStore,
    resolver: &ObjectStoreResolver,
    warehouse_uri: &str,
    max_window: usize,
    orphan_grace: Duration,
) -> Result<usize, RuntimeError> {
    // 1. Prune compacted WAL objects and SQLite index rows beyond `max_window`.
    let cands = store
        .wal_gc_candidates(TABLE_RAW_PERP_TICKS, i64::MAX)
        .await?;
    let total_retained = cands.len() + 1;
    let to_drop = total_retained.saturating_sub(max_window);
    let mut dropped = 0usize;
    for seg in cands.into_iter().take(to_drop) {
        let (os, path) = resolver
            .resolve(&seg.uri)
            .map_err(|e| RuntimeError::RoleFailed {
                role: "ingest".into(),
                detail: format!("wal gc resolve `{}` failed: {e}", seg.uri),
            })?;
        if let Err(err) = os.delete(&path).await
            && !matches!(err, object_store::Error::NotFound { .. })
        {
            return Err(RuntimeError::RoleFailed {
                role: "ingest".into(),
                detail: format!("wal gc delete `{}` failed: {err}", seg.uri),
            });
        }
        store
            .delete_wal_segment(TABLE_RAW_PERP_TICKS, seg.seq)
            .await?;
        dropped += 1;
    }

    // 2. Slide live Parquet data files in `raw.synthetic_perp_ticks` to `<= max_window`.
    let committer =
        SqlLakeCommitter::from_pool(store.pool().clone(), DEMO_CATALOG_NAME, warehouse_uri);
    let (_, meta) = committer
        .load_table(TABLE_RAW_PERP_TICKS)
        .await
        .map_err(lake_err)?;
    if let Some(snap) = meta.current_snapshot() {
        let manifests = manifest_files(committer.file_io(), snap)
            .await
            .map_err(lake_err)?;
        let mut live_files: Vec<(i64, String)> = Vec::new();
        for m in &manifests {
            let entries = manifest_entries(committer.file_io(), m)
                .await
                .map_err(lake_err)?;
            for e in entries {
                if e.status() != ManifestStatus::Deleted {
                    let seq = e.sequence_number().unwrap_or(m.sequence_number);
                    live_files.push((seq, e.data_file().file_path().to_owned()));
                }
            }
        }
        live_files.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        if live_files.len() > max_window {
            let excess = live_files.len() - max_window;
            let files_to_delete: Vec<String> = live_files
                .into_iter()
                .take(excess)
                .map(|(_, p)| p)
                .collect();
            committer
                .commit(
                    WriterRole::Ingest,
                    TABLE_RAW_PERP_TICKS,
                    CommitOp::ReplaceFiles {
                        branch: "main".into(),
                        files_to_delete,
                        files_to_add: Vec::new(),
                    },
                )
                .await
                .map_err(lake_err)?;
        }
    }

    // 3. Compact manifests, expire superseded snapshots/metadata past `orphan_grace`, and GC
    //    unreferenced orphan files older than `orphan_grace` (protecting unexpired query tickets).
    let maint = LakeMaintainer::new(committer);
    maint
        .rewrite_manifests(
            WriterRole::Ingest,
            TABLE_RAW_PERP_TICKS,
            &RewriteManifestsOptions {
                min_manifests_to_rewrite: 2,
                ..Default::default()
            },
        )
        .await
        .map_err(lake_err)?;
    let expire_now_ms = orphan_grace.is_zero().then_some(i64::MAX);
    maint
        .expire_snapshots(
            WriterRole::Ingest,
            TABLE_RAW_PERP_TICKS,
            &ExpireSnapshotsOptions {
                max_snapshot_age_ms: orphan_grace.as_millis() as i64,
                min_snapshots_to_keep: 1,
                previous_versions_max: Some(1),
                now_ms: expire_now_ms,
                ..Default::default()
            },
        )
        .await
        .map_err(lake_err)?;
    let gc_now = orphan_grace
        .is_zero()
        .then(|| Utc::now() + chrono::Duration::seconds(60));
    maint
        .remove_orphan_files(
            WriterRole::Ingest,
            TABLE_RAW_PERP_TICKS,
            &RemoveOrphanFilesOptions {
                older_than: orphan_grace,
                dry_run: false,
                allow_short_retention: true,
                now: gc_now,
            },
        )
        .await
        .map_err(lake_err)?;
    Ok(dropped)
}

fn deterministic_demo_keys(seed: u64) -> (SigningKey, [u8; 32]) {
    let mut h1 = Sha256::new();
    h1.update(b"qdp.demo.signing_key.v1:");
    h1.update(seed.to_le_bytes());
    let sk_bytes: [u8; 32] = h1.finalize().into();

    let mut h2 = Sha256::new();
    h2.update(b"qdp.demo.ticket_mac.v1:");
    h2.update(seed.to_le_bytes());
    let mac_bytes: [u8; 32] = h2.finalize().into();

    (SigningKey::from_bytes(&sk_bytes), mac_bytes)
}

fn compute_holdout_cutoff(ds: &SyntheticMarketDataset) -> i64 {
    let n = ds.benchmark.bar_timestamps_us.len();
    if n == 0 {
        return TimestampUs::from_datetime_utc(Utc::now()).0;
    }
    // Reserve the final 15% of history as physical holdout.
    let idx = (n * 85) / 100;
    ds.benchmark.bar_timestamps_us[idx.min(n - 1)]
}

async fn seed_five_layer_tables(
    store: &CatalogStore,
    comm: &SqlLakeCommitter,
    resolver: &ObjectStoreResolver,
    warehouse_uri: &str,
    ds: &SyntheticMarketDataset,
) -> Result<(), RuntimeError> {
    // 1. Layer 1 (`raw`): stream table with WAL compaction.
    let raw_spec = raw_stream_spec();
    register_owner(
        store,
        TABLE_RAW_PERP_TICKS,
        "qdp-ingest",
        AccessClass::Open,
        "available_at_us",
    )
    .await?;
    create_stream_table(
        comm,
        WriterRole::Ingest,
        TABLE_RAW_PERP_TICKS,
        &raw_stream_arrow_schema(),
        &raw_spec,
    )
    .await
    .map_err(lake_err)?;
    let compactor = StreamWalCompactor::new(comm.clone(), WriterRole::Ingest);
    let initial_tick: Vec<SyntheticBar> = ds.perp_bars.iter().rev().take(6).cloned().collect();
    write_and_compact_stream_tick(store, resolver, &compactor, warehouse_uri, 1, &initial_tick)
        .await?;

    // 2-5. Layers 2..5 (`bronze`, `silver`, `gold`, `feature`).
    let s2 = corp_action_iceberg_schema().map_err(lake_err)?;
    let b2 = corp_actions_to_batch(&s2, &ds.corporate_actions)?;
    seed_static_table(
        store,
        comm,
        TABLE_BRONZE_CORP_ACTIONS,
        AccessClass::Open,
        s2,
        b2,
    )
    .await?;

    let s3 = perp_bars_iceberg_schema().map_err(lake_err)?;
    let b3 = perp_bars_to_batch(&s3, &ds.perp_bars)?;
    seed_static_table(
        store,
        comm,
        TABLE_SILVER_PERP_BARS,
        AccessClass::Metered,
        s3,
        b3,
    )
    .await?;

    let s4 = equity_bars_iceberg_schema().map_err(lake_err)?;
    let b4 = equity_bars_to_batch(&s4, &ds.equity_bars)?;
    seed_static_table(
        store,
        comm,
        TABLE_GOLD_EQUITY_BARS,
        AccessClass::Metered,
        s4,
        b4,
    )
    .await?;

    let s5 = planted_signals_iceberg_schema().map_err(lake_err)?;
    let b5 = planted_signals_to_batch(&s5, &ds.benchmark)?;
    seed_static_table(
        store,
        comm,
        TABLE_FEATURE_PLANTED_SIGNALS,
        AccessClass::Open,
        s5,
        b5,
    )
    .await?;

    Ok(())
}

async fn seed_static_table(
    store: &CatalogStore,
    comm: &SqlLakeCommitter,
    table_fqn: &str,
    access: AccessClass,
    schema: IceSchema,
    batch: RecordBatch,
) -> Result<(), RuntimeError> {
    register_owner(store, table_fqn, "qdp-worker", access, "available_at").await?;
    create_and_append_table(comm, WriterRole::Worker, table_fqn, schema, batch).await
}

async fn seed_lineage_graph(store: &CatalogStore) -> Result<(), RuntimeError> {
    let n = LineageNode::new;
    let edges = [
        (
            n("connector", "synthetic-generator"),
            n("table", TABLE_RAW_PERP_TICKS),
            "generates",
        ),
        (
            n("connector", "synthetic-generator"),
            n("table", TABLE_BRONZE_CORP_ACTIONS),
            "generates",
        ),
        (
            n("table", TABLE_RAW_PERP_TICKS),
            n("table", TABLE_SILVER_PERP_BARS),
            "normalizes",
        ),
        (
            n("table", TABLE_BRONZE_CORP_ACTIONS),
            n("table", TABLE_GOLD_EQUITY_BARS),
            "adjusts",
        ),
        (
            n("table", TABLE_SILVER_PERP_BARS),
            n("table", TABLE_FEATURE_PLANTED_SIGNALS),
            "derives",
        ),
        (
            n("table", TABLE_GOLD_EQUITY_BARS),
            n("table", TABLE_FEATURE_PLANTED_SIGNALS),
            "derives",
        ),
    ];
    for (src, dst, relation) in edges {
        store
            .record_lineage_edge(&LineageEdge {
                workspace_id: DEMO_WORKSPACE_ID,
                src,
                dst,
                relation: relation.into(),
                run_id: Some("demo-bootstrap".into()),
                metadata_json: json!({ "source": "qdp-demo" }),
            })
            .await?;
    }
    Ok(())
}

async fn register_owner(
    store: &CatalogStore,
    table_fqn: &str,
    owner: &str,
    access_class: AccessClass,
    pit_time_col: &str,
) -> Result<(), RuntimeError> {
    store
        .register_table_owner(&TableOwner {
            table_fqn: table_fqn.into(),
            table_owner: owner.into(),
            access_class,
            pit_time_col: pit_time_col.into(),
            license_class: LicenseClass::SyntheticPublic,
        })
        .await?;
    Ok(())
}

async fn create_and_append_table(
    comm: &SqlLakeCommitter,
    role: WriterRole,
    table_fqn: &str,
    schema: IceSchema,
    batch: RecordBatch,
) -> Result<(), RuntimeError> {
    comm.create_table_with_sort_order(
        role,
        table_fqn,
        schema,
        &[],
        SortOrder::unsorted_order(),
        BTreeMap::new(),
    )
    .await
    .map_err(lake_err)?;
    let (_, meta) = comm.load_table(table_fqn).await.map_err(lake_err)?;
    let data_file = write_data_file(&meta, &batch, &ParquetWriteOptions::default())
        .await
        .map_err(lake_err)?;
    comm.commit(
        role,
        table_fqn,
        CommitOp::FastAppend {
            branch: "main".into(),
            added_files: vec![data_file],
            properties_patch: BTreeMap::new(),
        },
    )
    .await
    .map_err(lake_err)?;
    Ok(())
}

fn raw_stream_spec() -> StreamTableSpec {
    StreamTableSpec {
        primary_key: vec!["symbol".into(), "event_time_us".into()],
        revision_col: "revision_seq".into(),
        event_time_col: "event_time_us".into(),
        available_at_col: "available_at_us".into(),
    }
}

async fn write_and_compact_stream_tick(
    store: &CatalogStore,
    resolver: &ObjectStoreResolver,
    compactor: &StreamWalCompactor,
    warehouse_uri: &str,
    wal_seq: i64,
    bars: &[SyntheticBar],
) -> Result<(), RuntimeError> {
    if bars.is_empty() {
        return Ok(());
    }
    let batch = raw_stream_batch(bars)?;
    let spec = raw_stream_spec();
    let encoded = encode_wal_segment(&[batch], &spec).map_err(|e| RuntimeError::RoleFailed {
        role: "ingest".into(),
        detail: format!("wal encode failed: {e}"),
    })?;
    let wal_uri = format!("{warehouse_uri}/wal/raw_synthetic_perp_ticks/seg_{wal_seq:08}.ipc");
    let (os, path) = resolver
        .resolve(&wal_uri)
        .map_err(|e| RuntimeError::RoleFailed {
            role: "ingest".into(),
            detail: format!("wal uri resolve failed: {e}"),
        })?;
    let byte_size = encoded.bytes.len() as i64;
    os.put(&path, encoded.bytes.into())
        .await
        .map_err(|e| RuntimeError::RoleFailed {
            role: "ingest".into(),
            detail: format!("wal put failed: {e}"),
        })?;
    let now_us = TimestampUs::from_datetime_utc(Utc::now()).0;
    store
        .register_wal_segment(&WalSegment {
            table_fqn: TABLE_RAW_PERP_TICKS.into(),
            shard: 0,
            seq: wal_seq,
            uri: wal_uri,
            row_count: encoded.row_count,
            byte_size,
            sha256: encoded.sha256,
            idempotency_key: format!("demo-wal-{wal_seq:08}"),
            event_time_us: encoded.event_time_us,
            available_at_us: encoded.available_at_us,
            compacted: false,
            committed_snapshot_id: None,
            compacted_at_us: None,
        })
        .await?;
    compactor
        .compact_once(TABLE_RAW_PERP_TICKS, now_us)
        .await
        .map_err(lake_err)?;
    Ok(())
}

fn ice_schema(cols: &[(&str, PrimitiveType)]) -> Result<IceSchema, LakeError> {
    let fields = cols.iter().enumerate().map(|(idx, (n, t))| {
        Arc::new(NestedField::optional(
            (idx + 1) as i32,
            *n,
            Type::Primitive(t.clone()),
        ))
    });
    Ok(IceSchema::builder().with_fields(fields).build()?)
}

fn ts_col(vals: impl Iterator<Item = i64>, tz: &str) -> ArrayRef {
    Arc::new(TimestampMicrosecondArray::from_iter_values(vals).with_timezone(tz))
}
fn i64_col(vals: impl Iterator<Item = i64>) -> ArrayRef {
    Arc::new(Int64Array::from_iter_values(vals))
}
fn f64_col(vals: impl Iterator<Item = f64>) -> ArrayRef {
    Arc::new(Float64Array::from_iter_values(vals))
}
fn str_col<'a>(vals: impl Iterator<Item = &'a str>) -> ArrayRef {
    Arc::new(StringArray::from_iter_values(vals))
}

fn raw_stream_arrow_schema() -> ArrowSchema {
    let ts_dt = DT::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    ArrowSchema::new(vec![
        Field::new("symbol", DT::Utf8, false),
        Field::new("event_time_us", ts_dt.clone(), false),
        Field::new("available_at_us", ts_dt, false),
        Field::new("revision_seq", DT::Int64, false),
        Field::new("close", DT::Float64, false),
        Field::new("mark_close", DT::Float64, false),
        Field::new("funding_rate", DT::Float64, false),
    ])
}

fn raw_stream_batch(bars: &[SyntheticBar]) -> Result<RecordBatch, RuntimeError> {
    RecordBatch::try_new(
        Arc::new(raw_stream_arrow_schema()),
        vec![
            str_col(bars.iter().map(|b| b.symbol.as_str())),
            ts_col(bars.iter().map(|b| b.timestamp_us), "UTC"),
            ts_col(bars.iter().map(|b| b.available_at_us), "UTC"),
            i64_col(std::iter::repeat_n(1i64, bars.len())),
            f64_col(bars.iter().map(|b| b.close)),
            f64_col(bars.iter().map(|b| b.mark_close)),
            f64_col(bars.iter().map(|b| b.funding_rate)),
        ],
    )
    .map_err(arrow_err)
}

fn perp_bars_iceberg_schema() -> Result<IceSchema, LakeError> {
    use PrimitiveType::{Double as D, Long as L, String as S, Timestamptz as T};
    ice_schema(&[
        ("id", L),
        ("instrument_id", L),
        ("symbol", S),
        ("available_at", T),
        ("timestamp_us", T),
        ("open_time_us", T),
        ("close_time_us", T),
        ("open", D),
        ("high", D),
        ("low", D),
        ("close", D),
        ("volume", D),
        ("mark_close", D),
        ("mark_high", D),
        ("mark_low", D),
        ("funding_rate", D),
    ])
}

fn perp_symbol_instrument_id(symbol: &str) -> i64 {
    match symbol {
        "SYN-BTC-PERP" => 1,
        "SYN-ETH-PERP" => 2,
        "SYN-SOL-PERP" => 3,
        "SYN-AVAX-PERP" => 4,
        "SYN-ARB-PERP" => 5,
        "SYN-LINK-PERP" => 6,
        _ => 99,
    }
}

fn perp_bars_to_batch(
    schema: &IceSchema,
    bars: &[SyntheticBar],
) -> Result<RecordBatch, RuntimeError> {
    let arrow = arrow_schema(schema).map_err(lake_err)?;
    RecordBatch::try_new(
        arrow,
        vec![
            i64_col(bars.iter().map(|b| b.id)),
            i64_col(bars.iter().map(|b| perp_symbol_instrument_id(&b.symbol))),
            str_col(bars.iter().map(|b| b.symbol.as_str())),
            ts_col(bars.iter().map(|b| b.available_at_us), "+00:00"),
            ts_col(bars.iter().map(|b| b.timestamp_us), "+00:00"),
            ts_col(bars.iter().map(|b| b.timestamp_us - PERP_BAR_US), "+00:00"),
            ts_col(bars.iter().map(|b| b.timestamp_us), "+00:00"),
            f64_col(bars.iter().map(|b| b.open)),
            f64_col(bars.iter().map(|b| b.high)),
            f64_col(bars.iter().map(|b| b.low)),
            f64_col(bars.iter().map(|b| b.close)),
            f64_col(bars.iter().map(|b| b.volume)),
            f64_col(bars.iter().map(|b| b.mark_close)),
            f64_col(bars.iter().map(|b| b.mark_high)),
            f64_col(bars.iter().map(|b| b.mark_low)),
            f64_col(bars.iter().map(|b| b.funding_rate)),
        ],
    )
    .map_err(arrow_err)
}

fn equity_bars_iceberg_schema() -> Result<IceSchema, LakeError> {
    use PrimitiveType::{Double as D, Long as L, String as S, Timestamptz as T};
    ice_schema(&[
        ("id", L),
        ("symbol", S),
        ("available_at", T),
        ("timestamp_us", T),
        ("open", D),
        ("high", D),
        ("low", D),
        ("close", D),
        ("adj_close", D),
        ("volume", D),
        ("session_kind", S),
        ("split_factor", D),
        ("cash_dividend", D),
    ])
}

fn equity_bars_to_batch(
    schema: &IceSchema,
    bars: &[SyntheticBar],
) -> Result<RecordBatch, RuntimeError> {
    let arrow = arrow_schema(schema).map_err(lake_err)?;
    RecordBatch::try_new(
        arrow,
        vec![
            i64_col(bars.iter().map(|b| b.id)),
            str_col(bars.iter().map(|b| b.symbol.as_str())),
            ts_col(bars.iter().map(|b| b.available_at_us), "+00:00"),
            ts_col(bars.iter().map(|b| b.timestamp_us), "+00:00"),
            f64_col(bars.iter().map(|b| b.open)),
            f64_col(bars.iter().map(|b| b.high)),
            f64_col(bars.iter().map(|b| b.low)),
            f64_col(bars.iter().map(|b| b.close)),
            f64_col(bars.iter().map(|b| b.adj_close)),
            f64_col(bars.iter().map(|b| b.volume)),
            str_col(bars.iter().map(|b| match b.session_kind {
                Some(SessionKind::EarlyClose) => "EARLY_CLOSE",
                _ => "REGULAR_CLOSE",
            })),
            f64_col(bars.iter().map(|b| b.split_factor)),
            f64_col(bars.iter().map(|b| b.cash_dividend)),
        ],
    )
    .map_err(arrow_err)
}

fn corp_action_iceberg_schema() -> Result<IceSchema, LakeError> {
    use PrimitiveType::{Double as D, String as S, Timestamptz as T};
    ice_schema(&[
        ("symbol", S),
        ("ex_date", S),
        ("available_at", T),
        ("action_kind", S),
        ("value", D),
    ])
}

fn corp_actions_to_batch(
    schema: &IceSchema,
    events: &[CorporateActionEvent],
) -> Result<RecordBatch, RuntimeError> {
    let arrow = arrow_schema(schema).map_err(lake_err)?;
    RecordBatch::try_new(
        arrow,
        vec![
            str_col(events.iter().map(|e| e.symbol.as_str())),
            str_col(events.iter().map(|e| e.ex_date.as_str())),
            ts_col(events.iter().map(|e| e.available_at_us), "+00:00"),
            str_col(events.iter().map(|e| match e.action {
                CorporateActionKind::StockSplit { .. } => "STOCK_SPLIT",
                CorporateActionKind::CashDividend { .. } => "CASH_DIVIDEND",
            })),
            f64_col(events.iter().map(|e| match e.action {
                CorporateActionKind::StockSplit {
                    numerator,
                    denominator,
                } => f64::from(numerator) / f64::from(denominator),
                CorporateActionKind::CashDividend { amount_per_share } => amount_per_share,
            })),
        ],
    )
    .map_err(arrow_err)
}

fn planted_signals_iceberg_schema() -> Result<IceSchema, LakeError> {
    use PrimitiveType::{Boolean as B, Double as D, Long as L, String as S, Timestamptz as T};
    ice_schema(&[
        ("signal_id", S),
        ("is_true_signal", B),
        ("available_at", T),
        ("obs_count", L),
        ("mean_return", D),
        ("sample_sharpe", D),
    ])
}

fn planted_signals_to_batch(
    schema: &IceSchema,
    bench: &PlantedSignalBenchmark,
) -> Result<RecordBatch, RuntimeError> {
    let arrow = arrow_schema(schema).map_err(lake_err)?;
    let last_ts = bench.bar_timestamps_us.last().copied().unwrap_or(0);
    let all: Vec<_> = std::iter::once(&bench.true_signal)
        .chain(bench.decoy_signals.iter())
        .collect();
    let (mut means, mut sharpes) = (Vec::with_capacity(all.len()), Vec::with_capacity(all.len()));
    for s in &all {
        let n = s.returns.len().max(1) as f64;
        let mean = s.returns.iter().sum::<f64>() / n;
        let var = s.returns.iter().map(|&r| (r - mean).powi(2)).sum::<f64>() / (n - 1.0).max(1.0);
        means.push(mean);
        sharpes.push(if var > 0.0 { mean / var.sqrt() } else { 0.0 });
    }
    RecordBatch::try_new(
        arrow,
        vec![
            str_col(all.iter().map(|s| s.signal_id.as_str())),
            Arc::new(BooleanArray::from_iter(
                all.iter().map(|s| Some(s.is_true_signal)),
            )),
            ts_col(std::iter::repeat_n(last_ts, all.len()), "+00:00"),
            i64_col(all.iter().map(|s| s.returns.len() as i64)),
            Arc::new(Float64Array::from(means)),
            Arc::new(Float64Array::from(sharpes)),
        ],
    )
    .map_err(arrow_err)
}

fn lake_err(err: LakeError) -> RuntimeError {
    RuntimeError::RoleFailed {
        role: "demo".into(),
        detail: err.to_string(),
    }
}

fn arrow_err(err: arrow::error::ArrowError) -> RuntimeError {
    RuntimeError::RoleFailed {
        role: "demo".into(),
        detail: err.to_string(),
    }
}

pub async fn wait_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                let _ = s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}
