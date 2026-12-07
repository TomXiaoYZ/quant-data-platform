//! Full-suite zero-Docker 3-second single-binary demo (`qdp-demo`).
//!
//! Composes the pure-lakehouse `qdp::demo::DemoLakehouse` (SQLite Unity Catalog + `file://`
//! Iceberg v2 5-layer tables + bounded synthetic real-time stream) with:
//! - `apps/qdp-web`: all 5 embedded workspaces (`Operations`, `Query & Indicator IDE`,
//!   `Catalog`, `Pipelines & Streams`, `Strategy Lab`) + Quant MCP extensions;
//! - `apps/qdp-sim`: parallel `Paper-Sim` multi-candidate forward horse race over attested
//!   synthetic perpetual bars;
//! - `apps/qdp-trial-judge`: authoritative `LORD++` + `DSR` Planted Signal Benchmark verifying
//!   that 1 planted true causal carry/trend signal is passed (`SURVIVOR`) and 100 pure
//!   random-walk decoy signals are rejected.

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use ed25519_dalek::SigningKey;
use qdp::demo::{
    DEMO_BEARER_TOKEN, DEMO_CATALOG_NAME, DEMO_PRINCIPAL, DEMO_WORKSPACE_ID, DemoConfig,
    DemoLakehouse, DemoLakehouseSummary, TABLE_SILVER_PERP_BARS, current_rss_bytes,
    wait_shutdown_signal,
};
use qdp_access::{AccessRequestContext, AttestedInputRow, FlightServerHandle, spawn_flight_server};
use qdp_api::{
    ExtensionHealth, PlatformApiBuilder, PlatformApiConfig, PlatformServerHandle, RouteExtension,
    spawn_platform_server,
};
use qdp_bt::{
    AssetMode, InstrumentSpec, MarginTier, MarketTick, ReceiptEnvelope, StrategyBarFrame,
    StrategyInputReceipts,
};
use qdp_core::{ClosedBar, ClosedBarInput, InMemoryAsOfCtx, InstrumentId, TimestampUs};
use qdp_indicators::{Ema, Indicator, IndicatorError};
use qdp_ingest::{DEFAULT_SYNTHETIC_SEED, PERP_BAR_US, causal_carry_trend_position};
use qdp_sim::{CandidateSummary, PaperSimConfig, PaperSimEngine};
use qdp_strategy::{DualMaFundingConfig, DualMaFundingStrategy, erase_strategy};
use qdp_trial_judge::{
    CandidateEvaluationInput, DsrMetrics, JudgeConfig, LordPlusPlus, LordSummary, ProofBundle,
    ReceiptAttestation, TrialJudge, TrialVerdict, verify_proof_bundle,
};
use qdp_web::{
    QUANT_APPS_MIGRATIONS, QuantLabConfig, QuantLabExtension, QuantLabState, QuantMcpExtension,
    WebOpsConfig, WebOpsExtension, read_embedded_utf8, web_shell_router,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

pub const DEMO_STATUS_EXTENSION_NAME: &str = "qdp-demo-status";
pub const DEMO_STATUS_PREFIX: &str = "/ext/demo";
pub const BENCHMARK_FAMILY_ID: &str = "demo-planted-benchmark";
pub const PAPER_SIM_FAMILY_ID: &str = "demo-paper-sim-arena";

#[derive(Debug, thiserror::Error)]
pub enum FullDemoError {
    #[error("invalid CLI: {0}")]
    InvalidCli(String),
    #[error("runtime: {0}")]
    Runtime(#[from] qdp::RuntimeError),
    #[error("catalog: {0}")]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error("access: {0}")]
    Access(#[from] qdp_access::AccessError),
    #[error("api: {0}")]
    Api(#[from] qdp_api::ApiError),
    #[error("core: {0}")]
    Core(#[from] qdp_core::CoreInvariantError),
    #[error("strategy: {0}")]
    Strategy(#[from] qdp_strategy::StrategyError),
    #[error("paper-sim: {0}")]
    Sim(#[from] qdp_sim::SimError),
    #[error("trial-judge: {0}")]
    Judge(#[from] qdp_trial_judge::JudgeError),
    #[error("scheduler: {0}")]
    Scheduler(#[from] qdp_scheduler::SchedulerError),
    #[error("indicator: {0}")]
    Indicator(#[from] IndicatorError),
}

/// Configuration for the full-suite `qdp-demo` binary.
#[derive(Debug, Clone)]
pub struct FullDemoConfig {
    pub data_dir: Option<PathBuf>,
    pub bind: SocketAddr,
    pub seed: u64,
    pub benchmark_only: bool,
    pub reset: bool,
    pub stream_interval: Duration,
    pub max_stream_ticks: u64,
}

impl Default for FullDemoConfig {
    fn default() -> Self {
        Self {
            data_dir: None,
            bind: ([127, 0, 0, 1], 8080).into(),
            seed: DEFAULT_SYNTHETIC_SEED,
            benchmark_only: false,
            reset: false,
            stream_interval: Duration::from_secs(1),
            max_stream_ticks: 240,
        }
    }
}

impl FullDemoConfig {
    fn to_lakehouse_config(&self) -> DemoConfig {
        DemoConfig {
            data_dir: self.data_dir.clone(),
            bind: self.bind,
            seed: self.seed,
            once: self.benchmark_only,
            reset: self.reset,
            stream_interval: self.stream_interval,
            max_stream_ticks: self.max_stream_ticks,
            orphan_grace: DemoConfig::default().orphan_grace,
        }
    }

    /// Parses CLI arguments for `qdp-demo` (external boundary validation).
    pub fn from_args<I, S>(args: I) -> Result<FullDemoCliAction, FullDemoError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let mut cfg = Self::default();
        let mut it = args.into_iter().map(|s| s.as_ref().to_owned()).skip(1);
        while let Some(arg) = it.next() {
            match arg.as_str() {
                "--help" | "-h" => {
                    return Ok(FullDemoCliAction::PrintAndExit(
                        "qdp-demo [--data-dir <PATH>] [--bind <ADDR>] [--seed <U64>] [--benchmark-only] [--reset]"
                            .into(),
                    ));
                }
                "--benchmark-only" => cfg.benchmark_only = true,
                "--reset" => cfg.reset = true,
                _ => {
                    let (fl, val) = match arg.split_once('=') {
                        Some((k, v)) => (k.to_owned(), v.to_owned()),
                        None => {
                            let v = it.next().ok_or_else(|| {
                                FullDemoError::InvalidCli(format!("missing value for `{arg}`"))
                            })?;
                            (arg, v)
                        }
                    };
                    match fl.as_str() {
                        "--data-dir" => {
                            if val.trim().is_empty() {
                                return Err(FullDemoError::InvalidCli(
                                    "--data-dir must not be empty".into(),
                                ));
                            }
                            cfg.data_dir = Some(PathBuf::from(val));
                        }
                        "--bind" => {
                            cfg.bind = val.parse().map_err(|_| {
                                FullDemoError::InvalidCli(format!("bad --bind `{val}`"))
                            })?;
                        }
                        "--seed" => {
                            cfg.seed = val.parse().map_err(|_| {
                                FullDemoError::InvalidCli(format!("bad --seed `{val}`"))
                            })?;
                        }
                        _ => {
                            return Err(FullDemoError::InvalidCli(format!("unknown flag `{fl}`")));
                        }
                    }
                }
            }
        }
        Ok(FullDemoCliAction::Run(cfg))
    }
}

#[derive(Debug)]
pub enum FullDemoCliAction {
    Run(FullDemoConfig),
    PrintAndExit(String),
}

/// Summary of the `Paper-Sim` multi-candidate horse race.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PaperSimDemoSummary {
    pub arena_id: String,
    pub symbol: String,
    pub bars_replayed: usize,
    pub leaderboard: Vec<CandidateSummary>,
    pub elapsed_ms: u64,
}

/// Summary of the `LORD++` / `DSR` Planted Signal Benchmark run through `apps/qdp-trial-judge`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PlantedBenchmarkReport {
    pub family_id: String,
    pub observations: usize,
    pub true_signal_id: String,
    pub true_signal_verdict: TrialVerdict,
    pub true_signal_dsr: f64,
    pub true_signal_sharpe: f64,
    pub true_signal_lord_discovery: bool,
    pub proof_bundle_verified: bool,
    pub decoys_evaluated: usize,
    pub decoys_rejected: usize,
    pub false_positives: usize,
    pub n_eff: f64,
    pub final_lord_wealth: f64,
    pub elapsed_ms: u64,
}

/// Unified status payload served at `GET /ext/demo/summary`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FullDemoSummary {
    pub lakehouse: DemoLakehouseSummary,
    pub paper_sim: Option<PaperSimDemoSummary>,
    pub planted_benchmark: Option<PlantedBenchmarkReport>,
    pub web_workspaces: Vec<String>,
    pub ticks_emitted: u64,
    pub startup_ms: u64,
    pub rss_bytes: Option<u64>,
    pub rss_mb: Option<f64>,
}

#[derive(Clone)]
struct DemoStatusExtension {
    base_summary: Arc<FullDemoSummary>,
    paper_sim_rx: watch::Receiver<Option<PaperSimDemoSummary>>,
    benchmark_rx: watch::Receiver<Option<PlantedBenchmarkReport>>,
    ticks_emitted: Arc<AtomicU64>,
}

#[async_trait]
impl RouteExtension for DemoStatusExtension {
    fn name(&self) -> &str {
        DEMO_STATUS_EXTENSION_NAME
    }
    fn prefix(&self) -> &str {
        DEMO_STATUS_PREFIX
    }
    fn router(&self) -> Router {
        Router::new()
            .route("/summary", get(handle_demo_summary))
            .route("/auth.js", get(handle_demo_auth_js))
            .with_state(self.clone())
    }
    async fn health_check(&self) -> ExtensionHealth {
        ExtensionHealth {
            healthy: true,
            detail: Some("qdp-demo full suite ready".into()),
        }
    }
}

async fn handle_demo_summary(State(st): State<DemoStatusExtension>) -> Json<FullDemoSummary> {
    let mut out = (*st.base_summary).clone();
    out.paper_sim = st.paper_sim_rx.borrow().clone();
    out.planted_benchmark = st.benchmark_rx.borrow().clone();
    out.ticks_emitted = st.ticks_emitted.load(Ordering::Relaxed);
    out.rss_bytes = current_rss_bytes();
    out.rss_mb = out.rss_bytes.map(|b| (b as f64) / (1024.0 * 1024.0));
    Json(out)
}

async fn handle_demo_auth_js() -> Response {
    let body = format!(
        "if(!sessionStorage.getItem('qdp-bearer-token')){{sessionStorage.setItem('qdp-bearer-token','{DEMO_BEARER_TOKEN}');}}\n\
         (function(){{\
         const u=new URL(location.href);\
         let ch=false;\
         if(!u.searchParams.get('ide_table')){{u.searchParams.set('ide_table','{TABLE_SILVER_PERP_BARS}');ch=true;}}\
         if(!u.searchParams.get('sym')){{u.searchParams.set('sym','SYN-BTC-PERP');ch=true;}}\
         if(ch){{history.replaceState(null,'',u.toString());}}\
         const patch=()=>{{const t=document.querySelector('select[aria-label=\"行情数据源表\"]');\
         if(t&&!t.dataset.demoInit){{t.value='{TABLE_SILVER_PERP_BARS}';t.dataset.demoInit='1';}}\
         const s=document.querySelector('input[aria-label=\"回测标的\"]');\
         if(s&&!s.dataset.demoInit&&s.value==='BTC-PERP'){{s.value='SYN-BTC-PERP';s.dataset.demoInit='1';}}}};\
         new MutationObserver(patch).observe(document.documentElement,{{childList:true,subtree:true}});\
         }})();\n"
    );
    let mut resp = (StatusCode::OK, body).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/javascript; charset=utf-8"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp
}

async fn handle_demo_index() -> Response {
    const CSP: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; \
        connect-src 'self'; font-src 'self'; object-src 'none'; base-uri 'self'; frame-ancestors 'none'";
    let Some(html) = read_embedded_utf8("index.html") else {
        return (StatusCode::NOT_FOUND, "index.html missing").into_response();
    };
    let injected = html.replacen(
        r#"<script type="module" src="/assets/app.js"></script>"#,
        r#"<script src="/ext/demo/auth.js"></script><script type="module" src="/assets/app.js"></script>"#,
        1,
    );
    let mut resp = (StatusCode::OK, injected).into_response();
    let h = resp.headers_mut();
    h.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/html; charset=utf-8"),
    );
    h.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CSP),
    );
    h.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    resp
}

/// Running full-suite `qdp-demo` server + Flight SQL + lakehouse + stream + Paper-Sim + TrialJudge.
pub struct FullDemoRuntime {
    pub lakehouse: DemoLakehouse,
    pub summary: FullDemoSummary,
    pub server: PlatformServerHandle,
    pub flight: FlightServerHandle,
    paper_sim_rx: watch::Receiver<Option<PaperSimDemoSummary>>,
    benchmark_rx: watch::Receiver<Option<PlantedBenchmarkReport>>,
    bg_suite_task: Option<JoinHandle<Result<(), FullDemoError>>>,
    stream_task: JoinHandle<()>,
    cancel: CancellationToken,
}

impl FullDemoRuntime {
    /// Bootstraps the full suite: lakehouse + quant migrations + Flight SQL + embedded 5-workspace
    /// `qdp-web` (with demo browser auth bootstrap) + background stream + async `Paper-Sim` &
    /// `LORD++`/`DSR` benchmark tasks so cold subprocess startup reaches HTTP `/healthz` in `< 3s`.
    pub async fn start(
        cfg: FullDemoConfig,
        cancel: CancellationToken,
    ) -> Result<Self, FullDemoError> {
        let t0 = Instant::now();
        let mut lakehouse = DemoLakehouse::bootstrap(cfg.to_lakehouse_config()).await?;
        lakehouse
            .store
            .apply_migrations(&QUANT_APPS_MIGRATIONS)
            .await?;

        let judge_key = deterministic_judge_key(cfg.seed);
        let ops_ext = Arc::new(WebOpsExtension::new(
            lakehouse.store.clone(),
            lakehouse.resolver.clone(),
            lakehouse.gateway.clone(),
            WebOpsConfig::new(DEMO_CATALOG_NAME),
        ));
        ops_ext.ensure_scheduler_schema().await?;

        let (paper_sim_tx, paper_sim_rx) = watch::channel(None);
        let (bench_tx, bench_rx) = watch::channel(None);

        let rss_bytes = current_rss_bytes();
        let rss_mb = rss_bytes.map(|b| (b as f64) / (1024.0 * 1024.0));
        let summary = FullDemoSummary {
            lakehouse: lakehouse.summary.clone(),
            paper_sim: None,
            planted_benchmark: None,
            web_workspaces: vec![
                "Operations (/)".into(),
                "Query & Indicator IDE (/ide)".into(),
                "Catalog (/catalog)".into(),
                "Pipelines & Streams (/pipelines)".into(),
                "Strategy Lab (/lab)".into(),
            ],
            ticks_emitted: lakehouse.ticks_emitted(),
            startup_ms: t0.elapsed().as_millis() as u64,
            rss_bytes,
            rss_mb,
        };

        let flight =
            spawn_flight_server(lakehouse.gateway.clone(), SocketAddr::new(cfg.bind.ip(), 0))
                .await?;
        let mut api_cfg = PlatformApiConfig::new(
            DEMO_CATALOG_NAME,
            &lakehouse.warehouse_uri,
            flight.flight_uri(),
        );
        api_cfg.default_workspace_id = DEMO_WORKSPACE_ID;
        api_cfg.research_holdout_cutoff_us = Some(lakehouse.summary.holdout_cutoff_us);

        let mut quant_cfg =
            QuantLabConfig::new(DEMO_CATALOG_NAME, DEMO_WORKSPACE_ID, judge_key.clone());
        quant_cfg.holdout_cutoff_us = Some(lakehouse.summary.holdout_cutoff_us);

        let quant_state = QuantLabState::new(
            lakehouse.store.clone(),
            lakehouse.resolver.clone(),
            lakehouse.gateway.clone(),
            quant_cfg,
        );
        let quant_ext = Arc::new(QuantLabExtension::new(quant_state.clone()));
        let mcp_ext = Arc::new(QuantMcpExtension::new(quant_state));
        let status_ext = Arc::new(DemoStatusExtension {
            base_summary: Arc::new(summary.clone()),
            paper_sim_rx: paper_sim_rx.clone(),
            benchmark_rx: bench_rx.clone(),
            ticks_emitted: lakehouse.ticks_emitted.clone(),
        });

        let api_router = PlatformApiBuilder::new(
            lakehouse.store.clone(),
            lakehouse.resolver.clone(),
            lakehouse.gateway.clone(),
            api_cfg,
        )
        .with_health(lakehouse.health.clone())
        .with_extension(ops_ext)
        .with_extension(quant_ext)
        .with_extension(status_ext)
        .with_mcp_extension(mcp_ext)
        .build()?;
        let shell_assets = web_shell_router();
        let router = Router::new()
            .route("/", get(handle_demo_index))
            .route("/index.html", get(handle_demo_index))
            .fallback_service(api_router.merge(shell_assets));
        let server = match spawn_platform_server(router, cfg.bind, cancel.clone()).await {
            Ok(srv) => srv,
            Err(err) => {
                flight.shutdown().await;
                lakehouse.store.close().await;
                return Err(err.into());
            }
        };
        let stream_task = lakehouse.spawn_stream_task(cancel.clone());

        // Launch Paper-Sim horse race followed sequentially by the 101-trial LORD++ / DSR
        // benchmark in a single background task after HTTP /healthz is live, avoiding SQLite
        // write-lock contention while keeping cold subprocess startup well under 3s.
        let bg_gw = lakehouse.gateway.clone();
        let bg_gate_vk = lakehouse.signing_key.verifying_key();
        let bg_bench_data = lakehouse.benchmark.clone();
        let proof_bundle_path = lakehouse.data_dir.join(".qdp-demo-proof-bundle.json");
        let bg_suite_task = tokio::spawn(async move {
            let sim_rep = run_paper_sim_horse_race_parts(&bg_gw, bg_gate_vk).await?;
            let _ = paper_sim_tx.send(Some(sim_rep));
            let bench_rep = run_or_reconstruct_planted_benchmark(
                &bg_gw,
                bg_gate_vk,
                &bg_bench_data,
                judge_key,
                &proof_bundle_path,
            )
            .await?;
            let _ = bench_tx.send(Some(bench_rep));
            Ok(())
        });

        Ok(Self {
            lakehouse,
            summary,
            server,
            flight,
            paper_sim_rx,
            benchmark_rx: bench_rx,
            bg_suite_task: Some(bg_suite_task),
            stream_task,
            cancel,
        })
    }

    /// Awaits completion of the background `Paper-Sim` multi-candidate horse race.
    pub async fn wait_paper_sim(&mut self) -> Result<PaperSimDemoSummary, FullDemoError> {
        loop {
            if let Some(rep) = self.paper_sim_rx.borrow().clone() {
                return Ok(rep);
            }
            if self.paper_sim_rx.changed().await.is_err() {
                if let Some(h) = self.bg_suite_task.take() {
                    h.await.map_err(|e| {
                        FullDemoError::InvalidCli(format!("suite task panicked: {e}"))
                    })??;
                }
                return Err(FullDemoError::InvalidCli("paper-sim channel closed".into()));
            }
        }
    }

    /// Awaits completion of the background `LORD++` / `DSR` Planted Signal Benchmark.
    pub async fn wait_benchmark(&mut self) -> Result<PlantedBenchmarkReport, FullDemoError> {
        loop {
            if let Some(rep) = self.benchmark_rx.borrow().clone() {
                return Ok(rep);
            }
            if self.benchmark_rx.changed().await.is_err() {
                if let Some(h) = self.bg_suite_task.take() {
                    h.await.map_err(|e| {
                        FullDemoError::InvalidCli(format!("suite task panicked: {e}"))
                    })??;
                }
                return Err(FullDemoError::InvalidCli("benchmark channel closed".into()));
            }
        }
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
        if let Some(h) = self.bg_suite_task.take() {
            h.abort();
            let _ = h.await;
        }
        self.server.shutdown().await;
        self.flight.shutdown().await;
        let _ = self.stream_task.await;
        self.lakehouse.store.close().await;
    }
}

/// Runs the `Paper-Sim` multi-candidate parallel horse race over attested synthetic `SYN-BTC-PERP` bars.
pub async fn run_paper_sim_horse_race(
    lakehouse: &DemoLakehouse,
) -> Result<PaperSimDemoSummary, FullDemoError> {
    run_paper_sim_horse_race_parts(&lakehouse.gateway, lakehouse.signing_key.verifying_key()).await
}

async fn run_paper_sim_horse_race_parts(
    gateway: &qdp_access::AccessGateway,
    gate_vk: ed25519_dalek::VerifyingKey,
) -> Result<PaperSimDemoSummary, FullDemoError> {
    let t0 = Instant::now();
    let req = AccessRequestContext::new(DEMO_PRINCIPAL, DEMO_WORKSPACE_ID, PAPER_SIM_FAMILY_ID);
    let sql = format!(
        "SELECT * FROM {TABLE_SILVER_PERP_BARS} \
         WHERE symbol = 'SYN-BTC-PERP' \
         ORDER BY id LIMIT 96"
    );
    let (receipt, bars) = gateway.export_attested_bars(&req, &sql).await?;
    let (input_receipt, input_rows) = gateway.export_attested_input_rows(&req, &sql, None).await?;
    let mut frames = Vec::with_capacity(bars.len());
    let mut inst = InstrumentId(1);
    for (bar, row) in bars.iter().zip(input_rows.iter()) {
        let tick = MarketTick {
            timestamp_us: bar.timestamp_us,
            trade_price: bar.trade_price,
            trade_high: bar.trade_high,
            trade_low: bar.trade_low,
            mark_price: bar.mark_price,
            mark_high: bar.mark_high,
            mark_low: bar.mark_low,
            funding_rate: bar.funding_rate,
        };
        let AttestedInputRow::Bar(id, ts, ohlcv, opt, _) = row else {
            continue;
        };
        inst = InstrumentId(*id);
        let closed = ClosedBar::try_new(ClosedBarInput {
            instrument_id: inst,
            open_time: TimestampUs::from_micros(ts[0]),
            close_time: TimestampUs::from_micros(ts[1]),
            available_at: TimestampUs::from_micros(ts[2]),
            open: ohlcv[0],
            high: ohlcv[1],
            low: ohlcv[2],
            close: ohlcv[3],
            volume: ohlcv[4],
            turnover: opt[0],
            mark_close: opt[1],
            funding_rate: opt[2],
        })?;
        frames.push(StrategyBarFrame {
            bar: closed,
            tick,
            auxiliary_bars: Vec::new(),
            indicators: Vec::new(),
            degraded_signals: Vec::new(),
        });
    }

    let spec = InstrumentSpec {
        symbol: "SYN-BTC-PERP".into(),
        mode: AssetMode::LinearPerp,
        contract_size: 1.0,
        funding_interval_h: 8,
        margin_tiers: vec![MarginTier {
            max_notional: f64::INFINITY,
            mmr: 0.05,
        }],
        bankruptcy_fee_rate: 0.0005,
        maker_fee_rate: 0.0002,
        taker_fee_rate: 0.0005,
        half_spread_bps: 1.5,
        slippage_bps: 1.0,
    };

    let mut sim = PaperSimEngine::new(
        PaperSimConfig {
            workspace_id: DEMO_WORKSPACE_ID,
            family_id: PAPER_SIM_FAMILY_ID.into(),
            arena_id: "demo-arena-btc-perp".into(),
            instrument_id: inst,
            instrument: spec,
            initial_cash: 100_000.0,
            collateral: None,
            lot_size: None,
        },
        gate_vk,
    )?;

    let variants = [
        ("carry-fast-4-12", 4usize, 12usize, 0.40_f64),
        ("carry-balanced-8-21", 8, 21, 0.50),
        ("carry-slow-12-34", 12, 34, 0.35),
        ("carry-conservative-16-48", 16, 48, 0.25),
    ];
    for (name, fast, slow, qty) in variants {
        let strat = DualMaFundingStrategy::try_new(DualMaFundingConfig {
            strategy_id: name.into(),
            instrument_id: inst,
            fast_period: fast,
            slow_period: slow,
            max_abs_funding_rate: 0.0010,
            trend_qty: qty,
            carry_qty: qty * 0.5,
            stop_loss_pct: 0.08,
            fast_indicator_hash: None,
            slow_indicator_hash: None,
        })?;
        sim.register_candidate(name, erase_strategy(strat))?;
    }

    let ledger = gateway.ledger();
    let env = ReceiptEnvelope {
        receipt,
        allow_holdout_ceremony: false,
    };
    let inputs = StrategyInputReceipts {
        primary_bars: Some(ReceiptEnvelope {
            receipt: input_receipt,
            allow_holdout_ceremony: false,
        }),
        ..Default::default()
    };
    sim.authorize_batch_with_inputs(&frames, &[], None, &inputs, &env, &ledger, None)
        .await?;

    for frame in &frames {
        sim.on_closed_bar(frame, 0.0)?;
    }

    Ok(PaperSimDemoSummary {
        arena_id: "demo-arena-btc-perp".into(),
        symbol: "SYN-BTC-PERP".into(),
        bars_replayed: frames.len(),
        leaderboard: sim.leaderboard(),
        elapsed_ms: t0.elapsed().as_millis() as u64,
    })
}

/// Runs the authoritative `LORD++` / `DSR` Planted Signal Benchmark through `apps/qdp-trial-judge`.
///
/// Evaluates all 100 pure random-walk decoy signals first, then the 1 planted true causal
/// carry/trend composite signal at step 101 (worst-case `N_eff` and `LORD++` alpha-wealth),
/// proving 100% decoy rejection and true-signal survival with offline `ProofBundle` verification.
pub async fn run_planted_signal_benchmark(
    lakehouse: &DemoLakehouse,
    judge_key: SigningKey,
) -> Result<PlantedBenchmarkReport, FullDemoError> {
    let proof_bundle_path = lakehouse.data_dir.join(".qdp-demo-proof-bundle.json");
    run_or_reconstruct_planted_benchmark(
        &lakehouse.gateway,
        lakehouse.signing_key.verifying_key(),
        &lakehouse.benchmark,
        judge_key,
        &proof_bundle_path,
    )
    .await
}

/// Reconstructs the benchmark report directly from the authoritative hash-chained `TrialLedger`
/// when all 101 verdicts (`100` decoys + `1` true signal) are already committed, never trusting
/// unverified cache JSON files on disk; otherwise executes the full 101-trial adjudication.
async fn run_or_reconstruct_planted_benchmark(
    gateway: &qdp_access::AccessGateway,
    gate_vk: ed25519_dalek::VerifyingKey,
    benchmark: &qdp_ingest::PlantedSignalBenchmark,
    judge_key: SigningKey,
    proof_bundle_path: &std::path::Path,
) -> Result<PlantedBenchmarkReport, FullDemoError> {
    let judge_vk = judge_key.verifying_key();
    if let Some(reconstructed) = reconstruct_benchmark_from_ledger(
        gateway,
        &gate_vk,
        &judge_vk,
        benchmark,
        proof_bundle_path,
    )
    .await?
    {
        return Ok(reconstructed);
    }
    let (report, bundle) =
        run_planted_signal_benchmark_parts(gateway, gate_vk, benchmark, judge_key).await?;
    if let Ok(json) = serde_json::to_vec(&bundle) {
        let _ = std::fs::write(proof_bundle_path, json);
    }
    Ok(report)
}

async fn reconstruct_benchmark_from_ledger(
    gateway: &qdp_access::AccessGateway,
    gate_vk: &ed25519_dalek::VerifyingKey,
    judge_vk: &ed25519_dalek::VerifyingKey,
    benchmark: &qdp_ingest::PlantedSignalBenchmark,
    proof_bundle_path: &std::path::Path,
) -> Result<Option<PlantedBenchmarkReport>, FullDemoError> {
    let t0 = Instant::now();
    let chain = match gateway
        .ledger()
        .verify_ledger_chain(DEMO_WORKSPACE_ID, BENCHMARK_FAMILY_ID)
        .await
    {
        Ok(c) if !c.is_empty() => c,
        _ => return Ok(None),
    };

    let mut by_cand = std::collections::HashMap::new();
    for entry in &chain {
        if entry.kind == "verdict"
            && let Some(cid) = entry.candidate_id.as_deref()
        {
            by_cand.insert(cid, entry);
        }
    }

    let Some(true_entry) = by_cand
        .get(benchmark.true_signal.signal_id.as_str())
        .copied()
    else {
        return Ok(None);
    };

    let parse_field = |entry: &qdp_access::LedgerEntry, key: &str| {
        entry
            .payload
            .get(key)
            .cloned()
            .unwrap_or(serde_json::Value::Null)
    };
    let mut decoys_rejected = 0usize;
    let mut false_positives = 0usize;
    for decoy in &benchmark.decoy_signals {
        let Some(entry) = by_cand.get(decoy.signal_id.as_str()).copied() else {
            return Ok(None);
        };
        let v: TrialVerdict = serde_json::from_value(parse_field(entry, "verdict"))
            .map_err(|e| FullDemoError::InvalidCli(format!("corrupt ledger verdict: {e}")))?;
        if v == TrialVerdict::Rejected {
            decoys_rejected += 1;
        } else {
            false_positives += 1;
        }
    }

    let true_verdict: TrialVerdict = serde_json::from_value(parse_field(true_entry, "verdict"))
        .map_err(|e| FullDemoError::InvalidCli(format!("corrupt true verdict: {e}")))?;
    let stats: DsrMetrics = serde_json::from_value(parse_field(true_entry, "stats"))
        .map_err(|e| FullDemoError::InvalidCli(format!("corrupt ledger stats: {e}")))?;
    let lord: LordSummary = serde_json::from_value(parse_field(true_entry, "lord"))
        .map_err(|e| FullDemoError::InvalidCli(format!("corrupt ledger lord: {e}")))?;
    let observations = true_entry
        .payload
        .get("candidate_returns_len")
        .and_then(|v| v.as_u64())
        .unwrap_or(0) as usize;

    // Cryptographically verify persisted ProofBundle against both trust anchors AND ledger tail.
    let proof_bundle_verified = std::fs::read_to_string(proof_bundle_path)
        .ok()
        .and_then(|raw| serde_json::from_str::<ProofBundle>(&raw).ok())
        .is_some_and(|bundle| {
            bundle.ledger_tail_sha256 == true_entry.entry_sha256
                && bundle.candidate_id == benchmark.true_signal.signal_id
                && bundle.verdict == true_verdict
                && verify_proof_bundle(&bundle, gate_vk, judge_vk).is_ok()
        });

    Ok(Some(PlantedBenchmarkReport {
        family_id: BENCHMARK_FAMILY_ID.into(),
        observations,
        true_signal_id: benchmark.true_signal.signal_id.clone(),
        true_signal_verdict: true_verdict,
        true_signal_dsr: stats.dsr,
        true_signal_sharpe: stats.sharpe,
        true_signal_lord_discovery: lord.discovery,
        proof_bundle_verified,
        decoys_evaluated: benchmark.decoy_signals.len(),
        decoys_rejected,
        false_positives,
        n_eff: stats.n_eff,
        final_lord_wealth: lord.wealth_after,
        elapsed_ms: t0.elapsed().as_millis() as u64,
    }))
}

async fn run_planted_signal_benchmark_parts(
    gateway: &qdp_access::AccessGateway,
    gate_vk: ed25519_dalek::VerifyingKey,
    benchmark: &qdp_ingest::PlantedSignalBenchmark,
    judge_key: SigningKey,
) -> Result<(PlantedBenchmarkReport, ProofBundle), FullDemoError> {
    let t0 = Instant::now();
    let req = AccessRequestContext::new(DEMO_PRINCIPAL, DEMO_WORKSPACE_ID, BENCHMARK_FAMILY_ID);
    let sql = format!(
        "SELECT * FROM {TABLE_SILVER_PERP_BARS} \
         WHERE symbol = 'SYN-BTC-PERP' \
         ORDER BY id LIMIT 360"
    );
    let (receipt, bars) = gateway.export_attested_bars(&req, &sql).await?;
    let obs_len = bars.len().min(benchmark.true_signal.returns.len());
    let att = ReceiptAttestation::from(receipt);

    let mut judge = TrialJudge::new(
        gateway.ledger(),
        gate_vk,
        judge_key,
        JudgeConfig::default(),
        LordPlusPlus::default(),
    );

    let existing_chain = gateway
        .ledger()
        .verify_ledger_chain(DEMO_WORKSPACE_ID, BENCHMARK_FAMILY_ID)
        .await
        .unwrap_or_default();
    let mut existing_verdicts = std::collections::HashMap::new();
    let mut eval_counts: std::collections::HashMap<String, usize> =
        std::collections::HashMap::new();
    for e in existing_chain {
        let Some(cid) = e.candidate_id else { continue };
        if e.kind == "evaluation" {
            *eval_counts.entry(cid).or_insert(0) += 1;
        } else if e.kind == "verdict"
            && let Some(v) = e
                .payload
                .get("verdict")
                .and_then(|v| serde_json::from_value::<TrialVerdict>(v.clone()).ok())
        {
            existing_verdicts.insert(cid, v);
        }
    }

    let mut family_pool: Vec<Vec<f64>> = Vec::with_capacity(benchmark.decoy_signals.len() + 1);
    let mut decoys_rejected = 0usize;
    let mut false_positives = 0usize;

    for decoy in &benchmark.decoy_signals {
        let rets = &decoy.returns[..obs_len];
        let prev_evals = eval_counts.get(&decoy.signal_id).copied().unwrap_or(0);
        let verdict = if let Some(&v) = existing_verdicts.get(&decoy.signal_id) {
            for _ in 0..prev_evals.max(1) {
                family_pool.push(rets.to_vec());
            }
            v
        } else {
            for _ in 0..prev_evals {
                family_pool.push(rets.to_vec());
            }
            evaluate_one_signal(&mut judge, &mut family_pool, &att, &decoy.signal_id, rets)
                .await?
                .verdict
        };
        if verdict == TrialVerdict::Rejected {
            decoys_rejected += 1;
        } else {
            false_positives += 1;
        }
    }

    // Evaluate the 1 planted true causal carry/trend signal last (step 101, full N_eff penalty),
    // folding the attested bars strictly through `qdp_indicators::Ema` (`Indicator::update`)
    // and settling the full 8h funding rate per bar.
    let true_sig = &benchmark.true_signal;
    let folded_true_rets = fold_planted_true_signal_via_indicators(&bars[..obs_len])?;
    let prev_true_evals = eval_counts.get(&true_sig.signal_id).copied().unwrap_or(0);
    for _ in 0..prev_true_evals {
        family_pool.push(folded_true_rets.clone());
    }
    let true_outcome = evaluate_one_signal(
        &mut judge,
        &mut family_pool,
        &att,
        &true_sig.signal_id,
        &folded_true_rets,
    )
    .await?;

    let proof_bundle_verified = verify_proof_bundle(
        &true_outcome.proof_bundle,
        &gate_vk,
        &judge.judge_verifying_key(),
    )
    .is_ok();

    Ok((
        PlantedBenchmarkReport {
            family_id: BENCHMARK_FAMILY_ID.into(),
            observations: obs_len,
            true_signal_id: true_sig.signal_id.clone(),
            true_signal_verdict: true_outcome.verdict,
            true_signal_dsr: true_outcome.stats.dsr,
            true_signal_sharpe: true_outcome.stats.sharpe,
            true_signal_lord_discovery: true_outcome.lord.discovery,
            proof_bundle_verified,
            decoys_evaluated: benchmark.decoy_signals.len(),
            decoys_rejected,
            false_positives,
            n_eff: true_outcome.stats.n_eff,
            final_lord_wealth: true_outcome.lord.wealth_after,
            elapsed_ms: t0.elapsed().as_millis() as u64,
        },
        true_outcome.proof_bundle,
    ))
}

/// Computes the planted carry/trend return series strictly through `qdp_indicators::Ema`
/// (`Indicator::update` single fold truth) over attested bars, settling the full 8h funding rate.
fn fold_planted_true_signal_via_indicators(
    bars: &[qdp_access::AttestedBar],
) -> Result<Vec<f64>, FullDemoError> {
    let fast = Ema::new(8)?;
    let slow = Ema::new(21)?;
    let mut fast_state = fast.init_state();
    let mut slow_state = slow.init_state();
    let ctx = InMemoryAsOfCtx::default();
    let inst = InstrumentId(1);

    let mut out = Vec::with_capacity(bars.len());
    let mut prev_close: Option<f64> = None;
    let mut prev_funding = 0.0001_f64;
    let mut lagged_fast: Option<f64> = None;
    let mut lagged_slow: Option<f64> = None;

    for bar in bars {
        let lagged_trend = match (lagged_fast, lagged_slow) {
            (Some(f), Some(s)) if f >= s => 1.0,
            (Some(_), Some(_)) => -1.0,
            _ => 0.0,
        };
        let pos = causal_carry_trend_position(lagged_trend, prev_funding);
        let realized_ret = prev_close.map_or(0.0, |p| (bar.trade_price - p) / p);
        let net_ret = pos * realized_ret - pos * bar.funding_rate;
        out.push((net_ret * 1_000_000.0).round() / 1_000_000.0);

        let closed = ClosedBar::try_new(ClosedBarInput {
            instrument_id: inst,
            open_time: TimestampUs::from_micros(bar.timestamp_us - PERP_BAR_US),
            close_time: TimestampUs::from_micros(bar.timestamp_us),
            available_at: TimestampUs::from_micros(bar.timestamp_us),
            open: bar.trade_price,
            high: bar.trade_high,
            low: bar.trade_low,
            close: bar.trade_price,
            volume: 1_000.0,
            turnover: None,
            mark_close: Some(bar.mark_price),
            funding_rate: Some(bar.funding_rate),
        })?;
        lagged_fast = fast
            .update(&mut fast_state, &closed, &ctx)
            .get("ema")
            .and_then(|v| v.as_f64());
        lagged_slow = slow
            .update(&mut slow_state, &closed, &ctx)
            .get("ema")
            .and_then(|v| v.as_f64());
        prev_close = Some(bar.trade_price);
        prev_funding = bar.funding_rate;
    }
    Ok(out)
}

async fn evaluate_one_signal(
    judge: &mut TrialJudge,
    family_pool: &mut Vec<Vec<f64>>,
    att: &ReceiptAttestation,
    signal_id: &str,
    returns: &[f64],
) -> Result<qdp_trial_judge::JudgeOutcome, FullDemoError> {
    let rets = returns.to_vec();
    let eval_entry = judge
        .record_external_evaluation(
            (DEMO_WORKSPACE_ID, BENCHMARK_FAMILY_ID, signal_id),
            &rets,
            att,
            false,
            None,
        )
        .await?;
    let trial_id = eval_entry
        .payload
        .get("trial_id")
        .and_then(|v| v.as_str())
        .map(str::to_owned);
    family_pool.push(rets.clone());
    Ok(judge
        .judge_candidate(CandidateEvaluationInput {
            workspace_id: DEMO_WORKSPACE_ID,
            family_id: BENCHMARK_FAMILY_ID.into(),
            candidate_id: signal_id.into(),
            trial_id,
            candidate_returns: rets,
            family_returns: family_pool.clone(),
            incumbent_returns: Vec::new(),
            crisis_mask: None,
            receipts: vec![att.clone()],
            allow_holdout_ceremony: false,
            recorded_at: None,
        })
        .await?)
}

/// CLI entrypoint for `qdp-demo`.
pub async fn cli_main<I, S>(args: I) -> ExitCode
where
    I: IntoIterator<Item = S>,
    S: AsRef<str>,
{
    let cfg = match FullDemoConfig::from_args(args) {
        Ok(FullDemoCliAction::PrintAndExit(msg)) => {
            println!("{msg}");
            return ExitCode::SUCCESS;
        }
        Ok(FullDemoCliAction::Run(cfg)) => cfg,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };

    if cfg.benchmark_only {
        let t0 = Instant::now();
        let lakehouse = match DemoLakehouse::bootstrap(cfg.to_lakehouse_config()).await {
            Ok(lh) => lh,
            Err(err) => {
                eprintln!("demo bootstrap failed: {err}");
                return ExitCode::FAILURE;
            }
        };
        if let Err(err) = lakehouse
            .store
            .apply_migrations(&QUANT_APPS_MIGRATIONS)
            .await
        {
            eprintln!("quant migrations failed: {err}");
            lakehouse.store.close().await;
            return ExitCode::FAILURE;
        }
        let judge_key = deterministic_judge_key(cfg.seed);
        let paper_sim = match run_paper_sim_horse_race(&lakehouse).await {
            Ok(r) => r,
            Err(err) => {
                eprintln!("paper-sim failed: {err}");
                lakehouse.store.close().await;
                return ExitCode::FAILURE;
            }
        };
        let bench = match run_planted_signal_benchmark(&lakehouse, judge_key).await {
            Ok(b) => b,
            Err(err) => {
                eprintln!("planted benchmark failed: {err}");
                lakehouse.store.close().await;
                return ExitCode::FAILURE;
            }
        };
        let rss_bytes = current_rss_bytes();
        let summary = FullDemoSummary {
            lakehouse: lakehouse.summary.clone(),
            paper_sim: Some(paper_sim),
            planted_benchmark: Some(bench),
            web_workspaces: Vec::new(),
            ticks_emitted: lakehouse.ticks_emitted(),
            startup_ms: t0.elapsed().as_millis() as u64,
            rss_bytes,
            rss_mb: rss_bytes.map(|b| (b as f64) / (1024.0 * 1024.0)),
        };
        if let Ok(json) = serde_json::to_string_pretty(&summary) {
            println!("{json}");
        }
        lakehouse.store.close().await;
        return ExitCode::SUCCESS;
    }

    let cancel = CancellationToken::new();
    let rt = match FullDemoRuntime::start(cfg, cancel.clone()).await {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("qdp-demo startup failed: {err}");
            return ExitCode::FAILURE;
        }
    };
    println!(
        "qdp-demo ready in {} ms | url={} | workspaces={} | rss={:.1} MB",
        rt.summary.startup_ms,
        rt.base_url(),
        rt.summary.web_workspaces.len(),
        rt.summary.rss_mb.unwrap_or(0.0),
    );
    wait_shutdown_signal().await;
    rt.shutdown().await;
    ExitCode::SUCCESS
}

fn deterministic_judge_key(seed: u64) -> SigningKey {
    let mut h = Sha256::new();
    h.update(b"qdp.demo.judge_key.v1:");
    h.update(seed.to_le_bytes());
    let bytes: [u8; 32] = h.finalize().into();
    SigningKey::from_bytes(&bytes)
}
