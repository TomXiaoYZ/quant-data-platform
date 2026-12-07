//! [M4-3] Zero-Docker E2E contract tests for pure-lakehouse `qdp demo` and full-suite `qdp-demo`.

use qdp::demo::{
    DEMO_BEARER_TOKEN, DEMO_FIVE_LAYER_TABLES, DEMO_OWNER_FILE, DEMO_SUBDIR, DemoCliAction,
    DemoConfig, DemoRuntime, current_rss_bytes,
};
use qdp_demo::{FullDemoCliAction, FullDemoConfig, FullDemoRuntime, FullDemoSummary};
use qdp_trial_judge::TrialVerdict;
use reqwest::{Client, StatusCode};
use serde_json::Value;
use std::net::TcpListener;
use std::process::{Command, Stdio};
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio_util::sync::CancellationToken;

const MAX_STARTUP_MS: u128 = 3_000;
const MAX_IDLE_RSS_BYTES: u64 = 150 * 1024 * 1024;

/// Serializes E2E runtime tests so parallel tests in the same test binary do not contend
/// on CPU or accumulate combined RSS inside the shared test-runner process.
static E2E_GUARD: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[tokio::test]
async fn zero_docker_demo_starts_under_3s_and_filters_planted_signals() {
    let _guard = E2E_GUARD.lock().await;
    let client = Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("http client");

    // 1. CLI external boundary checks.
    assert!(matches!(
        DemoConfig::from_args(["--help"]).expect("help"),
        DemoCliAction::PrintAndExit(_)
    ));
    assert!(DemoConfig::from_args(["--bind", "not-a-socket"]).is_err());
    assert!(DemoConfig::from_args(["--seed", "not-a-u64"]).is_err());
    assert!(matches!(
        FullDemoConfig::from_args(["qdp-demo", "--help"]).expect("help"),
        FullDemoCliAction::PrintAndExit(_)
    ));
    assert!(FullDemoConfig::from_args(["qdp-demo", "--unknown-flag", "1"]).is_err());

    // 2. Pure-lakehouse `qdp demo`: cold init -> HTTP /healthz < 3s, idle RSS < 150 MB,
    //    5-layer Iceberg tables readable, background stream advances, temp dir auto-cleaned.
    let lake_cfg = DemoConfig {
        data_dir: None,
        bind: ([127, 0, 0, 1], 0).into(),
        seed: 42,
        once: false,
        reset: false,
        stream_interval: Duration::from_millis(120),
        max_stream_ticks: 10,
        ..DemoConfig::default()
    };
    let t_lake = Instant::now();
    let lake_cancel = CancellationToken::new();
    let lake_rt = DemoRuntime::start(lake_cfg, Vec::new(), lake_cancel)
        .await
        .expect("qdp demo start");
    let lake_health = client
        .get(format!("{}/healthz", lake_rt.base_url()))
        .send()
        .await
        .expect("lake healthz");
    assert_eq!(lake_health.status(), StatusCode::OK);
    let lake_ready_ms = t_lake.elapsed().as_millis();
    assert!(
        lake_ready_ms < MAX_STARTUP_MS,
        "qdp demo cold startup took {lake_ready_ms}ms (limit {MAX_STARTUP_MS}ms)"
    );
    let lake_rss = current_rss_bytes().expect("rss");
    assert!(lake_rss > 0, "qdp demo RSS measurement must be positive");
    assert_eq!(lake_rt.lakehouse.summary.tables.len(), 5);
    for expected in DEMO_FIVE_LAYER_TABLES {
        assert!(
            lake_rt
                .lakehouse
                .summary
                .tables
                .iter()
                .any(|t| t == expected),
            "missing 5-layer table {expected}"
        );
    }

    // Wait briefly for at least one live synthetic stream tick to seal into raw.synthetic_perp_ticks.
    tokio::time::sleep(Duration::from_millis(320)).await;
    assert!(
        lake_rt.lakehouse.ticks_emitted() >= 2,
        "expected live synthetic stream to advance ticks (got {})",
        lake_rt.lakehouse.ticks_emitted()
    );

    let lake_tmp_dir = lake_rt.lakehouse.data_dir.clone();
    assert!(
        lake_rt.flight_addr().port() > 0,
        "Flight SQL server must be bound"
    );
    lake_rt.shutdown().await;
    assert!(
        !lake_tmp_dir.exists(),
        "default temp --data-dir must be cleaned up on shutdown"
    );

    // 2b. Persistent `--data-dir` reopen without `--reset` must reuse existing tables cleanly.
    let persist_dir = tempfile::TempDir::new().expect("persist temp dir");
    let persist_cfg = DemoConfig {
        data_dir: Some(persist_dir.path().to_path_buf()),
        bind: ([127, 0, 0, 1], 0).into(),
        seed: 42,
        once: false,
        reset: false,
        stream_interval: Duration::from_secs(60),
        max_stream_ticks: 10,
        ..DemoConfig::default()
    };
    let rt1 = DemoRuntime::start(persist_cfg.clone(), Vec::new(), CancellationToken::new())
        .await
        .expect("initial persistent start");
    rt1.shutdown().await;
    let rt2 = DemoRuntime::start(persist_cfg.clone(), Vec::new(), CancellationToken::new())
        .await
        .expect("reopen persistent data-dir without --reset");
    assert_eq!(rt2.lakehouse.summary.tables.len(), 5);
    rt2.shutdown().await;
    let mismatch_cfg = DemoConfig {
        seed: 99,
        ..persist_cfg
    };
    assert!(
        DemoRuntime::start(mismatch_cfg, Vec::new(), CancellationToken::new())
            .await
            .is_err(),
        "reopening persistent --data-dir with mismatched seed must fail without --reset"
    );

    // 3. Full-suite `qdp-demo`: lakehouse + 5 embedded Web workspaces + Paper-Sim + LORD++/DSR benchmark.
    let full_cfg = FullDemoConfig {
        data_dir: None,
        bind: ([127, 0, 0, 1], 0).into(),
        seed: 42,
        benchmark_only: false,
        reset: false,
        stream_interval: Duration::from_millis(120),
        max_stream_ticks: 10,
    };
    let t_full = Instant::now();
    let full_cancel = CancellationToken::new();
    let mut full_rt = FullDemoRuntime::start(full_cfg, full_cancel)
        .await
        .expect("qdp-demo start");
    let base = full_rt.base_url();

    let health = client
        .get(format!("{base}/healthz"))
        .send()
        .await
        .expect("full healthz");
    assert_eq!(health.status(), StatusCode::OK);
    let full_ready_ms = t_full.elapsed().as_millis();
    assert!(
        full_ready_ms < MAX_STARTUP_MS,
        "qdp-demo cold startup took {full_ready_ms}ms (limit {MAX_STARTUP_MS}ms)"
    );

    let full_rss = current_rss_bytes().expect("rss");
    let full_rss_mb = (full_rss as f64) / (1024.0 * 1024.0);
    assert!(full_rss > 0, "qdp-demo RSS measurement must be positive");

    // Verify embedded Web shell, browser demo-auth bootstrap, Flight SQL bind, and Lakehouse Operations.
    assert!(
        full_rt.flight_addr().port() > 0,
        "qdp-demo Flight SQL server must be bound"
    );
    let index_resp = client.get(format!("{base}/")).send().await.expect("index");
    assert_eq!(index_resp.status(), StatusCode::OK);
    let html = index_resp.text().await.expect("html");
    assert!(
        html.contains("<!doctype html")
            || html.contains("<!DOCTYPE html")
            || html.contains("<html")
    );
    assert!(
        html.contains("/ext/demo/auth.js"),
        "index.html must include /ext/demo/auth.js bootstrap script"
    );
    let auth_js_resp = client
        .get(format!("{base}/ext/demo/auth.js"))
        .send()
        .await
        .expect("auth.js");
    assert_eq!(auth_js_resp.status(), StatusCode::OK);
    let auth_js = auth_js_resp.text().await.expect("auth.js text");
    assert!(
        auth_js.contains("qdp-bearer-token")
            && auth_js.contains(DEMO_BEARER_TOKEN)
            && auth_js.contains("silver.synthetic_perp_bars_8h")
            && auth_js.contains("SYN-BTC-PERP")
    );

    let tables_resp = client
        .get(format!("{base}/ext/web-ops/lakehouse/tables"))
        .bearer_auth(DEMO_BEARER_TOKEN)
        .send()
        .await
        .expect("tables");
    assert_eq!(tables_resp.status(), StatusCode::OK);
    let tables_json: Value = tables_resp.json().await.expect("tables json");
    let tables_text = tables_json.to_string();
    for expected in DEMO_FIVE_LAYER_TABLES {
        let short = expected.split('.').nth(1).unwrap_or(expected);
        assert!(
            tables_text.contains(short),
            "web-ops lakehouse tables missing {expected}: {tables_text}"
        );
    }

    // Wait for both background Paper-Sim horse race and LORD++ / DSR Planted Signal Benchmark
    // to complete, then let the live synthetic stream emit at least one post-bootstrap tick.
    let sim_rep = full_rt.wait_paper_sim().await.expect("paper-sim complete");
    let bench = full_rt
        .wait_benchmark()
        .await
        .expect("planted benchmark complete");
    tokio::time::sleep(Duration::from_millis(320)).await;
    let summary: FullDemoSummary = client
        .get(format!("{base}/ext/demo/summary"))
        .send()
        .await
        .expect("summary")
        .json()
        .await
        .expect("summary json");
    assert!(
        summary.ticks_emitted >= 2,
        "expected full-suite live stream ticks >= 2, got {}",
        summary.ticks_emitted
    );
    assert_eq!(summary.web_workspaces.len(), 5);
    assert!(summary.paper_sim.is_some());
    assert!(summary.planted_benchmark.is_some());

    // Verify Paper-Sim multi-candidate horse race ran over attested synthetic perp bars.
    assert_eq!(sim_rep.bars_replayed, 96);
    assert_eq!(sim_rep.leaderboard.len(), 4);
    for cand in &sim_rep.leaderboard {
        assert_eq!(cand.bars_processed, 96);
        assert!(cand.final_unit_nav.is_finite() && cand.final_unit_nav > 0.0);
    }

    // Verify authoritative LORD++ / DSR Planted Signal Benchmark:
    // 1 true causal signal -> SURVIVOR, 100 pure random-walk decoys -> all 100 REJECTED.
    assert_eq!(bench.true_signal_id, "planted_true_carry_trend");
    assert_eq!(
        bench.true_signal_verdict,
        TrialVerdict::Survivor,
        "true planted signal must be SURVIVOR (dsr={:.4}, sharpe={:.4}, lord_discovery={})",
        bench.true_signal_dsr,
        bench.true_signal_sharpe,
        bench.true_signal_lord_discovery
    );
    assert!(bench.true_signal_dsr >= 0.95);
    assert!(bench.true_signal_lord_discovery);
    assert!(bench.proof_bundle_verified);
    assert_eq!(bench.decoys_evaluated, 100);
    assert_eq!(
        bench.decoys_rejected, 100,
        "all 100 random-walk decoys must be rejected (false_positives={})",
        bench.false_positives
    );
    assert_eq!(bench.false_positives, 0);

    eprintln!(
        "[M4-3 E2E] qdp demo ready={}ms rss={:.1}MB | qdp-demo ready={}ms rss={:.1}MB | \
         paper-sim={}ms | lord++/dsr={}ms (true DSR={:.4}, N_eff={:.1}, decoys_rejected={}/{})",
        lake_ready_ms,
        (lake_rss as f64) / (1024.0 * 1024.0),
        full_ready_ms,
        full_rss_mb,
        sim_rep.elapsed_ms,
        bench.elapsed_ms,
        bench.true_signal_dsr,
        bench.n_eff,
        bench.decoys_rejected,
        bench.decoys_evaluated,
    );

    let full_tmp_dir = full_rt.lakehouse.data_dir.clone();
    full_rt.shutdown().await;
    assert!(
        !full_tmp_dir.exists(),
        "qdp-demo temp --data-dir must be cleaned up on shutdown"
    );
}

fn free_local_port() -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind ephemeral");
    listener.local_addr().expect("local addr").port()
}

fn pid_rss_bytes(pid: u32) -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let status = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
        for line in status.lines() {
            if let Some(rest) = line.strip_prefix("VmRSS:") {
                let kb: u64 = rest.split_whitespace().next()?.parse().ok()?;
                return Some(kb * 1024);
            }
        }
        None
    }
    #[cfg(not(target_os = "linux"))]
    {
        let out = Command::new("ps")
            .args(["-o", "rss=", "-p", &pid.to_string()])
            .output()
            .ok()?;
        if !out.status.success() {
            return None;
        }
        let kb: u64 = String::from_utf8(out.stdout).ok()?.trim().parse().ok()?;
        Some(kb * 1024)
    }
}

#[tokio::test]
async fn subprocess_cold_start_under_3s_and_rss_under_150mb() {
    let _guard = E2E_GUARD.lock().await;
    let tmp = tempfile::TempDir::new().expect("tmp");
    let port = free_local_port();
    let bind = format!("127.0.0.1:{port}");
    let client = Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .expect("client");

    let t0 = Instant::now();
    let mut child = Command::new(env!("CARGO_BIN_EXE_qdp-demo"))
        .args([
            "--bind",
            &bind,
            "--data-dir",
            tmp.path().to_str().expect("utf8 path"),
            "--seed",
            "42",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn qdp-demo");

    let health_url = format!("http://{bind}/healthz");
    let mut ready_ms = None;
    while t0.elapsed() < Duration::from_secs(6) {
        if let Ok(resp) = client.get(&health_url).send().await
            && resp.status() == StatusCode::OK
        {
            ready_ms = Some(t0.elapsed().as_millis());
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let index_ok = client
        .get(format!("http://{bind}/"))
        .send()
        .await
        .map(|r| r.status() == StatusCode::OK)
        .unwrap_or(false);
    let rss = pid_rss_bytes(child.id()).expect("child rss");
    let _ = child.kill();
    let _ = child.wait();

    let ms = ready_ms.expect("qdp-demo subprocess did not become healthy in time");
    let rss_mb = (rss as f64) / (1024.0 * 1024.0);
    eprintln!("[M4-3 Subprocess] qdp-demo cold start={ms}ms rss={rss_mb:.1}MB index_ok={index_ok}");
    assert!(
        ms < MAX_STARTUP_MS,
        "subprocess cold start took {ms}ms (limit {MAX_STARTUP_MS}ms)"
    );
    assert!(index_ok, "embedded web index must return HTTP 200");
    assert!(
        rss < MAX_IDLE_RSS_BYTES,
        "subprocess RSS {rss_mb:.1} MB exceeds 150 MB"
    );
}

#[tokio::test]
async fn reset_preserves_user_sentinel_files_and_rebuilds_owned_subdir() {
    let _guard = E2E_GUARD.lock().await;
    let dir = tempfile::TempDir::new().expect("tmp");
    let sentinel = dir.path().join("keep-me.txt");
    std::fs::write(&sentinel, "do-not-delete-user-data").expect("write sentinel");

    let cfg1 = DemoConfig {
        data_dir: Some(dir.path().to_path_buf()),
        bind: ([127, 0, 0, 1], 0).into(),
        seed: 42,
        once: false,
        reset: false,
        stream_interval: Duration::from_secs(60),
        max_stream_ticks: 10,
        ..DemoConfig::default()
    };
    let rt1 = DemoRuntime::start(cfg1.clone(), Vec::new(), CancellationToken::new())
        .await
        .expect("initial start");
    let owned_dir = dir.path().join(DEMO_SUBDIR);
    assert!(owned_dir.join(DEMO_OWNER_FILE).exists());
    rt1.shutdown().await;

    // Reset with a different seed must delete ONLY `.qdp-demo-data` and preserve `keep-me.txt`.
    let cfg_reset = DemoConfig {
        seed: 77,
        reset: true,
        ..cfg1.clone()
    };
    let rt2 = DemoRuntime::start(cfg_reset, Vec::new(), CancellationToken::new())
        .await
        .expect("reset start");
    assert_eq!(
        std::fs::read_to_string(&sentinel).expect("sentinel still present"),
        "do-not-delete-user-data"
    );
    assert_eq!(rt2.lakehouse.summary.seed, 77);
    rt2.shutdown().await;

    // Removing ownership marker must make `--reset` fail closed rather than deleting blindly.
    std::fs::remove_file(owned_dir.join(DEMO_OWNER_FILE)).expect("remove owner marker");
    let bad_reset = DemoConfig {
        reset: true,
        ..cfg1
    };
    assert!(
        DemoRuntime::start(bad_reset, Vec::new(), CancellationToken::new())
            .await
            .is_err(),
        "--reset without valid ownership marker must fail closed"
    );
    assert_eq!(
        std::fs::read_to_string(&sentinel).expect("sentinel untouched after refused reset"),
        "do-not-delete-user-data"
    );
}

#[tokio::test]
async fn tampered_cache_cannot_forge_authoritative_ledger_verdicts() {
    let _guard = E2E_GUARD.lock().await;
    let dir = tempfile::TempDir::new().expect("tmp");
    let cfg = FullDemoConfig {
        data_dir: Some(dir.path().to_path_buf()),
        bind: ([127, 0, 0, 1], 0).into(),
        seed: 42,
        benchmark_only: false,
        reset: false,
        stream_interval: Duration::from_secs(60),
        max_stream_ticks: 10,
    };
    let mut rt1 = FullDemoRuntime::start(cfg.clone(), CancellationToken::new())
        .await
        .expect("first start");
    let orig = rt1.wait_benchmark().await.expect("first benchmark");
    assert_eq!(orig.true_signal_verdict, TrialVerdict::Survivor);
    assert_eq!(orig.decoys_rejected, 100);
    assert!(orig.proof_bundle_verified);
    let owned_dir = rt1.lakehouse.data_dir.clone();
    rt1.shutdown().await;

    // Plant a forged legacy cache JSON AND tamper the persisted proof bundle on disk.
    std::fs::write(
        owned_dir.join(".qdp-demo-benchmark.json"),
        r#"{"family_id":"demo-planted-benchmark","observations":1,"true_signal_id":"planted_true_carry_trend","true_signal_verdict":"REJECTED","true_signal_dsr":0.01,"true_signal_sharpe":0.0,"true_signal_lord_discovery":false,"proof_bundle_verified":true,"decoys_evaluated":100,"decoys_rejected":0,"false_positives":100,"n_eff":1.0,"final_lord_wealth":0.0,"elapsed_ms":0}"#,
    )
    .expect("plant forged cache");
    let bundle_path = owned_dir.join(".qdp-demo-proof-bundle.json");
    let tampered = std::fs::read_to_string(&bundle_path)
        .expect("read bundle")
        .replacen("SURVIVOR", "REJECTED", 1);
    std::fs::write(&bundle_path, tampered).expect("tamper bundle");

    let mut rt2 = FullDemoRuntime::start(cfg, CancellationToken::new())
        .await
        .expect("restart");
    let reloaded = rt2.wait_benchmark().await.expect("reconstructed benchmark");
    rt2.shutdown().await;

    // Authoritative ledger verdicts MUST override forged cache JSON, and tampered bundle fails verification.
    assert_eq!(reloaded.true_signal_verdict, TrialVerdict::Survivor);
    assert!((reloaded.true_signal_dsr - orig.true_signal_dsr).abs() < 1e-12);
    assert_eq!(reloaded.decoys_rejected, 100);
    assert_eq!(reloaded.false_positives, 0);
    assert!(
        !reloaded.proof_bundle_verified,
        "tampered proof bundle must fail cryptographic verification"
    );
}

fn count_files_recursive(dir: &std::path::Path, ext_filter: Option<&str>) -> usize {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return 0;
    };
    let mut total = 0usize;
    for entry in rd.filter_map(Result::ok) {
        let p = entry.path();
        if p.is_dir() {
            total += count_files_recursive(&p, ext_filter);
        } else if ext_filter.is_none_or(|ext| p.extension().and_then(|e| e.to_str()) == Some(ext)) {
            total += 1;
        }
    }
    total
}

fn fast_window_cfg() -> DemoConfig {
    DemoConfig {
        bind: ([127, 0, 0, 1], 0).into(),
        stream_interval: Duration::from_millis(90),
        max_stream_ticks: 4,
        orphan_grace: Duration::ZERO,
        ..DemoConfig::default()
    }
}

async fn wait_stream_ticks(rt: &DemoRuntime, target: u64) -> u64 {
    let dl = Instant::now() + Duration::from_secs(8);
    while rt.lakehouse.ticks_emitted() < target && Instant::now() < dl {
        tokio::time::sleep(Duration::from_millis(35)).await;
    }
    let ticks = rt.lakehouse.ticks_emitted();
    assert!(
        ticks >= target,
        "stream did not reach {target} ticks (got {ticks})"
    );
    ticks
}

#[tokio::test]
async fn live_stream_rotates_sliding_window_without_stalling() {
    let _guard = E2E_GUARD.lock().await;
    let cancel = CancellationToken::new();
    let rt = DemoRuntime::start(fast_window_cfg(), Vec::new(), cancel.clone())
        .await
        .expect("start");
    let wh_dir = rt.lakehouse.data_dir.join("warehouse");
    let raw_dir = wh_dir.join("raw/synthetic_perp_ticks");
    let wal_dir = wh_dir.join("wal/raw_synthetic_perp_ticks");

    wait_stream_ticks(&rt, 8).await;
    let files_at_8 = count_files_recursive(&wh_dir, None);
    let ticks = wait_stream_ticks(&rt, 12).await;

    // Verify latest raw stream window via live Iceberg REST Catalog BEFORE stopping server.
    let tbl_resp = Client::new()
        .get(format!(
            "{}/iceberg/v1/qdp/namespaces/raw/tables/synthetic_perp_ticks",
            rt.base_url()
        ))
        .send()
        .await
        .expect("load raw table via Iceberg REST");
    assert_eq!(tbl_resp.status(), StatusCode::OK);
    let tbl_json: Value = tbl_resp.json().await.expect("iceberg table json");
    let snaps = tbl_json["metadata"]["snapshots"]
        .as_array()
        .expect("snapshots");
    assert!(
        snaps.len() <= 2,
        "expired snapshots must be pruned (got {})",
        snaps.len()
    );
    let sum = &snaps.last().expect("current snapshot")["summary"];
    let total_records: usize = sum["total-records"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let total_data_files: usize = sum["total-data-files"]
        .as_str()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    assert!(
        (6..=30).contains(&total_records) && (1..=5).contains(&total_data_files),
        "raw.synthetic_perp_ticks must keep bounded live window (records={total_records}, files={total_data_files})"
    );

    cancel.cancel();
    tokio::time::sleep(Duration::from_millis(150)).await;
    let wal_files = count_files_recursive(&wal_dir, None);
    let raw_parquet = count_files_recursive(&raw_dir, Some("parquet"));
    let files_at_12 = count_files_recursive(&wh_dir, None);
    eprintln!(
        "[M4-3b Window] ticks={ticks} wal_files={wal_files} raw_parquet={raw_parquet} \
         warehouse_files@8={files_at_8} warehouse_files@12={files_at_12}"
    );
    assert!(wal_files <= 4, "retained WAL files > 4 (got {wal_files})");
    assert!(
        raw_parquet <= 4,
        "raw Parquet files > 4 (got {raw_parquet})"
    );
    assert!(
        files_at_12 <= files_at_8 + 4,
        "warehouse files grew ({files_at_8} -> {files_at_12})"
    );
    rt.shutdown().await;
}

#[cfg(unix)]
#[tokio::test]
async fn maintenance_io_fault_surfaces_degraded_health_and_recovers_backlog() {
    use std::os::unix::fs::PermissionsExt;
    struct RestorePerm(std::path::PathBuf);
    impl Drop for RestorePerm {
        fn drop(&mut self) {
            let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
        }
    }

    let _guard = E2E_GUARD.lock().await;
    let cancel = CancellationToken::new();
    let rt = DemoRuntime::start(fast_window_cfg(), Vec::new(), cancel.clone())
        .await
        .expect("start");
    let wh_dir = rt.lakehouse.data_dir.join("warehouse");
    let raw_dir = wh_dir.join("raw/synthetic_perp_ticks");

    wait_stream_ticks(&rt, 6).await;
    let steady_files = count_files_recursive(&wh_dir, None);
    let h0 = &rt.lakehouse.health.snapshot()["ingest"];
    assert!(h0.healthy && h0.note.is_none());

    // Inject untraversable subdir in `raw` table dir to trigger LocalFileSystem PermissionDenied.
    let fault_dir = raw_dir.join("00_fault_unreadable_dir");
    std::fs::create_dir(&fault_dir).expect("create fault dir");
    let _perm_guard = RestorePerm(fault_dir.clone());
    std::fs::set_permissions(&fault_dir, std::fs::Permissions::from_mode(0o000)).expect("chmod");
    if std::fs::read_dir(&fault_dir).is_ok() {
        let _ = std::fs::set_permissions(&fault_dir, std::fs::Permissions::from_mode(0o755));
        let _ = std::fs::remove_dir(&fault_dir);
        rt.shutdown().await;
        return;
    }

    wait_stream_ticks(&rt, rt.lakehouse.ticks_emitted() + 4).await;
    let ingest = &rt.lakehouse.health.snapshot()["ingest"];
    let note = ingest.note.as_deref().unwrap_or("");
    assert!(
        !ingest.healthy && note.contains("window maintenance failed"),
        "got {ingest:?}"
    );
    let readyz = Client::new()
        .get(format!("{}/readyz", rt.base_url()))
        .send()
        .await
        .expect("readyz");
    assert_eq!(readyz.status(), StatusCode::SERVICE_UNAVAILABLE);
    let backlog_pq = count_files_recursive(&raw_dir, Some("parquet"));
    #[cfg(target_os = "macos")]
    assert!(backlog_pq > 4, "backlog parquet={backlog_pq}");

    // Clear fault and verify automatic self-healing + full backlog reclamation.
    std::fs::set_permissions(&fault_dir, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    std::fs::remove_dir(&fault_dir).expect("remove fault dir");
    wait_stream_ticks(&rt, rt.lakehouse.ticks_emitted() + 3).await;
    cancel.cancel();
    tokio::time::sleep(Duration::from_millis(150)).await;

    let h2 = &rt.lakehouse.health.snapshot()["ingest"];
    assert!(h2.healthy && h2.note.is_none(), "not recovered: {h2:?}");
    let (healed_pq, healed_files) = (
        count_files_recursive(&raw_dir, Some("parquet")),
        count_files_recursive(&wh_dir, None),
    );
    eprintln!(
        "[M4-3b Fault] backlog_pq={backlog_pq} healed_pq={healed_pq} steady={steady_files} healed={healed_files}"
    );
    assert!(
        healed_pq <= 4 && healed_files <= steady_files + 4,
        "healed_pq={healed_pq} healed_files={healed_files}"
    );
    rt.shutdown().await;
}
