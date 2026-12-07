//! [M4-3] Zero-Docker E2E contract tests for pure-lakehouse `qdp demo` and full-suite `qdp-demo`.

use qdp::demo::{
    DEMO_BEARER_TOKEN, DEMO_FIVE_LAYER_TABLES, DemoCliAction, DemoConfig, DemoRuntime,
    current_rss_bytes,
};
use qdp_demo::{FullDemoCliAction, FullDemoConfig, FullDemoRuntime, FullDemoSummary};
use qdp_trial_judge::TrialVerdict;
use reqwest::{Client, StatusCode};
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

const MAX_STARTUP_MS: u128 = 3_000;
const MAX_IDLE_RSS_BYTES: u64 = 150 * 1024 * 1024;

#[tokio::test]
async fn zero_docker_demo_starts_under_3s_and_filters_planted_signals() {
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
    assert!(
        lake_rss < MAX_IDLE_RSS_BYTES,
        "qdp demo RSS {} MB exceeds 150 MB",
        (lake_rss as f64) / (1024.0 * 1024.0)
    );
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
    assert!(
        full_rss < MAX_IDLE_RSS_BYTES,
        "qdp-demo idle RSS {full_rss_mb:.1} MB exceeds 150 MB"
    );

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

    // Wait for the background LORD++ / DSR Planted Signal Benchmark to complete, then let the
    // live synthetic stream emit at least one post-bootstrap tick before fetching summary.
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
    assert!(summary.planted_benchmark.is_some());

    // Verify Paper-Sim multi-candidate horse race ran over attested synthetic perp bars.
    assert_eq!(summary.paper_sim.bars_replayed, 96);
    assert_eq!(summary.paper_sim.leaderboard.len(), 4);
    for cand in &summary.paper_sim.leaderboard {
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
        summary.paper_sim.elapsed_ms,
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
