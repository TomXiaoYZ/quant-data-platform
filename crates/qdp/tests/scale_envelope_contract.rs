//! [M2-5] ADR-0002 D7 scale envelope contract: `qdp bench --profile ci` runs S1–S13 end to end on
//! the real engines (SQLite, plus PG16 when `QDP_TEST_PG_URL` is set), and the committed
//! `--profile scale` evidence JSON matches the report schema and declares every Draft-threshold
//! miss explicitly.

use qdp::bench::{BenchReport, Profile, REPORT_SCHEMA, SCENARIOS};
use std::path::PathBuf;
use std::process::Command;
use std::time::Instant;

const EVIDENCE: &str = "docs/evidence/2026-12-04-m2-5-s1-s13-scale-benchmark.json";

/// ADR-0002 S1–S13 headline metric, comparator and Draft threshold.
const DRAFT: [(&str, &str, &str, f64); 13] = [
    ("S1", "metadata_json_max_bytes", "<", 1_048_576.0),
    ("S2", "read_amplification_x", "<=", 3.0),
    ("S3", "rows_lost", "==", 0.0),
    ("S4", "duplicate_commits", "==", 0.0),
    ("S5", "peak_rss_delta_mib", "<", 512.0),
    ("S6", "sealed_rows_lost", "==", 0.0),
    ("S7", "rows_per_second", ">=", 10_000_000.0),
    ("S8", "mttd_max_cycles", "<=", 2.0),
    ("S9", "ledger_coverage_ratio", ">=", 1.0),
    ("S10", "cold_start_to_first_query_ms", "<", 3_000.0),
    ("S11", "rejection_ratio", ">=", 1.0),
    ("S12", "forbidden_ratio", ">=", 1.0),
    ("S13", "metadata_json_max_bytes", "<", 262_144.0),
];

fn holds(v: f64, op: &str, t: f64) -> bool {
    match op {
        "<" => v < t,
        "<=" => v <= t,
        ">" => v > t,
        ">=" => v >= t,
        _ => (v - t).abs() < 1e-9,
    }
}

/// Draft thresholds the committed scale evidence misses on its recording host; the report
/// documents each miss, and a re-recorded run must update this list rather than hide it.
const SCALE_MISSES: [&str; 1] = ["S5"];

/// Schema + verdict invariants shared by the CI run and the committed evidence: every verdict
/// must agree with its measured value, and exactly the declared `misses` may fail.
fn assert_report(r: &BenchReport, profile: Profile, misses: &[&str]) {
    assert_eq!(r.schema, REPORT_SCHEMA);
    assert_eq!(r.profile, profile);
    assert_eq!(r.scenarios.len(), 13);
    assert!(
        r.env.logical_cpus > 0 && r.env.mem_total_bytes > 0,
        "{:?}",
        r.env
    );
    assert_eq!(r.env.git_sha.len(), 40, "git sha: {}", r.env.git_sha);
    for (s, (id, _)) in r.scenarios.iter().zip(SCENARIOS) {
        assert_eq!(s.id, id);
        assert!(s.error.is_none(), "{id} errored: {:?}", s.error);
        assert!(!s.checks.is_empty() && s.unit == s.checks[0].unit);
        for c in &s.checks {
            assert_eq!(holds(c.value, &c.op, c.threshold), c.pass, "{id} {c:?}");
        }
        assert_eq!(s.pass, s.checks.iter().all(|c| c.pass), "{id}");
        let declared = misses.contains(&id);
        assert_eq!(s.pass, !declared, "{id} verdict vs declared misses: {s:?}");
        let (_, metric, op, t) = DRAFT.iter().find(|d| d.0 == id).copied().expect("draft");
        assert_eq!((s.metric.as_str(), s.op.as_str()), (metric, op), "{id}");
        if id != "S7" || profile == Profile::Scale {
            assert_eq!(s.threshold, t, "{id} threshold drifted from ADR-0002");
        }
    }
    assert_eq!(r.all_passed, misses.is_empty());
}

fn run_ci(pg_admin: Option<&str>) -> BenchReport {
    let tmp = tempfile::tempdir().expect("tmp");
    let (json, md) = (tmp.path().join("ci.json"), tmp.path().join("ci.md"));
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_qdp"));
    cmd.args(["bench", "--profile", "ci", "--json-out"])
        .arg(&json)
        .arg("--md-out")
        .arg(&md)
        .env_remove("QDP_BENCH_CATALOG_URL");
    if let Some(u) = pg_admin {
        cmd.env("QDP_BENCH_CATALOG_URL", u);
    }
    let t0 = Instant::now();
    let out = cmd.output().expect("spawn qdp bench");
    let secs = t0.elapsed().as_secs_f64();
    let stdout = String::from_utf8_lossy(&out.stdout);
    eprintln!("qdp bench --profile ci ({secs:.1}s):\n{stdout}");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        stdout.lines().filter(|l| l.starts_with("PASS ")).count(),
        13
    );
    let text = std::fs::read_to_string(&json).expect("json");
    let raw: serde_json::Value = serde_json::from_str(&text).expect("valid json");
    assert_eq!(raw["scenarios"].as_array().map(Vec::len), Some(13));
    // Clean-room: no temp paths, hostnames or catalog URLs leak into artifacts or stdout.
    let tmp_root = std::env::temp_dir().canonicalize().expect("tmp root");
    for blob in [
        text.as_str(),
        &stdout,
        &std::fs::read_to_string(&md).expect("md"),
    ] {
        assert!(!blob.contains("postgres://") && !blob.contains("sqlite://"));
        assert!(!blob.contains(&*tmp_root.to_string_lossy()) && !blob.contains("qdp-bench-"));
    }
    serde_json::from_str(&text).expect("report schema")
}

#[test]
fn non_finite_measurements_round_trip_as_failed_null_values() {
    let check = qdp::bench::Check {
        name: "error".into(),
        value: f64::INFINITY,
        op: "<=".into(),
        threshold: 2.0,
        unit: String::new(),
        pass: false,
    };
    let text = serde_json::to_string(&check).expect("ser");
    assert!(text.contains("\"value\":null"), "{text}");
    let back: qdp::bench::Check = serde_json::from_str(&text).expect("null reads back");
    assert!(back.value.is_nan() && !back.pass);
}

#[test]
fn ci_profile_verifies_all_thirteen_scenarios_end_to_end() {
    let bad = Command::new(env!("CARGO_BIN_EXE_qdp"))
        .args(["bench", "--profile", "bogus"])
        .output()
        .expect("spawn");
    assert_eq!(bad.status.code(), Some(2));
    let sqlite = run_ci(None);
    assert_report(&sqlite, Profile::Ci, &[]);
    assert_eq!(sqlite.env.catalog_backend, "sqlite-wal");
    match std::env::var("QDP_TEST_PG_URL") {
        Ok(pg) => {
            let r = run_ci(Some(&pg));
            assert_report(&r, Profile::Ci, &[]);
            assert_eq!(r.env.catalog_backend, "postgres");
        }
        Err(_) => eprintln!("QDP_TEST_PG_URL unset: PG16 leg skipped"),
    }
}

#[test]
fn scale_evidence_artifact_matches_schema_and_declares_every_threshold_miss() {
    let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
    let text = std::fs::read_to_string(root.join(EVIDENCE)).expect("committed evidence JSON");
    for leak in [
        "/Users/",
        "/home/",
        "/private/",
        "postgres://",
        "sqlite://",
        "qdp-bench-",
    ] {
        assert!(!text.contains(leak), "evidence leaks `{leak}`");
    }
    let r: BenchReport = serde_json::from_str(&text).expect("schema");
    assert_report(&r, Profile::Scale, &SCALE_MISSES);
    assert_eq!(r.env.build, "release");
    let d = |id: &str, k: &str| {
        let s = r.scenarios.iter().find(|s| s.id == id).expect("scenario");
        s.details[k].as_f64().unwrap_or(f64::NAN)
    };
    // Scale-profile workloads are the ADR-0002 sizes, not the CI smoke sizes.
    assert_eq!(d("S1", "commits"), 10_000.0);
    assert_eq!(d("S2", "sessions"), 2_520.0);
    assert_eq!(d("S4", "partitions"), 2_520.0);
    assert!(d("S5", "arrow_input_bytes") >= 2_147_483_648.0);
    assert!(d("S7", "batches") * d("S7", "rows_per_batch") >= 50_000_000.0);
    assert_eq!(d("S13", "cycles"), 288.0);
}
