//! `qdp bench`: ADR-0002 D7 scale envelope S1–S13, each measured against the real engines
//! (`qdp-lake`, `qdp-catalog`, `qdp-query`, `qdp-access`, `qdp-ingest`, `qdp-quality`,
//! `qdp-scheduler` and the multi-role [`crate::QdpRuntime`]). Multi-scenario runs isolate every
//! scenario in a child `qdp bench` process so RSS readings start from a clean heap.

mod access;
mod fixture;
mod lake;
mod ops;
mod runtime;
mod stream;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::PathBuf;
use std::process::{Command, ExitCode};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub type BenchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Report schema identifier written into every JSON artifact.
pub const REPORT_SCHEMA: &str = "qdp.bench.v1";
const CATALOG_ENV: &str = "QDP_BENCH_CATALOG_URL";

/// `(id, title)` of every scenario, in execution order.
pub const SCENARIOS: [(&str, &str); 13] = [
    ("S1", "metadata.json & commit p95, 10k commits"),
    ("S2", "single-symbol day read amplification"),
    ("S3", "overwrite + append: no loss, explicit"),
    ("S4", "backfill N=1/4/16: no dups, monotonic"),
    ("S5", "rolling writer, one partition, RSS"),
    ("S6", "1m WAL host loss: sealed rows, RPO"),
    ("S7", "Flight SQL DoGet throughput"),
    ("S8", "freshness staleness MTTD (cycles)"),
    ("S9", "ReadReceiptV2 ledger coverage"),
    ("S10", "Tier-1 all roles: cold start & RSS"),
    ("S11", "tampered / forged tickets rejected"),
    ("S12", "REST loadTable 403, zero vended creds"),
    ("S13", "72h x 15min stream commits: metadata"),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Profile {
    Ci,
    Scale,
}

/// Per-profile workload sizes; thresholds never depend on the profile.
#[derive(Debug, Clone)]
pub(crate) struct Params {
    pub s1_commits: usize,
    pub s1_maintain_every: usize,
    pub s2_sessions: usize,
    pub s3_rounds: usize,
    pub s4_partitions: usize,
    pub s5_bytes: u64,
    pub s6_minutes: i64,
    pub s7_batches: usize,
    pub s8_trials: i64,
    pub s9_reads: usize,
    pub s11_tickets: usize,
    pub s11_flips: usize,
    pub s12_requests: usize,
    pub s13_cycles: i64,
}

/// S2 symbols per day and S4 synthetic per-partition work (identical in both profiles).
pub(crate) const S2_SYMBOLS: usize = 16;
pub(crate) const S4_WORK: Duration = Duration::from_millis(50);

impl Profile {
    pub(crate) fn params(self) -> Params {
        fn by<T>(ci: bool, c: T, s: T) -> T {
            if ci { c } else { s }
        }
        let ci = self == Self::Ci;
        Params {
            s1_commits: by(ci, 200, 10_000),
            s1_maintain_every: by(ci, 50, 100),
            s2_sessions: by(ci, 40, 2_520),
            s3_rounds: by(ci, 6, 48),
            s4_partitions: by(ci, 96, 2_520),
            s5_bytes: by(ci, 48 << 20, 2 << 30),
            s6_minutes: by(ci, 30, 1_440),
            s7_batches: by(ci, 16, 382),
            s8_trials: by(ci, 8, 96),
            s9_reads: by(ci, 24, 400),
            s11_tickets: by(ci, 3, 32),
            s11_flips: by(ci, 6, 16),
            s12_requests: by(ci, 30, 402),
            s13_cycles: by(ci, 24, 288),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Check {
    pub name: String,
    #[serde(deserialize_with = "measured")]
    pub value: f64,
    pub op: String,
    pub threshold: f64,
    pub unit: String,
    pub pass: bool,
}

impl Check {
    pub(crate) fn new(name: &str, value: f64, op: &str, threshold: f64, unit: &str) -> Self {
        let pass = match op {
            "<" => value < threshold,
            "<=" => value <= threshold,
            ">" => value > threshold,
            ">=" => value >= threshold,
            _ => (value - threshold).abs() < 1e-9,
        };
        Self {
            name: name.into(),
            value,
            op: op.into(),
            threshold,
            unit: unit.into(),
            pass,
        }
    }
}

/// JSON has no NaN/Inf, so `serde_json` writes a non-finite measurement (an errored scenario,
/// an undetected S8 trial) as `null`; read it back as NaN so reports stay round-trippable.
fn measured<'de, D: serde::Deserializer<'de>>(d: D) -> Result<f64, D::Error> {
    Ok(Option::<f64>::deserialize(d)?.unwrap_or(f64::NAN))
}

/// Raw scenario measurement: the first check is the headline metric.
pub(crate) struct Outcome {
    pub checks: Vec<Check>,
    pub details: Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScenarioResult {
    pub id: String,
    pub title: String,
    pub metric: String,
    #[serde(deserialize_with = "measured")]
    pub value: f64,
    pub op: String,
    pub threshold: f64,
    pub unit: String,
    pub duration_ms: u64,
    pub pass: bool,
    pub checks: Vec<Check>,
    pub details: Value,
    pub error: Option<String>,
}

impl ScenarioResult {
    /// `metric = value unit (threshold op t)`.
    pub fn summary(&self) -> String {
        let (m, v, u, op, t) = (
            &self.metric,
            self.value,
            &self.unit,
            &self.op,
            self.threshold,
        );
        format!("{m} = {v:.4} {u} (threshold {op} {t})")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvFingerprint {
    pub os: String,
    pub arch: String,
    pub cpu_model: String,
    pub logical_cpus: usize,
    pub mem_total_bytes: u64,
    pub git_sha: String,
    pub git_dirty: bool,
    pub build: String,
    pub catalog_backend: String,
    pub object_store: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchReport {
    pub schema: String,
    pub profile: Profile,
    pub generated_at: String,
    pub env: EnvFingerprint,
    pub scenarios: Vec<ScenarioResult>,
    pub all_passed: bool,
}

#[derive(Debug, Clone)]
pub struct BenchArgs {
    pub profile: Profile,
    pub scenarios: Vec<&'static str>,
    pub json_out: Option<PathBuf>,
    pub md_out: Option<PathBuf>,
    pub catalog_url: Option<String>,
}

pub const USAGE: &str = "usage: qdp bench --profile ci|scale [--scenario S1[,S2..]] \
[--json-out FILE] [--md-out FILE] [--catalog-url postgres://ADMIN_URL]\n\
  Without --catalog-url each scenario uses a fresh SQLite WAL catalog; with a PostgreSQL admin URL\n\
  (or QDP_BENCH_CATALOG_URL) each scenario creates and drops its own database. S10 is always SQLite.";

/// External boundary: `qdp bench` arguments (everything after `bench`).
pub fn parse_args(args: &[String], env_url: Option<String>) -> Result<BenchArgs, String> {
    let (mut profile, mut sel, mut json_out, mut md_out, mut url) = (None, None, None, None, None);
    let mut it = args.iter();
    while let Some(flag) = it.next() {
        let mut val = || it.next().cloned().ok_or(format!("{flag} needs a value"));
        match flag.as_str() {
            "--profile" => {
                profile = Some(match val()?.as_str() {
                    "ci" => Profile::Ci,
                    "scale" => Profile::Scale,
                    other => return Err(format!("unknown profile `{other}` (ci|scale)")),
                });
            }
            "--scenario" => sel = Some(val()?),
            "--json-out" => json_out = Some(PathBuf::from(val()?)),
            "--md-out" => md_out = Some(PathBuf::from(val()?)),
            "--catalog-url" => url = Some(val()?),
            other => return Err(format!("unknown argument `{other}`")),
        }
    }
    let profile = profile.ok_or("--profile is required")?;
    let scenarios = match sel {
        None => SCENARIOS.iter().map(|(id, _)| *id).collect(),
        Some(raw) => (raw.split(','))
            .map(|t| {
                let t = t.trim().to_ascii_uppercase();
                (SCENARIOS.iter().map(|(id, _)| *id))
                    .find(|id| *id == t)
                    .ok_or(format!("unknown scenario `{t}` (S1..S13)"))
            })
            .collect::<Result<Vec<_>, _>>()?,
    };
    let catalog_url = url.or(env_url).filter(|u| !u.is_empty());
    if let Some(u) = &catalog_url
        && !(u.starts_with("postgres://") || u.starts_with("postgresql://"))
    {
        return Err("--catalog-url must be a postgres:// admin URL (SQLite is the default)".into());
    }
    Ok(BenchArgs {
        profile,
        scenarios,
        json_out,
        md_out,
        catalog_url,
    })
}

/// `qdp bench ...` entry point; non-zero exit when any scenario fails.
pub async fn cli_main(args: &[String]) -> ExitCode {
    let a = match parse_args(args, std::env::var(CATALOG_ENV).ok()) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("error: {e}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    let r = run(&a).await;
    for s in &r.scenarios {
        let v = if s.pass { "PASS" } else { "FAIL" };
        let (id, ms, sum) = (&s.id, s.duration_ms, s.summary());
        println!(
            "{v} {id:<4} {sum} in {ms} ms {}",
            s.error.as_deref().unwrap_or("")
        );
    }
    let written = (|| -> BenchResult<()> {
        if let Some(p) = &a.json_out {
            std::fs::write(p, serde_json::to_string_pretty(&r)? + "\n")?;
        }
        if let Some(p) = &a.md_out {
            std::fs::write(p, render_markdown(&r))?;
        }
        Ok(())
    })();
    if let Err(e) = &written {
        eprintln!("error: writing report: {e}");
    }
    ExitCode::from(u8::from(!(r.all_passed && written.is_ok())))
}

pub async fn run(a: &BenchArgs) -> BenchReport {
    let mut scenarios = Vec::new();
    for id in &a.scenarios {
        scenarios.push(match a.scenarios.len() {
            1 => run_in_process(id, a).await,
            _ => run_isolated(id, a),
        });
    }
    BenchReport {
        schema: REPORT_SCHEMA.into(),
        profile: a.profile,
        generated_at: chrono::Utc::now().to_rfc3339(),
        env: fingerprint(a),
        all_passed: scenarios.iter().all(|s| s.pass),
        scenarios,
    }
}

async fn run_in_process(id: &'static str, a: &BenchArgs) -> ScenarioResult {
    let t = Instant::now();
    let out = match fixture::Db::new(a.catalog_url.clone()) {
        Ok(db) => {
            let r = dispatch(id, &a.profile.params(), &db).await;
            db.cleanup().await;
            r
        }
        Err(e) => Err(e),
    };
    result(id, t, out)
}

fn result(id: &str, t: Instant, out: BenchResult<Outcome>) -> ScenarioResult {
    let (checks, details, error) = match out {
        Ok(o) if !o.checks.is_empty() => (o.checks, o.details, None),
        Ok(_) => (
            vec![],
            Value::Null,
            Some("scenario produced no checks".into()),
        ),
        Err(e) => (Vec::new(), Value::Null, Some(e.to_string())),
    };
    let nan = || Check::new("error", f64::NAN, "==", 0.0, "");
    let head = checks.first().cloned().unwrap_or_else(nan);
    let title = SCENARIOS.iter().find(|s| s.0 == id).map_or("", |s| s.1);
    ScenarioResult {
        id: id.into(),
        title: title.into(),
        metric: head.name,
        value: head.value,
        op: head.op,
        threshold: head.threshold,
        unit: head.unit,
        duration_ms: t.elapsed().as_millis() as u64,
        pass: error.is_none() && checks.iter().all(|c| c.pass),
        checks,
        details,
        error,
    }
}

/// Runs one scenario in a fresh `qdp bench` child; the catalog URL travels by env, never argv.
fn run_isolated(id: &str, a: &BenchArgs) -> ScenarioResult {
    let t = Instant::now();
    let res = (|| -> BenchResult<ScenarioResult> {
        let dir = tempfile::tempdir()?;
        let out = dir.path().join("scenario.json");
        let profile = format!("{:?}", a.profile).to_lowercase();
        let mut cmd = Command::new(std::env::current_exe()?);
        let argv = ["bench", "--profile", &profile, "--scenario", id];
        cmd.args(argv)
            .arg("--json-out")
            .arg(&out)
            .env_remove(CATALOG_ENV);
        if let Some(u) = &a.catalog_url {
            cmd.env(CATALOG_ENV, u);
        }
        let o = cmd.output()?;
        if !out.exists() {
            let err = String::from_utf8_lossy(&o.stderr);
            let cut = err.char_indices().rev().nth(600).map_or(0, |(i, _)| i);
            return Err(format!("child exited with {}: {}", o.status, &err[cut..]).into());
        }
        let mut rep: BenchReport = serde_json::from_slice(&std::fs::read(&out)?)?;
        let s = rep.scenarios.pop();
        s.ok_or_else(|| "child report has no scenario".into())
    })();
    res.unwrap_or_else(|e| result(id, t, Err(e)))
}

async fn dispatch(id: &str, p: &Params, db: &fixture::Db) -> BenchResult<Outcome> {
    match id {
        "S1" => lake::s1_commit_envelope(p, db).await,
        "S2" => lake::s2_read_amplification(p, db).await,
        "S3" => lake::s3_concurrent_writers(p, db).await,
        "S4" => ops::s4_scheduler_backfill(p, db).await,
        "S5" => lake::s5_rolling_writer_rss(p, db).await,
        "S6" => stream::s6_wal_host_loss(p, db).await,
        "S7" => access::s7_flight_throughput(p, db).await,
        "S8" => ops::s8_staleness_mttd(p, db).await,
        "S9" => access::s9_ledger_coverage(p, db).await,
        "S10" => runtime::s10_tier1_cold_start(p, db).await,
        "S11" => access::s11_ticket_tamper(p, db).await,
        "S12" => runtime::s12_rest_load_table(p, db).await,
        _ => stream::s13_stream_lifecycle(p, db).await,
    }
}

fn sh(cmd: &str, args: &[&str]) -> Option<String> {
    let o = Command::new(cmd).args(args).output().ok()?;
    let out = String::from_utf8_lossy(&o.stdout).trim().to_owned();
    o.status.success().then_some(out)
}

fn proc_field(file: &str, key: &str) -> Option<String> {
    let s = std::fs::read_to_string(file).ok()?;
    let line = s.lines().find(|l| l.starts_with(key))?;
    Some(line.split_once(':')?.1.trim().to_owned())
}

fn kib(v: Option<String>) -> Option<u64> {
    let k: u64 = v?.trim_end_matches("kB").trim().parse().ok()?;
    Some(k * 1024)
}

fn fingerprint(a: &BenchArgs) -> EnvFingerprint {
    let linux = cfg!(target_os = "linux");
    let (cpu, mem) = if linux {
        let mem = kib(proc_field("/proc/meminfo", "MemTotal"));
        (proc_field("/proc/cpuinfo", "model name"), mem)
    } else {
        let mem = sh("sysctl", &["-n", "hw.memsize"]).and_then(|v| v.parse().ok());
        (sh("sysctl", &["-n", "machdep.cpu.brand_string"]), mem)
    };
    let git_sha = sh("git", &["rev-parse", "HEAD"]).or_else(|| std::env::var("GITHUB_SHA").ok());
    let dirty = sh("git", &["status", "--porcelain", "--untracked-files=no"]);
    let pick = |c: bool, y: &str, n: &str| if c { y } else { n }.to_owned();
    EnvFingerprint {
        os: std::env::consts::OS.into(),
        arch: std::env::consts::ARCH.into(),
        cpu_model: cpu.unwrap_or_else(|| "unknown".into()),
        logical_cpus: std::thread::available_parallelism().map_or(1, |n| n.get()),
        mem_total_bytes: mem.unwrap_or(0),
        git_sha: git_sha.unwrap_or_else(|| "unknown".into()),
        git_dirty: dirty.is_some_and(|d| !d.is_empty()),
        build: pick(cfg!(debug_assertions), "debug", "release"),
        catalog_backend: pick(a.catalog_url.is_some(), "postgres", "sqlite-wal"),
        object_store: "file://".into(),
    }
}

pub fn render_markdown(r: &BenchReport) -> String {
    let env = serde_json::to_string(&r.env).unwrap_or_default();
    let (p, at) = (r.profile, &r.generated_at);
    let mut md = format!("# qdp bench ({p:?}) {at}\n\nenv: `{env}`\n\n");
    md += "| ID | headline (threshold) | duration | pass |\n|---|---|---|---|\n";
    for s in &r.scenarios {
        let (id, sum, ms, ok) = (&s.id, s.summary(), s.duration_ms, s.pass);
        md += &format!("| {id} | {sum} | {ms} ms | {ok} |\n");
    }
    md + &format!("\nall_passed: {}\n", r.all_passed)
}

/// Current resident set size: Linux `/proc/self/status`, elsewhere `ps -o rss=` (no `unsafe`).
pub(crate) fn rss_bytes() -> u64 {
    let kb = if cfg!(target_os = "linux") {
        proc_field("/proc/self/status", "VmRSS")
    } else {
        sh("ps", &["-o", "rss=", "-p", &std::process::id().to_string()])
    };
    kib(kb).unwrap_or(0)
}

/// Background RSS high-water sampler (25 ms; Linux also folds in `VmHWM`).
pub(crate) struct RssSampler {
    pub baseline: u64,
    peak: Arc<AtomicU64>,
    stop: Arc<AtomicBool>,
    handle: std::thread::JoinHandle<()>,
}

impl RssSampler {
    pub fn start() -> Self {
        let baseline = rss_bytes();
        let peak = Arc::new(AtomicU64::new(baseline));
        let stop = Arc::new(AtomicBool::new(false));
        let (p, s) = (peak.clone(), stop.clone());
        let handle = std::thread::spawn(move || {
            while !s.load(Ordering::Relaxed) {
                p.fetch_max(rss_bytes(), Ordering::Relaxed);
                std::thread::sleep(Duration::from_millis(25));
            }
        });
        Self {
            baseline,
            peak,
            stop,
            handle,
        }
    }

    /// Stops sampling and returns the peak resident bytes observed.
    pub fn finish(self) -> u64 {
        self.stop.store(true, Ordering::Relaxed);
        let _ = self.handle.join();
        let hwm = kib(proc_field("/proc/self/status", "VmHWM")).unwrap_or(0);
        self.peak.load(Ordering::Relaxed).max(rss_bytes()).max(hwm)
    }
}

pub(crate) const MIB: f64 = 1_048_576.0;

/// p-th percentile (nearest-rank) of an unsorted sample.
pub(crate) fn percentile(xs: &mut [f64], p: f64) -> f64 {
    xs.sort_by(f64::total_cmp);
    let rank = ((p / 100.0) * xs.len() as f64).ceil() as usize;
    xs.get(rank.clamp(1, xs.len().max(1)) - 1)
        .copied()
        .unwrap_or(0.0)
}
