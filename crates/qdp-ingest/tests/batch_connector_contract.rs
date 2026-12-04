//! Batch connector contract against a loopback axum mock: page-atomic visibility, HTTP 400
//! invalid-symbol bisection, SEC raw-byte `content_sha256`, CIK order, pacing and watermarks.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::{Router, routing::get};
use chrono::NaiveDate;
use qdp_core::TimestampUs;
use qdp_ingest::{
    CompanyfactsOutcome as Cf, EquityBatchClient, IngestError, SecClient, SecRateLimiter,
    normalize_ciks, submissions_meta, write_checkpoint,
};
use sha2::{Digest, Sha256};
use tokio::time::Instant;

#[derive(Default)]
struct Mock {
    bar_requests: Mutex<Vec<(String, Option<String>)>>,
    sec_hits: Mutex<Vec<(Instant, String)>>,
    new_filing: AtomicBool,
}

type Shared = State<Arc<Mock>>;
type Reply = (StatusCode, String);

fn lock<T>(m: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    m.lock().unwrap_or_else(PoisonError::into_inner)
}

async fn bars(State(m): Shared, Query(q): Query<BTreeMap<String, String>>) -> Reply {
    let (symbols, token) = (
        q.get("symbols").cloned().unwrap_or_default(),
        q.get("page_token"),
    );
    lock(&m.bar_requests).push((symbols.clone(), token.cloned()));
    if !q.contains_key("asof") || q.get("asof") != q.get("start") {
        let msg = r#"{"message":"asof must pin the requested day"}"#;
        return (StatusCode::BAD_REQUEST, msg.into());
    }
    let list: Vec<&str> = symbols.split(',').collect();
    let bad = list.iter().find(|s| s.starts_with("BAD"));
    if list.contains(&"PARAM!") || bad.is_some() {
        let what = bad.map_or("symbols parameter".to_owned(), |b| format!("symbol: {b}"));
        return (
            StatusCode::BAD_REQUEST,
            format!(r#"{{"message":"invalid {what}"}}"#),
        );
    }
    if token.is_some() && list.contains(&"FLAKY") {
        return (StatusCode::INTERNAL_SERVER_ERROR, "upstream reset".into());
    }
    let (first, rest) = list.split_at(list.len().div_ceil(2));
    let (page, next) = if token.is_none() {
        (first, r#""p2""#)
    } else {
        (rest, "null")
    };
    let bar = r#"[{"t":"2026-11-20T05:00:00Z","o":1,"h":2,"l":0.5,"c":1.5,"v":100}]"#;
    let rows: Vec<String> = page.iter().map(|s| format!(r#""{s}":{bar}"#)).collect();
    let body = format!(
        r#"{{"bars":{{{}}},"next_page_token":{next}}}"#,
        rows.join(",")
    );
    (StatusCode::OK, body)
}

/// Irregular whitespace and key order: the hash must cover these exact bytes.
fn submissions_body(cik: &str, new_filing: bool) -> String {
    let (extra, flags) = match new_filing {
        true => (r#", "2026-11-30T21:00:00.000Z""#, "[1, 0, 1]"),
        false => ("", "[1, 0]"),
    };
    // `filings.files` (continuation pages) must be ignored, not parsed as `recent`.
    let files =
        format!(r#""files": [{{"name": "CIK{cik:0>10}-submissions-001.json", "filingCount": 3}}]"#);
    let times = format!(r#"["2026-11-20T16:05:00.000Z",  "2026-11-25T09:00:00.000Z"{extra}]"#);
    format!(
        "{{ \"filings\" : {{\"recent\": {{\"isXBRL\": {flags},\n  \"acceptanceDateTime\": {times}}}, {files}}}, \"cik\": \"{cik}\" }}"
    )
}

fn facts_body(cik: u64) -> String {
    format!("{{\"cik\" :{cik},\n \"entityName\": \"Synthetic\", \"facts\": {{}} }}")
}

async fn sec(State(m): Shared, Path((kind, file)): Path<(String, String)>) -> Reply {
    lock(&m.sec_hits).push((Instant::now(), format!("{kind}/{file}")));
    let cik = file.trim_start_matches("CIK").trim_end_matches(".json");
    let new_filing = m.new_filing.load(Ordering::SeqCst);
    match (kind.as_str(), cik.parse::<u64>().unwrap_or(0)) {
        ("big", _) => (StatusCode::OK, " ".repeat(33 * 1024 * 1024)),
        ("submissions", c) => (StatusCode::OK, submissions_body(&c.to_string(), new_filing)),
        (_, 789_019) => (StatusCode::NOT_FOUND, "{}".into()),
        (_, 1_018_724) => (StatusCode::OK, r#"{"entityName":"No Cik"}"#.into()),
        (_, 2) => (StatusCode::OK, facts_body(3)),
        (_, c) => (StatusCode::OK, facts_body(c)),
    }
}

async fn serve() -> (String, Arc<Mock>) {
    let mock = Arc::new(Mock::default());
    let app = Router::new()
        .route("/v2/stocks/bars", get(bars))
        .route("/{kind}/{file}", get(sec));
    let app = app
        .route("/api/xbrl/{kind}/{file}", get(sec))
        .with_state(mock.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move { axum::serve(listener, app).await.expect("serve") });
    (format!("http://{addr}"), mock)
}

fn ts(s: &str) -> Option<TimestampUs> {
    let t = chrono::DateTime::parse_from_rfc3339(s).expect("ts");
    Some(TimestampUs(t.timestamp_micros()))
}

fn hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect()
}

fn payload_err<T>(r: &Result<T, IngestError>, name: &str) -> bool {
    matches!(r, Err(IngestError::InvalidPayload { field, .. }) if *field == name)
}

#[tokio::test]
async fn batch_equity_bisect_and_sec_raw_sha256_watermark_invariants() {
    let (base, mock) = serve().await;
    let day = NaiveDate::from_ymd_opt(2026, 11, 20).expect("day");
    let equity = EquityBatchClient::new(reqwest::Client::new(), base.clone(), 100);
    let symbols = ["AAPL", "BAD1", "MSFT", "BAD2", "NVDA", "TSLA"].map(String::from);
    let out = equity.fetch_daily(&symbols, day).await.expect("batch");
    assert_eq!(out.invalid_symbols, ["BAD1", "BAD2"]);
    assert_eq!(
        out.bars.keys().collect::<Vec<_>>(),
        ["AAPL", "MSFT", "NVDA", "TSLA"]
    );
    assert!(out.bars.values().all(|b| b.len() == 1 && b[0].c == 1.5));
    let requests = lock(&mock.bar_requests).clone();
    let first_pages: Vec<&str> = requests
        .iter()
        .filter(|(_, t)| t.is_none())
        .map(|(s, _)| s.as_str())
        .collect();
    let bisection = "AAPL,BAD1,MSFT,BAD2,NVDA,TSLA AAPL,BAD1,MSFT AAPL BAD1,MSFT BAD1 MSFT \
        BAD2,NVDA,TSLA BAD2 NVDA,TSLA";
    assert_eq!(
        first_pages,
        bisection.split_whitespace().collect::<Vec<_>>()
    );
    // Page 1 succeeded but page 2 failed: nothing from the batch becomes visible.
    let flaky = equity
        .fetch_daily(&["AAPL".into(), "FLAKY".into()], day)
        .await;
    assert!(matches!(flaky, Err(IngestError::Connector(m)) if m.contains("500")));
    let page2 = |(s, t): &(String, Option<String>)| s == "AAPL,FLAKY" && t.is_some();
    assert!(lock(&mock.bar_requests).iter().any(page2));
    let param = equity.fetch_daily(&["PARAM!".into()], day).await;
    assert!(matches!(param, Err(IngestError::Connector(m)) if m.contains("parameter")));

    // CIK guard and ordering.
    let ciks = normalize_ciks(&["320193", "0000320193", "789019", "1018724"]).expect("ciks");
    assert_eq!(ciks, ["0000320193", "0000789019", "0001018724"]);
    for bad in ["0", "12a", "10000000000", ""] {
        assert!(normalize_ciks(&[bad]).is_err(), "{bad}");
    }
    let raw = submissions_body("320193", false);
    let meta = submissions_meta(raw.as_bytes()).expect("meta");
    assert_eq!(meta.latest_acceptance, ts("2026-11-25T09:00:00Z"));
    assert_eq!(meta.latest_xbrl_acceptance, ts("2026-11-20T16:05:00Z"));

    let http = reqwest::Client::builder().user_agent("qdp-contract-test ops@example.com");
    let limiter = Arc::new(SecRateLimiter::per_second(10));
    let sec_client = SecClient::new(http.build().expect("http"), base.clone(), limiter);
    let order = ["1018724", "789019", "320193"];
    let synced = sec_client
        .sync_all(&order, &BTreeMap::new(), 4)
        .await
        .expect("sync");
    assert_eq!(
        synced.iter().map(|s| s.cik.as_str()).collect::<Vec<_>>(),
        ciks
    );
    let apple = &synced[0];
    assert_eq!(
        apple.submissions.body,
        raw.as_bytes(),
        "raw bytes, never re-serialized"
    );
    assert_eq!(apple.submissions.content_sha256, hex(raw.as_bytes()));
    let Cf::Fetched(facts) = &apple.companyfacts else {
        panic!("companyfacts not fetched")
    };
    assert_eq!(facts.content_sha256, hex(facts_body(320_193).as_bytes()));
    assert_eq!(
        apple.watermark, meta.latest_acceptance,
        "persist latest_acceptance, not xbrl"
    );
    assert_eq!(
        (&synced[1].companyfacts, synced[1].watermark),
        (&Cf::Missing("http_404"), None)
    );
    assert_eq!(synced[2].companyfacts, Cf::Missing("missing_cik"));
    let dir = tempfile::tempdir().expect("tempdir");
    let path = write_checkpoint(dir.path(), facts).expect("checkpoint");
    assert_eq!(
        hex(&std::fs::read(&path).expect("read")),
        facts.content_sha256
    );

    // latest_xbrl (11-20) <= watermark (11-25): reuse; a new XBRL filing (11-30) refetches.
    let apple_facts = "companyfacts/CIK0000320193.json";
    let facts_hits = || {
        lock(&mock.sec_hits)
            .iter()
            .filter(|(_, p)| p == apple_facts)
            .count()
    };
    let reused = sec_client
        .sync_cik("0000320193", apple.watermark)
        .await
        .expect("reuse");
    assert_eq!(
        (reused.companyfacts, reused.watermark, facts_hits()),
        (Cf::Reused, apple.watermark, 1)
    );
    mock.new_filing.store(true, Ordering::SeqCst);
    let refetched = sec_client
        .sync_cik("0000320193", apple.watermark)
        .await
        .expect("refetch");
    assert!(matches!(refetched.companyfacts, Cf::Fetched(_)));
    assert_eq!(
        (refetched.watermark, facts_hits()),
        (ts("2026-11-30T21:00:00Z"), 2)
    );
    assert!(payload_err(
        &sec_client.sync_cik("0000000002", None).await,
        "companyfacts.cik"
    ));
    assert!(payload_err(
        &sec_client.fetch_raw("/big/CIK1.json").await,
        "sec_body"
    ));

    // <= 10 req/s: any 11 consecutive SEC requests span at least ~1 s.
    let hits: Vec<Instant> = lock(&mock.sec_hits).iter().map(|(t, _)| *t).collect();
    assert!(hits.len() >= 11);
    let min_span = hits
        .windows(11)
        .map(|w| w[10] - w[0])
        .min()
        .expect("windows");
    assert!(
        min_span >= Duration::from_millis(950),
        "SEC pacing exceeded 10 req/s: {min_span:?}"
    );
}
