//! SEC EDGAR batch connector: a serializing `<= 10 req/s` pacer, raw response bytes hashed
//! while streaming (`content_sha256` is never computed over re-serialized JSON), CIK-sorted
//! output independent of completion order, and the asymmetric `companyfacts` watermark
//! (refetch when `latest_xbrl > watermark`, then persist `latest_acceptance`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use chrono::DateTime;
use futures::{StreamExt, TryStreamExt};
use qdp_core::TimestampUs;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tokio::time::Instant;

use crate::{IngestClock, IngestError, SystemClock};

/// Single raw SEC record guard (`32 MiB`); streamed partitions have no total cap.
pub const MAX_SEC_BODY_BYTES: usize = 32 * 1024 * 1024;

/// Serializing pacer: consecutive acquisitions are at least `1s / rate` apart, measured from
/// the previous actual release, so any one-second window holds at most `rate` requests.
pub struct SecRateLimiter {
    last: Mutex<Option<Instant>>,
    spacing: Duration,
}

impl SecRateLimiter {
    pub fn per_second(rate: u32) -> Self {
        let spacing = Duration::from_secs(1) / rate.clamp(1, 10);
        Self {
            last: Mutex::new(None),
            spacing,
        }
    }

    pub async fn acquire(&self) {
        let mut last = self.last.lock().await;
        if let Some(prev) = *last {
            tokio::time::sleep_until(prev + self.spacing).await;
        }
        *last = Some(Instant::now());
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawSecResponse {
    pub url: String,
    pub status: u16,
    /// Original response bytes, byte-for-byte.
    pub body: Vec<u8>,
    pub content_sha256: String,
    pub received_at: TimestampUs,
}

impl RawSecResponse {
    fn require(&self, status: u16) -> Result<(), IngestError> {
        let msg = || format!("{} HTTP {}", self.url, self.status);
        (self.status == status)
            .then_some(())
            .ok_or_else(|| IngestError::Connector(msg()))
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SubmissionsMeta {
    pub latest_acceptance: Option<TimestampUs>,
    pub latest_xbrl_acceptance: Option<TimestampUs>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompanyfactsOutcome {
    Fetched(RawSecResponse),
    Reused,
    /// `missing_companyfacts` warning: `http_404` or `missing_cik`.
    Missing(&'static str),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CikSync {
    pub cik: String,
    pub submissions: RawSecResponse,
    pub companyfacts: CompanyfactsOutcome,
    /// Watermark to persist after this sync.
    pub watermark: Option<TimestampUs>,
}

fn bad(field: &'static str, detail: impl Into<String>) -> IngestError {
    IngestError::InvalidPayload {
        field,
        detail: detail.into(),
    }
}

/// ASCII digits within `(0, 9_999_999_999]`, left-padded to 10 digits, deduplicated, ascending.
pub fn normalize_ciks<S: AsRef<str>>(raw: &[S]) -> Result<Vec<String>, IngestError> {
    let mut out = BTreeSet::new();
    for r in raw.iter().map(AsRef::as_ref) {
        let n = r
            .bytes()
            .all(|b| b.is_ascii_digit())
            .then(|| r.parse::<u64>().ok())
            .flatten();
        match n {
            Some(n) if (1..=9_999_999_999).contains(&n) => out.insert(format!("{n:010}")),
            _ => return Err(bad("cik", r)),
        };
    }
    Ok(out.into_iter().collect())
}

/// `latest_acceptance` and `latest_xbrl_acceptance` (UTC max) from `filings.recent`; when the
/// `isXBRL` array length disagrees with `acceptanceDateTime`, every filing counts as XBRL.
pub fn submissions_meta(raw: &[u8]) -> Result<SubmissionsMeta, IngestError> {
    #[derive(Deserialize, Default)]
    #[serde(default, rename_all = "camelCase")]
    struct Recent {
        acceptance_date_time: Vec<String>,
        #[serde(rename = "isXBRL")]
        is_xbrl: Vec<u8>,
    }
    #[derive(Deserialize)]
    struct Doc {
        filings: BTreeMap<String, Recent>,
    }
    let doc: Doc = serde_json::from_slice(raw)?;
    let recent = doc
        .filings
        .get("recent")
        .ok_or_else(|| bad("filings.recent", "missing"))?;
    let all_xbrl = recent.is_xbrl.len() != recent.acceptance_date_time.len();
    let mut meta = SubmissionsMeta::default();
    for (i, ts) in recent.acceptance_date_time.iter().enumerate() {
        let t = DateTime::parse_from_rfc3339(ts)
            .map_err(|e| bad("acceptanceDateTime", e.to_string()))?;
        let t = Some(TimestampUs(t.timestamp_micros()));
        meta.latest_acceptance = meta.latest_acceptance.max(t);
        if all_xbrl || recent.is_xbrl[i] == 1 {
            meta.latest_xbrl_acceptance = meta.latest_xbrl_acceptance.max(t);
        }
    }
    Ok(meta)
}

/// Writes the raw bytes as `<content_sha256>.json` via tmp + rename (no re-serialization).
pub fn write_checkpoint(dir: &Path, resp: &RawSecResponse) -> std::io::Result<PathBuf> {
    let path = dir.join(format!("{}.json", resp.content_sha256));
    let tmp = dir.join(format!(".{}.tmp", resp.content_sha256));
    std::fs::write(&tmp, &resp.body)?;
    std::fs::rename(&tmp, &path)?;
    Ok(path)
}

pub struct SecClient {
    http: reqwest::Client,
    base_url: String,
    limiter: Arc<SecRateLimiter>,
    clock: Arc<dyn IngestClock>,
}

impl SecClient {
    /// `http` must carry the SEC fair-access `User-Agent`.
    pub fn new(
        http: reqwest::Client,
        base_url: impl Into<String>,
        limiter: Arc<SecRateLimiter>,
    ) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_owned();
        Self {
            http,
            base_url,
            limiter,
            clock: Arc::new(SystemClock),
        }
    }

    pub async fn fetch_raw(&self, path: &str) -> Result<RawSecResponse, IngestError> {
        let err = |e: reqwest::Error| IngestError::Connector(e.to_string());
        self.limiter.acquire().await;
        let url = format!("{}{path}", self.base_url);
        let mut resp = self.http.get(&url).send().await.map_err(err)?;
        let status = resp.status().as_u16();
        let (mut body, mut hasher) = (Vec::new(), Sha256::new());
        while let Some(chunk) = resp.chunk().await.map_err(err)? {
            if body.len() + chunk.len() > MAX_SEC_BODY_BYTES {
                return Err(bad(
                    "sec_body",
                    format!("{url} exceeds {MAX_SEC_BODY_BYTES} bytes"),
                ));
            }
            hasher.update(&chunk);
            body.extend_from_slice(&chunk);
        }
        let content_sha256 = format!("{:x}", hasher.finalize());
        let received_at = self.clock.now_us();
        Ok(RawSecResponse {
            url,
            status,
            body,
            content_sha256,
            received_at,
        })
    }

    /// Submissions first; `companyfacts` only when `latest_xbrl > watermark` or no watermark.
    pub async fn sync_cik(
        &self,
        cik: &str,
        watermark: Option<TimestampUs>,
    ) -> Result<CikSync, IngestError> {
        let submissions = self
            .fetch_raw(&format!("/submissions/CIK{cik}.json"))
            .await?;
        submissions.require(200)?;
        let meta = submissions_meta(&submissions.body)?;
        let due = watermark.is_none() || meta.latest_xbrl_acceptance > watermark;
        let mut sync = CikSync {
            cik: cik.to_owned(),
            submissions,
            companyfacts: CompanyfactsOutcome::Reused,
            watermark,
        };
        if !due {
            return Ok(sync);
        }
        let facts = self
            .fetch_raw(&format!("/api/xbrl/companyfacts/CIK{cik}.json"))
            .await?;
        if facts.status == 404 {
            sync.companyfacts = CompanyfactsOutcome::Missing("http_404");
            return Ok(sync);
        }
        facts.require(200)?;
        #[derive(Deserialize)]
        struct Head {
            cik: Option<serde_json::Value>,
        }
        let head: Head = serde_json::from_slice(&facts.body)?;
        let got = match head.cik {
            None => {
                sync.companyfacts = CompanyfactsOutcome::Missing("missing_cik");
                return Ok(sync);
            }
            Some(serde_json::Value::String(s)) => normalize_ciks(&[s])?,
            Some(v) => normalize_ciks(&[v.to_string()])?,
        };
        if got != [cik] {
            return Err(bad(
                "companyfacts.cik",
                format!("requested {cik}, got {got:?}"),
            ));
        }
        sync.companyfacts = CompanyfactsOutcome::Fetched(facts);
        // Asymmetric on purpose: the persisted watermark is `latest_acceptance`.
        sync.watermark = meta.latest_acceptance;
        Ok(sync)
    }

    /// Concurrent prefetch; output is replayed in ascending CIK order.
    pub async fn sync_all<S: AsRef<str>>(
        &self,
        ciks: &[S],
        watermarks: &BTreeMap<String, TimestampUs>,
        concurrency: usize,
    ) -> Result<Vec<CikSync>, IngestError> {
        let ciks = normalize_ciks(ciks)?;
        let mut out: Vec<CikSync> = futures::stream::iter(ciks.iter())
            .map(|c| self.sync_cik(c, watermarks.get(c).copied()))
            .buffer_unordered(concurrency.max(1))
            .try_collect()
            .await?;
        out.sort_by(|a, b| a.cik.cmp(&b.cik));
        Ok(out)
    }
}
