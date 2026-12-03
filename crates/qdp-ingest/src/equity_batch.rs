//! Deterministic batch equity daily-bar connector: a batch becomes visible only after every
//! page succeeded, and HTTP 400 `_INVALID_SYMBOL` responses are bisected down to single
//! symbols that are quarantined while the rest of the batch is kept.

use chrono::NaiveDate;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::IngestError;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RawDailyBar {
    pub t: String,
    pub o: f64,
    pub h: f64,
    pub l: f64,
    pub c: f64,
    pub v: f64,
}

#[derive(Debug, Default, Clone, PartialEq)]
pub struct EquityBatchOutcome {
    /// Bars in request order (never `HashMap` iteration order).
    pub bars: IndexMap<String, Vec<RawDailyBar>>,
    /// Single symbols isolated by bisection; reported as warnings, never dropping the batch.
    pub invalid_symbols: Vec<String>,
}

#[derive(Deserialize)]
struct BarsPage {
    #[serde(default)]
    bars: IndexMap<String, Vec<RawDailyBar>>,
    next_page_token: Option<String>,
}

enum BatchResult {
    Complete(IndexMap<String, Vec<RawDailyBar>>),
    InvalidSymbol,
}

/// HTTP 400 counts as an invalid symbol only when the excerpt names an invalid symbol and is
/// not a malformed `symbols` parameter; every other failure is raised.
fn is_invalid_symbol(excerpt: &str) -> bool {
    let lower = excerpt.to_ascii_lowercase();
    lower.contains("invalid symbol") && !lower.contains("parameter")
}

pub struct EquityBatchClient {
    http: reqwest::Client,
    base_url: String,
    batch_size: usize,
}

impl EquityBatchClient {
    pub fn new(http: reqwest::Client, base_url: impl Into<String>, batch_size: usize) -> Self {
        let base_url = base_url.into().trim_end_matches('/').to_owned();
        Self {
            http,
            base_url,
            batch_size: batch_size.max(1),
        }
    }

    /// Fetches `day` for `symbols`, then re-queries symbols that were requested but neither
    /// returned nor confirmed invalid, at most `ceil(n / 100) / 2` extra batches.
    pub async fn fetch_daily(
        &self,
        symbols: &[String],
        day: NaiveDate,
    ) -> Result<EquityBatchOutcome, IngestError> {
        let mut out = EquityBatchOutcome::default();
        for chunk in symbols.chunks(self.batch_size) {
            self.fetch_bisect(chunk, day, &mut out).await?;
        }
        let missing: Vec<String> = symbols
            .iter()
            .filter(|s| !out.bars.contains_key(*s) && !out.invalid_symbols.contains(s))
            .cloned()
            .collect();
        for chunk in missing
            .chunks(self.batch_size)
            .take(symbols.len().div_ceil(100) / 2)
        {
            self.fetch_bisect(chunk, day, &mut out).await?;
        }
        out.bars = symbols
            .iter()
            .filter_map(|s| out.bars.shift_remove(s).map(|b| (s.clone(), b)))
            .collect();
        Ok(out)
    }

    async fn fetch_bisect(
        &self,
        symbols: &[String],
        day: NaiveDate,
        out: &mut EquityBatchOutcome,
    ) -> Result<(), IngestError> {
        let mut stack = vec![symbols.to_vec()];
        while let Some(batch) = stack.pop() {
            match self.fetch_all_pages(&batch, day).await? {
                BatchResult::Complete(bars) => {
                    for (symbol, rows) in bars {
                        out.bars.entry(symbol).or_default().extend(rows);
                    }
                }
                BatchResult::InvalidSymbol if batch.len() == 1 => out.invalid_symbols.extend(batch),
                BatchResult::InvalidSymbol => {
                    let (left, right) = batch.split_at(batch.len() / 2);
                    stack.push(right.to_vec());
                    stack.push(left.to_vec());
                }
            }
        }
        Ok(())
    }

    /// Collects every page into a private buffer; nothing is exposed unless all pages succeed.
    async fn fetch_all_pages(
        &self,
        symbols: &[String],
        day: NaiveDate,
    ) -> Result<BatchResult, IngestError> {
        let mut collected: IndexMap<String, Vec<RawDailyBar>> = IndexMap::new();
        let mut token: Option<String> = None;
        let err = |e: reqwest::Error| IngestError::Connector(e.to_string());
        loop {
            let mut query = vec![
                ("symbols", symbols.join(",")),
                ("timeframe", "1Day".into()),
                ("start", day.to_string()),
                ("end", day.to_string()),
            ];
            query.extend(token.take().map(|t| ("page_token", t)));
            let url = format!("{}/v2/stocks/bars", self.base_url);
            let resp = self.http.get(url).query(&query).send().await.map_err(err)?;
            let status = resp.status();
            let body = resp.bytes().await.map_err(err)?;
            if status == reqwest::StatusCode::BAD_REQUEST {
                let excerpt = String::from_utf8_lossy(&body[..body.len().min(512)]).into_owned();
                if is_invalid_symbol(&excerpt) {
                    return Ok(BatchResult::InvalidSymbol);
                }
                return Err(IngestError::Connector(format!("HTTP 400: {excerpt}")));
            }
            if !status.is_success() {
                return Err(IngestError::Connector(format!(
                    "HTTP {status} for {symbols:?}"
                )));
            }
            let page: BarsPage = serde_json::from_slice(&body)?;
            for (symbol, rows) in page.bars {
                collected.entry(symbol).or_default().extend(rows);
            }
            match page.next_page_token {
                Some(t) if !t.is_empty() => token = Some(t),
                _ => return Ok(BatchResult::Complete(collected)),
            }
        }
    }
}
