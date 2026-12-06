//! `Paper-Venue` sandbox executor: hard `is_sandbox` guardrail, exact `lot_size`/`min_notional`
//! truncation, multi-sleeve netting, cursor pagination reconciliation, and `MarkPrice` stop readback.

use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use qdp_bt::{
    AssetMode, MarginTier, StrategyBarFrame, build_frame_ctx, frame_bar_matches_tick,
    frame_decision_time, tiered_maintenance_margin,
};
use qdp_core::{InstrumentId, TimestampUs};
use qdp_strategy::{DynStrategy, PortfolioSnapshot, StopLossHint, TargetPortfolio};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::{Gate1Input, SimError, compare_target_signals, norm_finite};

const QTY_EPS: f64 = 1e-12;
const RECON_EPS: f64 = 1e-9;
const US_PER_HOUR: i64 = 3_600_000_000;
const MAX_PAGES: usize = 10_000;

#[derive(Deserialize)]
struct RawSandboxEndpoint {
    url: String,
    is_sandbox: bool,
}

/// Validated sandbox-only endpoint: rejects live/production URLs, credentials, and `is_sandbox=false`,
/// including during Serde deserialization.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawSandboxEndpoint")]
pub struct SandboxEndpoint {
    url: String,
    is_sandbox: bool,
}

impl TryFrom<RawSandboxEndpoint> for SandboxEndpoint {
    type Error = SimError;
    fn try_from(raw: RawSandboxEndpoint) -> Result<Self, Self::Error> {
        Self::parse(&raw.url, raw.is_sandbox)
    }
}

impl SandboxEndpoint {
    pub fn parse(raw: &str, is_sandbox: bool) -> Result<Self, SimError> {
        let rej = |m: &str| SimError::LiveEndpointRejected(m.into());
        if !is_sandbox {
            return Err(rej("is_sandbox must be true"));
        }
        let t = raw.trim();
        let u = Url::parse(t).map_err(|e| rej(&e.to_string()))?;
        if !u.username().is_empty() || u.password().is_some() {
            return Err(rej("credentials in endpoint URL forbidden"));
        }
        let h = u.host_str().unwrap_or_default().to_ascii_lowercase();
        let ok = match u.scheme() {
            "memory" => h == "sandbox" || h.starts_with("sandbox."),
            "http" | "https" => {
                matches!(h.as_str(), "127.0.0.1" | "localhost" | "::1" | "[::1]")
                    || h.contains("testnet")
                    || h.contains("sandbox")
                    || h.contains("demo")
            }
            _ => false,
        };
        if !ok {
            return Err(rej(&format!("non-sandbox endpoint `{t}`")));
        }
        Ok(Self {
            url: t.into(),
            is_sandbox: true,
        })
    }
    pub fn as_str(&self) -> &str {
        &self.url
    }
    pub fn is_sandbox(&self) -> bool {
        self.is_sandbox
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueRules {
    pub symbol: String,
    pub mode: AssetMode,
    pub funding_interval_h: u8,
    pub contract_size: f64,
    pub margin_tiers: Vec<MarginTier>,
    pub bankruptcy_fee_rate: f64,
    pub lot_size: f64,
    pub min_notional: f64,
    pub tick_size: f64,
    pub maker_fee_rate: f64,
    pub taker_fee_rate: f64,
    pub half_spread_bps: f64,
    pub slippage_bps: f64,
}

pub fn round_down_lot_size(raw_qty: f64, lot_size: f64) -> Result<f64, SimError> {
    let (raw, step) = (
        norm_finite(raw_qty, "raw_qty")?,
        norm_finite(lot_size, "lot_size")?,
    );
    if step <= 0.0 {
        return Err(SimError::InvalidInput("lot_size <= 0".into()));
    }
    if raw == 0.0 {
        return Ok(0.0);
    }
    let d = |v| Decimal::try_from(v).map_err(|_| SimError::InvalidInput("decimal range".into()));
    let sign = if raw.is_sign_negative() {
        -Decimal::ONE
    } else {
        Decimal::ONE
    };
    let q = (d(raw)?.abs() / d(step)?).trunc() * d(step)? * sign;
    norm_finite(
        q.to_f64()
            .ok_or_else(|| SimError::InvalidInput("f64 range".into()))?,
        "qty",
    )
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderPlanDisposition {
    Submit,
    HoldOmitted,
    SkippedZeroDelta,
    FilteredBelowMinNotional,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct QuantizedOrderPlan {
    pub quantized_target_qty: f64,
    pub quantized_delta_qty: f64,
    pub estimated_notional: f64,
    pub is_taker: bool,
    pub disposition: OrderPlanDisposition,
}

pub fn net_and_quantize_order(
    tgt: &TargetPortfolio,
    inst: InstrumentId,
    cur_pos: f64,
    mark_px: f64,
    trade_px: f64,
    eq: f64,
    r: &VenueRules,
) -> Result<QuantizedOrderPlan, SimError> {
    let (cur, mpx, tpx) = (
        norm_finite(cur_pos, "cur_pos")?,
        norm_finite(mark_px, "mark_px")?,
        norm_finite(trade_px, "trade_px")?,
    );
    if tgt.targets.get(&inst).is_none_or(|e| e.sleeves.is_empty()) {
        return Ok(QuantizedOrderPlan {
            quantized_target_qty: round_down_lot_size(cur, r.lot_size)?,
            quantized_delta_qty: 0.0,
            estimated_notional: 0.0,
            is_taker: false,
            disposition: OrderPlanDisposition::HoldOmitted,
        });
    }
    let q_tgt = round_down_lot_size(
        tgt.net_quantity(inst, mpx, r.contract_size, eq)?,
        r.lot_size,
    )?;
    let q_dq = round_down_lot_size(norm_finite(q_tgt - cur, "delta")?, r.lot_size)?;
    let not = norm_finite(q_dq.abs() * r.contract_size * tpx.abs(), "notional")?;
    let disp = if q_dq.abs() <= QTY_EPS {
        OrderPlanDisposition::SkippedZeroDelta
    } else if not < r.min_notional {
        OrderPlanDisposition::FilteredBelowMinNotional
    } else {
        OrderPlanDisposition::Submit
    };
    Ok(QuantizedOrderPlan {
        quantized_target_qty: q_tgt,
        quantized_delta_qty: q_dq,
        estimated_notional: not,
        is_taker: tgt.is_any_taker(inst),
        disposition: disp,
    })
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum VenueResource {
    OpenOrders,
    Fills,
    Positions,
    MarkStops,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PaginatedPage<T> {
    pub items: Vec<T>,
    pub next_cursor: Option<String>,
    pub total_count: Option<usize>,
}

pub async fn fetch_all_pages<T: DeserializeOwned>(
    adapter: &dyn SandboxVenueAdapter,
    resource: VenueResource,
    symbol: Option<&str>,
    page_size: usize,
) -> Result<Vec<T>, SimError> {
    if page_size == 0 {
        return Err(SimError::PaginationError("page_size == 0".into()));
    }
    let (mut all, mut cur, mut seen, mut exp) = (Vec::new(), None, HashSet::new(), None);
    for _ in 0..MAX_PAGES {
        let p = adapter
            .list_page(resource, symbol, cur.as_deref(), page_size)
            .await?;
        if let Some(t) = p.total_count {
            if exp.is_some_and(|e| e != t) {
                return Err(SimError::PaginationError("total_count drift".into()));
            }
            exp = Some(t);
        }
        for v in p.items {
            all.push(serde_json::from_value(v)?);
        }
        match p.next_cursor {
            Some(n) if seen.insert(n.clone()) => cur = Some(n),
            Some(n) => return Err(SimError::PaginationError(format!("cyclic cursor `{n}`"))),
            None if exp.is_some_and(|t| all.len() != t) => {
                return Err(SimError::PaginationError(format!(
                    "truncated page: {} != {:?}",
                    all.len(),
                    exp
                )));
            }
            None => return Ok(all),
        }
    }
    Err(SimError::PaginationError("exceeded MAX_PAGES".into()))
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueOrderRequest {
    pub symbol: String,
    pub signed_qty: f64,
    pub ref_price: f64,
    pub is_taker: bool,
    pub timestamp_us: i64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenueFill {
    pub order_id: String,
    pub symbol: String,
    pub signed_qty: f64,
    pub fill_price: f64,
    pub fee_paid: f64,
    pub timestamp_us: i64,
}
pub type VenueOrderAck = VenueFill;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VenuePosition {
    pub symbol: String,
    pub signed_qty: f64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarkStopRequest {
    pub symbol: String,
    pub qty: f64,
    pub trigger_mark_price: f64,
    pub is_long_stop_below: bool,
    pub reduce_only: bool,
    pub timestamp_us: i64,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MarkStopOrder {
    pub stop_id: String,
    pub trigger_type: String,
    pub active: bool,
    #[serde(flatten)]
    pub req: MarkStopRequest,
}

#[async_trait]
pub trait SandboxVenueAdapter: Send + Sync {
    fn endpoint(&self) -> &SandboxEndpoint;
    fn venue_name(&self) -> &str;
    async fn place_order(&self, req: &VenueOrderRequest) -> Result<VenueOrderAck, SimError>;
    async fn place_mark_stop(&self, req: &MarkStopRequest) -> Result<MarkStopOrder, SimError>;
    async fn cancel_mark_stops(&self, symbol: &str) -> Result<usize, SimError>;
    /// Evaluate server-side `MARK_PRICE` stops against the bar's mark envelope and execute any
    /// triggered protective stop fills prior to strategy decision construction.
    #[allow(clippy::too_many_arguments)]
    async fn evaluate_mark_stops(
        &self,
        _symbol: &str,
        _mark_high: f64,
        _mark_low: f64,
        _prev_mark: f64,
        _cash: f64,
        _trade_price: f64,
        _timestamp_us: i64,
    ) -> Result<Vec<VenueFill>, SimError> {
        Ok(Vec::new())
    }
    /// Evaluate tiered maintenance-margin liquidation on leveraged perpetual positions and execute
    /// a forced liquidation fill when equity at `check_mark` breaches maintenance margin.
    #[allow(clippy::too_many_arguments)]
    async fn evaluate_liquidation(
        &self,
        _symbol: &str,
        _check_mark: f64,
        _ref_mark: f64,
        _cash: f64,
        _trade_price: f64,
        _timestamp_us: i64,
    ) -> Result<Option<VenueFill>, SimError> {
        Ok(None)
    }
    async fn list_page(
        &self,
        r: VenueResource,
        sym: Option<&str>,
        cur: Option<&str>,
        lim: usize,
    ) -> Result<PaginatedPage<Value>, SimError>;
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SandboxFaults {
    pub drop_stop_readback: bool,
    pub stop_qty_shortfall: f64,
    pub position_drift_qty: f64,
    pub fill_price_drift: f64,
    pub truncate_fills_page: bool,
}

#[derive(Default)]
struct MemState {
    next_id: u64,
    positions: BTreeMap<String, f64>,
    fills: Vec<VenueFill>,
    stops: Vec<MarkStopOrder>,
    faults: SandboxFaults,
}

pub struct InMemorySandboxVenue {
    endpoint: SandboxEndpoint,
    venue_name: String,
    rules: VenueRules,
    state: Mutex<MemState>,
}

impl InMemorySandboxVenue {
    pub fn new(
        name: impl Into<String>,
        ep: SandboxEndpoint,
        rules: VenueRules,
        faults: SandboxFaults,
    ) -> Self {
        Self {
            endpoint: ep,
            venue_name: name.into(),
            rules,
            state: Mutex::new(MemState {
                faults,
                ..MemState::default()
            }),
        }
    }
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, MemState>, SimError> {
        self.state
            .lock()
            .map_err(|_| SimError::VenueTransport("mutex poisoned".into()))
    }
    fn page<T: Serialize>(
        xs: &[T],
        cur: Option<&str>,
        lim: usize,
        trunc: bool,
    ) -> Result<PaginatedPage<Value>, SimError> {
        let off = cur.map_or(Ok(0), |c| {
            c.parse::<usize>()
                .map_err(|_| SimError::PaginationError(c.into()))
        })?;
        let (tot, end) = (xs.len(), (off + lim).min(xs.len()));
        let slice = if off >= tot { &[] } else { &xs[off..end] };
        let items = slice
            .iter()
            .map(serde_json::to_value)
            .collect::<Result<Vec<_>, _>>()?;
        Ok(PaginatedPage {
            items,
            next_cursor: (end < tot && !trunc).then(|| end.to_string()),
            total_count: Some(tot),
        })
    }
}

#[async_trait]
impl SandboxVenueAdapter for InMemorySandboxVenue {
    fn endpoint(&self) -> &SandboxEndpoint {
        &self.endpoint
    }
    fn venue_name(&self) -> &str {
        &self.venue_name
    }
    async fn place_order(&self, r: &VenueOrderRequest) -> Result<VenueOrderAck, SimError> {
        let mut st = self.lock()?;
        st.next_id += 1;
        let slip = if r.is_taker {
            (self.rules.half_spread_bps + self.rules.slippage_bps) / 10_000.0
        } else {
            0.0
        };
        let fill_price = r.ref_price + r.signed_qty.signum() * r.ref_price.abs() * slip;
        let rate = [self.rules.maker_fee_rate, self.rules.taker_fee_rate][usize::from(r.is_taker)];
        let fee_paid = r.signed_qty.abs() * self.rules.contract_size * fill_price.abs() * rate;
        let p = st.positions.entry(r.symbol.clone()).or_insert(0.0);
        *p = norm_finite(*p + r.signed_qty, "pos")?;
        let fill = VenueFill {
            order_id: format!("sbx-ord-{}", st.next_id),
            symbol: r.symbol.clone(),
            signed_qty: r.signed_qty,
            fill_price,
            fee_paid,
            timestamp_us: r.timestamp_us,
        };
        st.fills.push(fill.clone());
        Ok(fill)
    }
    async fn place_mark_stop(&self, r: &MarkStopRequest) -> Result<MarkStopOrder, SimError> {
        let mut st = self.lock()?;
        st.next_id += 1;
        let s = MarkStopOrder {
            stop_id: format!("sbx-stop-{}", st.next_id),
            trigger_type: "MARK_PRICE".into(),
            active: true,
            req: r.clone(),
        };
        if !st.faults.drop_stop_readback {
            st.stops.push(s.clone());
        }
        Ok(s)
    }
    async fn cancel_mark_stops(&self, sym: &str) -> Result<usize, SimError> {
        let (mut st, mut n) = (self.lock()?, 0);
        for s in &mut st.stops {
            if s.req.symbol == sym && s.active {
                (s.active, n) = (false, n + 1);
            }
        }
        Ok(n)
    }
    async fn evaluate_mark_stops(
        &self,
        sym: &str,
        mark_high: f64,
        mark_low: f64,
        prev_mark: f64,
        cash: f64,
        trade_price: f64,
        timestamp_us: i64,
    ) -> Result<Vec<VenueFill>, SimError> {
        let mut st = self.lock()?;
        let pos = st.positions.get(sym).copied().unwrap_or(0.0);
        if pos.abs() <= QTY_EPS {
            return Ok(Vec::new());
        }
        let mut triggered = false;
        for s in &st.stops {
            if !s.active || s.req.symbol != sym {
                continue;
            }
            let hit =
                (pos > 0.0 && s.req.is_long_stop_below && mark_low <= s.req.trigger_mark_price)
                    || (pos < 0.0
                        && !s.req.is_long_stop_below
                        && mark_high >= s.req.trigger_mark_price);
            if !hit {
                continue;
            }
            let beyond = self.rules.mode == AssetMode::LinearPerp && {
                let sn = pos.abs() * self.rules.contract_size * s.req.trigger_mark_price.abs();
                let mm = tiered_maintenance_margin(sn, &self.rules.margin_tiers)?;
                cash + pos * self.rules.contract_size * (s.req.trigger_mark_price - prev_mark) < mm
            };
            if !beyond {
                triggered = true;
                break;
            }
        }
        if !triggered {
            return Ok(Vec::new());
        }
        for s in &mut st.stops {
            if s.req.symbol == sym && s.active {
                s.active = false;
            }
        }
        st.next_id += 1;
        let slip = (self.rules.half_spread_bps + self.rules.slippage_bps) / 10_000.0;
        let cq = -pos;
        let fill_price = trade_price - pos.signum() * trade_price.abs() * slip;
        let fee_paid =
            cq.abs() * self.rules.contract_size * fill_price.abs() * self.rules.taker_fee_rate;
        st.positions.insert(sym.to_owned(), 0.0);
        let fill = VenueFill {
            order_id: format!("sbx-stop-fill-{}", st.next_id),
            symbol: sym.to_owned(),
            signed_qty: cq,
            fill_price,
            fee_paid,
            timestamp_us,
        };
        st.fills.push(fill.clone());
        Ok(vec![fill])
    }
    async fn evaluate_liquidation(
        &self,
        sym: &str,
        check_mark: f64,
        ref_mark: f64,
        cash: f64,
        trade_price: f64,
        timestamp_us: i64,
    ) -> Result<Option<VenueFill>, SimError> {
        if self.rules.mode != AssetMode::LinearPerp {
            return Ok(None);
        }
        let mut st = self.lock()?;
        let pos = st.positions.get(sym).copied().unwrap_or(0.0);
        if pos.abs() <= QTY_EPS {
            return Ok(None);
        }
        let cs = self.rules.contract_size;
        let eq = norm_finite(cash + pos * cs * (check_mark - ref_mark), "liq_eq")?;
        let notional = norm_finite(pos.abs() * cs * check_mark.abs(), "liq_notional")?;
        let mm = tiered_maintenance_margin(notional, &self.rules.margin_tiers)?;
        if eq >= mm {
            return Ok(None);
        }
        for s in &mut st.stops {
            if s.req.symbol == sym && s.active {
                s.active = false;
            }
        }
        st.next_id += 1;
        let slip = (self.rules.half_spread_bps + self.rules.slippage_bps) / 10_000.0;
        let cq = -pos;
        let fill_price = trade_price - pos.signum() * trade_price.abs() * slip;
        let fee = cq.abs() * cs * fill_price.abs() * self.rules.taker_fee_rate;
        let bfee = notional * self.rules.bankruptcy_fee_rate;
        st.positions.insert(sym.to_owned(), 0.0);
        let fill = VenueFill {
            order_id: format!("sbx-liq-fill-{}", st.next_id),
            symbol: sym.to_owned(),
            signed_qty: cq,
            fill_price,
            fee_paid: norm_finite(fee + bfee, "liq_fee")?,
            timestamp_us,
        };
        st.fills.push(fill.clone());
        Ok(Some(fill))
    }
    async fn list_page(
        &self,
        res: VenueResource,
        sym: Option<&str>,
        cur: Option<&str>,
        lim: usize,
    ) -> Result<PaginatedPage<Value>, SimError> {
        let st = self.lock()?;
        match res {
            VenueResource::OpenOrders => Self::page::<VenueFill>(&[], cur, lim, false),
            VenueResource::Fills => {
                let fp_d = st.faults.fill_price_drift;
                let xs: Vec<_> = st
                    .fills
                    .iter()
                    .filter(|f| sym.is_none_or(|s| f.symbol == s))
                    .map(|f| VenueFill {
                        fill_price: f.fill_price + fp_d,
                        ..f.clone()
                    })
                    .collect();
                Self::page(&xs, cur, lim, st.faults.truncate_fills_page)
            }
            VenueResource::Positions => {
                let d = st.faults.position_drift_qty;
                let xs: Vec<_> = st
                    .positions
                    .iter()
                    .map(|(s, &q)| VenuePosition {
                        symbol: s.clone(),
                        signed_qty: q + d,
                    })
                    .collect();
                Self::page(&xs, cur, lim, false)
            }
            VenueResource::MarkStops => {
                let sf = st.faults.stop_qty_shortfall;
                let xs: Vec<_> = st
                    .stops
                    .iter()
                    .filter(|x| x.active && sym.is_none_or(|s| x.req.symbol == s))
                    .map(|x| {
                        let mut c = x.clone();
                        c.req.qty = (c.req.qty - sf).max(0.0);
                        c
                    })
                    .collect();
                Self::page(&xs, cur, lim, false)
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReconciliationDiff {
    pub timestamp_us: i64,
    pub kind: String,
    pub detail: String,
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PaperVenueConfig {
    pub instrument_id: InstrumentId,
    pub rules: VenueRules,
    pub initial_cash: f64,
    pub page_size: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PaperVenueRunResult {
    pub started_at: TimestampUs,
    pub ended_at: TimestampUs,
    pub targets: Vec<TargetPortfolio>,
    pub target_digests: Vec<String>,
    pub stop_readback_failures: Vec<String>,
    pub reconciliation_diffs: Vec<ReconciliationDiff>,
    #[serde(flatten)]
    pub gate1_input: Gate1Input,
}

pub struct PaperVenueRunner {
    config: PaperVenueConfig,
    adapter: Arc<dyn SandboxVenueAdapter>,
}

impl PaperVenueRunner {
    pub fn new(
        config: PaperVenueConfig,
        adapter: Arc<dyn SandboxVenueAdapter>,
    ) -> Result<Self, SimError> {
        let _ =
            SandboxEndpoint::parse(adapter.endpoint().as_str(), adapter.endpoint().is_sandbox())?;
        let funding_ok = match config.rules.mode {
            AssetMode::Spot => config.rules.funding_interval_h == 0,
            AssetMode::LinearPerp => matches!(config.rules.funding_interval_h, 1 | 2 | 4 | 8),
        };
        if config.page_size == 0
            || config.rules.lot_size <= 0.0
            || config.rules.contract_size <= 0.0
            || !config.rules.bankruptcy_fee_rate.is_finite()
            || config.rules.bankruptcy_fee_rate < 0.0
            || !funding_ok
        {
            return Err(SimError::InvalidInput("invalid PaperVenueConfig".into()));
        }
        let _ = tiered_maintenance_margin(0.0, &config.rules.margin_tiers)?;
        Ok(Self { config, adapter })
    }

    pub async fn run_replay(
        &self,
        strat: &dyn DynStrategy,
        frames: &[StrategyBarFrame],
        reference_targets: Option<&[TargetPortfolio]>,
    ) -> Result<PaperVenueRunResult, SimError> {
        if frames.is_empty() {
            return Err(SimError::InvalidInput("empty frames".into()));
        }
        if let Some(refs) = reference_targets
            && refs.len() != frames.len()
        {
            return Err(SimError::InvalidInput(
                "reference_targets length mismatch".into(),
            ));
        }
        let (inst, sym, ps, r) = (
            self.config.instrument_id,
            &self.config.rules.symbol,
            self.config.page_size,
            &self.config.rules,
        );
        let fs = i64::from(r.funding_interval_h) * US_PER_HOUR;
        let chk_fund = r.mode == AssetMode::LinearPerp && fs > 0;
        let mut prev_ts: Option<i64> = None;
        for f in frames {
            let gap_ok = !chk_fund
                || prev_ts
                    .is_none_or(|p| (f.tick.timestamp_us - 1).div_euclid(fs) <= p.div_euclid(fs));
            if f.bar.instrument_id != inst
                || !frame_bar_matches_tick(f, r.mode)
                || prev_ts.is_some_and(|p| f.tick.timestamp_us <= p)
                || !gap_ok
            {
                return Err(SimError::InvalidInput(
                    "invalid replay frame sequence".into(),
                ));
            }
            prev_ts = Some(f.tick.timestamp_us);
        }
        let (mut st, mut cash, mut pos, mut pm) = (
            strat.init_state(),
            self.config.initial_cash,
            0.0_f64,
            frames[0].tick.mark_price,
        );
        let mut last_fund: Option<i64> = None;
        let mut bankrupt = false;
        let mut active_stop: Option<(f64, StopLossHint)> = None;
        let mut acked_fills: Vec<VenueFill> = Vec::new();
        let (mut s_exp, mut s_ok) = (0usize, 0usize);
        let (mut s_fails, mut diffs, mut targets, mut digests) = (
            Vec::new(),
            Vec::new(),
            Vec::with_capacity(frames.len()),
            Vec::with_capacity(frames.len()),
        );
        let (mut marks, mut equities) = (
            Vec::with_capacity(frames.len()),
            Vec::with_capacity(frames.len()),
        );

        for (idx, f) in frames.iter().enumerate() {
            let (mut stop_triggered, mut liquidated) = (false, false);
            if !bankrupt && pos.abs() > QTY_EPS {
                let stop_fills = self
                    .adapter
                    .evaluate_mark_stops(
                        sym,
                        f.tick.mark_high,
                        f.tick.mark_low,
                        pm,
                        cash,
                        f.tick.trade_price,
                        f.tick.timestamp_us,
                    )
                    .await?;
                if !stop_fills.is_empty() {
                    for sf in stop_fills {
                        cash = norm_finite(
                            cash + (-sf.signed_qty) * r.contract_size * (sf.fill_price - pm)
                                - sf.fee_paid,
                            "cash",
                        )?;
                        pos = norm_finite(pos + sf.signed_qty, "pos")?;
                        acked_fills.push(sf);
                    }
                    if pos.abs() <= QTY_EPS {
                        active_stop = None;
                    }
                    stop_triggered = true;
                }
                if !stop_triggered && r.mode == AssetMode::LinearPerp && pos.abs() > QTY_EPS {
                    let wm = if pos > 0.0 {
                        f.tick.mark_low
                    } else {
                        f.tick.mark_high
                    };
                    if let Some(lf) = self
                        .adapter
                        .evaluate_liquidation(
                            sym,
                            wm,
                            pm,
                            cash,
                            f.tick.trade_price,
                            f.tick.timestamp_us,
                        )
                        .await?
                    {
                        cash = norm_finite(
                            cash + (-lf.signed_qty) * r.contract_size * (lf.fill_price - pm)
                                - lf.fee_paid,
                            "cash",
                        )?;
                        pos = norm_finite(pos + lf.signed_qty, "pos")?;
                        acked_fills.push(lf);
                        if pos.abs() <= QTY_EPS {
                            active_stop = None;
                        }
                        liquidated = true;
                    }
                }
                if pos.abs() > QTY_EPS {
                    cash = norm_finite(
                        cash + pos * r.contract_size * (f.tick.mark_price - pm),
                        "cash",
                    )?;
                }
            }
            let positions = if pos.abs() > QTY_EPS {
                BTreeMap::from([(inst, pos)])
            } else {
                BTreeMap::new()
            };
            let eq = if bankrupt { 0.0 } else { cash.max(0.0) };
            let nav = if self.config.initial_cash > 0.0 {
                eq / self.config.initial_cash
            } else {
                0.0
            };
            let dt = frame_decision_time(f);
            let pf = PortfolioSnapshot {
                as_of: dt,
                cash,
                total_equity: eq,
                unit_nav: nav,
                positions,
            };
            marks.push(f.tick.mark_price);
            equities.push(eq);
            let tgt = strat.on_bar(&mut st, &build_frame_ctx(inst, pf, f)?)?;
            let dig = tgt.canonical_sha256()?;
            let plan = net_and_quantize_order(
                &tgt,
                inst,
                pos,
                f.tick.mark_price,
                f.tick.trade_price,
                eq,
                r,
            )?;
            let mut changed = false;
            if !bankrupt
                && !stop_triggered
                && !liquidated
                && cash > 0.0
                && plan.disposition == OrderPlanDisposition::Submit
            {
                let ack = self
                    .adapter
                    .place_order(&VenueOrderRequest {
                        symbol: sym.clone(),
                        signed_qty: plan.quantized_delta_qty,
                        ref_price: f.tick.trade_price,
                        is_taker: plan.is_taker,
                        timestamp_us: f.tick.timestamp_us,
                    })
                    .await?;
                cash += ack.signed_qty * r.contract_size * (f.tick.mark_price - ack.fill_price)
                    - ack.fee_paid;
                pos = norm_finite(pos + ack.signed_qty, "pos")?;
                acked_fills.push(ack);
                changed = true;
            }
            if !bankrupt
                && chk_fund
                && f.tick.timestamp_us.rem_euclid(fs) == 0
                && last_fund != Some(f.tick.timestamp_us)
                && pos.abs() > QTY_EPS
            {
                let f_cf = -pos * r.contract_size * f.tick.mark_price.abs() * f.tick.funding_rate;
                cash = norm_finite(cash + f_cf, "cash")?;
                last_fund = Some(f.tick.timestamp_us);
            }
            if !bankrupt
                && r.mode == AssetMode::LinearPerp
                && pos.abs() > QTY_EPS
                && let Some(lf) = self
                    .adapter
                    .evaluate_liquidation(
                        sym,
                        f.tick.mark_price,
                        f.tick.mark_price,
                        cash,
                        f.tick.trade_price,
                        f.tick.timestamp_us,
                    )
                    .await?
            {
                cash = norm_finite(
                    cash + (-lf.signed_qty) * r.contract_size * (lf.fill_price - f.tick.mark_price)
                        - lf.fee_paid,
                    "cash",
                )?;
                pos = norm_finite(pos + lf.signed_qty, "pos")?;
                acked_fills.push(lf);
                if pos.abs() <= QTY_EPS {
                    active_stop = None;
                }
                liquidated = true;
            }
            if !bankrupt && cash <= 0.0 {
                bankrupt = true;
            }
            if bankrupt || pos.abs() <= QTY_EPS {
                if changed || active_stop.is_some() {
                    let _ = self.adapter.cancel_mark_stops(sym).await?;
                    active_stop = None;
                }
            } else {
                let has_target = tgt
                    .targets
                    .get(&inst)
                    .is_some_and(|e| !e.sleeves.is_empty());
                let desired = tgt.stop_loss(inst);
                if !has_target && desired.is_none() {
                    if active_stop.is_none() {
                        s_exp += 1;
                        s_fails.push(format!(
                            "bar {idx}: held open position {pos:.8} lacks protective stop"
                        ));
                    }
                } else {
                    let stop_changed = active_stop.as_ref().is_none_or(|(aq, asl)| {
                        (*aq - pos.abs()).abs() > RECON_EPS || desired != Some(*asl)
                    });
                    if changed || stop_changed {
                        let _ = self.adapter.cancel_mark_stops(sym).await?;
                        active_stop = None;
                        s_exp += 1;
                        match desired {
                            Some(sl) => {
                                let p = self
                                    .adapter
                                    .place_mark_stop(&MarkStopRequest {
                                        symbol: sym.clone(),
                                        qty: pos.abs(),
                                        trigger_mark_price: sl.trigger_mark_price,
                                        is_long_stop_below: sl.is_long_stop_below,
                                        reduce_only: sl.reduce_only,
                                        timestamp_us: f.tick.timestamp_us,
                                    })
                                    .await?;
                                let active: Vec<MarkStopOrder> = fetch_all_pages(
                                    self.adapter.as_ref(),
                                    VenueResource::MarkStops,
                                    Some(sym),
                                    ps,
                                )
                                .await?;
                                let matched = active.iter().find(|s| {
                                    s.stop_id == p.stop_id
                                        && s.active
                                        && s.trigger_type == "MARK_PRICE"
                                        && s.req.reduce_only == sl.reduce_only
                                        && s.req.is_long_stop_below == sl.is_long_stop_below
                                        && (s.req.trigger_mark_price - sl.trigger_mark_price).abs()
                                            <= (r.tick_size * 0.5).max(RECON_EPS)
                                        && (s.req.qty - pos.abs()).abs() <= RECON_EPS
                                });
                                if let Some(verified) = matched {
                                    s_ok += 1;
                                    active_stop = Some((verified.req.qty, sl));
                                } else {
                                    s_fails.push(format!(
                                        "bar {idx}: stop `{}` missing or undercovered",
                                        p.stop_id
                                    ));
                                }
                            }
                            None => {
                                s_fails.push(format!(
                                    "bar {idx}: open position {pos:.8} missing StopLossHint"
                                ));
                            }
                        }
                    }
                }
            }
            if changed || stop_triggered || liquidated || idx + 1 == frames.len() {
                let vp: Vec<VenuePosition> =
                    fetch_all_pages(self.adapter.as_ref(), VenueResource::Positions, None, ps)
                        .await?;
                let _oo: Vec<VenueOrderAck> = fetch_all_pages(
                    self.adapter.as_ref(),
                    VenueResource::OpenOrders,
                    Some(sym),
                    ps,
                )
                .await?;
                let fr: Result<Vec<VenueFill>, _> =
                    fetch_all_pages(self.adapter.as_ref(), VenueResource::Fills, Some(sym), ps)
                        .await;
                let vq = vp
                    .iter()
                    .find(|p| p.symbol == *sym)
                    .map_or(0.0, |p| p.signed_qty);
                if (vq - pos).abs() > RECON_EPS {
                    diffs.push(ReconciliationDiff {
                        timestamp_us: f.tick.timestamp_us,
                        kind: "position_mismatch".into(),
                        detail: format!("{pos:.8} != {vq:.8}"),
                    });
                }
                match fr {
                    Ok(xs) if xs.len() != acked_fills.len() => diffs.push(ReconciliationDiff {
                        timestamp_us: f.tick.timestamp_us,
                        kind: "fills_count_mismatch".into(),
                        detail: format!("{} != {}", acked_fills.len(), xs.len()),
                    }),
                    Ok(xs) => {
                        for (exp, act) in acked_fills.iter().zip(&xs) {
                            let same = act.order_id == exp.order_id
                                && act.symbol == exp.symbol
                                && (act.signed_qty - exp.signed_qty).abs() <= RECON_EPS
                                && (act.fill_price - exp.fill_price).abs() <= RECON_EPS
                                && (act.fee_paid - exp.fee_paid).abs() <= RECON_EPS
                                && act.timestamp_us == exp.timestamp_us;
                            if !same {
                                diffs.push(ReconciliationDiff {
                                    timestamp_us: f.tick.timestamp_us,
                                    kind: "fill_content_mismatch".into(),
                                    detail: format!(
                                        "order `{}` mismatch: expected {:?}, got {:?}",
                                        exp.order_id, exp, act
                                    ),
                                });
                            }
                        }
                    }
                    Err(e) => diffs.push(ReconciliationDiff {
                        timestamp_us: f.tick.timestamp_us,
                        kind: "pagination_failure".into(),
                        detail: e.to_string(),
                    }),
                }
            }
            pm = f.tick.mark_price;
            targets.push(tgt);
            digests.push(dig);
        }
        let (l1_bars_compared, max_abs_l1_drift, l1_digest_mismatches) = if let Some(refs) =
            reference_targets
        {
            let d =
                compare_target_signals(refs, &targets, inst, &marks, r.contract_size, &equities)?;
            (d.bars_compared, d.max_abs_qty_diff, d.digest_mismatches)
        } else {
            (0, 0.0, 0)
        };
        let (started_at, ended_at) = (
            frames[0].bar.open_time,
            frames[frames.len() - 1].bar.close_time,
        );
        let elapsed_days =
            (ended_at.as_micros() - started_at.as_micros()) as f64 / 86_400_000_000.0;
        let gate1_input = Gate1Input {
            elapsed_days,
            rebalance_count: acked_fills.len(),
            l1_bars_compared,
            max_abs_l1_drift,
            l1_digest_mismatches,
            stop_orders_expected: s_exp,
            stop_orders_confirmed: s_ok,
            reconciliation_discrepancies: diffs.len(),
        };
        Ok(PaperVenueRunResult {
            started_at,
            ended_at,
            targets,
            target_digests: digests,
            stop_readback_failures: s_fails,
            reconciliation_diffs: diffs,
            gate1_input,
        })
    }
}
