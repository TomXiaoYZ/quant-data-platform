//! `Paper-Venue` sandbox executor: exact official sandbox host allowlist, exact `Decimal`
//! `lot_size`/`min_notional` quantization, monotonic [`CausalFrameScheduler`], integer-lot
//! `reduce_only` `MarkPrice` stop readback with flat zero-residue check, full-account
//! bidirectional pagination reconciliation, and sealed [`PaperVenueRunArtifact`].

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use ed25519_dalek::VerifyingKey;
use qdp_access::{TrialLedger, canonical_json_string, is_sha256_hex, sha256_hex};
use qdp_bt::engine::accounting_config_digest_sha256;
use qdp_bt::{
    AssetMode, BacktestEngine, BacktestError, CausalFrameScheduler, Clock, FrozenBacktestBaseline,
    InstrumentSpec, MarginTier, ReceiptEnvelope, StrategyBarFrame, StrategyInputReceipts,
    frame_bar_matches_tick, tiered_maintenance_margin, verify_strategy_input_receipts,
};
use qdp_core::{InstrumentId, TimestampUs};
use qdp_strategy::{DynStrategy, PortfolioSnapshot, StopLossHint, TargetPortfolio};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use url::Url;
use uuid::Uuid;

use crate::{Gate1Input, SimError, compare_target_signals, norm_finite};

const QTY_EPS: f64 = 1e-12;
const RECON_EPS: f64 = 1e-9;
const US_PER_HOUR: i64 = 3_600_000_000;
const MAX_PAGES: usize = 10_000;
pub const DEFAULT_MAX_OBSERVATION_GAP_US: i64 = 24 * US_PER_HOUR;

pub const OFFICIAL_SANDBOX_HOSTS: &[&str] = &[
    "testnet.binancefuture.com",
    "testnet.binance.vision",
    "demo-fapi.binance.com",
    "api-testnet.bybit.com",
    "api-demo.bybit.com",
    "paper-api.alpaca.markets",
    "api-public.sandbox.exchange.coinbase.com",
    "demo-futures.kraken.com",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMode {
    LiveSandboxBurnIn,
    DeterministicReplay,
}

#[derive(Deserialize)]
struct RawSandboxEndpoint {
    url: String,
    is_sandbox: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(try_from = "RawSandboxEndpoint")]
pub struct SandboxEndpoint {
    url: String,
    is_sandbox: bool,
}
impl TryFrom<RawSandboxEndpoint> for SandboxEndpoint {
    type Error = SimError;
    fn try_from(r: RawSandboxEndpoint) -> Result<Self, Self::Error> {
        Self::parse(&r.url, r.is_sandbox)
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
            "in-memory" | "memory" => h == "sandbox",
            "https" => OFFICIAL_SANDBOX_HOSTS.contains(&h.as_str()),
            _ => false,
        };
        if !ok {
            return Err(rej(&format!("non-allowlisted sandbox endpoint `{t}`")));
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
    pub fn is_remote_official_sandbox(&self) -> bool {
        let host_ok = |h: &str| OFFICIAL_SANDBOX_HOSTS.contains(&h.to_ascii_lowercase().as_str());
        Url::parse(&self.url)
            .ok()
            .is_some_and(|u| u.scheme() == "https" && u.host_str().is_some_and(host_ok))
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

fn to_dec(v: f64, label: &str) -> Result<Decimal, SimError> {
    Decimal::try_from(norm_finite(v, label)?)
        .map_err(|_| SimError::InvalidInput(format!("decimal {label}")))
}

pub fn qty_to_exact_lots(qty: f64, lot_size: f64) -> Result<Option<i128>, SimError> {
    let (q, step) = (to_dec(qty, "qty")?, to_dec(lot_size, "lot_size")?);
    if step <= Decimal::ZERO {
        return Err(SimError::InvalidInput("lot_size <= 0".into()));
    }
    let ratio = q / step;
    let rd = ratio.round();
    Ok(((ratio - rd).abs() <= Decimal::new(1, 9))
        .then(|| rd.to_i128())
        .flatten())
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
    let (dr, ds) = (to_dec(raw, "raw")?, to_dec(step, "step")?);
    let q = (dr.abs() / ds).trunc() * ds * Decimal::from(if raw < 0.0 { -1 } else { 1 });
    norm_finite(
        q.to_f64()
            .ok_or_else(|| SimError::InvalidInput("f64".into()))?,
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
    let disp = if q_dq.abs() <= (r.lot_size * 1e-6).min(QTY_EPS) {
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
            Some(n) => return Err(SimError::PaginationError(format!("cyclic `{n}`"))),
            None if exp.is_some_and(|t| all.len() != t) => {
                return Err(SimError::PaginationError(format!(
                    "truncated: {} != {:?}",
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

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionMedium {
    LocalInMemory,
    RemoteExchangeSandbox,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClockSource {
    Synthetic,
    SystemWallClock,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RemoteMediumSeal(String, String, String, String);
impl RemoteMediumSeal {
    pub(crate) fn mint(v: String, ep: String, obs: String, sid: String) -> Self {
        Self(v, ep, obs, sid)
    }
    pub(crate) fn matches(&self, v: &str, ep: &SandboxEndpoint) -> bool {
        self.0 == v && self.1 == ep.as_str()
    }
}

#[async_trait]
pub trait SandboxVenueAdapter: Send + Sync {
    fn endpoint(&self) -> &SandboxEndpoint;
    fn venue_name(&self) -> &str;
    /// Returns `true` only for non-replay live sandbox venue adapters eligible for Gate 1 burn-in.
    fn is_live_sandbox_adapter(&self) -> bool {
        false
    }
    fn is_in_memory_fixture(&self) -> bool {
        false
    }
    fn execution_medium(&self) -> ExecutionMedium {
        ExecutionMedium::LocalInMemory
    }
    #[doc(hidden)]
    fn remote_medium_seal(&self) -> Option<RemoteMediumSeal> {
        None
    }
    async fn place_order(&self, req: &VenueOrderRequest) -> Result<VenueOrderAck, SimError>;
    async fn place_mark_stop(&self, req: &MarkStopRequest) -> Result<MarkStopOrder, SimError>;
    async fn cancel_mark_stops(&self, symbol: &str) -> Result<usize, SimError>;
    #[allow(clippy::too_many_arguments)]
    async fn evaluate_mark_stops(
        &self,
        _sym: &str,
        _mh: f64,
        _ml: f64,
        _pm: f64,
        _cash: f64,
        _tp: f64,
        _ts: i64,
    ) -> Result<Vec<VenueFill>, SimError> {
        Ok(Vec::new())
    }
    #[allow(clippy::too_many_arguments)]
    async fn evaluate_liquidation(
        &self,
        _sym: &str,
        _cm: f64,
        _rm: f64,
        _cash: f64,
        _tp: f64,
        _ts: i64,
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
    pub cancel_stops_noop: bool,
    pub extra_open_orders: Vec<VenueFill>,
    pub extra_positions: BTreeMap<String, f64>,
    pub duplicate_position_row: bool,
    pub reverse_fills_order: bool,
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
        let positions = faults.extra_positions.clone();
        Self {
            endpoint: ep,
            venue_name: name.into(),
            rules,
            state: Mutex::new(MemState {
                positions,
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
    fn close_pos(
        &self,
        st: &mut MemState,
        (sym, pfx): (&str, &str),
        (pos, tp, xfee): (f64, f64, f64),
        ts: i64,
    ) -> Result<VenueFill, SimError> {
        st.stops
            .iter_mut()
            .filter(|s| s.req.symbol == sym && s.active)
            .for_each(|s| s.active = false);
        st.next_id += 1;
        let slip = (self.rules.half_spread_bps + self.rules.slippage_bps) / 10_000.0;
        let px = tp - pos.signum() * tp.abs() * slip;
        let fee = norm_finite(
            pos.abs() * self.rules.contract_size * px.abs() * self.rules.taker_fee_rate + xfee,
            "fee",
        )?;
        st.positions.insert(sym.to_owned(), 0.0);
        let fill = VenueFill {
            order_id: format!("{pfx}-{}", st.next_id),
            symbol: sym.to_owned(),
            signed_qty: -pos,
            fill_price: px,
            fee_paid: fee,
            timestamp_us: ts,
        };
        st.fills.push(fill.clone());
        Ok(fill)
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
        let sl = if off >= tot { &[] } else { &xs[off..end] };
        Ok(PaginatedPage {
            items: sl
                .iter()
                .map(serde_json::to_value)
                .collect::<Result<Vec<_>, _>>()?,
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
    fn is_in_memory_fixture(&self) -> bool {
        true
    }
    async fn place_order(&self, r: &VenueOrderRequest) -> Result<VenueOrderAck, SimError> {
        let mut st = self.lock()?;
        st.next_id += 1;
        let slip = if r.is_taker {
            (self.rules.half_spread_bps + self.rules.slippage_bps) / 10_000.0
        } else {
            0.0
        };
        let px = r.ref_price + r.signed_qty.signum() * r.ref_price.abs() * slip;
        let rate = [self.rules.maker_fee_rate, self.rules.taker_fee_rate][usize::from(r.is_taker)];
        let fee = r.signed_qty.abs() * self.rules.contract_size * px.abs() * rate;
        let p = st.positions.entry(r.symbol.clone()).or_insert(0.0);
        *p = norm_finite(*p + r.signed_qty, "pos")?;
        let fill = VenueFill {
            order_id: format!("sbx-ord-{}", st.next_id),
            symbol: r.symbol.clone(),
            signed_qty: r.signed_qty,
            fill_price: px,
            fee_paid: fee,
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
        let mut st = self.lock()?;
        if st.faults.cancel_stops_noop {
            return Ok(0);
        }
        let mut n = 0;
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
        mh: f64,
        ml: f64,
        pm: f64,
        cash: f64,
        tp: f64,
        ts: i64,
    ) -> Result<Vec<VenueFill>, SimError> {
        let mut st = self.lock()?;
        let pos = st.positions.get(sym).copied().unwrap_or(0.0);
        if pos.abs() <= (self.rules.lot_size * 1e-6).min(QTY_EPS) {
            return Ok(Vec::new());
        }
        let mut hit_any = false;
        for s in &st.stops {
            let hit = s.active
                && s.req.symbol == sym
                && s.req.reduce_only
                && ((pos > 0.0 && s.req.is_long_stop_below && ml <= s.req.trigger_mark_price)
                    || (pos < 0.0 && !s.req.is_long_stop_below && mh >= s.req.trigger_mark_price));
            if !hit {
                continue;
            }
            let beyond = self.rules.mode == AssetMode::LinearPerp && {
                let sn = pos.abs() * self.rules.contract_size * s.req.trigger_mark_price.abs();
                cash + pos * self.rules.contract_size * (s.req.trigger_mark_price - pm)
                    < tiered_maintenance_margin(sn, &self.rules.margin_tiers)?
            };
            if !beyond {
                hit_any = true;
                break;
            }
        }
        if !hit_any {
            return Ok(Vec::new());
        }
        Ok(vec![self.close_pos(
            &mut st,
            (sym, "sbx-stop-fill"),
            (pos, tp, 0.0),
            ts,
        )?])
    }
    async fn evaluate_liquidation(
        &self,
        sym: &str,
        cm: f64,
        rm: f64,
        cash: f64,
        tp: f64,
        ts: i64,
    ) -> Result<Option<VenueFill>, SimError> {
        if self.rules.mode != AssetMode::LinearPerp {
            return Ok(None);
        }
        let mut st = self.lock()?;
        let pos = st.positions.get(sym).copied().unwrap_or(0.0);
        if pos.abs() <= (self.rules.lot_size * 1e-6).min(QTY_EPS) {
            return Ok(None);
        }
        let cs = self.rules.contract_size;
        let eq = norm_finite(cash + pos * cs * (cm - rm), "liq_eq")?;
        let not = norm_finite(pos.abs() * cs * cm.abs(), "liq_notional")?;
        if eq >= tiered_maintenance_margin(not, &self.rules.margin_tiers)? {
            return Ok(None);
        }
        let bfee = not * self.rules.bankruptcy_fee_rate;
        Ok(Some(self.close_pos(
            &mut st,
            (sym, "sbx-liq-fill"),
            (pos, tp, bfee),
            ts,
        )?))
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
            VenueResource::OpenOrders => Self::page(
                &st.faults
                    .extra_open_orders
                    .iter()
                    .filter(|o| sym.is_none_or(|s| o.symbol == s))
                    .collect::<Vec<_>>(),
                cur,
                lim,
                false,
            ),
            VenueResource::Fills => {
                let d = st.faults.fill_price_drift;
                let mut xs: Vec<_> = st
                    .fills
                    .iter()
                    .filter(|f| sym.is_none_or(|s| f.symbol == s))
                    .map(|f| VenueFill {
                        fill_price: f.fill_price + d,
                        ..f.clone()
                    })
                    .collect();
                if st.faults.reverse_fills_order {
                    xs.reverse();
                }
                Self::page(&xs, cur, lim, st.faults.truncate_fills_page)
            }
            VenueResource::Positions => {
                let d = st.faults.position_drift_qty;
                let mut xs: Vec<_> = st
                    .positions
                    .iter()
                    .filter(|(s, _)| sym.is_none_or(|t| *s == t))
                    .map(|(s, &q)| VenuePosition {
                        symbol: s.clone(),
                        signed_qty: if *s == self.rules.symbol { q + d } else { q },
                    })
                    .collect();
                if st.faults.duplicate_position_row
                    && let Some(first) = xs.iter().find(|p| p.symbol == self.rules.symbol).cloned()
                {
                    xs.push(first);
                }
                Self::page(&xs, cur, lim, false)
            }
            VenueResource::MarkStops => {
                let sf = st.faults.stop_qty_shortfall;
                let xs: Vec<_> = st
                    .stops
                    .iter()
                    .filter(|x| x.active && sym.is_none_or(|s| x.req.symbol == s))
                    .map(|x| MarkStopOrder {
                        req: MarkStopRequest {
                            qty: (x.req.qty - sf).max(0.0),
                            ..x.req.clone()
                        },
                        ..x.clone()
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
    #[serde(default = "default_max_gap")]
    pub max_allowed_gap_us: i64,
}
fn default_max_gap() -> i64 {
    DEFAULT_MAX_OBSERVATION_GAP_US
}

#[derive(Clone)]
pub struct PaperVenueMetering<'a> {
    pub workspace_id: Uuid,
    pub family_id: &'a str,
    pub candidate_id: &'a str,
    pub trial_id: Option<&'a str>,
    pub gate_vk: &'a VerifyingKey,
    pub receipt: &'a ReceiptEnvelope,
    pub input_receipts: &'a StrategyInputReceipts,
    pub ledger: &'a TrialLedger,
    pub clock: Arc<dyn Clock>,
    pub at: Option<TimestampUs>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
struct ArtifactBody {
    execution_mode: ExecutionMode,
    adapter_is_live_sandbox: bool,
    execution_medium: ExecutionMedium,
    clock_source: ClockSource,
    strategy_spec_hash: String,
    instrument_id: InstrumentId,
    contract_size: f64,
    venue_name: String,
    sandbox_endpoint: String,
    workspace_id: Uuid,
    family_id: String,
    candidate_id: String,
    trial_id: String,
    baseline_sha256: Option<String>,
    attempt_ledger_entry_sha256: String,
    attempt_run_input_sha256: String,
    started_at: TimestampUs,
    ended_at: TimestampUs,
    targets: Vec<TargetPortfolio>,
    target_digests: Vec<String>,
    decision_marks: Vec<f64>,
    decision_equities: Vec<f64>,
    stop_readback_failures: Vec<String>,
    reconciliation_diffs: Vec<ReconciliationDiff>,
    gate1_input: Gate1Input,
}

#[derive(Deserialize)]
struct RawPaperVenueRunArtifact {
    body: ArtifactBody,
    artifact_sha256: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(try_from = "RawPaperVenueRunArtifact")]
pub struct PaperVenueRunArtifact {
    #[serde(rename = "body")]
    b: ArtifactBody,
    artifact_sha256: String,
}

fn f64_bits_hex(xs: &[f64], label: &str) -> Result<Vec<String>, SimError> {
    xs.iter()
        .map(|&v| Ok(format!("0x{:016x}", norm_finite(v, label)?.to_bits())))
        .collect()
}

pub(crate) fn paper_venue_batch_digest(
    mode: ExecutionMode,
    venue_name: &str,
    sandbox_endpoint: &str,
    strategy_spec_hash: &str,
    baseline_sha256: Option<&str>,
    run_input_sha256: &str,
) -> Result<String, SimError> {
    let v = json!([
        "qdp.paper_venue_batch.v1",
        mode,
        venue_name,
        sandbox_endpoint,
        strategy_spec_hash,
        baseline_sha256,
        run_input_sha256,
    ]);
    Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
}

fn artifact_hash(b: &ArtifactBody) -> Result<String, SimError> {
    let m_bits = f64_bits_hex(&b.decision_marks, "decision_mark")?;
    let e_bits = f64_bits_hex(&b.decision_equities, "decision_equity")?;
    let pre = json!({
        "domain": "qdp.paper_venue_run_artifact.v2", "execution_mode": b.execution_mode,
        "adapter_is_live_sandbox": b.adapter_is_live_sandbox,
        "execution_medium": b.execution_medium, "clock_source": b.clock_source,
        "strategy_spec_hash": b.strategy_spec_hash, "instrument_id": b.instrument_id,
        "contract_size": b.contract_size, "venue_name": b.venue_name,
        "sandbox_endpoint": b.sandbox_endpoint, "workspace_id": b.workspace_id,
        "family_id": b.family_id, "candidate_id": b.candidate_id, "trial_id": b.trial_id,
        "baseline_sha256": b.baseline_sha256,
        "attempt_ledger_entry_sha256": b.attempt_ledger_entry_sha256,
        "attempt_run_input_sha256": b.attempt_run_input_sha256,
        "started_at": b.started_at.as_micros(), "ended_at": b.ended_at.as_micros(),
        "target_digests": b.target_digests, "decision_marks_bits": m_bits,
        "decision_equities_bits": e_bits, "stop_readback_failures": b.stop_readback_failures,
        "reconciliation_diffs": b.reconciliation_diffs, "gate1_input": b.gate1_input,
    });
    Ok(sha256_hex(canonical_json_string(&pre)?.as_bytes()))
}

impl TryFrom<RawPaperVenueRunArtifact> for PaperVenueRunArtifact {
    type Error = SimError;
    fn try_from(raw: RawPaperVenueRunArtifact) -> Result<Self, Self::Error> {
        let b = raw.body;
        if b.targets.len() != b.target_digests.len()
            || b.targets.len() != b.decision_marks.len()
            || b.targets.len() != b.decision_equities.len()
        {
            return Err(SimError::InvalidInput(
                "artifact vector length mismatch".into(),
            ));
        }
        for (tgt, dig) in b.targets.iter().zip(&b.target_digests) {
            if tgt.canonical_sha256()? != *dig {
                return Err(SimError::InvalidInput(
                    "artifact target digest mismatch".into(),
                ));
            }
        }
        if !is_sha256_hex(&b.attempt_ledger_entry_sha256)
            || !is_sha256_hex(&b.attempt_run_input_sha256)
            || b.family_id.trim().is_empty()
            || b.candidate_id.trim().is_empty()
            || b.trial_id.trim().is_empty()
            || raw.artifact_sha256 != artifact_hash(&b)?
        {
            return Err(SimError::InvalidInput("artifact_sha256 mismatch".into()));
        }
        Ok(Self {
            b,
            artifact_sha256: raw.artifact_sha256,
        })
    }
}

macro_rules! art_get {
    ($s:ident; $($n:ident : $t:ty => $e:expr),* $(,)?) => { $( pub fn $n(&$s) -> $t { $e } )* };
}
impl PaperVenueRunArtifact {
    art_get!(self;
        execution_mode: ExecutionMode => self.b.execution_mode,
        adapter_is_live_sandbox: bool => self.b.adapter_is_live_sandbox,
        execution_medium: ExecutionMedium => self.b.execution_medium,
        clock_source: ClockSource => self.b.clock_source,
        strategy_spec_hash: &str => &self.b.strategy_spec_hash,
        instrument_id: InstrumentId => self.b.instrument_id,
        contract_size: f64 => self.b.contract_size,
        venue_name: &str => &self.b.venue_name,
        sandbox_endpoint: &str => &self.b.sandbox_endpoint,
        workspace_id: Uuid => self.b.workspace_id,
        family_id: &str => &self.b.family_id,
        candidate_id: &str => &self.b.candidate_id,
        trial_id: &str => &self.b.trial_id,
        baseline_sha256: Option<&str> => self.b.baseline_sha256.as_deref(),
        attempt_ledger_entry_sha256: &str => &self.b.attempt_ledger_entry_sha256,
        attempt_run_input_sha256: &str => &self.b.attempt_run_input_sha256,
        started_at: TimestampUs => self.b.started_at,
        ended_at: TimestampUs => self.b.ended_at,
        targets: &[TargetPortfolio] => &self.b.targets,
        target_digests: &[String] => &self.b.target_digests,
        decision_marks: &[f64] => &self.b.decision_marks,
        decision_equities: &[f64] => &self.b.decision_equities,
        stop_readback_failures: &[String] => &self.b.stop_readback_failures,
        reconciliation_diffs: &[ReconciliationDiff] => &self.b.reconciliation_diffs,
        gate1_input: &Gate1Input => &self.b.gate1_input,
        artifact_sha256: &str => &self.artifact_sha256,
    );
}

pub struct PaperVenueRunner {
    config: PaperVenueConfig,
    adapter: Arc<dyn SandboxVenueAdapter>,
}

fn mk_diff(ts: i64, kind: &str, detail: impl Into<String>) -> ReconciliationDiff {
    ReconciliationDiff {
        timestamp_us: ts,
        kind: kind.into(),
        detail: detail.into(),
    }
}

fn make_pf(
    inst: InstrumentId,
    (cash, init, pos, flat): (f64, f64, f64, f64),
    bk: bool,
    as_of: TimestampUs,
) -> PortfolioSnapshot {
    let total_equity = if bk { 0.0 } else { cash.max(0.0) };
    let unit_nav = if init > 0.0 { total_equity / init } else { 0.0 };
    let mut positions = BTreeMap::new();
    if pos.abs() > flat {
        positions.insert(inst, pos);
    }
    PortfolioSnapshot {
        as_of,
        cash,
        total_equity,
        unit_nav,
        positions,
    }
}

fn stop_side_ok(reduce_only: bool, below: bool, trig: f64, is_long: bool, mark: f64) -> bool {
    reduce_only && below == is_long && if is_long { trig < mark } else { trig > mark }
}

#[derive(Default)]
struct RunAcc {
    cash: f64,
    pos: f64,
    active_stop: Option<(String, i128, StopLossHint)>,
    acked: Vec<VenueFill>,
    active_reb: usize,
    stop_fills: usize,
    liq_fills: usize,
    s_exp: usize,
    s_ok: usize,
    s_fails: Vec<String>,
    diffs: Vec<ReconciliationDiff>,
}

impl RunAcc {
    fn diff(&mut self, ts: i64, kind: &str, detail: impl Into<String>) {
        self.diffs.push(mk_diff(ts, kind, detail));
    }
    fn settle_passive(
        &mut self,
        ref_m: f64,
        cs: f64,
        flat: f64,
        f: VenueFill,
        is_liq: bool,
    ) -> Result<(), SimError> {
        self.cash = norm_finite(
            self.cash + (-f.signed_qty) * cs * (f.fill_price - ref_m) - f.fee_paid,
            "cash",
        )?;
        self.pos = norm_finite(self.pos + f.signed_qty, "pos")?;
        self.acked.push(f);
        if is_liq {
            self.liq_fills += 1;
        } else {
            self.stop_fills += 1;
        }
        if self.pos.abs() <= flat {
            self.active_stop = None;
        }
        Ok(())
    }
}

impl PaperVenueRunner {
    pub fn new(
        config: PaperVenueConfig,
        adapter: Arc<dyn SandboxVenueAdapter>,
    ) -> Result<Self, SimError> {
        let _ =
            SandboxEndpoint::parse(adapter.endpoint().as_str(), adapter.endpoint().is_sandbox())?;
        let f_ok = match config.rules.mode {
            AssetMode::Spot => config.rules.funding_interval_h == 0,
            AssetMode::LinearPerp => matches!(config.rules.funding_interval_h, 1 | 2 | 4 | 8),
        };
        if config.page_size == 0
            || config.rules.lot_size <= 0.0
            || config.rules.contract_size <= 0.0
            || !config.rules.bankruptcy_fee_rate.is_finite()
            || config.rules.bankruptcy_fee_rate < 0.0
            || config.max_allowed_gap_us <= 0
            || !f_ok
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
        baseline: Option<&FrozenBacktestBaseline>,
        metering: &PaperVenueMetering<'_>,
    ) -> Result<PaperVenueRunArtifact, SimError> {
        self.execute(
            strat,
            frames,
            baseline,
            ExecutionMode::DeterministicReplay,
            None,
            ClockSource::Synthetic,
            metering,
        )
        .await
    }

    /// Execute a live-sandbox burn-in: rejects replay-only adapters and measures real observation
    /// cadence & calendar span from an independent `observation_clock`.
    pub async fn run_burn_in(
        &self,
        strat: &dyn DynStrategy,
        frames: &[StrategyBarFrame],
        baseline: &FrozenBacktestBaseline,
        observation_clock: &dyn Clock,
        metering: &PaperVenueMetering<'_>,
    ) -> Result<PaperVenueRunArtifact, SimError> {
        if !self.adapter.is_live_sandbox_adapter() {
            return Err(SimError::InvalidInput(
                "LiveSandboxBurnIn rejects replay-only sandbox adapters".into(),
            ));
        }
        self.execute(
            strat,
            frames,
            Some(baseline),
            ExecutionMode::LiveSandboxBurnIn,
            Some(observation_clock),
            ClockSource::Synthetic,
            metering,
        )
        .await
    }
    pub async fn run_live_burn_in_system_clock(
        &self,
        strat: &dyn DynStrategy,
        frames: &[StrategyBarFrame],
        bl: &FrozenBacktestBaseline,
        metering: &PaperVenueMetering<'_>,
    ) -> Result<PaperVenueRunArtifact, SimError> {
        if !self.adapter.is_live_sandbox_adapter() {
            return Err(SimError::InvalidInput("replay-only adapter".into()));
        }
        let clk = qdp_bt::SystemClock;
        let m = ExecutionMode::LiveSandboxBurnIn;
        self.execute(
            strat,
            frames,
            Some(bl),
            m,
            Some(&clk),
            ClockSource::SystemWallClock,
            metering,
        )
        .await
    }
    async fn meter_before_execute(
        &self,
        strat: &dyn DynStrategy,
        frames: &[StrategyBarFrame],
        baseline_sha256: Option<&str>,
        mode: ExecutionMode,
        clock_source: ClockSource,
        m: &PaperVenueMetering<'_>,
    ) -> Result<(String, String, String), SimError> {
        let csha = |v: &Value| Ok::<_, SimError>(sha256_hex(canonical_json_string(v)?.as_bytes()));
        let (clk, at): (Arc<dyn Clock>, Option<TimestampUs>) = match clock_source {
            ClockSource::SystemWallClock => (Arc::new(qdp_bt::SystemClock), None),
            ClockSource::Synthetic => (m.clock.clone(), m.at),
        };
        let (r, ho) = (&self.config.rules, m.receipt.allow_holdout_ceremony);
        let (ws, fam, sym) = (m.workspace_id, m.family_id, r.symbol.as_str());
        let ticks: Vec<_> = frames.iter().map(|f| f.tick.clone()).collect();
        let fshas = frames
            .iter()
            .map(|f| csha(&serde_json::to_value(f)?))
            .collect::<Result<Vec<_>, _>>()?;
        let map_e = |e| match e {
            BacktestError::ReceiptGuard(s) => SimError::ReceiptGuard(s),
            BacktestError::IdempotencyConflict(s) => SimError::IdempotencyConflict(s),
            o => SimError::Backtest(o),
        };
        let vk_c = (m.gate_vk, Some(clk.now_us()), m.ledger);
        let ins = m.input_receipts;
        let in_shas = verify_strategy_input_receipts(frames, sym, vk_c, (ws, fam, ho), ins)
            .await
            .map_err(map_e)?;
        let rs = [&ins.primary_bars, &ins.auxiliary_bars, &ins.indicators];
        let ex: Vec<_> = in_shas
            .iter()
            .zip(rs)
            .filter_map(|(s, e)| e.as_ref().filter(|_| !s.is_empty()))
            .collect();
        let canon: Vec<_> = in_shas
            .into_iter()
            .filter(|s| !s.is_empty())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let r_sha = m
            .receipt
            .receipt
            .ledger_entry_sha256
            .as_deref()
            .ok_or_else(|| SimError::ReceiptGuard("missing ledger_entry_sha256".into()))?;
        let (f_sha, cfg_sha) = (
            csha(&json!(fshas))?,
            csha(&serde_json::to_value(&self.config)?)?,
        );
        let (vn, ep, sh) = (
            self.adapter.venue_name(),
            self.adapter.endpoint().as_str(),
            strat.spec().spec_hash(),
        );
        let run_in_sha = csha(&json!([cfg_sha, r_sha, f_sha, canon]))?;
        let b_dig = paper_venue_batch_digest(mode, vn, ep, sh, baseline_sha256, &run_in_sha)?;
        let spec = InstrumentSpec {
            symbol: r.symbol.clone(),
            mode: r.mode,
            contract_size: r.contract_size,
            funding_interval_h: r.funding_interval_h,
            margin_tiers: r.margin_tiers.clone(),
            bankruptcy_fee_rate: r.bankruptcy_fee_rate,
            maker_fee_rate: r.maker_fee_rate,
            taker_fee_rate: r.taker_fee_rate,
            half_spread_bps: r.half_spread_bps,
            slippage_bps: r.slippage_bps,
        };
        let cfg_dig = accounting_config_digest_sha256(&spec, self.config.initial_cash, None)?;
        let tid = match m.trial_id {
            Some(t) => t.to_owned(),
            None => format!(
                "pven:{}",
                csha(&json!([ws, fam, m.candidate_id, sh, r_sha, b_dig]))?
            ),
        };
        let eng = BacktestEngine::with_clock(*m.gate_vk, clk);
        let auth = eng
            .authorize_forward_attempt_with_inputs(
                (ws, fam, m.candidate_id, &tid),
                ((sym, r.mode), &ticks),
                (m.receipt, &ex),
                (&cfg_dig, &b_dig),
                m.ledger,
                at,
            )
            .await
            .map_err(map_e)?;
        Ok((
            auth.attempt_ledger_entry_sha256().to_owned(),
            tid,
            run_in_sha,
        ))
    }

    async fn verify_stops(
        &self,
        (idx, ts, mark): (usize, i64, f64),
        (bankrupt, changed, exited): (bool, bool, bool),
        tgt: Option<&TargetPortfolio>,
        acc: &mut RunAcc,
    ) -> Result<(), SimError> {
        let (inst, sym, ps, r) = (
            self.config.instrument_id,
            &self.config.rules.symbol,
            self.config.page_size,
            &self.config.rules,
        );
        let flat = (r.lot_size * 1e-6).min(QTY_EPS);
        if bankrupt || acc.pos.abs() <= flat {
            let had = acc.active_stop.is_some();
            if changed || had || exited {
                if self.adapter.cancel_mark_stops(sym).await? == 0 && had {
                    acc.s_exp += 1;
                    acc.s_fails
                        .push(format!("bar {idx}: cancel removed 0 stops"));
                    acc.diff(ts, "stop_cancel_zero_removed", format!("bar {idx}"));
                }
                acc.active_stop = None;
            }
            let res: Vec<MarkStopOrder> =
                fetch_all_pages(self.adapter.as_ref(), VenueResource::MarkStops, None, ps).await?;
            if !res.is_empty() {
                acc.s_exp += 1;
                acc.s_fails
                    .push(format!("bar {idx}: {} residual stop(s)", res.len()));
                for rs in res {
                    acc.diff(
                        ts,
                        "residual_active_stop",
                        format!("{} ({})", rs.stop_id, rs.req.symbol),
                    );
                }
            }
            return Ok(());
        }
        let (is_long, pos_lots) = (acc.pos > 0.0, qty_to_exact_lots(acc.pos.abs(), r.lot_size)?);
        let desired = match tgt {
            Some(t)
                if t.targets.get(&inst).is_some_and(|e| !e.sleeves.is_empty())
                    || t.stop_loss(inst).is_some() =>
            {
                t.stop_loss(inst)
            }
            _ => acc.active_stop.as_ref().map(|(_, _, s)| *s),
        };
        acc.s_exp += 1;
        let Some(sl) = desired.filter(|s| {
            stop_side_ok(
                s.reduce_only,
                s.is_long_stop_below,
                s.trigger_mark_price,
                is_long,
                mark,
            )
        }) else {
            if acc.active_stop.is_some() {
                let _ = self.adapter.cancel_mark_stops(sym).await?;
                acc.active_stop = None;
            }
            acc.s_fails.push(format!(
                "bar {idx}: open pos {:.8} missing/invalid stop",
                acc.pos
            ));
            return Ok(());
        };
        let replace = changed
            || acc
                .active_stop
                .as_ref()
                .is_none_or(|(_, al, asl)| Some(*al) != pos_lots || *asl != sl);
        let eid = if replace {
            let had = acc.active_stop.is_some();
            if self.adapter.cancel_mark_stops(sym).await? == 0 && had {
                acc.diff(ts, "stop_cancel_zero_removed", format!("bar {idx} replace"));
            }
            let p = self
                .adapter
                .place_mark_stop(&MarkStopRequest {
                    symbol: sym.clone(),
                    qty: acc.pos.abs(),
                    trigger_mark_price: sl.trigger_mark_price,
                    is_long_stop_below: sl.is_long_stop_below,
                    reduce_only: sl.reduce_only,
                    timestamp_us: ts,
                })
                .await?;
            Some(p.stop_id)
        } else {
            acc.active_stop.as_ref().map(|(id, _, _)| id.clone())
        };
        let all: Vec<MarkStopOrder> =
            fetch_all_pages(self.adapter.as_ref(), VenueResource::MarkStops, None, ps).await?;
        let (ss, os): (Vec<_>, Vec<_>) = all.into_iter().partition(|s| s.req.symbol == *sym);
        for x in &os {
            acc.diff(
                ts,
                "unexpected_symbol_stop",
                format!("{} ({})", x.stop_id, x.req.symbol),
            );
        }
        if ss.len() != 1 {
            acc.active_stop = None;
            acc.s_fails
                .push(format!("bar {idx}: expected 1 stop, found {}", ss.len()));
            if ss.len() > 1 {
                acc.diff(
                    ts,
                    "residual_active_stop",
                    format!("bar {idx}: {} stops", ss.len()),
                );
            }
            return Ok(());
        }
        let s = &ss[0];
        let sl_lots = qty_to_exact_lots(s.req.qty, r.lot_size)?;
        let side_ok = stop_side_ok(
            s.req.reduce_only,
            s.req.is_long_stop_below,
            s.req.trigger_mark_price,
            is_long,
            mark,
        );
        let px_ok = (s.req.trigger_mark_price - sl.trigger_mark_price).abs()
            <= (r.tick_size * 0.5).max(RECON_EPS);
        let lots_ok = pos_lots.is_some_and(|el| el > 0 && sl_lots == Some(el));
        if eid.as_deref().is_none_or(|e| s.stop_id == e)
            && s.active
            && s.trigger_type == "MARK_PRICE"
            && side_ok
            && px_ok
            && lots_ok
            && os.is_empty()
        {
            acc.s_ok += 1;
            acc.active_stop = Some((s.stop_id.clone(), pos_lots.unwrap_or(0), sl));
        } else {
            acc.active_stop = None;
            acc.s_fails.push(format!(
                "bar {idx}: stop `{}` invalid ({sl_lots:?}/{pos_lots:?})",
                s.stop_id
            ));
        }
        Ok(())
    }

    async fn reconcile_account(&self, ts: i64, acc: &mut RunAcc) -> Result<(), SimError> {
        let (sym, ps, r) = (
            &self.config.rules.symbol,
            self.config.page_size,
            &self.config.rules,
        );
        let (flat, tol) = (
            (r.lot_size * 1e-6).min(QTY_EPS),
            (r.lot_size * 0.25).min(RECON_EPS),
        );
        match fetch_all_pages::<Value>(self.adapter.as_ref(), VenueResource::OpenOrders, None, ps)
            .await
        {
            Ok(oos) => oos
                .into_iter()
                .for_each(|oo| acc.diff(ts, "unexpected_open_order", oo.to_string())),
            Err(e) => acc.diff(ts, "pagination_failure", format!("open_orders: {e}")),
        }
        match fetch_all_pages::<VenuePosition>(
            self.adapter.as_ref(),
            VenueResource::Positions,
            None,
            ps,
        )
        .await
        {
            Ok(vp) => {
                let (mut seen, mut found) = (BTreeMap::<String, usize>::new(), None);
                for p in vp {
                    let c = seen.entry(p.symbol.clone()).or_insert(0);
                    *c += 1;
                    if *c > 1 {
                        acc.diff(
                            ts,
                            "duplicate_position_row",
                            format!("{} x{}", p.symbol, *c),
                        );
                    }
                    if p.symbol != *sym {
                        if p.signed_qty.abs() > flat {
                            acc.diff(
                                ts,
                                "unexpected_symbol_position",
                                format!("{} {:.12}", p.symbol, p.signed_qty),
                            );
                        }
                    } else if *c == 1 {
                        found = Some(p.signed_qty);
                    }
                }
                let vq = found.unwrap_or(0.0);
                let ok_l = qty_to_exact_lots(acc.pos, r.lot_size)?
                    .zip(qty_to_exact_lots(vq, r.lot_size)?)
                    .is_some_and(|(a, b)| a == b);
                if !ok_l || (vq - acc.pos).abs() > tol {
                    acc.diff(
                        ts,
                        "position_mismatch",
                        format!("{:.12} != {vq:.12}", acc.pos),
                    );
                }
            }
            Err(e) => acc.diff(ts, "pagination_failure", format!("positions: {e}")),
        }
        match fetch_all_pages::<VenueFill>(self.adapter.as_ref(), VenueResource::Fills, None, ps)
            .await
        {
            Ok(xs) => {
                let mut amap = BTreeMap::new();
                for f in &xs {
                    if amap.insert(f.order_id.as_str(), f).is_some() {
                        acc.diff(ts, "duplicate_fill_id", f.order_id.clone());
                    }
                }
                let mut eids = HashSet::with_capacity(acc.acked.len());
                for exp in &acc.acked {
                    eids.insert(exp.order_id.as_str());
                    match amap.get(exp.order_id.as_str()) {
                        None => acc
                            .diffs
                            .push(mk_diff(ts, "missing_fill", exp.order_id.clone())),
                        Some(a) => {
                            let same = a.symbol == exp.symbol
                                && a.timestamp_us == exp.timestamp_us
                                && (a.signed_qty - exp.signed_qty).abs() <= tol
                                && (a.fill_price - exp.fill_price).abs() <= RECON_EPS
                                && (a.fee_paid - exp.fee_paid).abs() <= RECON_EPS;
                            if !same {
                                acc.diffs.push(mk_diff(
                                    ts,
                                    "fill_content_mismatch",
                                    format!("`{}`: {exp:?} != {a:?}", exp.order_id),
                                ));
                            }
                        }
                    }
                }
                for a in &xs {
                    if !eids.contains(a.order_id.as_str()) {
                        acc.diffs.push(mk_diff(
                            ts,
                            "unexpected_fill",
                            format!("{} ({})", a.order_id, a.symbol),
                        ));
                    }
                }
            }
            Err(e) => acc.diff(ts, "pagination_failure", format!("fills: {e}")),
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute(
        &self,
        strat: &dyn DynStrategy,
        frames: &[StrategyBarFrame],
        baseline: Option<&FrozenBacktestBaseline>,
        mode: ExecutionMode,
        obs_clock: Option<&dyn Clock>,
        clock_source: ClockSource,
        metering: &PaperVenueMetering<'_>,
    ) -> Result<PaperVenueRunArtifact, SimError> {
        if frames.is_empty() {
            return Err(SimError::InvalidInput("empty frames".into()));
        }
        if let Some(bl) = baseline {
            if bl.strategy_spec_hash() != strat.spec().spec_hash()
                || bl.instrument_id() != self.config.instrument_id
                || bl.instrument().symbol != self.config.rules.symbol
                || bl.workspace_id() != metering.workspace_id
                || bl.family_id() != metering.family_id
                || bl.candidate_id() != metering.candidate_id
            {
                return Err(SimError::InvalidInput(
                    "FrozenBacktestBaseline mismatch".into(),
                ));
            }
            bl.verify_against_ledger(metering.ledger).await?;
        }
        let (inst, sym, r) = (
            self.config.instrument_id,
            &self.config.rules.symbol,
            &self.config.rules,
        );
        let (flat, fs) = (
            (r.lot_size * 1e-6).min(QTY_EPS),
            i64::from(r.funding_interval_h) * US_PER_HOUR,
        );
        let chk_f = r.mode == AssetMode::LinearPerp && fs > 0;
        let (mut prev, mut max_gap) = (
            None::<i64>,
            (frames[0].bar.close_time.as_micros() - frames[0].bar.open_time.as_micros()).max(0),
        );
        for f in frames {
            let gok = !chk_f
                || prev
                    .is_none_or(|p| (f.tick.timestamp_us - 1).div_euclid(fs) <= p.div_euclid(fs));
            if f.bar.instrument_id != inst
                || !frame_bar_matches_tick(f, r.mode)
                || prev.is_some_and(|p| f.tick.timestamp_us <= p)
                || !gok
            {
                return Err(SimError::InvalidInput(
                    "invalid replay frame sequence".into(),
                ));
            }
            if let Some(p) = prev {
                max_gap = max_gap.max(f.tick.timestamp_us - p);
            }
            prev = Some(f.tick.timestamp_us);
        }
        let bl_sha = baseline.map(FrozenBacktestBaseline::baseline_sha256);
        let (attempt_ledger_entry_sha256, trial_id, attempt_run_input_sha256) = self
            .meter_before_execute(strat, frames, bl_sha, mode, clock_source, metering)
            .await?;
        let (mut st, mut pm, mut sched, mut last_f, mut bankrupt) = (
            strat.init_state(),
            frames[0].tick.mark_price,
            CausalFrameScheduler::new(),
            None::<i64>,
            false,
        );
        let mut acc = RunAcc {
            cash: self.config.initial_cash,
            ..RunAcc::default()
        };
        let (mut targets, mut digests, mut marks, mut eqs) =
            (Vec::new(), Vec::new(), Vec::new(), Vec::new());
        let (mut prev_tick_ts, mut obs) = (None::<i64>, (None::<i64>, None::<i64>, 0i64));
        for (idx, f) in frames.iter().enumerate() {
            let (mut s_hit, mut liq, ts) = (false, false, f.tick.timestamp_us);
            if let Some(clk) = obs_clock {
                let now = clk.now_us();
                if now < ts || obs.1.is_some_and(|po| now < po) {
                    return Err(SimError::InvalidInput(
                        "invalid live burn-in observation clock".into(),
                    ));
                }
                if let Some(po) = obs.1 {
                    obs.2 = obs.2.max(now - po);
                } else {
                    obs.0 = Some(now);
                }
                obs.1 = Some(now);
            }
            let pre_as_of = TimestampUs(prev_tick_ts.unwrap_or(f.bar.open_time.as_micros()));
            let pre_pf = make_pf(
                inst,
                (acc.cash, self.config.initial_cash, acc.pos, flat),
                bankrupt,
                pre_as_of,
            );
            if !bankrupt && acc.pos.abs() > flat {
                let sfs = self
                    .adapter
                    .evaluate_mark_stops(
                        sym,
                        f.tick.mark_high,
                        f.tick.mark_low,
                        pm,
                        acc.cash,
                        f.tick.trade_price,
                        ts,
                    )
                    .await?;
                if !sfs.is_empty() {
                    for sf in sfs {
                        acc.settle_passive(pm, r.contract_size, flat, sf, false)?;
                    }
                    s_hit = true;
                }
                if !s_hit && r.mode == AssetMode::LinearPerp && acc.pos.abs() > flat {
                    let wm = if acc.pos > 0.0 {
                        f.tick.mark_low
                    } else {
                        f.tick.mark_high
                    };
                    if let Some(lf) = self
                        .adapter
                        .evaluate_liquidation(sym, wm, pm, acc.cash, f.tick.trade_price, ts)
                        .await?
                    {
                        acc.settle_passive(pm, r.contract_size, flat, lf, true)?;
                        liq = true;
                    }
                }
                if acc.pos.abs() > flat {
                    acc.cash = norm_finite(
                        acc.cash + acc.pos * r.contract_size * (f.tick.mark_price - pm),
                        "cash",
                    )?;
                }
            }
            let eq = if bankrupt { 0.0 } else { acc.cash.max(0.0) };
            let due = sched.ingest_and_drain_due(f);
            let mut latest_tgt = None;
            for &dt in &due {
                let pf = if dt.as_micros() < ts {
                    pre_pf.clone()
                } else {
                    make_pf(
                        inst,
                        (acc.cash, self.config.initial_cash, acc.pos, flat),
                        bankrupt,
                        dt,
                    )
                };
                let tgt = strat.on_bar(&mut st, &sched.build_ctx(dt, pf)?)?;
                digests.push(tgt.canonical_sha256()?);
                marks.push(f.tick.mark_price);
                eqs.push(eq);
                targets.push(tgt.clone());
                latest_tgt = Some(tgt);
            }
            if let Some(&last_dt) = due.last() {
                sched.compact_through(last_dt);
            }

            let (mut changed, mut retain_stop) = (false, false);
            if let Some(ref tgt) = latest_tgt {
                let plan = net_and_quantize_order(
                    tgt,
                    inst,
                    acc.pos,
                    f.tick.mark_price,
                    f.tick.trade_price,
                    eq,
                    r,
                )?;
                if !bankrupt
                    && !s_hit
                    && !liq
                    && acc.cash > 0.0
                    && plan.disposition == OrderPlanDisposition::Submit
                {
                    let ack = self
                        .adapter
                        .place_order(&VenueOrderRequest {
                            symbol: sym.clone(),
                            signed_qty: plan.quantized_delta_qty,
                            ref_price: f.tick.trade_price,
                            is_taker: plan.is_taker,
                            timestamp_us: ts,
                        })
                        .await?;
                    acc.cash +=
                        ack.signed_qty * r.contract_size * (f.tick.mark_price - ack.fill_price)
                            - ack.fee_paid;
                    acc.pos = norm_finite(acc.pos + ack.signed_qty, "pos")?;
                    acc.acked.push(ack);
                    acc.active_reb += 1;
                    changed = true;
                } else if plan.disposition != OrderPlanDisposition::HoldOmitted
                    && acc.pos.abs() > flat
                    && plan.quantized_target_qty * acc.pos <= 0.0
                {
                    retain_stop = true;
                }
            }
            if !bankrupt
                && chk_f
                && ts.rem_euclid(fs) == 0
                && last_f != Some(ts)
                && acc.pos.abs() > flat
            {
                acc.cash = norm_finite(
                    acc.cash
                        - acc.pos * r.contract_size * f.tick.mark_price.abs() * f.tick.funding_rate,
                    "cash",
                )?;
                last_f = Some(ts);
            }
            if !bankrupt
                && r.mode == AssetMode::LinearPerp
                && acc.pos.abs() > flat
                && let Some(lf) = self
                    .adapter
                    .evaluate_liquidation(
                        sym,
                        f.tick.mark_price,
                        f.tick.mark_price,
                        acc.cash,
                        f.tick.trade_price,
                        ts,
                    )
                    .await?
            {
                acc.settle_passive(f.tick.mark_price, r.contract_size, flat, lf, true)?;
                liq = true;
            }
            if !bankrupt && acc.cash <= 0.0 {
                bankrupt = true;
            }
            self.verify_stops(
                (idx, ts, f.tick.mark_price),
                (bankrupt, changed, s_hit || liq),
                (!retain_stop).then_some(latest_tgt.as_ref()).flatten(),
                &mut acc,
            )
            .await?;
            if changed || s_hit || liq || idx + 1 == frames.len() {
                self.reconcile_account(ts, &mut acc).await?;
            }
            pm = f.tick.mark_price;
            prev_tick_ts = Some(ts);
        }
        let (l1_n, max_l1, mis) = match baseline {
            Some(bl) if bl.targets().len() == targets.len() && !targets.is_empty() => {
                let d = compare_target_signals(
                    bl.targets(),
                    &targets,
                    inst,
                    &marks,
                    r.contract_size,
                    &eqs,
                )?;
                (d.bars_compared, d.max_abs_qty_diff, d.digest_mismatches)
            }
            _ => (0, 0.0, 0),
        };
        let (started_at, ended_at, eff_span_us, eff_max_gap) = match (obs.0, obs.1) {
            (Some(o0), Some(o1)) => {
                let f_span = frames[frames.len() - 1].bar.close_time.as_micros()
                    - frames[0].bar.open_time.as_micros();
                (
                    TimestampUs(o0),
                    TimestampUs(o1),
                    (o1 - o0).min(f_span).max(0),
                    max_gap.max(obs.2),
                )
            }
            _ => {
                let (s, e) = (
                    frames[0].bar.open_time,
                    frames[frames.len() - 1].bar.close_time,
                );
                (s, e, (e.as_micros() - s.as_micros()).max(0), max_gap)
            }
        };
        let elapsed_days = eff_span_us as f64 / 86_400_000_000.0;
        let a = self.adapter.as_ref();
        let (v, ep) = (a.venue_name(), a.endpoint());
        let sealed = a.remote_medium_seal().is_some_and(|s| s.matches(v, ep));
        let ok_ad = a.is_live_sandbox_adapter()
            && !a.is_in_memory_fixture()
            && a.execution_medium() == ExecutionMedium::RemoteExchangeSandbox;
        let rem = clock_source == ClockSource::SystemWallClock
            && ok_ad
            && ep.is_remote_official_sandbox()
            && sealed;
        let execution_medium = [
            ExecutionMedium::LocalInMemory,
            ExecutionMedium::RemoteExchangeSandbox,
        ][usize::from(rem)];
        let body = ArtifactBody {
            execution_mode: mode,
            adapter_is_live_sandbox: self.adapter.is_live_sandbox_adapter(),
            execution_medium,
            clock_source,
            strategy_spec_hash: strat.spec().spec_hash().to_owned(),
            instrument_id: inst,
            contract_size: r.contract_size,
            venue_name: self.adapter.venue_name().to_owned(),
            sandbox_endpoint: self.adapter.endpoint().as_str().to_owned(),
            workspace_id: metering.workspace_id,
            family_id: metering.family_id.to_owned(),
            candidate_id: metering.candidate_id.to_owned(),
            trial_id,
            baseline_sha256: baseline.map(|b| b.baseline_sha256().to_owned()),
            attempt_ledger_entry_sha256,
            attempt_run_input_sha256,
            started_at,
            ended_at,
            targets,
            target_digests: digests,
            decision_marks: marks,
            decision_equities: eqs,
            stop_readback_failures: acc.s_fails,
            reconciliation_diffs: acc.diffs.clone(),
            gate1_input: Gate1Input {
                execution_mode: mode,
                elapsed_days,
                observation_count: frames.len(),
                max_observation_gap_us: eff_max_gap,
                max_allowed_gap_us: self.config.max_allowed_gap_us,
                active_rebalance_count: acc.active_reb,
                protective_stop_fills: acc.stop_fills,
                liquidation_fills: acc.liq_fills,
                l1_bars_compared: l1_n,
                max_abs_l1_drift: max_l1,
                l1_digest_mismatches: mis,
                stop_orders_expected: acc.s_exp,
                stop_orders_confirmed: acc.s_ok,
                reconciliation_discrepancies: acc.diffs.len(),
            },
        };
        let artifact_sha256 = artifact_hash(&body)?;
        PaperVenueRunArtifact::try_from(RawPaperVenueRunArtifact {
            body,
            artifact_sha256,
        })
    }
}
