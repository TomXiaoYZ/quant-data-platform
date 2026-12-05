//! Deterministic `qdp-indicators` state-machine backend and PIT cross-section evaluator.

use std::collections::{BTreeMap, VecDeque};

use chrono::{Datelike, Duration, NaiveDate, TimeZone, Utc};
use chrono_tz::America::New_York;
use qdp_core::{
    AsOfCtx, ClosedBar, Crypto24x7Calendar, InstrumentId, TimestampUs, TradingCalendar,
    UsFedFilingCalendar, XnysCalendar,
};
use qdp_indicators::window::{Smoother, co_moments, moments};
use qdp_indicators::{FieldKind, FieldValue as V, Indicator, IndicatorOutput, IndicatorSpecMeta};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::catalog::{ResampleCalendar, ResampleFreq};
use crate::compiler::{BinOp, CompiledPlan, IrOp};

pub type PanelOut = BTreeMap<InstrumentId, BTreeMap<TimestampUs, IndicatorOutput>>;

fn canon(v: f64) -> Option<f64> {
    v.is_finite().then_some(v + 0.0)
}
fn as_f64(v: &V) -> Option<f64> {
    match v {
        V::F64(x) => canon(*x),
        V::I64(n) => canon(*n as f64),
        _ => None,
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ResampleState {
    pub last_sealed: Option<f64>,
    pub sealed_id: Option<i64>,
    pub cur_id: Option<i64>,
    pub cur_vals: Vec<f64>,
}

impl ResampleState {
    fn seal(&mut self, agg: u8) {
        let it = self.cur_vals.iter().copied();
        let v = match agg {
            0 => self.cur_vals.last().copied(),
            1 => moments(it).map(|m| m.mean),
            2 => it.reduce(f64::min),
            3 => it.reduce(f64::max),
            _ => (!self.cur_vals.is_empty()).then(|| it.sum()),
        };
        self.last_sealed = v.and_then(canon).or(self.last_sealed);
        (self.cur_id, self.cur_vals) = (None, Vec::new());
    }

    fn step(
        &mut self,
        bid: i64,
        end: TimestampUs,
        bar: &ClosedBar,
        val: Option<f64>,
        agg: u8,
    ) -> Option<f64> {
        if self.cur_id.is_some_and(|p| p != bid) {
            self.seal(agg);
        }
        if self.sealed_id != Some(bid) {
            self.cur_id = Some(bid);
            self.cur_vals.extend(val.and_then(canon));
            if bar.close_time >= end {
                self.seal(agg);
                self.sealed_id = Some(bid);
            }
        }
        self.last_sealed
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum NodeState {
    Ring(VecDeque<Option<f64>>),
    Smoother(Smoother),
    Expanding(u64, Option<f64>, f64, f64),
    Resample(ResampleState),
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CompiledIrState {
    pub slots: Vec<NodeState>,
}

#[derive(Debug, Clone)]
pub struct CompiledIrIndicator {
    plan: CompiledPlan,
    spec: IndicatorSpecMeta,
}

impl CompiledIrIndicator {
    pub(crate) fn from_plan(name: &str, src: &str, plan: CompiledPlan) -> Self {
        let dig = Sha256::digest(src.as_bytes());
        let hex: String = dig.iter().map(|b| format!("{b:02x}")).collect();
        let params = BTreeMap::from([("ir_sha256".into(), hex)]);
        let it = plan.emits.iter();
        let outs = it.map(|(k, (_, t))| (k.clone(), t.value_kind)).collect();
        let spec = IndicatorSpecMeta::new(name, 1, plan.warmup_bars, params, outs);
        Self { plan, spec }
    }
    pub fn plan(&self) -> &CompiledPlan {
        &self.plan
    }

    fn eval_node(
        &self,
        i: usize,
        st: &mut CompiledIrState,
        bar: &ClosedBar,
        ctx: &dyn AsOfCtx,
        r: &[V],
    ) -> V {
        let node = &self.plan.nodes[i];
        match &node.op {
            IrOp::Literal(v) => v.clone(),
            IrOp::BarField(bf) => V::from_opt_f64(match bf {
                0 => Some(bar.open),
                1 => Some(bar.high),
                2 => Some(bar.low),
                3 => Some(bar.close),
                4 => Some(bar.volume),
                5 => bar.mark_close,
                _ => bar.funding_rate,
            }),
            IrOp::Unary(false, a) => match &r[*a] {
                V::I64(n) => n.checked_neg().map_or(V::Null, V::I64),
                v => V::from_opt_f64(as_f64(v).map(|x| -x)),
            },
            IrOp::Unary(true, a) => match r[*a] {
                V::Bool(b) => V::Bool(!b),
                _ => V::Null,
            },
            IrOp::Binary(op, l, ri) => eval_bin(*op, &r[*l], &r[*ri]),
            IrOp::IfElse(c, t, e) => match r[*c] {
                V::Bool(b) => match (node.ty.value_kind, &r[if b { *t } else { *e }]) {
                    (_, x) if x.is_null() => V::Null,
                    (FieldKind::F64, V::I64(n)) => V::f64_or_null(*n as f64),
                    (_, x) => x.clone(),
                },
                _ => V::Null,
            },
            IrOp::Lag(..) | IrOp::Rolling(..) | IrOp::Expanding(..) | IrOp::ResampleClosed(..) => {
                V::from_opt_f64(step_slot(&node.op, &mut st.slots, bar, r))
            }
            IrOp::AsOf(s, f, FieldKind::Tag) => ctx.get_asof_str(s, f).map_or(V::Null, V::tag),
            IrOp::AsOf(s, f, _) => V::from_opt_f64(ctx.get_asof_f64(s, f)),
            IrOp::CsStat(..) | IrOp::CsNeutralize(..) => V::Null,
        }
    }

    fn emit_regs(&self, r: &[V]) -> IndicatorOutput {
        let it = self.plan.emits.iter();
        let fields = it.map(|(k, (i, _))| (k.clone(), r[*i].clone())).collect();
        IndicatorOutput { fields }
    }

    pub fn evaluate_cross_section(&self, panel: &CrossSectionPanel) -> PanelOut {
        let (mut states, mut outs, n) = (BTreeMap::new(), PanelOut::new(), self.plan.nodes.len());
        for &ts in &panel.timestamps {
            let it = panel.bars.iter();
            let act: Vec<_> = it
                .filter_map(|(&id, s)| s.get(&ts).map(|b| (id, b)))
                .collect();
            if act.is_empty() {
                continue;
            }
            for &(id, _) in &act {
                states.entry(id).or_insert_with(|| self.init_state());
            }
            let mut regs = vec![vec![V::Null; n]; act.len()];
            for idx in 0..n {
                match &self.plan.nodes[idx].op {
                    IrOp::CsStat(z, a, u) => {
                        let ids = pit_ids(&act, panel, u).into_iter();
                        let mut m: Vec<_> = ids
                            .filter_map(|i| as_f64(&regs[i][*a]).map(|v| (i, v)))
                            .collect();
                        cs_stat(*z, &mut m, &mut regs, idx);
                    }
                    IrOp::CsNeutralize(a, by, bk, u) => {
                        cs_neut(&pit_ids(&act, panel, u), *a, *by, *bk, &mut regs, idx);
                    }
                    _ => {
                        for (i, (id, bar)) in act.iter().enumerate() {
                            if let Some(st) = states.get_mut(id) {
                                let ctx = PanelCtx(panel, *id, bar.available_at);
                                regs[i][idx] = self.eval_node(idx, st, bar, &ctx, &regs[i]);
                            }
                        }
                    }
                }
            }
            for (i, (id, _)) in act.iter().enumerate() {
                let row = self.emit_regs(&regs[i]);
                outs.entry(*id).or_default().insert(ts, row);
            }
        }
        outs
    }
}

impl Indicator for CompiledIrIndicator {
    type State = CompiledIrState;
    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }
    fn init_state(&self) -> Self::State {
        let slots = self
            .plan
            .nodes
            .iter()
            .filter_map(|n| match n.op {
                IrOp::Rolling(6 | 7, ..) => Some(NodeState::Smoother(Smoother::default())),
                IrOp::Lag(..) | IrOp::Rolling(..) => Some(NodeState::Ring(VecDeque::new())),
                IrOp::Expanding(..) => Some(NodeState::Expanding(0, None, 0.0, 0.0)),
                IrOp::ResampleClosed(..) => Some(NodeState::Resample(ResampleState::default())),
                _ => None,
            })
            .collect();
        CompiledIrState { slots }
    }
    fn update(&self, st: &mut Self::State, bar: &ClosedBar, ctx: &dyn AsOfCtx) -> IndicatorOutput {
        let mut regs = vec![V::Null; self.plan.nodes.len()];
        for i in 0..self.plan.nodes.len() {
            regs[i] = self.eval_node(i, st, bar, ctx, &regs);
        }
        self.emit_regs(&regs)
    }
}

fn push_ring(buf: &mut VecDeque<Option<f64>>, v: Option<f64>, cap: usize) {
    while buf.len() >= cap {
        buf.pop_front();
    }
    buf.push_back(v);
}

fn step_slot(op: &IrOp, slots: &mut [NodeState], bar: &ClosedBar, r: &[V]) -> Option<f64> {
    let sl = match *op {
        IrOp::Lag(_, _, _, s)
        | IrOp::Rolling(_, _, _, s)
        | IrOp::Expanding(_, _, s)
        | IrOp::ResampleClosed(_, _, _, _, s) => s,
        _ => return None,
    };
    match (op, &mut slots[sl]) {
        (IrOp::Lag(m, a, k, _), NodeState::Ring(buf)) => {
            let cur = as_f64(&r[*a]);
            push_ring(buf, cur, k + 1);
            let p = (buf.len() == k + 1).then(|| buf.front().copied().flatten())??;
            match m {
                0 => Some(p),
                1 => Some(cur? - p),
                _ => (p != 0.0).then_some((cur? - p) / p),
            }
        }
        (IrOp::Rolling(k, a, w, _), NodeState::Smoother(s)) => {
            let alpha = if *k == 6 {
                2.0 / (*w + 1) as f64
            } else {
                1.0 / *w as f64
            };
            s.step(as_f64(&r[*a])?, *w, alpha)
        }
        (IrOp::Rolling(k, a, w, _), NodeState::Ring(buf)) => {
            let cur = as_f64(&r[*a]);
            push_ring(buf, cur, *w);
            let vs: Vec<f64> =
                (buf.len() >= *w).then(|| buf.iter().copied().collect::<Option<_>>())??;
            match k {
                0..=2 => moments(vs).and_then(|m| match k {
                    0 => Some(m.mean),
                    1 if m.n >= 2 => Some((m.m2.max(0.0) / (m.n - 1) as f64).sqrt()),
                    2 if m.n >= 2 && m.m2 > 0.0 => {
                        Some((cur? - m.mean) / (m.m2 / (m.n - 1) as f64).sqrt())
                    }
                    _ => None,
                }),
                3 => vs.into_iter().reduce(f64::min),
                4 => vs.into_iter().reduce(f64::max),
                _ => Some(vs.into_iter().sum()),
            }
        }
        (IrOp::Expanding(std, a, _), NodeState::Expanding(n, sh, mu, m2)) => {
            if let Some(x) = as_f64(&r[*a]) {
                let s = *sh.get_or_insert(x);
                *n += 1;
                let (xs, d) = (x - s, (x - s) - *mu);
                *mu = (*mu + d / *n as f64) + 0.0;
                *m2 = (*m2 + d * (xs - *mu)) + 0.0;
            }
            match (*std, *sh, *n) {
                (false, Some(s), c) if c >= 1 => Some(s + *mu),
                (true, Some(_), c) if c >= 2 => Some((m2.max(0.0) / (c - 1) as f64).sqrt()),
                _ => None,
            }
        }
        (IrOp::ResampleClosed(a, freq, cal, agg, _), NodeState::Resample(rs)) => {
            let (bid, end) = bucket_seal(bar.open_time, *freq, *cal);
            rs.step(bid, end, bar, as_f64(&r[*a]), *agg)
        }
        _ => None,
    }
}

fn eval_bin(op: BinOp, l: &V, r: &V) -> V {
    if l.is_null() || r.is_null() {
        return V::Null;
    }
    if let (V::I64(a), V::I64(b)) = (l, r) {
        match op {
            BinOp::Add => return a.checked_add(*b).map_or(V::Null, V::I64),
            BinOp::Sub => return a.checked_sub(*b).map_or(V::Null, V::I64),
            BinOp::Mul => return a.checked_mul(*b).map_or(V::Null, V::I64),
            _ => {}
        }
    }
    match op {
        BinOp::Eq | BinOp::Ne => {
            let eq = as_f64(l).zip(as_f64(r)).map_or(l == r, |(a, b)| a == b);
            V::Bool((op == BinOp::Eq) == eq)
        }
        BinOp::And | BinOp::Or => match (l, r) {
            (V::Bool(a), V::Bool(b)) => V::Bool(if op == BinOp::And { *a && *b } else { *a || *b }),
            _ => V::Null,
        },
        _ => as_f64(l).zip(as_f64(r)).map_or(V::Null, |(a, b)| match op {
            BinOp::Add => V::f64_or_null(a + b),
            BinOp::Sub => V::f64_or_null(a - b),
            BinOp::Mul => V::f64_or_null(a * b),
            BinOp::Div => V::from_opt_f64((b != 0.0).then(|| a / b)),
            BinOp::Rem => V::from_opt_f64((b != 0.0).then(|| a % b)),
            BinOp::Lt => V::Bool(a < b),
            BinOp::Le => V::Bool(a <= b),
            BinOp::Gt => V::Bool(a > b),
            BinOp::Ge => V::Bool(a >= b),
            _ => V::Null,
        }),
    }
}

fn pit_ids(act: &[(InstrumentId, &ClosedBar)], p: &CrossSectionPanel, u: &str) -> Vec<usize> {
    let ok = |id, b: &ClosedBar| u == p.universe_id && p.is_member_at(id, b.available_at);
    act.iter()
        .enumerate()
        .filter_map(|(i, &(id, b))| ok(id, b).then_some(i))
        .collect()
}

fn cs_stat(zscore: bool, m: &mut [(usize, f64)], r: &mut [Vec<V>], idx: usize) {
    if zscore {
        if let Some(st) = moments(m.iter().map(|(_, v)| *v)).filter(|x| x.n >= 2 && x.m2 > 0.0) {
            let sd = (st.m2 / (st.n - 1) as f64).sqrt();
            for &(row, v) in m.iter() {
                r[row][idx] = V::f64_or_null((v - st.mean) / sd);
            }
        }
        return;
    }
    let n = m.len();
    if n <= 1 {
        if n == 1 {
            r[m[0].0][idx] = V::f64_or_null(0.5);
        }
        return;
    }
    m.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let (den, mut s) = ((n - 1) as f64, 0);
    while s < n {
        let mut e = s + 1;
        while e < n && m[e].1 == m[s].1 {
            e += 1;
        }
        let pct = V::f64_or_null(((s + e - 1) as f64 / 2.0) / den);
        for &(row, _) in &m[s..e] {
            r[row][idx] = pct.clone();
        }
        s = e;
    }
}

fn cs_neut(ids: &[usize], a: usize, by: usize, bk: FieldKind, r: &mut [Vec<V>], idx: usize) {
    if bk == FieldKind::F64 {
        let ps: Vec<_> = ids
            .iter()
            .filter_map(|&i| Some((i, as_f64(&r[i][by])?, as_f64(&r[i][a])?)))
            .collect();
        let co = co_moments(ps.iter().map(|&(_, x, y)| (x, y)));
        let Some((n, m2x, _, cxy)) = co.filter(|t| t.0 >= 2 && t.1 > 0.0) else {
            return;
        };
        let mx = ps.iter().map(|p| p.1).sum::<f64>() / n as f64;
        let my = ps.iter().map(|p| p.2).sum::<f64>() / n as f64;
        for (row, x, y) in ps {
            r[row][idx] = V::f64_or_null(y - (my + (cxy / m2x) * (x - mx)));
        }
        return;
    }
    let mut g: BTreeMap<String, Vec<(usize, f64)>> = BTreeMap::new();
    for &i in ids {
        if let Some(y) = as_f64(&r[i][a]) {
            let k = match &r[i][by] {
                V::Tag(s) => s.clone(),
                V::I64(n) => n.to_string(),
                V::Bool(b) => b.to_string(),
                _ => continue,
            };
            g.entry(k).or_default().push((i, y));
        }
    }
    for rows in g.values() {
        if let Some(m) = moments(rows.iter().map(|(_, y)| *y)) {
            for &(row, y) in rows {
                r[row][idx] = V::f64_or_null(y - m.mean);
            }
        }
    }
}

fn last_sess_close(first: NaiveDate, last: NaiveDate, cal: ResampleCalendar) -> TimestampUs {
    let c: &'static dyn TradingCalendar = match cal {
        ResampleCalendar::Xnys => &XnysCalendar,
        ResampleCalendar::UsFedFiling => &UsFedFilingCalendar,
        ResampleCalendar::Crypto24x7 => &Crypto24x7Calendar,
    };
    let mut cur = last;
    while cur >= first {
        if let Some((_, close, _)) = c.session_bounds(cur) {
            return close;
        }
        let Some(p) = cur.pred_opt() else { break };
        cur = p;
    }
    let sb = Crypto24x7Calendar.session_bounds(last);
    sb.map_or(TimestampUs(0), |(_, c, _)| c)
}

fn bucket_seal(open: TimestampUs, freq: ResampleFreq, cal: ResampleCalendar) -> (i64, TimestampUs) {
    let step = match freq {
        ResampleFreq::Min5 => 300_000_000,
        ResampleFreq::Min15 => 900_000_000,
        ResampleFreq::Hour1 => 3_600_000_000,
        ResampleFreq::Hour4 => 14_400_000_000,
        _ => 0,
    };
    if step > 0 {
        let id = open.0.div_euclid(step);
        return (id, TimestampUs((id + 1).saturating_mul(step)));
    }
    let dt = open.to_datetime_utc().unwrap_or(Utc.timestamp_nanos(0));
    let d = if cal == ResampleCalendar::Crypto24x7 {
        dt.date_naive()
    } else {
        dt.with_timezone(&New_York).date_naive()
    };
    match freq {
        ResampleFreq::Day1 => (i64::from(d.num_days_from_ce()), last_sess_close(d, d, cal)),
        ResampleFreq::Week1 => {
            let iw = d.iso_week();
            let mon = d - Duration::days(i64::from(d.weekday().num_days_from_monday()));
            let key = i64::from(iw.year()) * 100 + i64::from(iw.week());
            (key, last_sess_close(mon, mon + Duration::days(6), cal))
        }
        _ => {
            let first = NaiveDate::from_ymd_opt(d.year(), d.month(), 1).unwrap_or(d);
            let ny = d.year() + i32::from(d.month() == 12);
            let nm = NaiveDate::from_ymd_opt(ny, d.month() % 12 + 1, 1);
            let last = nm.and_then(|x| x.pred_opt()).unwrap_or(d);
            let key = i64::from(d.year()) * 16 + i64::from(d.month());
            (key, last_sess_close(first, last, cal))
        }
    }
}

fn tl_put<T>(l: &mut Vec<(TimestampUs, T)>, ts: TimestampUs, v: T) {
    l.insert(l.partition_point(|(t, _)| *t <= ts), (ts, v));
}
fn tl_get<T>(l: &[(TimestampUs, T)], cut: TimestampUs) -> Option<&T> {
    let n = l.partition_point(|(t, _)| *t <= cut);
    l[..n].last().map(|(_, v)| v)
}

#[derive(Debug, Clone, Default)]
pub struct CrossSectionPanel {
    pub universe_id: String,
    pub timestamps: Vec<TimestampUs>,
    pub bars: BTreeMap<InstrumentId, BTreeMap<TimestampUs, ClosedBar>>,
    pub pit_membership: BTreeMap<InstrumentId, Vec<(TimestampUs, bool)>>,
    pub asof: BTreeMap<(InstrumentId, String, String), Vec<(TimestampUs, V)>>,
}

impl CrossSectionPanel {
    pub fn new(universe_id: impl Into<String>, timestamps: Vec<TimestampUs>) -> Self {
        let universe_id = universe_id.into();
        Self {
            universe_id,
            timestamps,
            ..Self::default()
        }
    }
    pub fn insert_bar(&mut self, b: ClosedBar) {
        self.bars
            .entry(b.instrument_id)
            .or_default()
            .insert(b.open_time, b);
    }
    pub fn set_pit_member(&mut self, inst: InstrumentId, ts: TimestampUs, m: bool) {
        tl_put(self.pit_membership.entry(inst).or_default(), ts, m);
    }
    pub fn insert_asof_str(
        &mut self,
        id: InstrumentId,
        s: &str,
        f: &str,
        ts: TimestampUs,
        v: &str,
    ) {
        let key = (id, s.to_owned(), f.to_owned());
        tl_put(self.asof.entry(key).or_default(), ts, V::tag(v));
    }
    pub fn is_member_at(&self, inst: InstrumentId, cut: TimestampUs) -> bool {
        let v = self.pit_membership.get(&inst).and_then(|l| tl_get(l, cut));
        v.copied().unwrap_or(false)
    }
}

struct PanelCtx<'a>(&'a CrossSectionPanel, InstrumentId, TimestampUs);
impl AsOfCtx for PanelCtx<'_> {
    fn cutoff_time(&self) -> TimestampUs {
        self.2
    }
    fn get_asof_f64(&self, s: &str, f: &str) -> Option<f64> {
        let key = (self.1, s.to_owned(), f.to_owned());
        tl_get(self.0.asof.get(&key)?, self.2).and_then(V::as_f64)
    }
    fn get_asof_str(&self, s: &str, f: &str) -> Option<&str> {
        let key = (self.1, s.to_owned(), f.to_owned());
        match tl_get(self.0.asof.get(&key)?, self.2) {
            Some(V::Tag(v)) => Some(v.as_str()),
            _ => None,
        }
    }
    fn is_in_pit_universe(&self, u: &str, inst: InstrumentId) -> bool {
        u == self.0.universe_id && self.0.is_member_at(inst, self.2)
    }
}
