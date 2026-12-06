//! Deterministic `qdp-indicators` state-machine backend and PIT cross-section evaluator.

use std::collections::{BTreeMap, VecDeque};

use chrono::{Datelike, Duration, NaiveDate, TimeZone, Utc};
use chrono_tz::America::New_York;
use qdp_core::{
    AsOfCtx, ClosedBar, Crypto24x7Calendar, InstrumentId, TimestampUs, TradingCalendar,
    UsFedFilingCalendar, XnysCalendar,
};
use qdp_indicators::window::{Smoother, co_moments, moments};
use qdp_indicators::{
    CtxProvider, FieldKind, FieldValue as V, Indicator, IndicatorError, IndicatorOutput,
    IndicatorSpecMeta, decode_checkpoint,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::catalog::{ResampleCalendar, ResampleFreq};
use crate::compiler::{BinOp, CompiledPlan, IrOp};

pub type PanelOut = BTreeMap<InstrumentId, BTreeMap<TimestampUs, IndicatorOutput>>;
const CS_CTX_SOURCE: &str = "__qdp_cs";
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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum NodeState {
    Ring(VecDeque<Option<f64>>),
    Smoother(Smoother),
    Expanding(u64, Option<f64>, f64, f64),
    Resample(Option<f64>, Option<i64>, Option<i64>, Vec<f64>),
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
        let dig = Sha256::digest(format!("{src}\0{plan:?}").as_bytes());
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

    fn eval(&self, i: usize, sl: &mut [NodeState], b: &ClosedBar, ctx: &dyn AsOfCtx, r: &[V]) -> V {
        let node = &self.plan.nodes[i];
        match &node.op {
            IrOp::Literal(v) => v.clone(),
            IrOp::BarField(bf) => V::from_opt_f64(match bf {
                0 => Some(b.open),
                1 => Some(b.high),
                2 => Some(b.low),
                3 => Some(b.close),
                4 => Some(b.volume),
                5 => b.mark_close,
                _ => b.funding_rate,
            }),
            IrOp::Unary(false, a) => match &r[*a] {
                V::I64(n) => n.checked_neg().map_or(V::Null, V::I64),
                v => V::from_opt_f64(as_f64(v).map(|x| -x)),
            },
            IrOp::Unary(true, a) => {
                if let V::Bool(v) = r[*a] {
                    V::Bool(!v)
                } else {
                    V::Null
                }
            }
            IrOp::Binary(op, l, ri) => eval_bin(*op, &r[*l], &r[*ri]),
            IrOp::IfElse(c, t, e) => match r[*c] {
                V::Bool(v) => match (node.ty.value_kind, &r[if v { *t } else { *e }]) {
                    (FieldKind::F64, V::I64(n)) => V::f64_or_null(*n as f64),
                    (_, x) => x.clone(),
                },
                _ => V::Null,
            },
            IrOp::Lag(..) | IrOp::Rolling(..) | IrOp::Expanding(..) | IrOp::ResampleClosed(..) => {
                V::from_opt_f64(step_slot(&node.op, sl, b, r))
            }
            IrOp::AsOf(s, f, FieldKind::Tag) => ctx.get_asof_str(s, f).map_or(V::Null, V::tag),
            IrOp::AsOf(s, f, FieldKind::F64) => V::from_opt_f64(ctx.get_asof_f64(s, f)),
            IrOp::AsOf(..) => V::Null,
            IrOp::CsStat(..) | IrOp::CsNeutralize(..) => eval_cs(&node.op, i, b, ctx, r),
        }
    }

    pub fn panel_ctx_provider(&self, panel: &CrossSectionPanel) -> PanelCsCtx {
        self.build_panel_ctx(panel, BTreeMap::new())
    }
    pub fn panel_ctx_provider_from_checkpoints(
        &self,
        panel: &CrossSectionPanel,
        ckpts: &BTreeMap<InstrumentId, Vec<u8>>,
    ) -> Result<PanelCsCtx, IndicatorError> {
        let mut st = BTreeMap::new();
        for (&id, bytes) in ckpts {
            st.insert(id, decode_checkpoint(&self.spec, bytes)?);
        }
        Ok(self.build_panel_ctx(panel, st))
    }
    fn build_panel_ctx(
        &self,
        panel: &CrossSectionPanel,
        mut st: BTreeMap<InstrumentId, CompiledIrState>,
    ) -> PanelCsCtx {
        let (mut cs, n) = (BTreeMap::new(), self.plan.nodes.len());
        for ts in sorted_ts(&panel.timestamps) {
            if self.plan.universes.is_empty() {
                break;
            }
            let it = panel.bars.iter();
            let act: Vec<_> = it
                .filter_map(|(&i, s)| s.get(&ts).map(|b| (i, b)))
                .collect();
            if act.is_empty() {
                continue;
            }
            for &(id, _) in &act {
                st.entry(id).or_insert_with(|| self.init_state());
            }
            let mut cuts: Vec<_> = act.iter().map(|(_, b)| b.available_at).collect();
            cuts.sort_unstable();
            cuts.dedup();
            let mut regs = vec![vec![V::Null; n]; act.len()];
            for idx in 0..n {
                let op = &self.plan.nodes[idx].op;
                if matches!(op, IrOp::CsStat(..) | IrOp::CsNeutralize(..)) {
                    step_cs(op, &act, panel, &cuts, &mut regs, &mut cs, (ts, idx));
                    continue;
                }
                for (i, (id, bar)) in act.iter().enumerate() {
                    if let Some(s) = st.get_mut(id) {
                        let ctx = PanelCtx(panel, &cs, (*id, ts, bar.available_at));
                        regs[i][idx] = self.eval(idx, &mut s.slots, bar, &ctx, &regs[i]);
                    }
                }
            }
        }
        PanelCsCtx(panel.clone(), cs)
    }

    pub fn evaluate_cross_section(&self, panel: &CrossSectionPanel) -> PanelOut {
        let (p, mut outs) = (self.panel_ctx_provider(panel), PanelOut::new());
        let ts = sorted_ts(&panel.timestamps);
        for (&id, s) in &panel.bars {
            let (mut st, row) = (self.init_state(), outs.entry(id).or_default());
            for &t in &ts {
                if let Some(b) = s.get(&t) {
                    row.insert(t, self.update(&mut st, b, p.ctx_for(b).as_ref()));
                }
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
        let it = self.plan.nodes.iter();
        let slots = it
            .filter_map(|n| match n.op {
                IrOp::Rolling(6 | 7, ..) => Some(NodeState::Smoother(Smoother::default())),
                IrOp::Lag(..) | IrOp::Rolling(..) => Some(NodeState::Ring(VecDeque::new())),
                IrOp::Expanding(..) => Some(NodeState::Expanding(0, None, 0.0, 0.0)),
                IrOp::ResampleClosed(..) => Some(NodeState::Resample(None, None, None, Vec::new())),
                _ => None,
            })
            .collect();
        CompiledIrState { slots }
    }
    fn update(&self, st: &mut Self::State, bar: &ClosedBar, ctx: &dyn AsOfCtx) -> IndicatorOutput {
        let mut r = vec![V::Null; self.plan.nodes.len()];
        for i in 0..r.len() {
            r[i] = self.eval(i, &mut st.slots, bar, ctx, &r);
        }
        let it = self.plan.emits.iter();
        let fields = it.map(|(k, (i, _))| (k.clone(), r[*i].clone())).collect();
        IndicatorOutput { fields }
    }
}
fn eval_cs(op: &IrOp, idx: usize, bar: &ClosedBar, ctx: &dyn AsOfCtx, r: &[V]) -> V {
    if let Some(v) = ctx.get_asof_f64(CS_CTX_SOURCE, &idx.to_string()) {
        return V::f64_or_null(v);
    }
    let (u, a, v) = match op {
        IrOp::CsStat(false, a, u) => (u, *a, 0.5),
        IrOp::CsNeutralize(a, by, bk, u) if *bk != FieldKind::F64 && !r[*by].is_null() => {
            (u, *a, 0.0)
        }
        _ => return V::Null,
    };
    let ok = ctx.is_in_pit_universe(u, bar.instrument_id) && as_f64(&r[a]).is_some();
    if ok { V::f64_or_null(v) } else { V::Null }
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
        (IrOp::ResampleClosed(a, freq, cal, agg, _), NodeState::Resample(ls, sid, cid, vs)) => {
            let (bid, end) = bucket_seal(bar.open_time, *freq, *cal);
            let seal = |ls: &mut Option<f64>, cid: &mut Option<i64>, vs: &mut Vec<f64>| {
                let it = vs.iter().copied();
                let v = match agg {
                    0 => vs.last().copied(),
                    1 => moments(it).map(|m| m.mean),
                    2 => it.reduce(f64::min),
                    3 => it.reduce(f64::max),
                    _ => (!vs.is_empty()).then(|| it.sum()),
                };
                *ls = v.and_then(canon);
                (*cid, *vs) = (None, Vec::new());
            };
            if cid.is_some_and(|p| p != bid) {
                seal(ls, cid, vs);
            }
            if *sid != Some(bid) {
                *cid = Some(bid);
                vs.extend(as_f64(&r[*a]));
                if bar.close_time >= end {
                    seal(ls, cid, vs);
                    *sid = Some(bid);
                }
            }
            *ls
        }
        _ => None,
    }
}

fn eval_bin(op: BinOp, l: &V, r: &V) -> V {
    if l.is_null() || r.is_null() {
        return V::Null;
    }
    if let (V::I64(a), V::I64(b)) = (l, r) {
        return match op {
            BinOp::Add => a.checked_add(*b).map_or(V::Null, V::I64),
            BinOp::Sub => a.checked_sub(*b).map_or(V::Null, V::I64),
            BinOp::Mul => a.checked_mul(*b).map_or(V::Null, V::I64),
            BinOp::Div => V::from_opt_f64((*b != 0).then(|| *a as f64 / *b as f64)),
            BinOp::Eq => V::Bool(a == b),
            BinOp::Ne => V::Bool(a != b),
            BinOp::Lt => V::Bool(a < b),
            BinOp::Le => V::Bool(a <= b),
            BinOp::Gt => V::Bool(a > b),
            BinOp::Ge => V::Bool(a >= b),
            _ => V::Null,
        };
    }
    match op {
        BinOp::Eq | BinOp::Ne => {
            let eq = as_f64(l).zip(as_f64(r)).map_or(l == r, |(a, b)| a == b);
            V::Bool((op == BinOp::Eq) == eq)
        }
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => as_f64(l)
            .zip(as_f64(r))
            .and_then(|(a, b)| a.partial_cmp(&b))
            .map_or(V::Null, |o| match op {
                BinOp::Lt => V::Bool(o.is_lt()),
                BinOp::Le => V::Bool(o.is_le()),
                BinOp::Gt => V::Bool(o.is_gt()),
                _ => V::Bool(o.is_ge()),
            }),
        BinOp::And | BinOp::Or => match (l, r) {
            (V::Bool(a), V::Bool(b)) => V::Bool(if op == BinOp::And { *a && *b } else { *a || *b }),
            _ => V::Null,
        },
        _ => as_f64(l).zip(as_f64(r)).map_or(V::Null, |(a, b)| match op {
            BinOp::Add => V::f64_or_null(a + b),
            BinOp::Sub => V::f64_or_null(a - b),
            BinOp::Mul => V::f64_or_null(a * b),
            _ => V::from_opt_f64((b != 0.0).then(|| a / b)),
        }),
    }
}

fn step_cs(
    op: &IrOp,
    act: &[(InstrumentId, &ClosedBar)],
    p: &CrossSectionPanel,
    cuts: &[TimestampUs],
    regs: &mut [Vec<V>],
    cs: &mut CsMap,
    (ts, idx): (TimestampUs, usize),
) {
    match op {
        IrOp::CsStat(_, _, u) | IrOp::CsNeutralize(_, _, _, u) if u == &p.universe_id => {}
        _ => return,
    }
    for &cut in cuts {
        let ok = |i: usize| act[i].1.available_at <= cut && p.is_member_at(act[i].0, cut);
        let ids: Vec<_> = (0..act.len()).filter(|&i| ok(i)).collect();
        let mut tmp = vec![V::Null; act.len()];
        if let IrOp::CsStat(z, a, _) = op {
            let it = ids.iter();
            let mut m: Vec<_> = it
                .filter_map(|&i| Some((i, as_f64(&regs[i][*a])?)))
                .collect();
            cs_stat(*z, &mut m, &mut tmp);
        } else if let IrOp::CsNeutralize(a, by, bk, _) = op {
            cs_neut(&ids, *a, *by, *bk, regs, &mut tmp);
        }
        for (i, &(id, b)) in act.iter().enumerate() {
            if b.available_at == cut {
                regs[i][idx] = tmp[i].clone();
                if let Some(v) = as_f64(&tmp[i]) {
                    cs.insert((id, ts, cut, idx), v);
                }
            }
        }
    }
}

fn cs_stat(zscore: bool, m: &mut [(usize, f64)], out: &mut [V]) {
    if zscore {
        if let Some(st) = moments(m.iter().map(|(_, v)| *v)).filter(|x| x.n >= 2 && x.m2 > 0.0) {
            let sd = (st.m2 / (st.n - 1) as f64).sqrt();
            for &(row, v) in m.iter() {
                out[row] = V::f64_or_null((v - st.mean) / sd);
            }
        }
        return;
    }
    if m.len() <= 1 {
        if let Some(&(r, _)) = m.first() {
            out[r] = V::f64_or_null(0.5);
        }
        return;
    }
    m.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    let (n, den, mut s) = (m.len(), (m.len() - 1) as f64, 0);
    while s < n {
        let mut e = s + 1;
        while e < n && m[e].1 == m[s].1 {
            e += 1;
        }
        let pct = V::f64_or_null(((s + e - 1) as f64 / 2.0) / den);
        for &(row, _) in &m[s..e] {
            out[row] = pct.clone();
        }
        s = e;
    }
}

fn cs_neut(ids: &[usize], a: usize, by: usize, bk: FieldKind, r: &[Vec<V>], out: &mut [V]) {
    if bk == FieldKind::F64 {
        let ps: Vec<_> = ids
            .iter()
            .filter_map(|&i| Some((i, as_f64(&r[i][by])?, as_f64(&r[i][a])?)))
            .collect();
        let co = co_moments(ps.iter().map(|&(_, x, y)| (x, y)));
        let Some((n, m2x, _, cxy)) = co.filter(|t| t.0 >= 2 && t.1 > 0.0) else {
            return;
        };
        let (mx, my) = (
            ps.iter().map(|p| p.1).sum::<f64>() / n as f64,
            ps.iter().map(|p| p.2).sum::<f64>() / n as f64,
        );
        for (row, x, y) in ps {
            out[row] = V::f64_or_null(y - (my + (cxy / m2x) * (x - mx)));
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
                out[row] = V::f64_or_null(y - m.mean);
            }
        }
    }
}

fn cal_impl(cal: ResampleCalendar) -> &'static dyn TradingCalendar {
    match cal {
        ResampleCalendar::Xnys => &XnysCalendar,
        ResampleCalendar::UsFedFiling => &UsFedFilingCalendar,
        ResampleCalendar::Crypto24x7 => &Crypto24x7Calendar,
    }
}
fn last_sess_close(first: NaiveDate, last: NaiveDate, cal: ResampleCalendar) -> TimestampUs {
    let (c, mut days) = (cal_impl(cal), 0..=(last - first).num_days().max(0));
    let cl = days.find_map(|d| c.session_bounds(last - Duration::days(d)).map(|x| x.1));
    cl.or_else(|| Crypto24x7Calendar.session_bounds(last).map(|x| x.1))
        .unwrap_or(TimestampUs(0))
}
fn bucket_seal(open: TimestampUs, freq: ResampleFreq, cal: ResampleCalendar) -> (i64, TimestampUs) {
    let dt = open.to_datetime_utc().unwrap_or(Utc.timestamp_nanos(0));
    let d = if cal == ResampleCalendar::Crypto24x7 {
        dt.date_naive()
    } else {
        dt.with_timezone(&New_York).date_naive()
    };
    let step = match freq {
        ResampleFreq::Min5 => 300_000_000,
        ResampleFreq::Min15 => 900_000_000,
        ResampleFreq::Hour1 => 3_600_000_000,
        ResampleFreq::Hour4 => 14_400_000_000,
        _ => 0,
    };
    if step > 0 {
        if cal != ResampleCalendar::Crypto24x7
            && let Some((so, sc, _)) = cal_impl(cal).session_bounds(d)
            && open >= so
            && open < sc
        {
            let k = (open.0 - so.0).div_euclid(step);
            let end = (so.0 + (k + 1).saturating_mul(step)).min(sc.0);
            return (
                i64::from(d.num_days_from_ce()) * 1_000 + k,
                TimestampUs(end),
            );
        }
        let id = open.0.div_euclid(step);
        return (id, TimestampUs((id + 1).saturating_mul(step)));
    }
    match freq {
        ResampleFreq::Day1 => (i64::from(d.num_days_from_ce()), last_sess_close(d, d, cal)),
        ResampleFreq::Week1 => {
            let (iw, wd) = (d.iso_week(), i64::from(d.weekday().num_days_from_monday()));
            let (mon, id) = (
                d - Duration::days(wd),
                i64::from(iw.year()) * 100 + i64::from(iw.week()),
            );
            (id, last_sess_close(mon, mon + Duration::days(6), cal))
        }
        _ => {
            let first = NaiveDate::from_ymd_opt(d.year(), d.month(), 1).unwrap_or(d);
            let ny = d.year() + i32::from(d.month() == 12);
            let last = NaiveDate::from_ymd_opt(ny, d.month() % 12 + 1, 1)
                .and_then(|x| x.pred_opt())
                .unwrap_or(d);
            let id = i64::from(d.year()) * 16 + i64::from(d.month());
            (id, last_sess_close(first, last, cal))
        }
    }
}

fn sorted_ts(ts: &[TimestampUs]) -> Vec<TimestampUs> {
    let mut v = ts.to_vec();
    v.sort_unstable();
    v.dedup();
    v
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
    pub fn new(u: impl Into<String>, timestamps: Vec<TimestampUs>) -> Self {
        Self {
            universe_id: u.into(),
            timestamps: sorted_ts(&timestamps),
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
    pub fn insert_asof_str(&mut self, id: InstrumentId, s: &str, f: &str, t: TimestampUs, v: &str) {
        let k = (id, s.to_owned(), f.to_owned());
        tl_put(self.asof.entry(k).or_default(), t, V::tag(v));
    }
    pub fn is_member_at(&self, inst: InstrumentId, cut: TimestampUs) -> bool {
        let v = self.pit_membership.get(&inst).and_then(|l| tl_get(l, cut));
        v.copied().unwrap_or(false)
    }
}

type CsMap = BTreeMap<(InstrumentId, TimestampUs, TimestampUs, usize), f64>;
#[derive(Debug, Clone)]
pub struct PanelCsCtx(CrossSectionPanel, CsMap);
impl CtxProvider for PanelCsCtx {
    fn ctx_for<'a>(&'a self, b: &ClosedBar) -> Box<dyn AsOfCtx + 'a> {
        let k = (b.instrument_id, b.open_time, b.available_at);
        Box::new(PanelCtx(&self.0, &self.1, k))
    }
}
struct PanelCtx<'a>(
    &'a CrossSectionPanel,
    &'a CsMap,
    (InstrumentId, TimestampUs, TimestampUs),
);
impl PanelCtx<'_> {
    fn asof(&self, s: &str, f: &str) -> Option<&V> {
        let k = (self.2.0, s.to_owned(), f.to_owned());
        tl_get(self.0.asof.get(&k)?, self.2.2)
    }
}
impl AsOfCtx for PanelCtx<'_> {
    fn cutoff_time(&self) -> TimestampUs {
        self.2.2
    }
    fn get_asof_f64(&self, s: &str, f: &str) -> Option<f64> {
        if s == CS_CTX_SOURCE {
            let k = (self.2.0, self.2.1, self.2.2, f.parse().ok()?);
            return self.1.get(&k).copied();
        }
        self.asof(s, f).and_then(V::as_f64)
    }
    fn get_asof_str(&self, s: &str, f: &str) -> Option<&str> {
        match self.asof(s, f) {
            Some(V::Tag(v)) => Some(v),
            _ => None,
        }
    }
    fn is_in_pit_universe(&self, u: &str, inst: InstrumentId) -> bool {
        u == self.0.universe_id && self.0.is_member_at(inst, self.2.2)
    }
}
