//! Deterministic `qdp-indicators` state-machine backend and PIT cross-section evaluator.

use std::collections::{BTreeMap, VecDeque};

use chrono::{Datelike, Duration, NaiveDate};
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

const CS_CTX_SOURCE: &str = "__qdp_cs";
pub type PanelOut = BTreeMap<InstrumentId, BTreeMap<TimestampUs, IndicatorOutput>>;
type OptTs = Option<TimestampUs>;
type StMap = BTreeMap<InstrumentId, CompiledIrState>;
type Act<'a> = [(InstrumentId, &'a ClosedBar)];
type CsStep = (TimestampUs, TimestampUs, usize, bool, TimestampUs);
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
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PendingBar {
    pub bar: ClosedBar,
    pub ext: Vec<(usize, V)>,
}
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct CompiledIrState {
    pub slots: Vec<NodeState>,
    pub pending: VecDeque<PendingBar>,
    /// `slots` + every pending bar folded; valid only while all pending bars stay visible.
    pub hot: Option<Vec<NodeState>>,
}
#[derive(Debug, Clone)]
pub struct CompiledIrIndicator {
    plan: CompiledPlan,
    spec: IndicatorSpecMeta,
}
enum EvalSrc<'a> {
    Live(&'a dyn AsOfCtx),
    Saved(&'a [(usize, V)]),
}
fn is_ext_op(o: &IrOp) -> bool {
    matches!(
        o,
        IrOp::AsOf(..) | IrOp::CsStat(..) | IrOp::CsNeutralize(..)
    )
}
impl CompiledIrIndicator {
    pub(crate) fn from_plan(name: &str, plan: CompiledPlan) -> Self {
        let d = Sha256::digest(plan.canonical_bytes());
        let hex: String = d.iter().map(|b| format!("{b:02x}")).collect();
        let outs = plan
            .emits
            .iter()
            .map(|(k, (_, t))| (k.clone(), t.value_kind))
            .collect();
        let p = BTreeMap::from([("ir_sha256".into(), hex)]);
        Self {
            spec: IndicatorSpecMeta::new(name, 1, plan.warmup_bars, p, outs),
            plan,
        }
    }
    pub fn plan(&self) -> &CompiledPlan {
        &self.plan
    }
    fn eval(&self, i: usize, sl: &mut [NodeState], b: &ClosedBar, src: EvalSrc<'_>, r: &[V]) -> V {
        let node = &self.plan.nodes[i];
        match &node.op {
            IrOp::Literal(v) => v.clone(),
            IrOp::BarField(bf) => match bf {
                0..=4 => V::f64_or_null([b.open, b.high, b.low, b.close, b.volume][*bf as usize]),
                5 => V::from_opt_f64(b.mark_close),
                _ => V::from_opt_f64(b.funding_rate),
            },
            IrOp::Unary(false, a) => match &r[*a] {
                V::I64(n) => n.checked_neg().map_or(V::Null, V::I64),
                v => V::from_opt_f64(as_f64(v).map(|x| -x)),
            },
            IrOp::Unary(true, a) => match r[*a] {
                V::Bool(v) => V::Bool(!v),
                _ => V::Null,
            },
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
            IrOp::AsOf(s, f, k) => match (src, k) {
                (EvalSrc::Live(c), FieldKind::Tag) => c.get_asof_str(s, f).map_or(V::Null, V::tag),
                (EvalSrc::Live(c), FieldKind::F64) => V::from_opt_f64(c.get_asof_f64(s, f)),
                (EvalSrc::Live(c), FieldKind::Bool) => match c.get_asof_str(s, f) {
                    Some(b @ ("true" | "false")) => V::Bool(b == "true"),
                    _ => V::Null,
                },
                (EvalSrc::Saved(ext), _) => saved_ext(ext, i),
                _ => V::Null,
            },
            IrOp::CsStat(..) | IrOp::CsNeutralize(..) => match src {
                EvalSrc::Live(c) => V::from_opt_f64(c.get_asof_f64(CS_CTX_SOURCE, &i.to_string())),
                EvalSrc::Saved(ext) => saved_ext(ext, i),
            },
        }
    }
    fn fold_saved(&self, sl: &mut [NodeState], p: &PendingBar) {
        let mut r = vec![V::Null; self.plan.nodes.len()];
        for i in 0..r.len() {
            r[i] = self.eval(i, sl, &p.bar, EvalSrc::Saved(&p.ext), &r);
        }
    }
    fn settle_up_to(&self, st: &mut CompiledIrState, open: TimestampUs) {
        if !st.pending.is_empty()
            && st.pending.iter().all(|p| p.bar.available_at <= open)
            && let Some(h) = st.hot.take()
        {
            st.slots = h;
            st.pending.clear();
            return;
        }
        while st
            .pending
            .front()
            .is_some_and(|p| p.bar.available_at <= open)
        {
            if let Some(p) = st.pending.pop_front() {
                self.fold_saved(&mut st.slots, &p);
            }
        }
    }
    /// Live fold base for a row at `(ev, kw)`: the incremental `hot` state only when every
    /// unsettled bar is visible (`close <= ev && available_at <= kw`), else an exact replay.
    fn work_for(
        &self,
        st: &mut CompiledIrState,
        ev: TimestampUs,
        kw: TimestampUs,
    ) -> (Vec<NodeState>, bool) {
        let all = (st.pending.iter()).all(|p| p.bar.close_time <= ev && p.bar.available_at <= kw);
        let hot = if all { st.hot.take() } else { None };
        (hot.unwrap_or_else(|| self.replay_visible(st, ev, kw)), all)
    }
    fn ext_of(&self, r: &[V]) -> Vec<(usize, V)> {
        let keep = |j: &usize| is_ext_op(&self.plan.nodes[*j].op) && !r[*j].is_null();
        (0..r.len())
            .filter(keep)
            .map(|j| (j, r[j].clone()))
            .collect()
    }
    fn replay_visible(
        &self,
        st: &CompiledIrState,
        ev: TimestampUs,
        kw: TimestampUs,
    ) -> Vec<NodeState> {
        let mut work = st.slots.clone();
        for p in &st.pending {
            if p.bar.close_time <= ev && p.bar.available_at <= kw {
                self.fold_saved(&mut work, p);
            }
        }
        work
    }
    pub fn panel_ctx_provider(&self, panel: &CrossSectionPanel) -> PanelCsCtx {
        let cs = self.compute_panel_cs(panel, BTreeMap::new(), None, None);
        PanelCsCtx(panel.clone(), cs, None)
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
        let cs = self.compute_panel_cs(panel, st, None, None);
        Ok(PanelCsCtx(panel.clone(), cs, None))
    }
    fn compute_panel_cs(
        &self,
        panel: &CrossSectionPanel,
        mut st: StMap,
        kw_ov: OptTs,
        max_ev: OptTs,
    ) -> CsMap {
        let (mut cs, n) = (CsMap::new(), self.plan.nodes.len());
        if self.plan.universes.is_empty() {
            return cs;
        }
        let mut need = vec![false; n];
        for i in (0..n).rev() {
            let op = &self.plan.nodes[i].op;
            need[i] |= matches!(op, IrOp::CsStat(..) | IrOp::CsNeutralize(..));
            if need[i] {
                match *op {
                    IrOp::Unary(_, a)
                    | IrOp::Lag(_, a, ..)
                    | IrOp::Rolling(_, a, ..)
                    | IrOp::Expanding(_, a, _)
                    | IrOp::ResampleClosed(a, ..)
                    | IrOp::CsStat(_, a, _) => need[a] = true,
                    IrOp::Binary(_, a, b) | IrOp::CsNeutralize(a, b, ..) => {
                        (need[a], need[b]) = (true, true);
                    }
                    IrOp::IfElse(c, t, e) => (need[c], need[t], need[e]) = (true, true, true),
                    IrOp::Literal(_) | IrOp::BarField(_) | IrOp::AsOf(..) => {}
                }
            }
        }
        for ts in sorted_ts(&panel.timestamps) {
            if max_ev.is_some_and(|m| ts > m) {
                break;
            }
            let vis = |b: &&ClosedBar| kw_ov.is_none_or(|k| b.available_at <= k);
            let act: Vec<_> = panel
                .bars
                .iter()
                .filter_map(|(&i, s)| s.get(&ts).filter(vis).map(|b| (i, b)))
                .collect();
            if act.is_empty() {
                continue;
            }
            for &(id, b) in &act {
                let s = st.entry(id).or_insert_with(|| self.init_state());
                self.settle_up_to(s, b.open_time);
            }
            let avs: Vec<_> = act.iter().map(|(_, b)| b.available_at).collect();
            let cuts = kw_ov.map_or_else(|| sorted_ts(&avs), |k| vec![k]);
            let single = cuts.len() == 1;
            let mut pend = Vec::new();
            for &cut in &cuts {
                let (mut fast, mut work) = (vec![false; act.len()], Vec::with_capacity(act.len()));
                for (i, &(id, b)) in act.iter().enumerate() {
                    let s = st.get_mut(&id).expect("st");
                    if b.available_at > cut {
                        work.push(Vec::new());
                    } else if single {
                        let (w, all) = self.work_for(s, b.close_time, cut);
                        (fast[i], _) = (all, work.push(w));
                    } else {
                        work.push(self.replay_visible(s, b.close_time, cut));
                    }
                }
                // One pass per receiver close time `ev`: peers are the rows already closed by `ev`.
                let vis = act.iter().filter(|r| r.1.available_at <= cut);
                let evs = sorted_ts(&vis.map(|r| r.1.close_time).collect::<Vec<_>>());
                for (g, &ev) in evs.iter().enumerate() {
                    let sub: Vec<_> = (0..act.len())
                        .filter(|&i| act[i].1.close_time <= ev)
                        .collect();
                    let sact: Vec<_> = sub.iter().map(|&i| act[i]).collect();
                    let last = g + 1 == evs.len();
                    let mv = |w: &mut Vec<_>| if last { std::mem::take(w) } else { w.clone() };
                    let mut wk: Vec<_> = sub.iter().map(|&i| mv(&mut work[i])).collect();
                    let mut regs = vec![vec![V::Null; n]; sub.len()];
                    for idx in 0..n {
                        if !need[idx] {
                            continue;
                        }
                        let op = &self.plan.nodes[idx].op;
                        if matches!(op, IrOp::CsStat(..) | IrOp::CsNeutralize(..)) {
                            let k = (ts, cut, idx, kw_ov.is_some(), ev);
                            step_cs(op, &sact, panel, &mut regs, &mut cs, k);
                            continue;
                        }
                        for (j, &(id, bar)) in sact.iter().enumerate() {
                            if bar.available_at <= cut {
                                let ctx = PanelCtx(panel, &cs, (id, ts, bar.close_time, cut));
                                regs[j][idx] =
                                    self.eval(idx, &mut wk[j], bar, EvalSrc::Live(&ctx), &regs[j]);
                            }
                        }
                    }
                    for (j, &(id, bar)) in sact.iter().enumerate() {
                        if bar.close_time == ev && (kw_ov.is_some() || bar.available_at == cut) {
                            let (ext, hot) = (
                                self.ext_of(&regs[j]),
                                fast[sub[j]].then(|| std::mem::take(&mut wk[j])),
                            );
                            pend.push((id, PendingBar { bar: *bar, ext }, hot));
                        }
                    }
                }
            }
            for (id, pb, hot) in pend {
                let s = st.get_mut(&id).expect("st");
                (s.hot, _) = (hot, s.pending.push_back(pb));
            }
        }
        cs
    }
    pub fn evaluate_cross_section(&self, panel: &CrossSectionPanel) -> PanelOut {
        self.eval_panel(panel, None, None).0
    }
    pub fn evaluate_cross_section_as_of(&self, p: &CrossSectionPanel, kw: TimestampUs) -> PanelOut {
        self.eval_panel(p, Some(kw), None).0
    }
    pub fn evaluate_cross_section_at(
        &self,
        p: &CrossSectionPanel,
        ev: TimestampUs,
        kw: TimestampUs,
    ) -> BTreeMap<InstrumentId, IndicatorOutput> {
        self.eval_panel(p, Some(kw), Some(ev))
            .0
            .into_iter()
            .filter_map(|(id, mut r)| Some((id, r.remove(&ev)?)))
            .collect()
    }
    fn eval_panel(&self, p: &CrossSectionPanel, kw: OptTs, max_ev: OptTs) -> (PanelOut, CsMap) {
        let cs = self.compute_panel_cs(p, BTreeMap::new(), kw, max_ev);
        let (mut outs, ts) = (PanelOut::new(), sorted_ts(&p.timestamps));
        for (&id, s) in &p.bars {
            let (mut st, row) = (self.init_state(), outs.entry(id).or_default());
            for &t in ts.iter().take_while(|&&t| max_ev.is_none_or(|m| t <= m)) {
                if let Some(b) = s.get(&t).filter(|b| kw.is_none_or(|k| b.available_at <= k)) {
                    let ctx = PanelCtx(p, &cs, (id, t, b.close_time, kw.unwrap_or(b.available_at)));
                    row.insert(t, self.update(&mut st, b, &ctx));
                }
            }
        }
        (outs, cs)
    }
}
impl Indicator for CompiledIrIndicator {
    type State = CompiledIrState;
    fn spec(&self) -> &IndicatorSpecMeta {
        &self.spec
    }
    fn init_state(&self) -> Self::State {
        let mut slots = Vec::new();
        for n in &self.plan.nodes {
            match n.op {
                IrOp::Rolling(6 | 7, ..) => slots.push(NodeState::Smoother(Smoother::default())),
                IrOp::Lag(..) | IrOp::Rolling(..) => slots.push(NodeState::Ring(VecDeque::new())),
                IrOp::Expanding(..) => slots.push(NodeState::Expanding(0, None, 0.0, 0.0)),
                IrOp::ResampleClosed(..) => {
                    slots.push(NodeState::Resample(None, None, None, Vec::new()));
                }
                _ => {}
            }
        }
        CompiledIrState {
            slots,
            pending: VecDeque::new(),
            hot: None,
        }
    }
    fn update(&self, st: &mut Self::State, bar: &ClosedBar, ctx: &dyn AsOfCtx) -> IndicatorOutput {
        self.settle_up_to(st, bar.open_time);
        let kw = bar.available_at.max(ctx.cutoff_time());
        let ((mut work, all), mut r) = (
            self.work_for(st, bar.close_time, kw),
            vec![V::Null; self.plan.nodes.len()],
        );
        for i in 0..r.len() {
            r[i] = self.eval(i, &mut work, bar, EvalSrc::Live(ctx), &r);
        }
        let ext = self.ext_of(&r);
        (st.hot, _) = (
            all.then_some(work),
            st.pending.push_back(PendingBar { bar: *bar, ext }),
        );
        let em = &self.plan.emits;
        let fields = em
            .iter()
            .map(|(k, (i, _))| (k.clone(), r[*i].clone()))
            .collect();
        IndicatorOutput { fields }
    }
}
fn saved_ext(ext: &[(usize, V)], idx: usize) -> V {
    ext.binary_search_by_key(&idx, |(k, _)| *k)
        .map_or(V::Null, |p| ext[p].1.clone())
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
            let alpha = [1.0 / *w as f64, 2.0 / (*w + 1) as f64][usize::from(*k == 6)];
            s.step(as_f64(&r[*a])?, *w, alpha)
        }
        (IrOp::Rolling(k, a, w, _), NodeState::Ring(buf)) => {
            let cur = as_f64(&r[*a]);
            push_ring(buf, cur, *w);
            if buf.len() < *w || buf.iter().any(Option::is_none) {
                return None;
            }
            let it = buf.iter().flatten().copied();
            match k {
                0..=2 => moments(it).and_then(|m| match k {
                    0 => Some(m.mean),
                    1 if m.n >= 2 => Some((m.m2.max(0.0) / (m.n - 1) as f64).sqrt()),
                    2 if m.n >= 2 && m.m2 > 0.0 => {
                        Some((cur? - m.mean) / (m.m2 / (m.n - 1) as f64).sqrt())
                    }
                    _ => None,
                }),
                3 => it.reduce(f64::min),
                4 => it.reduce(f64::max),
                _ => Some(it.sum()),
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
            let Some((bid, end)) = bucket_seal(bar, *freq, *cal) else {
                return *ls;
            };
            let seal = |ls: &mut Option<f64>, cid: &mut Option<i64>, vs: &mut Vec<f64>| {
                let it = vs.iter().copied();
                *ls = match agg {
                    0 => vs.last().copied(),
                    1 => moments(it).map(|m| m.mean),
                    2 => it.reduce(f64::min),
                    3 => it.reduce(f64::max),
                    _ => (!vs.is_empty()).then(|| it.sum()),
                }
                .and_then(canon);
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
    let ord = match (l, r) {
        (V::I64(a), V::I64(b)) => Some(a.cmp(b)),
        _ => as_f64(l)
            .zip(as_f64(r))
            .and_then(|(a, b)| a.partial_cmp(&b)),
    };
    match op {
        BinOp::Eq | BinOp::Ne => V::Bool((op == BinOp::Eq) == ord.map_or(l == r, |o| o.is_eq())),
        BinOp::Lt => ord.map_or(V::Null, |o| V::Bool(o.is_lt())),
        BinOp::Le => ord.map_or(V::Null, |o| V::Bool(o.is_le())),
        BinOp::Gt => ord.map_or(V::Null, |o| V::Bool(o.is_gt())),
        BinOp::Ge => ord.map_or(V::Null, |o| V::Bool(o.is_ge())),
        BinOp::And | BinOp::Or => match (l, r) {
            (V::Bool(a), V::Bool(b)) => V::Bool(if op == BinOp::And { *a && *b } else { *a || *b }),
            _ => V::Null,
        },
        BinOp::Add | BinOp::Sub | BinOp::Mul => {
            if let (V::I64(a), V::I64(b)) = (l, r) {
                let res = match op {
                    BinOp::Add => a.checked_add(*b),
                    BinOp::Sub => a.checked_sub(*b),
                    _ => a.checked_mul(*b),
                };
                return res.map_or(V::Null, V::I64);
            }
            as_f64(l).zip(as_f64(r)).map_or(V::Null, |(a, b)| match op {
                BinOp::Add => V::f64_or_null(a + b),
                BinOp::Sub => V::f64_or_null(a - b),
                _ => V::f64_or_null(a * b),
            })
        }
        BinOp::Div => as_f64(l)
            .zip(as_f64(r))
            .map_or(V::Null, |(a, b)| V::from_opt_f64((b != 0.0).then(|| a / b))),
    }
}
fn step_cs(
    op: &IrOp,
    act: &Act<'_>,
    p: &CrossSectionPanel,
    regs: &mut [Vec<V>],
    cs: &mut CsMap,
    (ts, cut, idx, all_rows, ev): CsStep,
) {
    match op {
        IrOp::CsStat(_, _, u) | IrOp::CsNeutralize(_, _, _, u) if u == &p.universe_id => {}
        _ => return,
    }
    let ids: Vec<_> = (0..act.len())
        .filter(|&i| act[i].1.available_at <= cut && p.is_member_at_bitemporal(act[i].0, ev, cut))
        .collect();
    let mut tmp = vec![V::Null; act.len()];
    if let IrOp::CsStat(z, a, _) = op {
        let mut m: Vec<_> = ids
            .iter()
            .filter_map(|&i| Some((i, as_f64(&regs[i][*a])?)))
            .collect();
        cs_stat(*z, &mut m, &mut tmp);
    } else if let IrOp::CsNeutralize(a, by, bk, _) = op {
        cs_neut(&ids, *a, *by, *bk, regs, &mut tmp);
    }
    for (i, &(id, b)) in act.iter().enumerate() {
        if b.available_at <= cut {
            regs[i][idx] = tmp[i].clone();
            if (all_rows || b.available_at == cut)
                && b.close_time == ev
                && let Some(v) = as_f64(&tmp[i])
            {
                cs.insert((id, ts, cut, idx), v);
            }
        }
    }
}
fn cs_stat(zscore: bool, m: &mut [(usize, f64)], out: &mut [V]) {
    if zscore {
        if let Some(st) = moments(m.iter().map(|(_, v)| *v)).filter(|x| x.n >= 2 && x.m2 > 0.0) {
            let sd = (st.m2 / (st.n - 1) as f64).sqrt();
            m.iter()
                .for_each(|&(r, v)| out[r] = V::f64_or_null((v - st.mean) / sd));
        }
        return;
    }
    m.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    if m.len() < 2 || m[0].1 == m[m.len() - 1].1 {
        return;
    }
    let (n, den, mut s) = (m.len(), (m.len() - 1) as f64, 0);
    while s < n {
        let mut e = s + 1;
        while e < n && m[e].1 == m[s].1 {
            e += 1;
        }
        let pct = V::f64_or_null(((s + e - 1) as f64 / 2.0) / den);
        m[s..e].iter().for_each(|&(r, _)| out[r] = pct.clone());
        s = e;
    }
}
fn cs_neut(ids: &[usize], a: usize, by: usize, bk: FieldKind, r: &[Vec<V>], out: &mut [V]) {
    if bk == FieldKind::F64 {
        let ps: Vec<_> = ids
            .iter()
            .filter_map(|&i| Some((i, as_f64(&r[i][by])?, as_f64(&r[i][a])?)))
            .collect();
        if let Some((n, m2x, _, cxy)) =
            co_moments(ps.iter().map(|&(_, x, y)| (x, y))).filter(|t| t.0 >= 2 && t.1 > 0.0)
        {
            let mx = ps.iter().map(|p| p.1).sum::<f64>() / n as f64;
            let my = ps.iter().map(|p| p.2).sum::<f64>() / n as f64;
            for (row, x, y) in ps {
                out[row] = V::f64_or_null(y - (my + (cxy / m2x) * (x - mx)));
            }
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
    for rows in g.values().filter(|v| v.len() >= 2) {
        if let Some(m) = moments(rows.iter().map(|(_, y)| *y)) {
            rows.iter()
                .for_each(|&(row, y)| out[row] = V::f64_or_null(y - m.mean));
        }
    }
}
pub(crate) fn cal_impl(cal: ResampleCalendar) -> &'static dyn TradingCalendar {
    match cal {
        ResampleCalendar::Xnys => &XnysCalendar,
        ResampleCalendar::UsFedFiling => &UsFedFilingCalendar,
        ResampleCalendar::Crypto24x7 => &Crypto24x7Calendar,
    }
}
fn last_sess_close(a: NaiveDate, b: NaiveDate, cal: ResampleCalendar) -> Option<TimestampUs> {
    let (c, mut days) = (cal_impl(cal), 0..=(b - a).num_days().max(0));
    days.find_map(|d| c.session_bounds(b - Duration::days(d)).map(|x| x.1))
}
fn bucket_seal(
    bar: &ClosedBar,
    f: ResampleFreq,
    cal: ResampleCalendar,
) -> Option<(i64, TimestampUs)> {
    let (open, dt, crypto) = (
        bar.open_time,
        bar.open_time.to_datetime_utc()?,
        cal == ResampleCalendar::Crypto24x7,
    );
    let d = if crypto {
        dt.date_naive()
    } else {
        dt.with_timezone(&New_York).date_naive()
    };
    let (so, sc, _) = cal_impl(cal).session_bounds(d)?;
    if !crypto && (open < so || open >= sc || bar.close_time > sc) {
        return None;
    }
    let step = f.step_us();
    let (bid, end) = if step > 0 {
        let base = if crypto { 0 } else { so.0 };
        let k = (open.0 - base).div_euclid(step);
        let e = (base + (k + 1).saturating_mul(step)).min(if crypto { i64::MAX } else { sc.0 });
        let id = [i64::from(d.num_days_from_ce()) * 1_000 + k, k][usize::from(crypto)];
        (id, TimestampUs(e))
    } else if f == ResampleFreq::Day1 {
        (i64::from(d.num_days_from_ce()), sc)
    } else if f == ResampleFreq::Week1 {
        let (iw, mon) = (
            d.iso_week(),
            d - Duration::days(i64::from(d.weekday().num_days_from_monday())),
        );
        (
            i64::from(iw.year()) * 100 + i64::from(iw.week()),
            last_sess_close(mon, mon + Duration::days(6), cal)?,
        )
    } else {
        let first = NaiveDate::from_ymd_opt(d.year(), d.month(), 1)?;
        let last =
            NaiveDate::from_ymd_opt(d.year() + i32::from(d.month() == 12), d.month() % 12 + 1, 1)?
                .pred_opt()?;
        (
            i64::from(d.year()) * 16 + i64::from(d.month()),
            last_sess_close(first, last, cal)?,
        )
    };
    (bar.close_time <= end).then_some((bid, end))
}
pub(crate) fn sorted_ts(ts: &[TimestampUs]) -> Vec<TimestampUs> {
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
/// Bitemporal PIT universe membership record: effective interval `[effective_from, effective_to)`
/// plus knowledge disclosure timestamp `available_at`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct PitMemberRecord {
    pub effective_from: TimestampUs,
    pub effective_to: Option<TimestampUs>,
    pub available_at: TimestampUs,
    pub is_member: bool,
}
#[derive(Debug, Clone, Default)]
pub struct CrossSectionPanel {
    pub universe_id: String,
    pub timestamps: Vec<TimestampUs>,
    pub bars: BTreeMap<InstrumentId, BTreeMap<TimestampUs, ClosedBar>>,
    pub pit_membership: BTreeMap<InstrumentId, Vec<PitMemberRecord>>,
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
    pub fn add_pit_record(&mut self, inst: InstrumentId, rec: PitMemberRecord) {
        let l = self.pit_membership.entry(inst).or_default();
        let pos = l.partition_point(|r| r.available_at <= rec.available_at);
        l.insert(pos, rec);
    }
    pub fn set_pit_interval(
        &mut self,
        inst: InstrumentId,
        effective_from: TimestampUs,
        effective_to: Option<TimestampUs>,
        available_at: TimestampUs,
        is_member: bool,
    ) {
        let r = PitMemberRecord {
            effective_from,
            effective_to,
            available_at,
            is_member,
        };
        self.add_pit_record(inst, r);
    }
    pub fn set_pit_member(&mut self, inst: InstrumentId, ts: TimestampUs, m: bool) {
        self.set_pit_interval(inst, ts, None, ts, m);
    }
    pub fn insert_asof_str(&mut self, id: InstrumentId, s: &str, f: &str, t: TimestampUs, v: &str) {
        self.insert_asof_val(id, s, f, t, V::tag(v));
    }
    pub fn insert_asof_val(&mut self, id: InstrumentId, s: &str, f: &str, t: TimestampUs, v: V) {
        let k = (id, s.to_owned(), f.to_owned());
        tl_put(self.asof.entry(k).or_default(), t, v);
    }
    pub fn is_member_at_bitemporal(
        &self,
        id: InstrumentId,
        ev: TimestampUs,
        kw: TimestampUs,
    ) -> bool {
        let Some(recs) = self.pit_membership.get(&id) else {
            return false;
        };
        // Known versions only; per `effective_from` the latest (available_at, seq) revision wins,
        // then the covering version `[from, to) ∋ ev` with the greatest `effective_from` decides.
        let known = &recs[..recs.partition_point(|r| r.available_at <= kw)];
        let latest = |i: usize, r: &PitMemberRecord| {
            !known[i + 1..]
                .iter()
                .any(|x| x.effective_from == r.effective_from)
        };
        let covers =
            |r: &PitMemberRecord| r.effective_from <= ev && r.effective_to.is_none_or(|e| ev < e);
        let it = known
            .iter()
            .enumerate()
            .filter(|&(i, r)| covers(r) && latest(i, r));
        it.max_by_key(|(_, r)| r.effective_from)
            .is_some_and(|(_, r)| r.is_member)
    }
    pub fn is_member_at(&self, inst: InstrumentId, ts: TimestampUs) -> bool {
        self.is_member_at_bitemporal(inst, ts, ts)
    }
}
type CsMap = BTreeMap<(InstrumentId, TimestampUs, TimestampUs, usize), f64>;
type CtxKey = (InstrumentId, TimestampUs, TimestampUs, TimestampUs);
#[derive(Debug, Clone)]
pub struct PanelCsCtx(CrossSectionPanel, CsMap, Option<TimestampUs>);
impl CtxProvider for PanelCsCtx {
    fn ctx_for<'a>(&'a self, b: &ClosedBar) -> Box<dyn AsOfCtx + 'a> {
        let k = (
            b.instrument_id,
            b.open_time,
            b.close_time,
            self.2.unwrap_or(b.available_at),
        );
        Box::new(PanelCtx(&self.0, &self.1, k))
    }
}
struct PanelCtx<'a>(&'a CrossSectionPanel, &'a CsMap, CtxKey);
impl PanelCtx<'_> {
    fn asof(&self, s: &str, f: &str) -> Option<&V> {
        let k = (self.2.0, s.to_owned(), f.to_owned());
        tl_get(self.0.asof.get(&k)?, self.2.3)
    }
}
impl AsOfCtx for PanelCtx<'_> {
    fn cutoff_time(&self) -> TimestampUs {
        self.2.3
    }
    fn get_asof_f64(&self, s: &str, f: &str) -> Option<f64> {
        if s == CS_CTX_SOURCE {
            let k = (self.2.0, self.2.1, self.2.3, f.parse().ok()?);
            return self.1.get(&k).copied();
        }
        self.asof(s, f).and_then(V::as_f64)
    }
    fn get_asof_str(&self, s: &str, f: &str) -> Option<&str> {
        str_of(self.asof(s, f))
    }
    fn is_in_pit_universe(&self, u: &str, inst: InstrumentId) -> bool {
        u == self.0.universe_id && self.0.is_member_at_bitemporal(inst, self.2.2, self.2.3)
    }
}
/// Text view of a Tag/Bool AsOf value (`AsOfCtx` exposes Bool facts as `"true"` / `"false"`).
pub(crate) fn str_of(v: Option<&V>) -> Option<&str> {
    match v {
        Some(V::Tag(t)) => Some(t),
        Some(V::Bool(b)) => Some(if *b { "true" } else { "false" }),
        _ => None,
    }
}
