//! Three-axis dynamic causal invariance auditing engine (`fast` < 150 ms and `full` modes).

use std::collections::BTreeSet;
use std::time::Instant;

use qdp_core::{AsOfCtx, ClosedBar, ClosedBarInput, InstrumentId, PriceDomain, TimestampUs};
use qdp_indicators::{CtxProvider, FieldKind, FieldValue as V, Indicator, IndicatorOutput, NoAsOf};

use crate::error::{AuditAxis as Ax, AuditFailure};
use crate::runtime::{CompiledIrIndicator, CrossSectionPanel, PanelOut, sorted_ts};

const DAY_US: i64 = 86_400 * 1_000_000;
const BASE_US: i64 = 1_704_067_200 * 1_000_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuditMode {
    Fast,
    Full,
}
#[derive(Debug, Clone, PartialEq)]
pub struct AuditReport {
    pub indicator: String,
    pub mode: AuditMode,
    pub elapsed_ms: f64,
    pub temporal_cutpoints_checked: usize,
    pub survivorship_instruments_checked: usize,
    pub asof_window_bars_checked: usize,
}
pub trait TemporalTarget: Send + Sync {
    fn name(&self) -> &str;
    fn evaluate_series(&self, bars: &[ClosedBar], ctx: &dyn CtxProvider) -> Vec<IndicatorOutput>;
}
pub trait CrossSectionTarget: Send + Sync {
    fn name(&self) -> &str;
    fn evaluate_panel(&self, panel: &CrossSectionPanel) -> PanelOut;
}
pub trait AsOfTarget: Send + Sync {
    fn name(&self) -> &str;
    fn evaluate_asof(&self, view: &AsOfRunView) -> Vec<IndicatorOutput>;
}
#[derive(Debug, Clone, PartialEq)]
pub struct FundamentalFact {
    pub source: String,
    pub field: String,
    pub period_end: TimestampUs,
    pub available_at: TimestampUs,
    pub value: V,
}
/// Target-visible slice for one Axis 3 arm (never exposes probe/control metadata).
#[derive(Debug, Clone)]
pub struct AsOfRunView {
    pub bars: Vec<ClosedBar>,
    pub facts: Vec<FundamentalFact>,
}
/// Auditor-side Axis 3 specification (control facts, probe facts, and delayed cutoff).
#[derive(Debug, Clone)]
pub struct AsOfDataset {
    pub bars: Vec<ClosedBar>,
    pub prior_facts: Vec<FundamentalFact>,
    pub probe_facts: Vec<FundamentalFact>,
    pub delayed_available_at: TimestampUs,
}
impl CtxProvider for AsOfRunView {
    fn ctx_for<'a>(&'a self, bar: &ClosedBar) -> Box<dyn AsOfCtx + 'a> {
        Box::new(FactView(&self.facts, bar.available_at))
    }
}
struct FactView<'a>(&'a [FundamentalFact], TimestampUs);
fn fact_at<'a>(fs: &'a [FundamentalFact], s: &str, f: &str, cut: TimestampUs) -> Option<&'a V> {
    let it = fs
        .iter()
        .filter(|x| x.source == s && x.field == f && x.available_at <= cut);
    it.max_by_key(|x| x.available_at).map(|x| &x.value)
}
impl AsOfCtx for FactView<'_> {
    fn cutoff_time(&self) -> TimestampUs {
        self.1
    }
    fn get_asof_f64(&self, s: &str, f: &str) -> Option<f64> {
        fact_at(self.0, s, f, self.1).and_then(V::as_f64)
    }
    fn get_asof_str(&self, s: &str, f: &str) -> Option<&str> {
        match fact_at(self.0, s, f, self.1) {
            Some(V::Tag(v)) => Some(v),
            _ => None,
        }
    }
    fn is_in_pit_universe(&self, _: &str, _: InstrumentId) -> bool {
        false
    }
}
impl<I: Indicator> TemporalTarget for I {
    fn name(&self) -> &str {
        self.spec().name()
    }
    fn evaluate_series(&self, bars: &[ClosedBar], ctx: &dyn CtxProvider) -> Vec<IndicatorOutput> {
        let mut st = self.init_state();
        bars.iter()
            .map(|b| self.update(&mut st, b, ctx.ctx_for(b).as_ref()))
            .collect()
    }
}
impl<I: Indicator> AsOfTarget for I {
    fn name(&self) -> &str {
        self.spec().name()
    }
    fn evaluate_asof(&self, view: &AsOfRunView) -> Vec<IndicatorOutput> {
        self.evaluate_series(&view.bars, view)
    }
}
impl CrossSectionTarget for CompiledIrIndicator {
    fn name(&self) -> &str {
        self.spec().name()
    }
    fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
        self.evaluate_cross_section(p)
    }
}
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (self.0 ^ (self.0 >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn shuffle<T>(&mut self, s: &mut [T]) {
        for i in (1..s.len()).rev() {
            s.swap(i, (self.next() % (i + 1) as u64) as usize);
        }
    }
}
#[derive(Debug, Clone, Copy)]
pub struct ThreeAxisAuditor {
    pub seed: u64,
}
impl Default for ThreeAxisAuditor {
    fn default() -> Self {
        Self {
            seed: 0xC405_A112_2026_0001,
        }
    }
}
type Res<T> = Result<T, AuditFailure>;
type Out = IndicatorOutput;
type Fi<'a> = (Ax, &'a str, usize, &'a str);
fn mk_err(fi: Fi<'_>, bar: usize, field: &str, expected: V, actual: V) -> AuditFailure {
    AuditFailure {
        axis: fi.0,
        code: fi.0.code_str(),
        indicator: fi.1.into(),
        cutpoint: fi.2,
        bar_index: bar,
        field: field.into(),
        expected: Box::new(expected),
        actual: Box::new(actual),
        detail: fi.3.into(),
    }
}
fn fail(ax: Ax, ind: &str, cut: usize, bar: usize, msg: &str) -> AuditFailure {
    mk_err((ax, ind, cut, msg), bar, "<audit>", V::Null, V::Null)
}
fn has_obs(o: &Out) -> bool {
    o.fields.values().any(|v| !v.is_null())
}
#[derive(Default)]
struct AsOfAcc(usize, usize, bool, bool);
impl AsOfAcc {
    fn step(
        &mut self,
        ind: &str,
        bi: usize,
        av: TimestampUs,
        (e, d): (TimestampUs, TimestampUs),
        (p, n, l): (Option<&Out>, Option<&Out>, Option<&Out>),
    ) -> Res<bool> {
        let fi = |m| (Ax::AsOf, ind, bi, m);
        if av < e {
            cmp_one(fi("leaked < t_0+5d"), bi, p, n)?;
            cmp_one(fi("delayed leaked < t_0+5d"), bi, p, l)?;
        } else if av < d {
            cmp_one(fi("leaked in window"), bi, p, l)?;
            self.0 += usize::from(p.is_some_and(has_obs) || n.is_some_and(has_obs));
            self.2 |= p.map(Out::canonical_bytes) != n.map(Out::canonical_bytes);
            return Ok(true);
        } else {
            self.1 += 1;
            self.3 |= p.map(Out::canonical_bytes) != l.map(Out::canonical_bytes);
        }
        Ok(false)
    }
    fn finish(&self, ind: &str, n: usize) -> Res<usize> {
        if n == 0 || self.0 == 0 {
            return Err(fail(Ax::AsOf, ind, 0, 0, "uncovered: zero obs"));
        }
        if self.2 && (self.1 == 0 || !self.3) {
            return Err(fail(Ax::AsOf, ind, 0, 0, "delayed inactive"));
        }
        Ok(n)
    }
}
impl ThreeAxisAuditor {
    pub fn audit_temporal(
        &self,
        t: &dyn TemporalTarget,
        bars: &[ClosedBar],
        ctx: &dyn CtxProvider,
        mode: AuditMode,
    ) -> Res<usize> {
        if bars.len() < 4 {
            return Err(fail(Ax::Temporal, t.name(), 0, 0, "uncovered"));
        }
        let k = if mode == AuditMode::Fast { 4 } else { 20 };
        let (base, cuts, mut rng) = (
            t.evaluate_series(bars, ctx),
            select_cuts(bars.len(), k, self.seed),
            Rng(self.seed ^ 0xA115_0001),
        );
        for &tk in &cuts {
            let p1 = t.evaluate_series(&bars[..=tk], ctx);
            let p2 = t.evaluate_series(&perturb_bars(bars, tk, &mut rng), ctx);
            for (msg, out) in [("prefix diverged", &p1), ("future noise leaked", &p2)] {
                let fi = (Ax::Temporal, t.name(), tk, msg);
                for i in 0..=tk {
                    cmp_one(fi, i, base.get(i), out.get(i))?;
                }
            }
        }
        Ok(cuts.len())
    }
    pub fn audit_survivorship(
        &self,
        t: &dyn CrossSectionTarget,
        p: &CrossSectionPanel,
    ) -> Res<usize> {
        let ts_all = sorted_ts(&p.timestamps);
        if ts_all.len() < 4 || p.bars.is_empty() {
            return Err(fail(Ax::Survivorship, t.name(), 0, 0, "uncovered"));
        }
        let (base, mid) = (t.evaluate_panel(p), ts_all.len() / 2);
        let (t_mid, mut rng) = (ts_all[mid], Rng(self.seed ^ 0xA115_0002));
        let po = t.evaluate_panel(&perturb_panel(p, &ts_all, mid, &mut rng));
        let it = p.bars.keys().chain(base.keys()).chain(po.keys());
        let insts: BTreeSet<_> = it.copied().collect();
        let mut chk_ts: BTreeSet<_> = ts_all[..=mid].iter().copied().collect();
        for m in base.values().chain(po.values()) {
            chk_ts.extend(m.keys().copied().filter(|&ts| ts <= t_mid));
        }
        let fi = (Ax::Survivorship, t.name(), mid, "future delist/IPO leaked");
        let (mut active, mut obs) = (BTreeSet::new(), 0usize);
        for &inst in &insts {
            for (bi, &ts) in chk_ts.iter().enumerate() {
                if let Some(b) = p.bars.get(&inst).and_then(|s| s.get(&ts))
                    && p.is_member_at_bitemporal(inst, ts, b.available_at)
                {
                    active.insert(inst);
                }
                let e = base.get(&inst).and_then(|m| m.get(&ts));
                let a = po.get(&inst).and_then(|m| m.get(&ts));
                if e.is_some() != a.is_some() {
                    return Err(fail(Ax::Survivorship, t.name(), mid, bi, "row presence"));
                }
                if let (Some(ev), Some(av)) = (e, a) {
                    cmp_one(fi, bi, Some(ev), Some(av))?;
                    obs += usize::from(has_obs(ev));
                }
            }
        }
        if active.is_empty() || obs == 0 {
            return Err(fail(Ax::Survivorship, t.name(), mid, 0, "uncovered"));
        }
        Ok(active.len())
    }
    pub fn audit_asof(&self, t: &dyn AsOfTarget, ds: &AsOfDataset) -> Res<usize> {
        let early = ds.probe_facts.iter().map(|f| f.available_at).min();
        let Some(early) = early.filter(|&e| e < ds.delayed_available_at && !ds.bars.is_empty())
        else {
            return Err(fail(Ax::AsOf, t.name(), 0, 0, "uncovered"));
        };
        let run = |ov: Option<Option<TimestampUs>>| {
            let mut facts = ds.prior_facts.clone();
            if let Some(av) = ov {
                for f in &ds.probe_facts {
                    let mut c = f.clone();
                    c.available_at = av.unwrap_or(c.available_at);
                    facts.push(c);
                }
            }
            t.evaluate_asof(&AsOfRunView {
                bars: ds.bars.clone(),
                facts,
            })
        };
        let (o_p, o_e, o_d) = (
            run(None),
            run(Some(None)),
            run(Some(Some(ds.delayed_available_at))),
        );
        let (mut acc, mut n, win) = (AsOfAcc::default(), 0, (early, ds.delayed_available_at));
        for (i, b) in ds.bars.iter().enumerate() {
            n += usize::from(acc.step(
                t.name(),
                i,
                b.available_at,
                win,
                (o_p.get(i), o_e.get(i), o_d.get(i)),
            )?);
        }
        acc.finish(t.name(), n)
    }
    pub fn audit_compiled(&self, ind: &CompiledIrIndicator, mode: AuditMode) -> Res<AuditReport> {
        let (t0, plan, fast) = (Instant::now(), ind.plan(), mode == AuditMode::Fast);
        let (b_nb, ni, b_ns, b_t0d) = if fast {
            (100, 10, 36, 20)
        } else {
            (240, 20, 72, 25)
        };
        let (ns, t0d) = (
            b_ns.max((plan.warmup_bars + 4) * 2),
            b_t0d.max(plan.warmup_bars + 2),
        );
        let nb = b_nb.max(ns).max(t0d + 56);
        let ts: Vec<_> = (0..nb)
            .map(|i| TimestampUs(BASE_US + i as i64 * DAY_US))
            .collect();
        let bars = synth_bars_on(
            InstrumentId::from_canonical_key("AUDIT:SYNTH"),
            &ts,
            self.seed,
        );
        let t_cnt = self.audit_temporal(ind, &bars, &NoAsOf, mode)?;
        let refs: Vec<_> = if plan.asof_bindings.is_empty() {
            vec![("fundamentals".into(), "eps".into(), FieldKind::F64)]
        } else {
            plan.asof_bindings
                .iter()
                .map(|((s, f), (_, k))| (s.clone(), f.clone(), *k))
                .collect()
        };
        let u = plan.universes.first().map_or("audit_pit", String::as_str);
        let s_cnt = self.audit_survivorship(ind, &self.build_panel(u, &ts[..ns], ni, &refs))?;
        let t0_ts = BASE_US + t0d as i64 * DAY_US;
        let win = (
            TimestampUs(t0_ts + 5 * DAY_US),
            TimestampUs(t0_ts + 45 * DAY_US),
        );
        let n3 = if plan.universes.is_empty() {
            1
        } else if fast {
            6
        } else {
            10
        };
        let bp = self.build_panel(u, &ts[..(t0d + 56).min(nb)], n3, &refs);
        let mut a_cnt = usize::MAX;
        for ti in 0..refs.len() {
            a_cnt = a_cnt.min(self.audit_asof_panel(ind, &bp, &refs, ti, win)?);
        }
        Ok(AuditReport {
            indicator: ind.spec().name().to_owned(),
            mode,
            elapsed_ms: t0.elapsed().as_secs_f64() * 1_000.0,
            temporal_cutpoints_checked: t_cnt,
            survivorship_instruments_checked: s_cnt,
            asof_window_bars_checked: a_cnt,
        })
    }
    fn build_panel(
        &self,
        u: &str,
        ts: &[TimestampUs],
        ni: usize,
        refs: &[(String, String, FieldKind)],
    ) -> CrossSectionPanel {
        let mut p = CrossSectionPanel::new(u, ts.to_vec());
        for idx in 0..ni {
            let eid = InstrumentId::from_canonical_key(&format!("AUDIT:EQ:{idx:03}"));
            p.set_pit_member(eid, ts[0], true);
            for (ri, (s, f, k)) in refs.iter().enumerate() {
                p.insert_asof_val(eid, s, f, ts[0], typed_val(*k, ri, idx, ni, false));
            }
            for bar in synth_bars_on(eid, ts, self.seed.wrapping_add(idx as u64 * 97)) {
                p.insert_bar(bar);
            }
        }
        p
    }
    fn audit_asof_panel(
        &self,
        ind: &CompiledIrIndicator,
        base_p: &CrossSectionPanel,
        refs: &[(String, String, FieldKind)],
        ti: usize,
        win: (TimestampUs, TimestampUs),
    ) -> Res<usize> {
        let ((s, f, k), ids) = (&refs[ti], base_p.bars.keys().copied().collect::<Vec<_>>());
        let arm = |av: Option<TimestampUs>| {
            let mut p = base_p.clone();
            if let Some(t) = av {
                for (i, &id) in ids.iter().enumerate() {
                    p.insert_asof_val(id, s, f, t, typed_val(*k, ti, i, ids.len(), true));
                }
            }
            ind.evaluate_cross_section(&p)
        };
        let (o_p, o_e, o_d) = (arm(None), arm(Some(win.0)), arm(Some(win.1)));
        let (mut acc, mut win_ts) = (AsOfAcc::default(), BTreeSet::new());
        for &id in &ids {
            for (bi, &ts) in base_p.timestamps.iter().enumerate() {
                let Some(bar) = base_p.bars.get(&id).and_then(|m| m.get(&ts)) else {
                    continue;
                };
                let row = (
                    o_p.get(&id).and_then(|m| m.get(&ts)),
                    o_e.get(&id).and_then(|m| m.get(&ts)),
                    o_d.get(&id).and_then(|m| m.get(&ts)),
                );
                if acc.step(ind.spec().name(), bi, bar.available_at, win, row)? {
                    win_ts.insert(ts);
                }
            }
        }
        acc.finish(ind.spec().name(), win_ts.len())
    }
}
fn typed_val(k: FieldKind, r: usize, i: usize, n: usize, pr: bool) -> V {
    match k {
        FieldKind::F64 if !pr => V::f64_or_null(2.5 + r as f64 + i as f64 * 0.75),
        FieldKind::F64 => V::f64_or_null(12.5 + r as f64 * 3.0 + n.saturating_sub(i) as f64 * 2.25),
        FieldKind::Tag if pr && n <= 1 => V::Tag(format!("probe_g{r}")),
        FieldKind::Tag => {
            let g = if pr {
                i.div_ceil(2) % (n / 2).max(1)
            } else {
                i / 2
            };
            V::Tag(format!("grp_{r}_{g}"))
        }
        FieldKind::Bool => V::Bool(pr ^ (i % 2 == 1)),
        FieldKind::I64 => V::I64(if pr { 20 + i as i64 } else { 1 + i as i64 }),
    }
}
fn cmp_one(fi: Fi<'_>, bar: usize, exp: Option<&Out>, act: Option<&Out>) -> Res<()> {
    let empty = Out::new();
    let (e, a) = (exp.unwrap_or(&empty), act.unwrap_or(&empty));
    if e.canonical_bytes() == a.canonical_bytes() {
        return Ok(());
    }
    let (mut f, mut ev, mut av) = ("<out>".to_owned(), V::Null, V::Null);
    for k in e.fields.keys().chain(a.fields.keys()) {
        let (x, y) = (
            e.fields.get(k).unwrap_or(&V::Null),
            a.fields.get(k).unwrap_or(&V::Null),
        );
        if x != y {
            (f, ev, av) = (k.clone(), x.clone(), y.clone());
            break;
        }
    }
    Err(mk_err(fi, bar, &f, ev, av))
}
fn select_cuts(n: usize, k: usize, seed: u64) -> Vec<usize> {
    let (hi, lo) = (n - 2, (n / 10).max(1).min(n - 2));
    let (span, target, mut rng) = (hi - lo + 1, k.min(hi - lo + 1), Rng(seed ^ 0xC079_0107));
    (0..target)
        .map(|i| {
            let (a, b) = (lo + i * span / target, lo + (i + 1) * span / target);
            a + (rng.next() % (b - a).max(1) as u64) as usize
        })
        .collect()
}
fn perturb_bars(bars: &[ClosedBar], cut: usize, rng: &mut Rng) -> Vec<ClosedBar> {
    let (mut out, mut idx): (_, Vec<usize>) = (bars.to_vec(), (cut + 1..bars.len()).collect());
    rng.shuffle(&mut idx);
    for (dst, &si) in out[cut + 1..].iter_mut().zip(&idx) {
        let (b, s, mut inp, dom) = (bars[si], 0.5 + rng.unit(), **dst, dst.price_domain());
        let pos = dom == PriceDomain::PositiveOnly;
        let shift = if pos { 0.0 } else { 0.25 + rng.unit() * 2.0 };
        let fl = |x: f64| if pos { x.max(1e-6) } else { x };
        (inp.open, inp.close) = (fl(b.open * s + shift), fl(b.close * s + shift));
        inp.high = fl(b.high * s + shift).max(inp.open.max(inp.close));
        inp.low = fl(b.low * s + shift).min(inp.open.min(inp.close));
        inp.volume = b.volume * (0.5 + rng.unit()) + 0.25 + rng.unit();
        inp.turnover = b
            .turnover
            .map(|x| x * (0.5 + rng.unit()) + 0.25 + rng.unit());
        inp.mark_close = b.mark_close.map(|x| fl(x * s + shift));
        let fs = (0.5 + rng.unit(), 1e-4 * (1.0 + rng.unit()));
        inp.funding_rate = b.funding_rate.map(|x| x * fs.0 + fs.1);
        *dst = ClosedBar::try_new_with_domain(inp, dom).expect("perturbed bar valid");
    }
    out
}
fn perturb_panel(
    panel: &CrossSectionPanel,
    ts_all: &[TimestampUs],
    mid: usize,
    rng: &mut Rng,
) -> CrossSectionPanel {
    let (mut p, t_mid, t_next) = (panel.clone(), ts_all[mid], ts_all[mid + 1]);
    let mut mc = t_next;
    for s in panel.bars.values() {
        for (&t, b) in s.iter().filter(|&(&t, _)| t <= t_mid) {
            let _ = t;
            mc = mc.max(b.available_at);
        }
    }
    let t_ev = TimestampUs(mc.0 + 1);
    let mut act: Vec<_> = panel
        .bars
        .keys()
        .copied()
        .filter(|&i| panel.is_member_at_bitemporal(i, t_mid, mc))
        .collect();
    rng.shuffle(&mut act);
    let k = (act.len() * 30).div_ceil(100).max(1);
    for &inst in act.iter().take(k.min(act.len())) {
        if let Some(s) = p.bars.get_mut(&inst) {
            s.retain(|&ts, _| ts <= t_mid);
        }
        p.set_pit_interval(inst, t_next, None, t_ev, false);
    }
    for idx in 0..k {
        let inst = InstrumentId::from_canonical_key(&format!("AUDIT:VIRTUAL_IPO:{idx}"));
        p.set_pit_interval(inst, t_next, None, t_ev, true);
        synth_bars_on(inst, &ts_all[mid + 1..], rng.next())
            .into_iter()
            .for_each(|b| p.insert_bar(b));
    }
    p
}
pub fn synth_bars_on(instrument_id: InstrumentId, ts: &[TimestampUs], seed: u64) -> Vec<ClosedBar> {
    let (mut rng, mut close) = (Rng(seed), 50.0 + 100.0 * Rng(seed ^ 1).unit());
    ts.iter()
        .map(|&open_time| {
            close = (close * (1.0 + (rng.unit() - 0.49) * 0.04)).max(5.0);
            let close_time = TimestampUs(open_time.0 + DAY_US);
            let (open, volume) = ((close * 0.998).max(1e-6), 10_000.0 + 5_000.0 * rng.unit());
            let inp = ClosedBarInput {
                instrument_id,
                open_time,
                close_time,
                available_at: close_time,
                open,
                high: open.max(close) * 1.005,
                low: (open.min(close) * 0.995).max(1e-6),
                close,
                volume,
                turnover: Some(close * volume),
                mark_close: Some(close),
                funding_rate: Some(0.0001),
            };
            ClosedBar::try_new(inp).expect("synthetic bar valid")
        })
        .collect()
}
