//! Three-axis dynamic causal invariance auditing engine (`fast` < 150 ms and `full` modes).

use std::collections::BTreeSet;
use std::time::Instant;

use chrono::{Duration, NaiveDate};
use qdp_core::{AsOfCtx, ClosedBar, ClosedBarInput, InstrumentId, PriceDomain, TimestampUs};
use qdp_indicators::{CtxProvider, FieldKind, FieldValue as V, Indicator, IndicatorOutput};

use crate::catalog::{ResampleCalendar, ResampleFreq};
use crate::compiler::{CompiledPlan, IrOp};
use crate::error::{AuditAxis as Ax, AuditFailure};
use crate::runtime::{
    CompiledIrIndicator, CrossSectionPanel, PanelOut, cal_impl, sorted_ts, str_of,
};

const DAY_US: i64 = 86_400 * 1_000_000;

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
    /// Axis 3 synthetic `[period_end, early, delayed]` disclosure times (natural-day offsets).
    pub asof_disclosure_us: [TimestampUs; 3],
}
pub trait TemporalTarget: Send + Sync {
    fn name(&self) -> &str;
    fn evaluate_series(&self, bars: &[ClosedBar], ctx: &dyn CtxProvider) -> Vec<IndicatorOutput>;
}
pub trait CrossSectionTarget: Send + Sync {
    fn name(&self) -> &str;
    fn evaluate_panel(&self, panel: &CrossSectionPanel) -> PanelOut;
}
/// Axis 3 output row keyed by its source bar `(open_time, close_time)`.
pub type KeyedOut = ((TimestampUs, TimestampUs), IndicatorOutput);
pub trait AsOfTarget: Send + Sync {
    fn name(&self) -> &str;
    fn evaluate_asof(&self, view: &AsOfRunView) -> Vec<KeyedOut>;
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
        str_of(fact_at(self.0, s, f, self.1))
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
    fn evaluate_asof(&self, view: &AsOfRunView) -> Vec<KeyedOut> {
        let out = self.evaluate_series(&view.bars, view).into_iter();
        out.zip(&view.bars)
            .map(|(o, b)| ((b.open_time, b.close_time), o))
            .collect()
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
type Win = (TimestampUs, TimestampUs);
type Ref = (String, String, FieldKind);
type Panel = CrossSectionPanel;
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
type Row<'a> = [Option<&'a Out>; 3];
/// Axis 3 rows: a leak is any divergence from control before the arm's own disclosure.
#[derive(Default)]
struct AsOfAcc(usize);
impl AsOfAcc {
    fn step(
        &mut self,
        id: &str,
        bi: usize,
        av: TimestampUs,
        w: Win,
        [p, n, l]: Row<'_>,
    ) -> Res<bool> {
        let fi = |m| (Ax::AsOf, id, bi, m);
        if av < w.0 {
            cmp_one(fi("leaked before early disclosure"), bi, p, n)?;
        }
        if av < w.1 {
            cmp_one(fi("leaked before delayed disclosure"), bi, p, l)?;
        }
        let in_win = w.0 <= av && av < w.1;
        self.0 += usize::from(in_win && (p.is_some_and(has_obs) || n.is_some_and(has_obs)));
        Ok(in_win)
    }
    fn finish(&self, ind: &str, n: usize) -> Res<usize> {
        if n == 0 || self.0 == 0 {
            return Err(fail(Ax::AsOf, ind, 0, 0, "uncovered: zero obs"));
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
        let (base, cuts) = (
            t.evaluate_series(bars, ctx),
            select_cuts(bars.len(), k, self.seed),
        );
        if base.len() != bars.len() {
            return Err(fail(Ax::Temporal, t.name(), 0, 0, "uncovered: len"));
        }
        let (mut rng, mut obs) = (Rng(self.seed ^ 0xA115_0001), 0usize);
        for &tk in &cuts {
            let p1 = t.evaluate_series(&bars[..=tk], ctx);
            let p2 = t.evaluate_series(&perturb_bars(bars, tk + 1, &mut rng), ctx);
            if p1.len() != tk + 1 || p2.len() != bars.len() {
                return Err(fail(Ax::Temporal, t.name(), tk, 0, "uncovered: len"));
            }
            for (msg, out) in [("prefix diverged", &p1), ("future noise leaked", &p2)] {
                let fi = (Ax::Temporal, t.name(), tk, msg);
                for i in 0..=tk {
                    cmp_one(fi, i, base.get(i), out.get(i))?;
                }
            }
            obs += (0..=tk).filter(|&i| has_obs(&base[i])).count();
        }
        if obs == 0 {
            return Err(fail(Ax::Temporal, t.name(), 0, 0, "uncovered: zero obs"));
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
        let mut chk_ts: BTreeSet<_> = ts_all[..=mid].iter().copied().collect();
        for m in base.values().chain(po.values()) {
            chk_ts.extend(m.keys().copied().filter(|&ts| ts <= t_mid));
        }
        let chk: Vec<_> = chk_ts.into_iter().collect();
        let act = |i: InstrumentId, ts: TimestampUs| {
            let b = p.bars.get(&i).and_then(|s| s.get(&ts));
            b.is_some_and(|b| p.is_member_at_bitemporal(i, b.close_time, b.available_at))
        };
        let fi = (Ax::Survivorship, t.name(), mid, "future delist/IPO leaked");
        let obs = cmp_panel(fi, [&base, &po], &chk, &|_, _| true, &act)?;
        let active = (p.bars.keys()).filter(|&&i| chk.iter().any(|&ts| act(i, ts)));
        match active.count() {
            n if n > 0 && obs > 0 => Ok(n),
            _ => Err(fail(Ax::Survivorship, t.name(), mid, 0, "uncovered")),
        }
    }
    /// Axis 1 for cross-section targets: each cut re-evaluates the truncated prefix panel and
    /// the future-noised full panel from scratch (no shared context), comparing every row `<= t_cut`.
    pub fn audit_temporal_panel(
        &self,
        t: &dyn CrossSectionTarget,
        p: &Panel,
        mode: AuditMode,
    ) -> Res<usize> {
        self.temporal_panel(t, p, mode).map(|r| r.0)
    }
    fn temporal_panel(
        &self,
        t: &dyn CrossSectionTarget,
        p: &Panel,
        mode: AuditMode,
    ) -> Res<(usize, PanelOut)> {
        let ts = sorted_ts(&p.timestamps);
        if ts.len() < 4 || p.bars.is_empty() {
            return Err(fail(Ax::Temporal, t.name(), 0, 0, "uncovered"));
        }
        let k = if mode == AuditMode::Fast { 4 } else { 20 };
        let (base, cuts) = (t.evaluate_panel(p), select_cuts(ts.len(), k, self.seed));
        let (mut rng, mut obs) = (Rng(self.seed ^ 0xA115_0001), 0usize);
        for &ci in &cuts {
            let (tc, mut pre, mut fut) = (ts[ci], p.clone(), p.clone());
            // Observation cutoff for cut `ci`: anchor on bar close times at `tc` so late-disclosed
            // rows never pull metadata visibility into the future.
            let cut_obs_ts = p
                .bars
                .values()
                .filter_map(|s| s.get(&tc).map(|b| b.close_time))
                .min()
                .unwrap_or(tc);
            let vis = |b: &ClosedBar| b.close_time <= cut_obs_ts && b.available_at <= cut_obs_ts;
            pre.bars.retain(|_, s| {
                s.retain(|_, b| vis(b));
                !s.is_empty()
            });
            pre.timestamps.retain(|&x| x <= tc);
            pre.pit_membership.retain(|_, l| {
                l.retain(|r| r.available_at <= cut_obs_ts);
                !l.is_empty()
            });
            pre.asof.retain(|_, l| {
                l.retain(|(t, _)| *t <= cut_obs_ts);
                !l.is_empty()
            });
            for s in fut.bars.values_mut() {
                let keys: Vec<_> = s
                    .iter()
                    .filter_map(|(&t, b)| (!vis(b)).then_some(t))
                    .collect();
                let sub: Vec<_> = keys.iter().map(|t| s[t]).collect();
                for (t, b) in keys.into_iter().zip(perturb_bars(&sub, 0, &mut rng)) {
                    s.insert(t, b);
                }
            }
            let bar_at = |id, x| p.bars.get(&id).and_then(|s| s.get(&x));
            let cmp = |id, x| bar_at(id, x).is_none_or(vis);
            let act = |id, x| bar_at(id, x).is_some_and(vis);
            for (msg, q) in [("prefix diverged", &pre), ("future noise leaked", &fut)] {
                let fi = (Ax::Temporal, t.name(), ci, msg);
                obs += cmp_panel(fi, [&base, &t.evaluate_panel(q)], &ts[..=ci], &cmp, &act)?;
            }
        }
        if obs == 0 {
            return Err(fail(Ax::Temporal, t.name(), 0, 0, "uncovered: zero obs"));
        }
        Ok((cuts.len(), base))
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
                facts.extend(ds.probe_facts.iter().cloned().map(|mut c| {
                    c.available_at = av.unwrap_or(c.available_at);
                    c
                }));
            }
            t.evaluate_asof(&AsOfRunView {
                bars: ds.bars.clone(),
                facts,
            })
        };
        let arms = [
            run(None),
            run(Some(None)),
            run(Some(Some(ds.delayed_available_at))),
        ];
        let key = |b: &ClosedBar| (b.open_time, b.close_time);
        let aligned = |a: &Vec<KeyedOut>| {
            a.len() == ds.bars.len() && a.iter().zip(&ds.bars).all(|(r, b)| r.0 == key(b))
        };
        if !arms.iter().all(aligned) {
            return Err(fail(
                Ax::AsOf,
                t.name(),
                0,
                0,
                "uncovered: row keys unaligned",
            ));
        }
        let (mut acc, mut n, win) = (AsOfAcc::default(), 0, (early, ds.delayed_available_at));
        for (i, b) in ds.bars.iter().enumerate() {
            let row = arms.each_ref().map(|o| o.get(i).map(|r| &r.1));
            n += usize::from(acc.step(t.name(), i, b.available_at, win, row)?);
        }
        acc.finish(t.name(), n)
    }
    pub fn audit_compiled(&self, ind: &CompiledIrIndicator, mode: AuditMode) -> Res<AuditReport> {
        self.audit_planned((ind, ind.plan()), mode)
    }
    /// Fast PIT panels hold 6 names (all quartile interiors); axes run concurrently on scoped threads.
    pub fn audit_planned(
        &self,
        (ind, plan): (&dyn CrossSectionTarget, &CompiledPlan),
        mode: AuditMode,
    ) -> Res<AuditReport> {
        let (t0, fast) = (Instant::now(), mode == AuditMode::Fast);
        let solo = plan.universes.is_empty();
        let (ni, b_ns, b_t0d) =
            [(20, 72, 25), (6 - 4 * usize::from(solo), 24, 16)][usize::from(fast)];
        let mo = usize::from(
            plan.nodes
                .iter()
                .any(|n| matches!(n.op, IrOp::ResampleClosed(_, ResampleFreq::Month1, ..))),
        );
        let ns = b_ns.max((plan.warmup_bars + 4) * 2).max(mo * 56);
        let t0d = b_t0d.max(plan.warmup_bars + 2).max(mo * 26);
        let wins = synth_windows(plan, ns.max(t0d + 1), t0d, 47 * DAY_US);
        let pe = wins[t0d].1;
        let disc = [0, 5, 45].map(|d| TimestampUs(pe.0 + d * DAY_US));
        let a3_end = wins.partition_point(|w| w.1.0 <= pe.0 + 47 * DAY_US);
        let it = plan.asof_bindings.iter();
        let mut refs: Vec<_> = it
            .map(|((s, f), (_, k))| (s.clone(), f.clone(), *k))
            .collect();
        if refs.is_empty() {
            refs.push(("fundamentals".into(), "eps".into(), FieldKind::F64));
        }
        let u = plan.universes.first().map_or("audit_pit", String::as_str);
        let s_p = self.build_panel(u, &wins[..ns], ni, &refs);
        let (win, n3) = (
            (disc[1], disc[2]),
            [[10, 6][usize::from(fast)], 1][usize::from(solo)],
        );
        let bp = self.build_panel(u, &wins[..a3_end], n3, &refs);
        let tp = [&bp, &s_p][usize::from(fast && ni * ns < n3 * a3_end)];
        let (s_cnt, (t_cnt, _), a_cnt) = std::thread::scope(|sc| -> Res<_> {
            let h2 = sc.spawn(|| self.audit_survivorship(ind, &s_p));
            let h3 = sc.spawn(|| self.audit_asof_panel(ind, &bp, &refs, win));
            let t = self.temporal_panel(ind, tp, mode);
            Ok((h2.join().expect("axis 2")?, t?, h3.join().expect("axis 3")?))
        })?;
        Ok(AuditReport {
            indicator: ind.name().to_owned(),
            mode,
            elapsed_ms: t0.elapsed().as_secs_f64() * 1_000.0,
            temporal_cutpoints_checked: t_cnt,
            survivorship_instruments_checked: s_cnt,
            asof_window_bars_checked: a_cnt,
            asof_disclosure_us: disc,
        })
    }
    fn build_panel(&self, u: &str, wins: &[Win], ni: usize, refs: &[Ref]) -> Panel {
        let mut p = Panel::new(u, wins.iter().map(|w| w.0).collect());
        for idx in 0..ni {
            let eid = InstrumentId::from_canonical_key(&format!("AUDIT:EQ:{idx:03}"));
            p.set_pit_member(eid, wins[0].0, true);
            for (ri, (s, f, k)) in refs.iter().enumerate() {
                p.insert_asof_val(eid, s, f, wins[0].0, typed_val(*k, ri, idx, ni, false));
            }
            for bar in synth_bars_win(eid, wins, self.seed.wrapping_add(idx as u64 * 97)) {
                p.insert_bar(bar);
            }
        }
        p
    }
    fn audit_asof_panel(
        &self,
        ind: &dyn CrossSectionTarget,
        bp: &Panel,
        refs: &[Ref],
        win: Win,
    ) -> Res<usize> {
        let (ids, n) = (bp.bars.keys().copied().collect::<Vec<_>>(), refs.len());
        // Ref k is probed with the others removed and, for multi-ref plans, already disclosed early.
        let bgs = &[None, Some(win.0)][..1 + usize::from(n > 1)];
        let sets: Vec<_> = (0..n)
            .flat_map(|k| bgs.iter().map(move |&bg| (k, bg)))
            .map(|(k, bg)| {
                [None, Some(win.0), Some(win.1)].map(|t| {
                    (0..n)
                        .map(|j| if j == k { t } else { bg })
                        .collect::<Vec<_>>()
                })
            })
            .collect();
        // Batches of 8 probe sets ([ctl, early, delayed]): dedup configs, evaluate, compare, release.
        let rs = sets.chunks(8).map(|batch| {
            let cfgs: BTreeSet<_> = batch.iter().flatten().cloned().collect();
            let cfgs: Vec<_> = cfgs.into_iter().collect();
            let outs: Vec<PanelOut> = std::thread::scope(|sc| {
                let run = |c: &Vec<Option<TimestampUs>>| {
                    let mut p = bp.clone();
                    for (ti, t) in c.iter().enumerate().filter_map(|(i, t)| t.map(|t| (i, t))) {
                        let (s, f, k) = &refs[ti];
                        for (i, &id) in ids.iter().enumerate() {
                            p.insert_asof_val(id, s, f, t, typed_val(*k, ti, i, ids.len(), true));
                        }
                    }
                    ind.evaluate_panel(&p)
                };
                // At most 8 worker threads; each evaluates its config chunk sequentially.
                let hs: Vec<_> = cfgs
                    .chunks(cfgs.len().div_ceil(8))
                    .map(|ch| sc.spawn(move || ch.iter().map(run).collect::<Vec<_>>()))
                    .collect();
                hs.into_iter()
                    .flat_map(|h| h.join().expect("axis 3 arm"))
                    .collect()
            });
            let get = |c: &Vec<_>| &outs[cfgs.binary_search(c).expect("config")];
            let cmp = |s: &[_; 3]| self.asof_cmp(ind, bp, &ids, s.each_ref().map(get), win);
            batch.iter().map(cmp).collect::<Res<Vec<_>>>()
        });
        rs.collect::<Res<Vec<_>>>()
            .map(|v| v.into_iter().flatten().min().unwrap_or(0))
    }
    fn asof_cmp(
        &self,
        ind: &dyn CrossSectionTarget,
        bp: &Panel,
        ids: &[InstrumentId],
        arms: [&PanelOut; 3],
        win: Win,
    ) -> Res<usize> {
        let (mut acc, mut win_ts) = (AsOfAcc::default(), BTreeSet::new());
        for &id in ids {
            for (bi, &ts) in bp.timestamps.iter().enumerate() {
                let Some(bar) = bp.bars.get(&id).and_then(|m| m.get(&ts)) else {
                    continue;
                };
                let row = arms.map(|o| o.get(&id).and_then(|m| m.get(&ts)));
                if row.iter().any(Option::is_none) {
                    return Err(fail(Ax::AsOf, ind.name(), bi, bi, "row presence"));
                }
                if acc.step(ind.name(), bi, bar.available_at, win, row)? {
                    win_ts.insert(ts);
                }
            }
        }
        acc.finish(ind.name(), win_ts.len())
    }
}
fn typed_val(k: FieldKind, r: usize, i: usize, n: usize, pr: bool) -> V {
    match k {
        FieldKind::F64 if !pr => V::f64_or_null(2.5 + r as f64 + i as f64 * 0.75),
        FieldKind::F64 => V::f64_or_null(12.5 + r as f64 * 3.0 + n.saturating_sub(i) as f64 * 2.25),
        FieldKind::Tag if pr && n <= 1 => V::Tag(format!("probe_g{r}")),
        FieldKind::Tag => {
            let g = [i / 2, i.div_ceil(2) % (n / 2).max(1)][usize::from(pr)];
            V::Tag(format!("grp_{r}_{g}"))
        }
        FieldKind::Bool => V::Bool(pr ^ (i % 2 == 1)),
        FieldKind::I64 => V::I64(if pr { 20 + i as i64 } else { 1 + i as i64 }),
    }
}
/// Compares two panel outputs on `ts` where `cmp(id, x)` holds; counts non-Null base rows on `act`.
fn cmp_panel(
    fi: Fi<'_>,
    o: [&PanelOut; 2],
    ts: &[TimestampUs],
    cmp: &dyn Fn(InstrumentId, TimestampUs) -> bool,
    act: &dyn Fn(InstrumentId, TimestampUs) -> bool,
) -> Res<usize> {
    let ids: BTreeSet<_> = o[0].keys().chain(o[1].keys()).copied().collect();
    let mut obs = 0;
    for id in ids {
        for (bi, &x) in ts.iter().enumerate() {
            if cmp(id, x) {
                let [e, a] = o.map(|m| m.get(&id).and_then(|r| r.get(&x)));
                if e.is_some() != a.is_some() {
                    return Err(fail(fi.0, fi.1, fi.2, bi, "row presence"));
                }
                cmp_one(fi, bi, e, a)?;
                obs += usize::from(e.is_some_and(has_obs) && act(id, x));
            }
        }
    }
    Ok(obs)
}
fn cmp_one(fi: Fi<'_>, bar: usize, exp: Option<&Out>, act: Option<&Out>) -> Res<()> {
    let empty = Out::new();
    let (e, a) = (exp.unwrap_or(&empty), act.unwrap_or(&empty));
    if e == a {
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
/// Shuffles and rescales every bar from index `from` on (earlier bars stay byte-identical).
fn perturb_bars(bars: &[ClosedBar], from: usize, rng: &mut Rng) -> Vec<ClosedBar> {
    let (mut out, mut idx): (_, Vec<usize>) = (bars.to_vec(), (from..bars.len()).collect());
    rng.shuffle(&mut idx);
    for (dst, &si) in out[from..].iter_mut().zip(&idx) {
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
fn perturb_panel(p0: &Panel, ts: &[TimestampUs], mid: usize, rng: &mut Rng) -> Panel {
    let (mut p, t_mid, t_next) = (p0.clone(), ts[mid], ts[mid + 1]);
    let mc = p0
        .bars
        .values()
        .flat_map(|s| s.range(..=t_mid))
        .fold(t_next, |m, (_, b)| m.max(b.available_at));
    let t_ev = TimestampUs(mc.0 + 1);
    let keys = p0.bars.keys().copied();
    let mut act: Vec<_> = keys
        .filter(|&i| {
            let ev = p0.bars[&i].get(&t_mid).map_or(t_mid, |b| b.close_time);
            p0.is_member_at_bitemporal(i, ev, mc)
        })
        .collect();
    rng.shuffle(&mut act);
    let k = (act.len() * 30).div_ceil(100).max(1);
    for &inst in act.iter().take(k.min(act.len())) {
        if let Some(s) = p.bars.get_mut(&inst) {
            s.retain(|&t, _| t <= t_mid);
        }
        p.set_pit_interval(inst, t_next, None, t_ev, false);
    }
    let close_at = |t| {
        p0.bars
            .values()
            .find_map(|s| s.get(&t).map(|b| b.close_time))
    };
    let fut: Vec<_> = ts[mid + 1..]
        .iter()
        .map(|&t| (t, close_at(t).unwrap_or(TimestampUs(t.0 + DAY_US))))
        .collect();
    for idx in 0..k {
        let inst = InstrumentId::from_canonical_key(&format!("AUDIT:VIRTUAL_IPO:{idx}"));
        p.set_pit_interval(inst, t_next, None, t_ev, true);
        synth_bars_win(inst, &fut, rng.next())
            .into_iter()
            .for_each(|b| p.insert_bar(b));
    }
    p
}
/// `dense` contiguous windows, then one window per session day until `span` past `wins[t0d]`.
fn synth_windows(plan: &CompiledPlan, dense: usize, t0d: usize, span: i64) -> Vec<Win> {
    let (mut cal, mut step) = (ResampleCalendar::Crypto24x7, 0i64);
    for node in &plan.nodes {
        if let IrOp::ResampleClosed(_, f, c, _, _) = node.op {
            if c != ResampleCalendar::Crypto24x7 {
                cal = c;
            }
            let s = f.step_us();
            if s > 0 && (step == 0 || s < step) {
                step = s;
            }
        }
    }
    let (c, mut d, mut out) = (
        cal_impl(cal),
        NaiveDate::from_ymd_opt(2024, 1, 1).expect("d"),
        Vec::new(),
    );
    let done = |o: &[Win]| o.len() >= dense && o[o.len() - 1].1.0 > o[t0d].1.0 + span;
    while !done(&out) {
        if let Some((mut cur, sc, _)) = c.session_bounds(d) {
            let first = out.len();
            while cur < sc && (out.len() < dense || out.len() == first) {
                let end = TimestampUs(if step == 0 {
                    sc.0
                } else {
                    (cur.0 + step).min(sc.0)
                });
                out.push((cur, end));
                cur = end;
            }
        }
        d += Duration::days(1);
    }
    out
}
fn synth_bars_win(id: InstrumentId, wins: &[Win], seed: u64) -> Vec<ClosedBar> {
    let (mut rng, mut close) = (Rng(seed), 50.0 + 100.0 * Rng(seed ^ 1).unit());
    wins.iter()
        .map(|&(open_time, close_time)| {
            close = (close * (1.0 + (rng.unit() - 0.49) * 0.04)).max(5.0);
            let (open, volume) = ((close * 0.998).max(1e-6), 10_000.0 + 5_000.0 * rng.unit());
            ClosedBar::try_new(ClosedBarInput {
                instrument_id: id,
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
            })
            .expect("synthetic bar valid")
        })
        .collect()
}
pub fn synth_bars_on(instrument_id: InstrumentId, ts: &[TimestampUs], seed: u64) -> Vec<ClosedBar> {
    let wins: Vec<_> = ts.iter().map(|&o| (o, TimestampUs(o.0 + DAY_US))).collect();
    synth_bars_win(instrument_id, &wins, seed)
}
