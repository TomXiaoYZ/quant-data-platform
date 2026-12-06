//! Three-axis dynamic causal invariance auditing engine (`fast` < 150 ms and `full` modes).

use std::collections::BTreeMap;
use std::time::Instant;

use qdp_core::{AsOfCtx, ClosedBar, ClosedBarInput, InstrumentId, PriceDomain, TimestampUs};
use qdp_indicators::{CtxProvider, FieldValue as V, Indicator, IndicatorOutput, NoAsOf};

use crate::error::{AuditAxis as Ax, AuditFailure};
use crate::runtime::{CompiledIrIndicator, CrossSectionPanel, PanelOut};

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
    fn evaluate_asof(&self, dataset: &AsOfDataset) -> Vec<IndicatorOutput>;
}
#[derive(Debug, Clone, PartialEq)]
pub struct FundamentalFact {
    pub source: String,
    pub field: String,
    pub period_end: TimestampUs,
    pub available_at: TimestampUs,
    pub value: V,
}
#[derive(Debug, Clone)]
pub struct AsOfDataset {
    pub bars: Vec<ClosedBar>,
    pub prior_facts: Vec<FundamentalFact>,
    pub active_facts: Vec<FundamentalFact>,
    pub probe: FundamentalFact,
    pub delayed_available_at: TimestampUs,
}
impl CtxProvider for AsOfDataset {
    fn ctx_for<'a>(&'a self, bar: &ClosedBar) -> Box<dyn AsOfCtx + 'a> {
        Box::new(FactView(&self.active_facts, bar.available_at))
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
    fn evaluate_asof(&self, ds: &AsOfDataset) -> Vec<IndicatorOutput> {
        self.evaluate_series(&ds.bars, ds)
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
            let j = (self.next() % (i + 1) as u64) as usize;
            s.swap(i, j);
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

impl ThreeAxisAuditor {
    pub fn audit_temporal(
        &self,
        t: &dyn TemporalTarget,
        bars: &[ClosedBar],
        ctx: &dyn CtxProvider,
        mode: AuditMode,
    ) -> Res<usize> {
        if bars.len() < 4 {
            return Ok(0);
        }
        let base = t.evaluate_series(bars, ctx);
        let k = if mode == AuditMode::Fast { 4 } else { 20 };
        let cuts = select_cuts(bars.len(), k, self.seed);
        let mut rng = Rng(self.seed ^ 0xA115_0001);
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
        if p.timestamps.len() < 4 || p.bars.is_empty() {
            return Ok(0);
        }
        let (base, mid) = (t.evaluate_panel(p), p.timestamps.len() / 2);
        let t_mid = p.timestamps[mid];
        let mut rng = Rng(self.seed ^ 0xA115_0002);
        let po = t.evaluate_panel(&perturb_panel(p, mid, &mut rng));
        let (empty, mut checked) = (BTreeMap::new(), 0);
        let fi = (Ax::Survivorship, t.name(), mid, "future delist/IPO leaked");
        for (&inst, bs) in base.iter().filter(|&(&i, _)| p.is_member_at(i, t_mid)) {
            checked += 1;
            let ps = po.get(&inst).unwrap_or(&empty);
            for (bi, &ts) in p.timestamps[..=mid].iter().enumerate() {
                if let Some(e) = bs.get(&ts) {
                    cmp_one(fi, bi, Some(e), ps.get(&ts))?;
                }
            }
        }
        Ok(checked)
    }

    pub fn audit_asof(&self, t: &dyn AsOfTarget, ds: &AsOfDataset) -> Res<usize> {
        let run = |extra: Option<TimestampUs>| {
            let mut c = ds.clone();
            c.active_facts = ds.prior_facts.clone();
            if let Some(av) = extra {
                let mut f = ds.probe.clone();
                f.available_at = av;
                c.active_facts.push(f);
            }
            t.evaluate_asof(&c)
        };
        let o_p = run(None);
        let o_e = run(Some(ds.probe.available_at));
        let o_d = run(Some(ds.delayed_available_at));
        let mut checked = 0usize;
        for (i, bar) in ds.bars.iter().enumerate() {
            let fi = |m| (Ax::AsOf, t.name(), i, m);
            if bar.available_at < ds.probe.available_at {
                cmp_one(fi("leaked < t_0+5d"), i, o_p.get(i), o_e.get(i))?;
            }
            if bar.available_at < ds.delayed_available_at {
                checked += usize::from(bar.available_at >= ds.probe.available_at);
                cmp_one(fi("leaked in window"), i, o_p.get(i), o_d.get(i))?;
            }
        }
        Ok(checked)
    }

    pub fn audit_compiled(&self, ind: &CompiledIrIndicator, mode: AuditMode) -> Res<AuditReport> {
        let t0 = Instant::now();
        let (nb, ni, ns, t0d) = match mode {
            AuditMode::Fast => (100, 10, 36, 20),
            AuditMode::Full => (240, 20, 72, 25),
        };
        let all_ts: Vec<_> = (0..nb)
            .map(|i| TimestampUs(BASE_US + i as i64 * DAY_US))
            .collect();
        let id = InstrumentId::from_canonical_key("AUDIT:SYNTH");
        let bars = synth_bars_on(id, &all_ts, self.seed);
        let t_cnt = self.audit_temporal(ind, &bars, &NoAsOf, mode)?;
        let plan = ind.plan();
        let u = plan.universes.first().map_or("audit_pit", String::as_str);
        let mut panel = CrossSectionPanel::new(u, all_ts[..ns].to_vec());
        for idx in 0..ni {
            let eid = InstrumentId::from_canonical_key(&format!("AUDIT:EQ:{idx:03}"));
            let sec = ["tech", "fin", "energy"][idx % 3];
            panel.set_pit_member(eid, all_ts[0], true);
            panel.insert_asof_str(eid, "meta", "sector", all_ts[0], sec);
            for bar in synth_bars_on(eid, &all_ts[..ns], self.seed.wrapping_add(idx as u64 * 97)) {
                panel.insert_bar(bar);
            }
        }
        let s_cnt = self.audit_survivorship(ind, &panel)?;
        let af = plan.asof_refs.first();
        let (s, f) = af.map_or(("fundamentals", "eps"), |(s, f)| (s.as_str(), f.as_str()));
        let t0_ts = TimestampUs(BASE_US + t0d as i64 * DAY_US);
        let mk = |pe, av, v| FundamentalFact {
            source: s.into(),
            field: f.into(),
            period_end: TimestampUs(pe),
            available_at: TimestampUs(av),
            value: V::f64_or_null(v),
        };
        let prior = vec![mk(BASE_US - 90 * DAY_US, BASE_US, 2.5)];
        let probe = mk(t0_ts.0, t0_ts.0 + 5 * DAY_US, 9.75);
        let ds = AsOfDataset {
            bars,
            prior_facts: prior.clone(),
            active_facts: prior,
            probe,
            delayed_available_at: TimestampUs(t0_ts.0 + 45 * DAY_US),
        };
        let a_cnt = self.audit_asof(ind, &ds)?;
        Ok(AuditReport {
            indicator: ind.spec().name().to_owned(),
            mode,
            elapsed_ms: t0.elapsed().as_secs_f64() * 1_000.0,
            temporal_cutpoints_checked: t_cnt,
            survivorship_instruments_checked: s_cnt,
            asof_window_bars_checked: a_cnt,
        })
    }
}

type Fi<'a> = (Ax, &'a str, usize, &'a str);
type Out = IndicatorOutput;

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
    Err(AuditFailure {
        axis: fi.0,
        code: fi.0.code_str(),
        indicator: fi.1.into(),
        cutpoint: fi.2,
        bar_index: bar,
        field: f.into(),
        expected: Box::new(ev),
        actual: Box::new(av),
        detail: fi.3.into(),
    })
}

fn select_cuts(n: usize, k: usize, seed: u64) -> Vec<usize> {
    let (hi, lo) = (n - 2, (n / 10).max(1).min(n - 2));
    let (span, target) = (hi - lo + 1, k.min(hi - lo + 1));
    let mut rng = Rng(seed ^ 0xC079_0107);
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
        let floor = |x: f64| if pos { x.max(1e-6) } else { x };
        (inp.open, inp.close) = (floor(b.open * s + shift), floor(b.close * s + shift));
        inp.high = floor(b.high * s + shift).max(inp.open.max(inp.close));
        inp.low = floor(b.low * s + shift).min(inp.open.min(inp.close));
        inp.volume = b.volume * (0.5 + rng.unit()) + 0.25 + rng.unit();
        inp.turnover = b
            .turnover
            .map(|x| x * (0.5 + rng.unit()) + 0.25 + rng.unit());
        inp.mark_close = b.mark_close.map(|x| floor(x * s + shift));
        let fs = (0.5 + rng.unit(), 1e-4 * (1.0 + rng.unit()));
        inp.funding_rate = b.funding_rate.map(|x| x * fs.0 + fs.1);
        *dst = ClosedBar::try_new_with_domain(inp, dom).expect("perturbed bar valid");
    }
    out
}

fn perturb_panel(panel: &CrossSectionPanel, mid: usize, rng: &mut Rng) -> CrossSectionPanel {
    let (mut p, t_mid) = (panel.clone(), panel.timestamps[mid]);
    let mc = panel
        .bars
        .values()
        .filter_map(|s| s.get(&t_mid).map(|b| b.available_at))
        .max();
    let t_ev = TimestampUs(mc.unwrap_or(panel.timestamps[mid + 1]).0 + 1);
    let ks = panel.bars.keys().copied();
    let mut act: Vec<_> = ks.filter(|&i| panel.is_member_at(i, t_mid)).collect();
    rng.shuffle(&mut act);
    let k = (act.len() * 30).div_ceil(100).max(1);
    for &inst in act.iter().take(k.min(act.len())) {
        if let Some(s) = p.bars.get_mut(&inst) {
            s.retain(|&ts, _| ts <= t_mid);
        }
        p.set_pit_member(inst, t_ev, false);
    }
    for idx in 0..k {
        let inst = InstrumentId::from_canonical_key(&format!("AUDIT:VIRTUAL_IPO:{idx}"));
        p.set_pit_member(inst, panel.timestamps[0], false);
        p.set_pit_member(inst, t_ev, true);
        for bar in synth_bars_on(inst, &panel.timestamps[mid + 1..], rng.next()) {
            p.insert_bar(bar);
        }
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
