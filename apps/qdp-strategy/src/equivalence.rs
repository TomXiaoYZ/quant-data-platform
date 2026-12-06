//! Strategy checkpoint-resume equivalence verifier and clean-room public reference strategy.

use std::collections::BTreeMap;

use qdp_core::{InMemoryAsOfCtx, InstrumentId};
use qdp_indicators::window::Smoother;
use qdp_indicators::{Ema, Indicator};
use serde::{Deserialize, Serialize};

use crate::{
    DecisionCtx, DynStrategy, DynStrategyState, ExecutionPreference as EP, GuardedDecisionCtx,
    StopLossHint, Strategy, StrategyError as SE, StrategySpec, TargetPortfolio,
    canonical_finite_f64 as cf64,
};

pub const MIN_STRATEGY_EQUIVALENCE_BARS: usize = 64;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum StrategyEquivalenceError {
    #[error("need >= {min} steps, got {got}")]
    TooShort { min: usize, got: usize },
    #[error("no split pairs given")]
    NoSplits,
    #[error("split ({t1}, {t2}) invalid for n={n}")]
    BadSplit { t1: usize, t2: usize, n: usize },
    #[error("{strategy}: split ({t1}, {t2}) diverged at bar {index}")]
    OutputDiverged {
        strategy: String,
        t1: usize,
        t2: usize,
        index: usize,
    },
    #[error("{strategy}: split ({t1}, {t2}) checkpoint diverged ({what})")]
    CheckpointDiverged {
        strategy: String,
        t1: usize,
        t2: usize,
        what: &'static str,
    },
    #[error(transparent)]
    Strategy(#[from] SE),
}

pub fn random_split_pairs(n: usize, count: usize, mut s: u64) -> Vec<(usize, usize)> {
    if n < 3 {
        return Vec::new();
    }
    let mut next = |b: usize| {
        s = s.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let z = (s ^ (s >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        let z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        ((z ^ (z >> 31)) % b as u64) as usize
    };
    (0..count)
        .map(|_| {
            let t1 = 1 + next(n - 2);
            (t1, t1 + 1 + next(n - 1 - t1))
        })
        .collect()
}

fn step_and_rt(
    s: &dyn DynStrategy,
    st: &mut DynStrategyState,
    cs: &[GuardedDecisionCtx],
    out: &mut Vec<Vec<u8>>,
    do_rt: bool,
) -> Result<bool, SE> {
    for c in cs {
        out.push(s.on_bar(st, c)?.canonical_bytes()?);
    }
    if !do_rt {
        return Ok(true);
    }
    let b = s.dump_state(st)?;
    *st = s.load_state(&b)?;
    Ok(s.dump_state(st)? == b)
}

pub fn check_strategy_checkpoint_equivalence(
    s: &dyn DynStrategy,
    cs: &[GuardedDecisionCtx],
    splits: &[(usize, usize)],
) -> Result<usize, StrategyEquivalenceError> {
    use StrategyEquivalenceError as E;
    let n = cs.len();
    if n < MIN_STRATEGY_EQUIVALENCE_BARS {
        return Err(E::TooShort {
            min: MIN_STRATEGY_EQUIVALENCE_BARS,
            got: n,
        });
    }
    if splits.is_empty() {
        return Err(E::NoSplits);
    }
    if let Some(&(t1, t2)) = splits.iter().find(|(a, b)| !(1 <= *a && a < b && *b < n)) {
        return Err(E::BadSplit { t1, t2, n });
    }
    let (name, mut rf, mut rst) = (
        s.spec().strategy_id().to_owned(),
        Vec::with_capacity(n),
        s.init_state(),
    );
    step_and_rt(s, &mut rst, cs, &mut rf, false)?;
    let rend = s.dump_state(&rst)?;
    for &(t1, t2) in splits {
        let ce = |what| E::CheckpointDiverged {
            strategy: name.clone(),
            t1,
            t2,
            what,
        };
        let (mut o, mut st) = (Vec::with_capacity(n), s.init_state());
        if !step_and_rt(s, &mut st, &cs[..t1], &mut o, true)? {
            return Err(ce("t1"));
        }
        if !step_and_rt(s, &mut st, &cs[t1..t2], &mut o, true)? {
            return Err(ce("t2"));
        }
        step_and_rt(s, &mut st, &cs[t2..], &mut o, false)?;
        if let Some(index) = (0..n).find(|&i| o[i] != rf[i]) {
            return Err(E::OutputDiverged {
                strategy: name,
                t1,
                t2,
                index,
            });
        }
        if s.dump_state(&st)? != rend {
            return Err(ce("final"));
        }
    }
    Ok(splits.len() * n)
}

pub fn assert_strategy_checkpoint_equivalence(
    s: &dyn DynStrategy,
    cs: &[GuardedDecisionCtx],
    splits: &[(usize, usize)],
) {
    if let Err(e) = check_strategy_checkpoint_equivalence(s, cs, splits) {
        panic!("checkpoint equivalence failed: {e}");
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DualMaFundingConfig {
    pub strategy_id: String,
    pub instrument_id: InstrumentId,
    pub fast_period: usize,
    pub slow_period: usize,
    pub max_abs_funding_rate: f64,
    pub trend_qty: f64,
    pub carry_qty: f64,
    pub stop_loss_pct: f64,
    pub fast_indicator_hash: Option<String>,
    pub slow_indicator_hash: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct DualMaFundingState {
    pub bars_seen: u64,
    pub fast_ema_state: Smoother,
    pub slow_ema_state: Smoother,
    pub last_regime: i8,
    #[serde(default)]
    pub last_primary_bar_close_us: Option<i64>,
    #[serde(default)]
    pub last_fast_ema: Option<f64>,
    #[serde(default)]
    pub last_slow_ema: Option<f64>,
}

#[derive(Debug, Clone)]
pub struct DualMaFundingStrategy {
    config: DualMaFundingConfig,
    spec: StrategySpec,
    fast_ema: Ema,
    slow_ema: Ema,
}

fn lossless_f64_param(v: f64) -> String {
    format!("{v:?}#0x{:016x}", v.to_bits())
}

impl DualMaFundingStrategy {
    pub fn try_new(mut c: DualMaFundingConfig) -> Result<Self, SE> {
        let inv = |p, r: &str| SE::InvalidParameter {
            param: p,
            reason: r.into(),
        };
        if c.strategy_id.trim().is_empty() || c.fast_period < 2 || c.slow_period <= c.fast_period {
            return Err(inv("strategy_id/periods", "invalid"));
        }
        let fast_ema = Ema::new(c.fast_period).map_err(|e| inv("fast_period", &e.to_string()))?;
        let slow_ema = Ema::new(c.slow_period).map_err(|e| inv("slow_period", &e.to_string()))?;
        let (mf, tq, cq, sl) = (
            cf64(c.max_abs_funding_rate, "max_abs_funding_rate")?,
            cf64(c.trend_qty, "trend_qty")?,
            cf64(c.carry_qty, "carry_qty")?,
            cf64(c.stop_loss_pct, "stop_loss_pct")?,
        );
        if mf < 0.0 || tq <= 0.0 || cq < 0.0 || !(0.0 < sl && sl < 1.0) {
            return Err(inv("bounds", "invalid"));
        }
        (
            c.max_abs_funding_rate,
            c.trend_qty,
            c.carry_qty,
            c.stop_loss_pct,
        ) = (mf, tq, cq, sl);
        let inds: Vec<_> = c
            .fast_indicator_hash
            .iter()
            .chain(&c.slow_indicator_hash)
            .cloned()
            .collect();
        let params = BTreeMap::from([
            ("fast_period".into(), c.fast_period.to_string()),
            ("slow_period".into(), c.slow_period.to_string()),
            ("max_abs_funding_rate".into(), lossless_f64_param(mf)),
            ("trend_qty".into(), lossless_f64_param(tq)),
            ("carry_qty".into(), lossless_f64_param(cq)),
            ("stop_loss_pct".into(), lossless_f64_param(sl)),
            (
                "fast_indicator_hash".into(),
                c.fast_indicator_hash
                    .clone()
                    .unwrap_or_else(|| "<builtin:ema>".into()),
            ),
            (
                "slow_indicator_hash".into(),
                c.slow_indicator_hash
                    .clone()
                    .unwrap_or_else(|| "<builtin:ema>".into()),
            ),
        ]);
        let spec = StrategySpec::new(
            c.strategy_id.clone(),
            1,
            vec![c.instrument_id],
            inds,
            params,
        );
        Ok(Self {
            config: c,
            spec,
            fast_ema,
            slow_ema,
        })
    }
}

impl Strategy for DualMaFundingStrategy {
    type State = DualMaFundingState;
    fn spec(&self) -> &StrategySpec {
        &self.spec
    }
    fn init_state(&self) -> Self::State {
        DualMaFundingState::default()
    }
    fn on_bar(&self, st: &mut Self::State, ctx: &dyn DecisionCtx) -> TargetPortfolio {
        let (mut tgt, inst, c) = (
            TargetPortfolio::new(ctx.decision_time()),
            self.config.instrument_id,
            &self.config,
        );
        let Some(bar) = ctx.last_bar(inst) else {
            return tgt;
        };
        let bar_ts = bar.close_time.as_micros();
        if st.last_primary_bar_close_us != Some(bar_ts) {
            st.bars_seen += 1;
            let empty_asof = InMemoryAsOfCtx::default();
            let f_ind = self
                .fast_ema
                .update(&mut st.fast_ema_state, bar, &empty_asof);
            let s_ind = self
                .slow_ema
                .update(&mut st.slow_ema_state, bar, &empty_asof);
            st.last_primary_bar_close_us = Some(bar_ts);
            st.last_fast_ema = f_ind.get("ema").and_then(|v| v.as_f64());
            st.last_slow_ema = s_ind.get("ema").and_then(|v| v.as_f64());
        }
        if ctx.is_degraded(inst) {
            st.last_regime = 0;
            let _ = tgt.set_sleeve_qty(inst, "trend", 0.0, EP::Taker);
            let _ = tgt.set_sleeve_qty(inst, "funding_carry", 0.0, EP::Maker);
            return tgt;
        }
        let ext = |h: &Option<String>| {
            h.as_deref()
                .and_then(|k| {
                    ctx.indicator(inst, k, "ema")
                        .or_else(|| ctx.indicator(inst, k, "value"))
                })
                .and_then(|v| v.as_f64())
        };
        let (fv, sv) = match (ext(&c.fast_indicator_hash), ext(&c.slow_indicator_hash)) {
            (Some(f), Some(s)) => (Some(f), Some(s)),
            _ if st.bars_seen >= c.slow_period as u64 => (st.last_fast_ema, st.last_slow_ema),
            _ => (None, None),
        };
        let tq = match (fv, sv) {
            (Some(f), Some(s)) if f > s => {
                st.last_regime = 1;
                c.trend_qty
            }
            (Some(f), Some(s)) if f < s => {
                st.last_regime = -1;
                -c.trend_qty
            }
            _ => {
                st.last_regime = 0;
                0.0
            }
        };
        let fr = bar.funding_rate.unwrap_or(0.0);
        let cq = if st.bars_seen < c.slow_period as u64 {
            0.0
        } else if fr > c.max_abs_funding_rate {
            -c.carry_qty
        } else if fr < -c.max_abs_funding_rate {
            c.carry_qty
        } else {
            0.0
        };
        let _ = tgt.set_sleeve_qty(inst, "trend", tq, EP::Taker);
        let _ = tgt.set_sleeve_qty(inst, "funding_carry", cq, EP::Maker);
        let net = tq + cq;
        if net.abs() > 1e-12 {
            let m = bar.mark_close.unwrap_or(bar.close);
            let trig = m * if net > 0.0 {
                1.0 - c.stop_loss_pct
            } else {
                1.0 + c.stop_loss_pct
            };
            if let Ok(sl) = StopLossHint::new(trig, net > 0.0, true) {
                let _ = tgt.set_stop_loss(inst, sl);
            }
        }
        tgt
    }
}
