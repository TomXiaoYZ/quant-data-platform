//! Forward causal drift watchdog (`forward_watchdog`): 4-level telescoping conservation
//! (`L4`, `L1`, `L2`, `L3`) with hard `|L1| == 0` gate and anytime-valid `EValueDriftMonitor`.

use crate::JudgeError as JE;
use serde::{Deserialize, Serialize};
pub const CONSERVATION_EPS: f64 = 1e-8;
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TelescopeSnapshot {
    pub r_l0: f64,
    pub r_obs_bt: f64,
    pub r_live_wt_theo: f64,
    pub r_real_fill_theo_carry: f64,
    pub r_live: f64,
}
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct TelescopeAttribution {
    pub l4_data_revision: f64,
    pub l1_signal_logic: f64,
    pub l2_execution_slippage: f64,
    pub l3_funding_and_carry: f64,
    pub total_drift: f64,
    pub conservation_residual: f64,
    pub conservation_passed: bool,
    pub l1_gate_passed: bool,
}
pub fn evaluate_telescope(s: TelescopeSnapshot) -> Result<TelescopeAttribution, JE> {
    if ![
        s.r_l0,
        s.r_obs_bt,
        s.r_live_wt_theo,
        s.r_real_fill_theo_carry,
        s.r_live,
    ]
    .into_iter()
    .all(f64::is_finite)
    {
        return Err(JE::InvalidInput("non-finite telescope snapshot".into()));
    }
    let (l4, l1) = (s.r_obs_bt - s.r_l0, s.r_live_wt_theo - s.r_obs_bt);
    let (l2, l3) = (
        s.r_real_fill_theo_carry - s.r_live_wt_theo,
        s.r_live - s.r_real_fill_theo_carry,
    );
    let total = s.r_live - s.r_l0;
    let res = (total - (l1 + l2 + l3 + l4)).abs();
    if ![l4, l1, l2, l3, total, res].into_iter().all(f64::is_finite) {
        return Err(JE::InvalidInput(
            "non-finite telescoping attribution".into(),
        ));
    }
    Ok(TelescopeAttribution {
        l4_data_revision: l4,
        l1_signal_logic: l1,
        l2_execution_slippage: l2,
        l3_funding_and_carry: l3,
        total_drift: total,
        conservation_residual: res,
        conservation_passed: res <= CONSERVATION_EPS,
        l1_gate_passed: l1 == 0.0,
    })
}
pub fn verify_telescope_gates(s: TelescopeSnapshot) -> Result<TelescopeAttribution, JE> {
    let a = evaluate_telescope(s)?;
    if !a.conservation_passed {
        return Err(JE::WatchdogViolation(format!(
            "residual {} > {CONSERVATION_EPS}",
            a.conservation_residual
        )));
    }
    if !a.l1_gate_passed {
        return Err(JE::WatchdogViolation(format!(
            "L1 must be 0.0 (got {})",
            a.l1_signal_logic
        )));
    }
    Ok(a)
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct EValueDriftMonitor {
    lambda: f64,
    sigma: f64,
    alpha: f64,
    log_e_value: f64,
    steps: usize,
}
impl EValueDriftMonitor {
    pub fn new(lambda: f64, sigma: f64, alpha: f64) -> Result<Self, JE> {
        let ls = lambda * sigma;
        let ok = [
            lambda,
            sigma,
            alpha,
            ls,
            0.5 * ls * ls,
            -alpha.ln(),
            1.0 / alpha,
        ]
        .into_iter()
        .all(f64::is_finite)
            && lambda != 0.0
            && sigma > 0.0
            && alpha > 0.0
            && alpha < 1.0;
        if !ok {
            return Err(JE::InvalidInput("invalid monitor params".into()));
        }
        Ok(Self {
            lambda,
            sigma,
            alpha,
            log_e_value: 0.0,
            steps: 0,
        })
    }
    pub fn observe(&mut self, x: f64) -> Result<bool, JE> {
        let (lin, ls) = (self.lambda * x, self.lambda * self.sigma);
        let delta = lin - 0.5 * ls * ls;
        if !(x.is_finite() && lin.is_finite() && delta.is_finite()) {
            return Err(JE::InvalidInput("non-finite drift observation".into()));
        }
        let next = self.log_e_value + delta;
        if next.is_nan() {
            return Err(JE::InvalidInput("monitor log_e_value NaN".into()));
        }
        self.log_e_value = next.clamp(-f64::MAX, f64::MAX);
        self.steps += 1;
        Ok(self.is_triggered())
    }
    pub fn log_e_value(&self) -> f64 {
        self.log_e_value
    }
    pub fn e_value(&self) -> f64 {
        match self.log_e_value.exp() {
            e if e.is_finite() => e,
            _ if self.log_e_value > 0.0 => f64::MAX,
            _ => 0.0,
        }
    }
    pub fn alert_threshold(&self) -> f64 {
        1.0 / self.alpha
    }
    pub fn steps(&self) -> usize {
        self.steps
    }
    pub fn is_triggered(&self) -> bool {
        self.log_e_value >= -self.alpha.ln()
    }
}
