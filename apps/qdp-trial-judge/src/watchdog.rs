//! Forward causal drift watchdog (`forward_watchdog`): 4-level telescoping conservation
//! (`L4`, `L1`, `L2`, `L3`) with hard `|L1| == 0` gate and anytime-valid `EValueDriftMonitor`.

use serde::{Deserialize, Serialize};

use crate::JudgeError;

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

pub fn evaluate_telescope(s: TelescopeSnapshot) -> Result<TelescopeAttribution, JudgeError> {
    for (v, name) in [
        (s.r_l0, "r_l0"),
        (s.r_obs_bt, "r_obs_bt"),
        (s.r_live_wt_theo, "r_live_wt_theo"),
        (s.r_real_fill_theo_carry, "r_real_fill_theo_carry"),
        (s.r_live, "r_live"),
    ] {
        if !v.is_finite() {
            return Err(JudgeError::InvalidInput(format!("non-finite `{name}`")));
        }
    }
    let l4_data_revision = s.r_obs_bt - s.r_l0;
    let l1_signal_logic = s.r_live_wt_theo - s.r_obs_bt;
    let l2_execution_slippage = s.r_real_fill_theo_carry - s.r_live_wt_theo;
    let l3_funding_and_carry = s.r_live - s.r_real_fill_theo_carry;
    let total_drift = s.r_live - s.r_l0;
    let conservation_residual = (total_drift
        - (l1_signal_logic + l2_execution_slippage + l3_funding_and_carry + l4_data_revision))
        .abs();
    Ok(TelescopeAttribution {
        l4_data_revision,
        l1_signal_logic,
        l2_execution_slippage,
        l3_funding_and_carry,
        total_drift,
        conservation_residual,
        conservation_passed: conservation_residual <= CONSERVATION_EPS,
        l1_gate_passed: l1_signal_logic == 0.0,
    })
}

pub fn verify_telescope_gates(s: TelescopeSnapshot) -> Result<TelescopeAttribution, JudgeError> {
    let attr = evaluate_telescope(s)?;
    if !attr.conservation_passed {
        return Err(JudgeError::WatchdogViolation(format!(
            "conservation residual {} > {CONSERVATION_EPS}",
            attr.conservation_residual
        )));
    }
    if !attr.l1_gate_passed {
        return Err(JudgeError::WatchdogViolation(format!(
            "signal logic drift L1 must be 0.0 (got {})",
            attr.l1_signal_logic
        )));
    }
    Ok(attr)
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
    pub fn new(lambda: f64, sigma: f64, alpha: f64) -> Result<Self, JudgeError> {
        if !(lambda.is_finite()
            && sigma.is_finite()
            && alpha.is_finite()
            && lambda != 0.0
            && sigma > 0.0
            && alpha > 0.0
            && alpha < 1.0)
        {
            return Err(JudgeError::InvalidInput(
                "invalid EValueDriftMonitor params".into(),
            ));
        }
        Ok(Self {
            lambda,
            sigma,
            alpha,
            log_e_value: 0.0,
            steps: 0,
        })
    }

    pub fn observe(&mut self, x: f64) -> Result<bool, JudgeError> {
        if !x.is_finite() {
            return Err(JudgeError::InvalidInput(
                "non-finite slippage observation".into(),
            ));
        }
        self.log_e_value +=
            self.lambda * x - 0.5 * self.lambda * self.lambda * self.sigma * self.sigma;
        self.steps += 1;
        Ok(self.is_triggered())
    }

    pub fn log_e_value(&self) -> f64 {
        self.log_e_value
    }
    pub fn e_value(&self) -> f64 {
        self.log_e_value.exp()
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
