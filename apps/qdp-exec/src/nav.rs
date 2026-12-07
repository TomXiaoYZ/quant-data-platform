//! Cash-flow-immune Unit NAV tracker and local tiered circuit breaker (`-25% HALF` with shadow
//! NAV recovery tracking, `-35% HARD_KILL` local flatten & halt).

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::error::ExecError;
use crate::wal::atomic_write_json;

/// Configuration for the local Unit NAV circuit breaker.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct UnitNavConfig {
    /// Drawdown threshold (negative, e.g. `-0.25`) that halves target exposure.
    pub half_drawdown_threshold: f64,
    /// Drawdown threshold (negative, e.g. `-0.35`) that triggers immediate local hard kill.
    pub hard_kill_drawdown_threshold: f64,
    /// Shadow NAV drawdown recovery level (negative, e.g. `-0.15`) required to exit `Half`.
    pub shadow_recovery_threshold: f64,
}

impl Default for UnitNavConfig {
    fn default() -> Self {
        Self {
            half_drawdown_threshold: -0.25,
            hard_kill_drawdown_threshold: -0.35,
            shadow_recovery_threshold: -0.15,
        }
    }
}

/// Current state of the local Unit NAV circuit breaker.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CircuitBreakerState {
    Normal,
    Half {
        triggered_at_secs: i64,
        shadow_nav: f64,
        shadow_peak_nav: f64,
        #[serde(default)]
        exposure_halved: bool,
        #[serde(default)]
        baseline_gross_notional: Option<f64>,
        #[serde(default)]
        baseline_positions: Option<BTreeMap<String, f64>>,
        #[serde(default)]
        half_fill_deltas: BTreeMap<String, (String, f64)>,
    },
    HardKill {
        triggered_at_secs: i64,
        drawdown: f64,
    },
}

/// Snapshot returned after each equity update.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct UnitNavUpdate {
    pub unit_nav: f64,
    pub peak_unit_nav: f64,
    pub drawdown: f64,
    pub state: CircuitBreakerState,
    pub transitioned_to_half: bool,
    pub transitioned_to_hard_kill: bool,
    pub recovered_to_normal: bool,
}

/// Cash-flow-immune Unit NAV tracker.
///
/// Deposits subscribe new units at the current `unit_nav` and withdrawals redeem units at the
/// current `unit_nav`, leaving `unit_nav` strictly invariant across external transfers.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UnitNavCircuitBreaker {
    config: UnitNavConfig,
    units: f64,
    unit_nav: f64,
    peak_unit_nav: f64,
    last_equity: f64,
    #[serde(default)]
    signed_max_drawdown: Option<f64>,
    state: CircuitBreakerState,
}

impl UnitNavCircuitBreaker {
    pub fn new(initial_equity: f64, config: UnitNavConfig) -> Result<Self, ExecError> {
        if !initial_equity.is_finite() || initial_equity <= 0.0 {
            return Err(ExecError::InvalidInput(
                "initial_equity must be finite and > 0".into(),
            ));
        }
        if !(config.hard_kill_drawdown_threshold < config.half_drawdown_threshold
            && config.half_drawdown_threshold < config.shadow_recovery_threshold
            && config.shadow_recovery_threshold <= 0.0)
        {
            return Err(ExecError::InvalidInput(
                "thresholds must satisfy hard_kill < half < shadow_recovery <= 0".into(),
            ));
        }
        Ok(Self {
            config,
            units: initial_equity,
            unit_nav: 1.0,
            peak_unit_nav: 1.0,
            last_equity: initial_equity,
            signed_max_drawdown: None,
            state: CircuitBreakerState::Normal,
        })
    }

    /// Persists the stricter signed `PromotionPackage.max_drawdown_limit` (positive fraction,
    /// e.g. `0.10` for `-10%`) so it remains enforced across `HALT_NEW`, `UNPROTECTED`, and restarts.
    pub fn set_signed_max_drawdown(&mut self, limit: f64) {
        if limit.is_finite() && limit > 0.0 && limit < 1.0 {
            self.signed_max_drawdown = Some(limit);
        }
    }

    /// Records the account-wide per-symbol absolute quantities observed when entering `Half` mode
    /// (set once per `Half` episode) so subsequent reduction checks value baseline and current
    /// positions at the exact same current mark price.
    pub fn record_half_baseline(
        &mut self,
        gross_notional: f64,
        positions_abs_qty: BTreeMap<String, f64>,
    ) {
        if let CircuitBreakerState::Half {
            baseline_gross_notional,
            baseline_positions,
            ..
        } = &mut self.state
            && baseline_positions.is_none()
        {
            if gross_notional.is_finite() && gross_notional >= 0.0 {
                *baseline_gross_notional = Some(gross_notional);
            }
            *baseline_positions = Some(positions_abs_qty);
        }
    }

    /// Returns the per-symbol absolute quantities recorded upon entering `Half` mode.
    pub fn half_baseline_positions(&self) -> Option<&BTreeMap<String, f64>> {
        match &self.state {
            CircuitBreakerState::Half {
                baseline_positions, ..
            } => baseline_positions.as_ref(),
            _ => None,
        }
    }

    /// Idempotently records attributable net exposure-quantity reduction (`prev_abs - new_abs`)
    /// keyed by `client_order_id` so crashes before WAL completion never lose or double-count fills.
    pub fn record_half_exposure_delta(&mut self, cid: &str, sym: &str, delta: f64) {
        if delta.is_finite()
            && delta.abs() > 1e-12
            && let CircuitBreakerState::Half {
                half_fill_deltas, ..
            } = &mut self.state
        {
            half_fill_deltas.insert(cid.to_string(), (sym.to_string(), delta));
        }
    }

    /// Returns per-order `(symbol, signed_delta_reduced_qty)` recorded during `Half`.
    pub fn half_fill_deltas(&self) -> Option<&BTreeMap<String, (String, f64)>> {
        match &self.state {
            CircuitBreakerState::Half {
                half_fill_deltas, ..
            } => Some(half_fill_deltas),
            _ => None,
        }
    }

    /// Marks that the live portfolio has actually completed the 0.5x exposure reduction in `Half`
    /// mode, enabling 2x shadow-NAV return scaling for recovery tracking.
    pub fn confirm_half_exposure_applied(&mut self) {
        if let CircuitBreakerState::Half {
            exposure_halved, ..
        } = &mut self.state
        {
            *exposure_halved = true;
        }
    }

    fn effective_hard_kill_threshold(&self) -> f64 {
        match self.signed_max_drawdown {
            Some(lim) => self.config.hard_kill_drawdown_threshold.max(-lim),
            None => self.config.hard_kill_drawdown_threshold,
        }
    }

    pub fn load_or_init(
        path: &Path,
        initial_equity: f64,
        config: UnitNavConfig,
    ) -> Result<Self, ExecError> {
        if path.exists() {
            let raw = fs::read_to_string(path)?;
            let mut loaded: Self = serde_json::from_str(&raw)?;
            loaded.config = config;
            return Ok(loaded);
        }
        Self::new(initial_equity, config)
    }

    pub fn persist(&self, path: &Path) -> Result<(), ExecError> {
        atomic_write_json(path, self, "nav.tmp")
    }

    pub fn unit_nav(&self) -> f64 {
        self.unit_nav
    }

    pub fn peak_unit_nav(&self) -> f64 {
        self.peak_unit_nav
    }

    pub fn units(&self) -> f64 {
        self.units
    }

    pub fn drawdown(&self) -> f64 {
        (self.unit_nav - self.peak_unit_nav) / self.peak_unit_nav
    }

    pub fn state(&self) -> &CircuitBreakerState {
        &self.state
    }

    /// Position multiplier enforced by the circuit breaker (`1.0`, `0.5`, or `0.0`).
    pub fn position_scale(&self) -> f64 {
        match self.state {
            CircuitBreakerState::Normal => 1.0,
            CircuitBreakerState::Half { .. } => 0.5,
            CircuitBreakerState::HardKill { .. } => 0.0,
        }
    }

    /// Records an external cash flow (`> 0` deposit, `< 0` withdrawal) by subscribing/redeeming
    /// shares at the current `unit_nav`, keeping `unit_nav` and drawdown completely immune.
    pub fn record_cash_flow(&mut self, delta_cash: f64) -> Result<(), ExecError> {
        if !delta_cash.is_finite() {
            return Err(ExecError::InvalidInput("delta_cash must be finite".into()));
        }
        let delta_units = delta_cash / self.unit_nav;
        let next_units = self.units + delta_units;
        if next_units <= 0.0 {
            return Err(ExecError::InvalidInput(
                "cash withdrawal cannot redeem all or more than total units".into(),
            ));
        }
        self.units = next_units;
        self.last_equity += delta_cash;
        Ok(())
    }

    /// Updates `unit_nav` from the latest venue total equity and evaluates tiered circuit-breaker
    /// transitions (`-25% HALF` with shadow NAV tracking, `-35% HARD_KILL`).
    pub fn update_equity(
        &mut self,
        total_equity: f64,
        now_secs: i64,
    ) -> Result<UnitNavUpdate, ExecError> {
        if !total_equity.is_finite() {
            return Err(ExecError::InvalidInput(
                "total_equity must be finite".into(),
            ));
        }
        let prev_nav = self.unit_nav;
        let next_nav = total_equity / self.units;
        let period_return = if prev_nav > 0.0 {
            (next_nav - prev_nav) / prev_nav
        } else {
            0.0
        };

        self.unit_nav = next_nav;
        self.last_equity = total_equity;
        if self.unit_nav > self.peak_unit_nav {
            self.peak_unit_nav = self.unit_nav;
        }
        let dd = self.drawdown();

        let mut transitioned_to_half = false;
        let mut transitioned_to_hard_kill = false;
        let mut recovered_to_normal = false;

        let effective_hard_kill = self.effective_hard_kill_threshold();

        match &mut self.state {
            CircuitBreakerState::HardKill { .. } => {
                // Terminal state: requires explicit operator intervention outside live loop.
            }
            CircuitBreakerState::Normal => {
                if dd <= effective_hard_kill {
                    self.state = CircuitBreakerState::HardKill {
                        triggered_at_secs: now_secs,
                        drawdown: dd,
                    };
                    transitioned_to_hard_kill = true;
                } else if dd <= self.config.half_drawdown_threshold {
                    self.state = CircuitBreakerState::Half {
                        triggered_at_secs: now_secs,
                        shadow_nav: self.unit_nav,
                        shadow_peak_nav: self.peak_unit_nav,
                        exposure_halved: false,
                        baseline_gross_notional: None,
                        baseline_positions: None,
                        half_fill_deltas: BTreeMap::new(),
                    };
                    transitioned_to_half = true;
                }
            }
            CircuitBreakerState::Half {
                shadow_nav,
                shadow_peak_nav,
                exposure_halved,
                ..
            } => {
                if dd <= effective_hard_kill {
                    self.state = CircuitBreakerState::HardKill {
                        triggered_at_secs: now_secs,
                        drawdown: dd,
                    };
                    transitioned_to_hard_kill = true;
                } else {
                    // Only double realized returns after live exposure has actually been halved;
                    // before that rebalance completes, track shadow NAV at 1x live returns.
                    let mult = if *exposure_halved { 2.0 } else { 1.0 };
                    let shadow_step = (1.0 + mult * period_return).max(0.0);
                    *shadow_nav *= shadow_step;
                    if *shadow_nav > *shadow_peak_nav {
                        *shadow_peak_nav = *shadow_nav;
                    }
                    let shadow_dd = (*shadow_nav - *shadow_peak_nav) / *shadow_peak_nav;
                    if shadow_dd >= self.config.shadow_recovery_threshold {
                        self.state = CircuitBreakerState::Normal;
                        recovered_to_normal = true;
                    }
                }
            }
        }

        Ok(UnitNavUpdate {
            unit_nav: self.unit_nav,
            peak_unit_nav: self.peak_unit_nav,
            drawdown: dd,
            state: self.state.clone(),
            transitioned_to_half,
            transitioned_to_hard_kill,
            recovered_to_normal,
        })
    }
}
