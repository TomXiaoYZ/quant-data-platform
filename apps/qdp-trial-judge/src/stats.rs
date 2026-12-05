//! Pure-Rust statistical overfitting controls:
//! - Deterministic cyclic Jacobi eigendecomposition of symmetric correlation matrices (`N_eff`);
//! - Non-normal Probabilistic & Deflated Sharpe Ratios (`PSR` / `DSR`);
//! - Cross-family online `LORD++` alpha-wealth FDR controller.

use serde::{Deserialize, Serialize};

use crate::{JudgeError as JE, validate_finite_series};

const EULER_MASCHERONI: f64 = 0.577_215_664_901_532_9;
const JACOBI_MAX_SWEEPS: usize = 100;
const JACOBI_TOL: f64 = 1e-12;

/// Summary metrics for `N_eff`, `PSR`, and `DSR` within a hypothesis family.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DsrMetrics {
    pub trials_in_family: usize,
    pub n_eff: f64,
    pub sharpe: f64,
    pub skewness: f64,
    pub kurtosis: f64,
    pub expected_max_sharpe: f64,
    pub psr: f64,
    pub dsr: f64,
    pub p_value: f64,
    pub dsr_threshold: f64,
    pub dsr_passed: bool,
}

/// Deterministic cyclic Jacobi eigenvalues for a symmetric `n x n` matrix (pure Rust, no LAPACK).
pub fn symmetric_jacobi_eigenvalues(matrix: &[Vec<f64>]) -> Result<Vec<f64>, JE> {
    let n = matrix.len();
    if n == 0 {
        return Err(JE::InvalidInput("empty matrix".into()));
    }
    let mut a = vec![0.0_f64; n * n];
    for (i, row) in matrix.iter().enumerate() {
        if row.len() != n {
            return Err(JE::InvalidInput("matrix must be square".into()));
        }
        for (j, &v) in row.iter().enumerate() {
            if !v.is_finite() {
                return Err(JE::InvalidInput("non-finite matrix entry".into()));
            }
            a[i * n + j] = v;
        }
    }
    for i in 0..n {
        for j in (i + 1)..n {
            let avg = 0.5 * (a[i * n + j] + a[j * n + i]);
            a[i * n + j] = avg;
            a[j * n + i] = avg;
        }
    }
    if n == 1 {
        return Ok(vec![a[0]]);
    }

    for _ in 0..JACOBI_MAX_SWEEPS {
        let mut max_off = 0.0_f64;
        for p in 0..n {
            for q in (p + 1)..n {
                let apq = a[p * n + q];
                max_off = max_off.max(apq.abs());
                if apq.abs() <= JACOBI_TOL {
                    continue;
                }
                let (app, aqq) = (a[p * n + p], a[q * n + q]);
                let tau = (aqq - app) / (2.0 * apq);
                let t = if tau >= 0.0 {
                    1.0 / (tau + (1.0 + tau * tau).sqrt())
                } else {
                    -1.0 / (-tau + (1.0 + tau * tau).sqrt())
                };
                let c = 1.0 / (1.0 + t * t).sqrt();
                let s = t * c;
                a[p * n + p] = app - t * apq;
                a[q * n + q] = aqq + t * apq;
                a[p * n + q] = 0.0;
                a[q * n + p] = 0.0;
                for r in 0..n {
                    if r != p && r != q {
                        let (arp, arq) = (a[r * n + p], a[r * n + q]);
                        let (nrp, nrq) = (c * arp - s * arq, s * arp + c * arq);
                        a[r * n + p] = nrp;
                        a[p * n + r] = nrp;
                        a[r * n + q] = nrq;
                        a[q * n + r] = nrq;
                    }
                }
            }
        }
        if max_off <= JACOBI_TOL {
            break;
        }
    }
    let mut eigs: Vec<f64> = (0..n).map(|i| a[i * n + i]).collect();
    eigs.sort_by(|x, y| y.total_cmp(x));
    Ok(eigs)
}

pub(crate) fn pearson_corr_checked(x: &[f64], y: &[f64]) -> Option<f64> {
    let n = x.len();
    if n < 2 || n != y.len() {
        return None;
    }
    let nf = n as f64;
    let mx = x.iter().sum::<f64>() / nf;
    let my = y.iter().sum::<f64>() / nf;
    let (mut num, mut vx, mut vy) = (0.0, 0.0, 0.0);
    for (&xi, &yi) in x.iter().zip(y.iter()) {
        let (dx, dy) = (xi - mx, yi - my);
        num += dx * dy;
        vx += dx * dx;
        vy += dy * dy;
    }
    let denom = (vx * vy).sqrt();
    (denom > 1e-18).then(|| (num / denom).clamp(-1.0, 1.0))
}

pub(crate) fn pearson_corr(x: &[f64], y: &[f64]) -> f64 {
    pearson_corr_checked(x, y).unwrap_or(0.0)
}

/// Eigenvalue-based effective trial count `N_eff` (`1.0 <= N_eff <= M`).
pub fn compute_effective_trials(family_returns: &[Vec<f64>]) -> Result<(f64, Vec<f64>), JE> {
    let m = family_returns.len();
    if m == 0 {
        return Err(JE::InvalidInput("family_returns must not be empty".into()));
    }
    let len = family_returns[0].len();
    if len < 3 {
        return Err(JE::InvalidInput(
            "each return series needs >= 3 observations".into(),
        ));
    }
    for (idx, s) in family_returns.iter().enumerate() {
        validate_finite_series(s, &format!("family_returns[{idx}]"))?;
        if s.len() != len {
            return Err(JE::InvalidInput(format!(
                "series length mismatch at index {idx}"
            )));
        }
    }
    if m == 1 {
        return Ok((1.0, vec![1.0]));
    }
    let mut corr = vec![vec![0.0_f64; m]; m];
    for i in 0..m {
        corr[i][i] = 1.0;
        for j in (i + 1)..m {
            let c = pearson_corr(&family_returns[i], &family_returns[j]);
            corr[i][j] = c;
            corr[j][i] = c;
        }
    }
    let clipped: Vec<f64> = symmetric_jacobi_eigenvalues(&corr)?
        .into_iter()
        .map(|v| v.max(0.0))
        .collect();
    let sum_l: f64 = clipped.iter().sum();
    let sum_sq: f64 = clipped.iter().map(|v| v * v).sum();
    let n_eff = if sum_sq <= 1e-18 {
        1.0
    } else {
        ((sum_l * sum_l) / sum_sq).clamp(1.0, m as f64)
    };
    Ok((n_eff, clipped))
}

fn sample_sharpe_moments(series: &[f64]) -> (f64, f64, f64) {
    let n = series.len() as f64;
    let mean = series.iter().sum::<f64>() / n;
    let m2: f64 = series.iter().map(|&x| (x - mean).powi(2)).sum();
    let (var_u, var_p) = (m2 / (n - 1.0), m2 / n);
    if var_u <= 1e-24 || var_p <= 1e-24 {
        return (0.0, 0.0, 3.0);
    }
    let (su, sp) = (var_u.sqrt(), var_p.sqrt());
    let skew = series
        .iter()
        .map(|&x| ((x - mean) / sp).powi(3))
        .sum::<f64>()
        / n;
    let kurt = series
        .iter()
        .map(|&x| ((x - mean) / sp).powi(4))
        .sum::<f64>()
        / n;
    (mean / su, skew, kurt)
}

pub(crate) fn norm_cdf(x: f64) -> f64 {
    let z = x / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + 0.3275911 * z.abs());
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    let erf_abs = 1.0 - poly * (-z * z).exp();
    let erf = if z >= 0.0 { erf_abs } else { -erf_abs };
    (0.5 * (1.0 + erf)).clamp(0.0, 1.0)
}

pub(crate) fn norm_inv_cdf(p: f64) -> f64 {
    let p = p.clamp(1e-15, 1.0 - 1e-15);
    const A: [f64; 6] = [
        -3.969_683_028_665_376e1,
        2.209_460_984_245_205e2,
        -2.759_285_104_469_687e2,
        1.383_577_518_672_69e2,
        -3.066_479_806_614_716e1,
        2.506_628_277_459_239e0,
    ];
    const B: [f64; 5] = [
        -5.447_609_879_822_406e1,
        1.615_858_368_580_409e2,
        -1.556_989_798_598_866e2,
        6.680_131_188_771_972e1,
        -1.328_068_155_288_572e1,
    ];
    const C: [f64; 6] = [
        -7.784_894_002_430_293e-3,
        -3.223_964_580_411_365e-1,
        -2.400_758_277_161_838e0,
        -2.549_732_539_343_734e0,
        4.374_664_141_464_968e0,
        2.938_163_982_698_783e0,
    ];
    const D: [f64; 4] = [
        7.784_695_709_041_462e-3,
        3.224_671_290_700_398e-1,
        2.445_134_137_142_996e0,
        3.754_408_661_907_416e0,
    ];
    if p < 0.02425 {
        let q = (-2.0 * p.ln()).sqrt();
        (((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    } else if p <= 0.97575 {
        let q = p - 0.5;
        let r = q * q;
        (((((A[0] * r + A[1]) * r + A[2]) * r + A[3]) * r + A[4]) * r + A[5]) * q
            / (((((B[0] * r + B[1]) * r + B[2]) * r + B[3]) * r + B[4]) * r + 1.0)
    } else {
        let q = (-2.0 * (1.0 - p).ln()).sqrt();
        -(((((C[0] * q + C[1]) * q + C[2]) * q + C[3]) * q + C[4]) * q + C[5])
            / ((((D[0] * q + D[1]) * q + D[2]) * q + D[3]) * q + 1.0)
    }
}

/// Compute `PSR` (vs 0 benchmark) and `DSR` (vs expected maximum Sharpe over `N_eff` trials).
pub fn compute_psr_dsr(
    candidate_returns: &[f64],
    family_returns: &[Vec<f64>],
    dsr_threshold: f64,
) -> Result<DsrMetrics, JE> {
    validate_finite_series(candidate_returns, "candidate_returns")?;
    if !dsr_threshold.is_finite() || !(0.0..=1.0).contains(&dsr_threshold) {
        return Err(JE::InvalidInput("invalid dsr_threshold".into()));
    }
    let (n_eff, _) = compute_effective_trials(family_returns)?;
    if candidate_returns.len() != family_returns[0].len() {
        return Err(JE::InvalidInput("candidate_returns length mismatch".into()));
    }
    let t = candidate_returns.len() as f64;
    let (sr, skew, kurt) = sample_sharpe_moments(candidate_returns);
    let denom = (1.0 - skew * sr + 0.25 * (kurt - 1.0) * sr * sr)
        .max(1e-12)
        .sqrt();
    let sqrt_t1 = (t - 1.0).sqrt();
    let psr = norm_cdf((sr * sqrt_t1) / denom);

    let expected_max_sharpe = if n_eff <= 1.0 + 1e-9 {
        0.0
    } else {
        let srs: Vec<f64> = family_returns
            .iter()
            .map(|s| sample_sharpe_moments(s).0)
            .collect();
        let mean_sr = srs.iter().sum::<f64>() / (srs.len() as f64);
        let var_sr = if srs.len() > 1 {
            srs.iter().map(|&v| (v - mean_sr).powi(2)).sum::<f64>() / ((srs.len() - 1) as f64)
        } else {
            0.0
        };
        let sigma_sr = if var_sr > 1e-18 {
            var_sr.sqrt()
        } else {
            denom / sqrt_t1
        };
        let z1 = norm_inv_cdf(1.0 - 1.0 / n_eff);
        let z2 = norm_inv_cdf(1.0 - 1.0 / (n_eff * std::f64::consts::E));
        (sigma_sr * ((1.0 - EULER_MASCHERONI) * z1 + EULER_MASCHERONI * z2)).max(0.0)
    };
    let dsr = norm_cdf(((sr - expected_max_sharpe) * sqrt_t1) / denom);
    let p_value = (1.0 - dsr).clamp(0.0, 1.0);

    Ok(DsrMetrics {
        trials_in_family: family_returns.len(),
        n_eff,
        sharpe: sr,
        skewness: skew,
        kurtosis: kurt,
        expected_max_sharpe,
        psr,
        dsr,
        p_value,
        dsr_threshold,
        dsr_passed: dsr >= dsr_threshold,
    })
}

/// Summary of one `LORD++` online test step.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LordSummary {
    pub step: usize,
    pub alpha_t: f64,
    pub p_value: f64,
    pub wealth_after: f64,
    pub discovery: bool,
}

pub type LordDecision = LordSummary;

/// Cross-family online `LORD++` alpha-wealth FDR controller maintaining `W_t >= 0`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LordPlusPlus {
    w0: f64,
    alpha_target: f64,
    psi: f64,
    wealth: f64,
    step: usize,
    discovery_times: Vec<usize>,
}

impl Default for LordPlusPlus {
    fn default() -> Self {
        Self {
            w0: 0.025,
            alpha_target: 0.05,
            psi: 0.025,
            wealth: 0.025,
            step: 0,
            discovery_times: Vec::new(),
        }
    }
}

impl LordPlusPlus {
    pub fn new(w0: f64, alpha_target: f64) -> Result<Self, JE> {
        if !w0.is_finite()
            || !alpha_target.is_finite()
            || w0 <= 0.0
            || alpha_target <= w0
            || alpha_target > 1.0
        {
            return Err(JE::InvalidInput(
                "LORD++ requires 0 < w0 < alpha_target <= 1".into(),
            ));
        }
        Ok(Self {
            w0,
            alpha_target,
            psi: alpha_target - w0,
            wealth: w0,
            step: 0,
            discovery_times: Vec::new(),
        })
    }

    /// Strictly decreasing positive sequence `gamma_m = 1 / (m * (m + 1))` with exact sum `1.0`.
    pub fn gamma(m: usize) -> f64 {
        if m == 0 {
            0.0
        } else {
            1.0 / ((m as f64) * ((m + 1) as f64))
        }
    }

    pub fn wealth(&self) -> f64 {
        self.wealth
    }

    pub fn step(&self) -> usize {
        self.step
    }

    pub fn discovery_times(&self) -> &[usize] {
        &self.discovery_times
    }

    pub fn test(&mut self, p_value: f64) -> Result<LordSummary, JE> {
        if !p_value.is_finite() || !(0.0..=1.0).contains(&p_value) {
            return Err(JE::InvalidInput(
                "LORD++ p_value must be finite in [0, 1]".into(),
            ));
        }
        self.step += 1;
        let t = self.step;
        let mut alpha_t = Self::gamma(t) * self.w0;
        if self.discovery_times.last().copied() == Some(t - 1) {
            alpha_t += Self::gamma(1) * (self.psi - self.w0).max(0.0);
        }
        for &tau in &self.discovery_times {
            if tau + 1 < t {
                alpha_t += Self::gamma(t - tau) * self.psi;
            }
        }
        alpha_t = alpha_t.min(self.wealth).max(0.0);
        let discovery = p_value <= alpha_t;
        self.wealth = (self.wealth - alpha_t + if discovery { self.psi } else { 0.0 }).max(0.0);
        if discovery {
            self.discovery_times.push(t);
        }
        Ok(LordSummary {
            step: t,
            alpha_t,
            p_value,
            wealth_after: self.wealth,
            discovery,
        })
    }
}
