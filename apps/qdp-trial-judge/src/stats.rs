//! Pure-Rust statistical overfitting controls: cyclic Jacobi `N_eff`, `PSR`/`DSR`, and `LORD++`.

use crate::{JudgeError as JE, validate_finite_series};
use serde::{Deserialize, Serialize};
const EULER_MASCHERONI: f64 = 0.577_215_664_901_532_9;
const JACOBI_MAX_SWEEPS: usize = 100;
const JACOBI_TOL: f64 = 1e-12;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
fn bad(ok: bool, m: &str) -> Result<(), JE> {
    ok.then_some(()).ok_or_else(|| JE::InvalidInput(m.into()))
}
/// Deterministic cyclic Jacobi eigenvalues for a symmetric `n x n` matrix (pure Rust, no LAPACK).
pub fn symmetric_jacobi_eigenvalues(matrix: &[Vec<f64>]) -> Result<Vec<f64>, JE> {
    let n = matrix.len();
    bad(n > 0, "empty matrix")?;
    let mut a = vec![0.0_f64; n * n];
    for (i, row) in matrix.iter().enumerate() {
        bad(row.len() == n, "matrix must be square")?;
        for (j, &v) in row.iter().enumerate() {
            bad(v.is_finite(), "non-finite matrix entry")?;
            a[i * n + j] = v;
        }
    }
    for i in 0..n {
        for j in (i + 1)..n {
            let avg = 0.5 * (a[i * n + j] + a[j * n + i]);
            (a[i * n + j], a[j * n + i]) = (avg, avg);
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
                let t = tau.signum() / (tau.abs() + (1.0 + tau * tau).sqrt());
                let c = 1.0 / (1.0 + t * t).sqrt();
                let s = t * c;
                (a[p * n + p], a[q * n + q], a[p * n + q], a[q * n + p]) =
                    (app - t * apq, aqq + t * apq, 0.0, 0.0);
                for r in (0..n).filter(|&r| r != p && r != q) {
                    let (arp, arq) = (a[r * n + p], a[r * n + q]);
                    let (nrp, nrq) = (c * arp - s * arq, s * arp + c * arq);
                    (a[r * n + p], a[p * n + r], a[r * n + q], a[q * n + r]) = (nrp, nrp, nrq, nrq);
                }
            }
        }
        if max_off <= JACOBI_TOL {
            break;
        }
    }
    let mut eigs: Vec<f64> = (0..n).map(|i| a[i * n + i]).collect();
    bad(eigs.iter().all(|v| v.is_finite()), "non-finite eigenvalue")?;
    eigs.sort_by(|x, y| y.total_cmp(x));
    Ok(eigs)
}
fn scale_deviations(s: &[f64]) -> Option<(f64, f64, Vec<f64>)> {
    let n = s.len();
    if n < 2 || s.iter().all(|&v| v == s[0]) {
        return None;
    }
    let scale = s.iter().fold(0.0_f64, |m, &v| m.max(v.abs()));
    if !scale.is_finite() || scale == 0.0 {
        return None;
    }
    let u: Vec<f64> = s.iter().map(|&v| v / scale).collect();
    let mean_u = u.iter().sum::<f64>() / (n as f64);
    let d: Vec<f64> = u.iter().map(|&v| v - mean_u).collect();
    let max_d = d.iter().fold(0.0_f64, |m, &v| m.max(v.abs()));
    if !max_d.is_finite() || max_d == 0.0 {
        return None;
    }
    Some((mean_u, max_d, d.into_iter().map(|v| v / max_d).collect()))
}
pub(crate) fn pearson_corr_checked(x: &[f64], y: &[f64]) -> Option<f64> {
    if x.len() < 2 || x.len() != y.len() {
        return None;
    }
    let (_, _, zx) = scale_deviations(x)?;
    let (_, _, zy) = scale_deviations(y)?;
    let (mut num, mut vx, mut vy) = (0.0, 0.0, 0.0);
    for (dx, dy) in zx.into_iter().zip(zy) {
        (num, vx, vy) = (num + dx * dy, vx + dx * dx, vy + dy * dy);
    }
    let denom = vx.sqrt() * vy.sqrt();
    (denom.is_finite() && denom > 0.0).then(|| (num / denom).clamp(-1.0, 1.0))
}
pub(crate) fn pearson_corr(x: &[f64], y: &[f64]) -> f64 {
    pearson_corr_checked(x, y).unwrap_or(0.0)
}
/// Eigenvalue-based effective trial count `N_eff` (`1.0 <= N_eff <= M`).
pub fn compute_effective_trials(family_returns: &[Vec<f64>]) -> Result<(f64, Vec<f64>), JE> {
    let m = family_returns.len();
    bad(m > 0, "family_returns must not be empty")?;
    let len = family_returns[0].len();
    bad(len >= 3, "each return series needs >= 3 observations")?;
    for (idx, s) in family_returns.iter().enumerate() {
        validate_finite_series(s, &format!("family_returns[{idx}]"))?;
        bad(s.len() == len, "series length mismatch")?;
    }
    if m == 1 {
        return Ok((1.0, vec![1.0]));
    }
    let mut corr = vec![vec![0.0_f64; m]; m];
    for i in 0..m {
        corr[i][i] = 1.0;
        for j in (i + 1)..m {
            let c = pearson_corr(&family_returns[i], &family_returns[j]);
            (corr[i][j], corr[j][i]) = (c, c);
        }
    }
    let clipped: Vec<f64> = symmetric_jacobi_eigenvalues(&corr)?
        .into_iter()
        .map(|v| v.max(0.0))
        .collect();
    let (sum_l, sum_sq): (f64, f64) = (clipped.iter().sum(), clipped.iter().map(|v| v * v).sum());
    let n_eff = if sum_sq <= 1e-18 {
        1.0
    } else {
        ((sum_l * sum_l) / sum_sq).clamp(1.0, m as f64)
    };
    Ok((n_eff, clipped))
}
pub(crate) fn sample_sharpe_moments(series: &[f64]) -> Result<(f64, f64, f64), JE> {
    bad(
        series.len() >= 3,
        "moment estimation needs >= 3 observations",
    )?;
    let (mean_u, max_d, z) = scale_deviations(series)
        .ok_or_else(|| JE::InvalidInput("degenerate zero-variance return series".into()))?;
    let nf = series.len() as f64;
    let m2: f64 = z.iter().map(|&v| v * v).sum();
    let (su_z, sp_z) = ((m2 / (nf - 1.0)).sqrt(), (m2 / nf).sqrt());
    let sr = (mean_u / max_d) / su_z;
    let skew = z.iter().map(|&v| (v / sp_z).powi(3)).sum::<f64>() / nf;
    let kurt = z.iter().map(|&v| (v / sp_z).powi(4)).sum::<f64>() / nf;
    bad(
        sr.is_finite() && skew.is_finite() && kurt.is_finite(),
        "non-finite moments",
    )?;
    Ok((sr, skew, kurt))
}
pub(crate) fn norm_cdf(x: f64) -> f64 {
    let z = x / std::f64::consts::SQRT_2;
    let t = 1.0 / (1.0 + 0.3275911 * z.abs());
    let poly = t
        * (0.254_829_592
            + t * (-0.284_496_736
                + t * (1.421_413_741 + t * (-1.453_152_027 + t * 1.061_405_429))));
    let erf = (1.0 - poly * (-z * z).exp()) * if z >= 0.0 { 1.0 } else { -1.0 };
    (0.5 * (1.0 + erf)).clamp(0.0, 1.0)
}
pub(crate) fn norm_inv_cdf(p: f64) -> f64 {
    let p = p.clamp(1e-15, 1.0 - 1e-15);
    let poly = |x: f64, cs: &[f64]| cs.iter().fold(0.0_f64, |acc, &c| acc * x + c);
    let tail = |q: f64| {
        let num = poly(
            q,
            &[
                -7.784_894_002_430_293e-3,
                -3.223_964_580_411_365e-1,
                -2.400_758_277_161_838e0,
                -2.549_732_539_343_734e0,
                4.374_664_141_464_968e0,
                2.938_163_982_698_783e0,
            ],
        );
        let den = poly(
            q,
            &[
                7.784_695_709_041_462e-3,
                3.224_671_290_700_398e-1,
                2.445_134_137_142_996e0,
                3.754_408_661_907_416e0,
                1.0,
            ],
        );
        num / den
    };
    if p < 0.02425 {
        tail((-2.0 * p.ln()).sqrt())
    } else if p <= 0.97575 {
        let (q, r) = (p - 0.5, (p - 0.5).powi(2));
        let num = poly(
            r,
            &[
                -3.969_683_028_665_376e1,
                2.209_460_984_245_205e2,
                -2.759_285_104_469_687e2,
                1.383_577_518_672_69e2,
                -3.066_479_806_614_716e1,
                2.506_628_277_459_239e0,
            ],
        ) * q;
        let den = poly(
            r,
            &[
                -5.447_609_879_822_406e1,
                1.615_858_368_580_409e2,
                -1.556_989_798_598_866e2,
                6.680_131_188_771_972e1,
                -1.328_068_155_288_572e1,
                1.0,
            ],
        );
        num / den
    } else {
        -tail((-2.0 * (1.0 - p).ln()).sqrt())
    }
}
pub fn compute_psr_dsr(cand: &[f64], fam: &[Vec<f64>], thr: f64) -> Result<DsrMetrics, JE> {
    compute_psr_dsr_with_penalty(cand, fam, 0, thr)
}
/// Compute `PSR`/`DSR` adding conservative independent trial penalties for uncommitted attempts.
pub fn compute_psr_dsr_with_penalty(
    cand: &[f64],
    fam: &[Vec<f64>],
    uncom: usize,
    thr: f64,
) -> Result<DsrMetrics, JE> {
    validate_finite_series(cand, "candidate_returns")?;
    bad(
        thr.is_finite() && (0.0..=1.0).contains(&thr),
        "invalid dsr_threshold",
    )?;
    let (n_eff_done, _) = compute_effective_trials(fam)?;
    bad(
        cand.len() == fam[0].len(),
        "candidate_returns length mismatch",
    )?;
    let total = fam.len().saturating_add(uncom);
    let n_eff = (n_eff_done + uncom as f64).clamp(1.0, total as f64);
    let (sr, skew, kurt) = sample_sharpe_moments(cand)?;
    let dsq = 1.0 - skew * sr + 0.25 * (kurt - 1.0) * sr * sr;
    bad(dsq.is_finite(), "non-finite PSR/DSR denominator")?;
    let (denom, st1) = (dsq.max(1e-12).sqrt(), ((cand.len() - 1) as f64).sqrt());
    let (psr_z, psr) = ((sr * st1) / denom, norm_cdf((sr * st1) / denom));
    let ems = if n_eff <= 1.0 + 1e-9 {
        0.0
    } else {
        let mut srs = Vec::with_capacity(fam.len());
        for s in fam {
            if s.iter().all(|&v| v == 0.0) {
                srs.push(0.0);
            } else if scale_deviations(s).is_some() {
                srs.push(sample_sharpe_moments(s)?.0);
            }
        }
        let v_sr = if srs.len() > 1 {
            let m_sr = srs.iter().sum::<f64>() / (srs.len() as f64);
            srs.iter().map(|&v| (v - m_sr).powi(2)).sum::<f64>() / ((srs.len() - 1) as f64)
        } else {
            0.0
        };
        bad(v_sr.is_finite(), "non-finite family Sharpe variance")?;
        let sig = if v_sr > 0.0 { v_sr.sqrt() } else { denom / st1 };
        let z1 = norm_inv_cdf(1.0 - 1.0 / n_eff);
        let z2 = norm_inv_cdf(1.0 - 1.0 / (n_eff * std::f64::consts::E));
        (sig * ((1.0 - EULER_MASCHERONI) * z1 + EULER_MASCHERONI * z2)).max(0.0)
    };
    let dsr_z = ((sr - ems) * st1) / denom;
    let (dsr, p_value) = (norm_cdf(dsr_z), (1.0 - norm_cdf(dsr_z)).clamp(0.0, 1.0));
    bad(
        [n_eff, sr, skew, kurt, ems, psr_z, psr, dsr_z, dsr, p_value]
            .into_iter()
            .all(f64::is_finite),
        "non-finite DSR metrics",
    )?;
    Ok(DsrMetrics {
        trials_in_family: total,
        n_eff,
        sharpe: sr,
        skewness: skew,
        kurtosis: kurt,
        expected_max_sharpe: ems,
        psr,
        dsr,
        p_value,
        dsr_threshold: thr,
        dsr_passed: dsr >= thr,
    })
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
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
    /// Enforce Spec §3.2 domain: `0 < w0 <= psi` where `psi = alpha_target - w0`, `alpha_target <= 1`.
    pub fn new(w0: f64, alpha_target: f64) -> Result<Self, JE> {
        let psi = alpha_target - w0;
        let ok = w0.is_finite()
            && alpha_target.is_finite()
            && psi.is_finite()
            && w0 > 0.0
            && alpha_target <= 1.0
            && w0 <= psi;
        bad(
            ok,
            "LORD++ requires 0 < w0 <= alpha_target - w0 and alpha_target <= 1",
        )?;
        Ok(Self {
            w0,
            alpha_target,
            psi,
            wealth: w0,
            step: 0,
            discovery_times: Vec::new(),
        })
    }
    pub fn w0(&self) -> f64 {
        self.w0
    }
    pub fn alpha_target(&self) -> f64 {
        self.alpha_target
    }
    pub fn psi(&self) -> f64 {
        self.psi
    }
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
        bad(
            p_value.is_finite() && (0.0..=1.0).contains(&p_value),
            "bad p_value",
        )?;
        self.step += 1;
        let t = self.step;
        let mut alpha_t = Self::gamma(t) * self.w0;
        if self.discovery_times.last().copied() == Some(t - 1) {
            alpha_t += Self::gamma(1) * (self.psi - self.w0);
        }
        for &tau in &self.discovery_times {
            if tau + 1 < t {
                alpha_t += Self::gamma(t - tau) * self.psi;
            }
        }
        if !alpha_t.is_finite() || alpha_t < 0.0 {
            self.step -= 1;
            return Err(JE::InvalidInput("LORD++ alpha_t out of domain".into()));
        }
        alpha_t = alpha_t.min(self.wealth);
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
