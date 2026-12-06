//! Exact `BigRational` Gram-Schmidt orthogonal incremental alpha gate.

use crate::{
    JudgeError as JE,
    stats::{pearson_corr, pearson_corr_checked, sample_sharpe_moments},
    validate_finite_series,
};
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{Signed, ToPrimitive, Zero};
use serde::{Deserialize, Serialize};
const Q_SCALE: i128 = 1_000_000_000;
const MAX_SCALED_ABS: f64 = 1e18;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrthogonalGateConfig {
    pub max_crisis_corr: f64,
    pub min_orthogonal_sharpe: f64,
    pub periods_per_year: f64,
    pub crisis_quantile: f64,
}
impl Default for OrthogonalGateConfig {
    fn default() -> Self {
        Self {
            max_crisis_corr: 0.75,
            min_orthogonal_sharpe: 0.15,
            periods_per_year: 252.0,
            crisis_quantile: 0.25,
        }
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrthogonalGateResult {
    pub incumbent_count: usize,
    pub basis_rank: usize,
    pub max_crisis_corr: f64,
    pub orthogonal_sharpe_delta: f64,
    pub residual_energy_ratio: f64,
    pub exact_orthogonality_verified: bool,
    pub redundant: bool,
}
fn quantize(x: f64) -> Result<BigRational, JE> {
    if !x.is_finite() {
        return Err(JE::InvalidInput("non-finite orthogonal value".into()));
    }
    if x.abs() <= MAX_SCALED_ABS {
        Ok(BigRational::new(
            BigInt::from((x * (Q_SCALE as f64)).round() as i128),
            BigInt::from(Q_SCALE),
        ))
    } else {
        BigRational::from_float(x)
            .ok_or_else(|| JE::InvalidInput("float->BigRational failed".into()))
    }
}
fn dot(a: &[BigRational], b: &[BigRational]) -> BigRational {
    a.iter()
        .zip(b)
        .fold(BigRational::zero(), |acc, (x, y)| acc + x * y)
}
fn max_abs(s: &[f64]) -> f64 {
    s.iter().fold(0.0_f64, |m, &v| m.max(v.abs()))
}
/// Exact power-of-two scaling to `(0.5, 1.0]`; two half-steps keep `2^±e` finite up to `e = 1074`.
fn scale_pow2(s: &[f64], scale: f64) -> Vec<f64> {
    let e = if scale > 0.0 {
        scale.log2().ceil() as i32
    } else {
        0
    };
    let (h1, h2) = (2.0_f64.powi(-(e / 2)), 2.0_f64.powi(-(e - e / 2)));
    s.iter().map(|&x| x * h1 * h2).collect()
}
fn residual_annualized_sharpe(r_perp: &[BigRational], periods_per_year: f64) -> Result<f64, JE> {
    let t = r_perp.len();
    let mean =
        r_perp.iter().cloned().sum::<BigRational>() / BigRational::from_integer(BigInt::from(t));
    let devs: Vec<BigRational> = r_perp.iter().map(|r| r - &mean).collect();
    let max_d = devs.iter().fold(BigRational::zero(), |m, d| m.max(d.abs()));
    if max_d.is_zero() {
        return Err(JE::InvalidInput(
            "degenerate zero-variance return series".into(),
        ));
    }
    let to_fin = |r: BigRational| {
        r.to_f64()
            .filter(|v| v.is_finite())
            .ok_or_else(|| JE::InvalidInput("non-finite orthogonal residual".into()))
    };
    let z: Vec<f64> = devs
        .iter()
        .map(|d| to_fin(d / &max_d))
        .collect::<Result<_, _>>()?;
    let mu_d = to_fin(mean / max_d)?;
    let m2: f64 = z.iter().map(|&v| v * v).sum();
    let sr = (mu_d / (m2 / ((t - 1) as f64)).sqrt()) * periods_per_year.sqrt();
    if !sr.is_finite() {
        return Err(JE::InvalidInput("non-finite orthogonal residual".into()));
    }
    Ok(sr)
}
fn norm_series(s: &[f64]) -> Result<Vec<f64>, JE> {
    let sm = max_abs(s);
    let out = scale_pow2(s, sm);
    if !out.iter().all(|v| v.is_finite()) || (sm > 0.0 && max_abs(&out) == 0.0) {
        return Err(JE::InvalidInput(
            "orthogonal scale normalization underflow".into(),
        ));
    }
    Ok(out)
}
fn crisis_indices(incs: &[Vec<f64>], mask: Option<&[bool]>, q: f64) -> Result<Vec<usize>, JE> {
    let n = incs[0].len();
    if let Some(m) = mask {
        if m.len() != n {
            return Err(JE::InvalidInput("crisis_mask length mismatch".into()));
        }
        let idxs: Vec<usize> = m
            .iter()
            .enumerate()
            .filter_map(|(i, &b)| b.then_some(i))
            .collect();
        if idxs.len() >= 2 {
            return Ok(idxs);
        }
    }
    let mut r: Vec<_> = (0..n)
        .map(|t| {
            (
                t,
                incs.iter().map(|s| s[t]).sum::<f64>() / (incs.len() as f64),
            )
        })
        .collect();
    r.sort_by(|a, b| a.1.total_cmp(&b.1));
    let mut idxs: Vec<usize> = r
        .into_iter()
        .take(((n as f64 * q).ceil() as usize).clamp(3.min(n), n))
        .map(|(i, _)| i)
        .collect();
    idxs.sort_unstable();
    Ok(idxs)
}
/// Run exact `BigRational` Gram-Schmidt decomposition `r_cand = r_parallel + r_perp`.
pub fn evaluate_orthogonal_gate(
    cand: &[f64],
    incs: &[Vec<f64>],
    crisis_mask: Option<&[bool]>,
    cfg: &OrthogonalGateConfig,
) -> Result<OrthogonalGateResult, JE> {
    validate_finite_series(cand, "candidate_returns")?;
    let t = cand.len();
    if t < 3 {
        return Err(JE::InvalidInput(
            "orthogonal gate needs >= 3 observations".into(),
        ));
    }
    if incs.is_empty() {
        let sr = if cand.iter().all(|&v| v == 0.0) {
            0.0
        } else {
            sample_sharpe_moments(cand)?.0 * cfg.periods_per_year.sqrt()
        };
        return Ok(OrthogonalGateResult {
            incumbent_count: 0,
            basis_rank: 0,
            max_crisis_corr: 0.0,
            orthogonal_sharpe_delta: sr,
            residual_energy_ratio: 1.0,
            exact_orthogonality_verified: true,
            redundant: false,
        });
    }
    for (i, inc) in incs.iter().enumerate() {
        validate_finite_series(inc, &format!("incumbents[{i}]"))?;
        if inc.len() != t {
            return Err(JE::InvalidInput(format!("incumbent[{i}] length mismatch")));
        }
    }
    let inc_scale = incs.iter().fold(0.0_f64, |m, s| m.max(max_abs(s)));
    let incs_c: Vec<Vec<f64>> = incs.iter().map(|s| scale_pow2(s, inc_scale)).collect();
    let cand_n = norm_series(cand)?;
    let incs_n: Vec<Vec<f64>> = incs
        .iter()
        .map(|s| norm_series(s))
        .collect::<Result<_, _>>()?;
    let (cand, incs) = (cand_n.as_slice(), incs_n.as_slice());
    let (mut basis, mut norms): (Vec<Vec<BigRational>>, Vec<BigRational>) =
        (Vec::new(), Vec::new());
    for inc in incs {
        let mut v: Vec<BigRational> = inc.iter().map(|&x| quantize(x)).collect::<Result<_, _>>()?;
        for (u, nsq) in basis.iter().zip(&norms) {
            let c = dot(&v, u) / nsq;
            for (vi, ui) in v.iter_mut().zip(u) {
                *vi -= &c * ui;
            }
        }
        let nsq = dot(&v, &v);
        if !nsq.is_zero() {
            basis.push(v);
            norms.push(nsq);
        }
    }
    let r_cand: Vec<BigRational> = cand
        .iter()
        .map(|&x| quantize(x))
        .collect::<Result<_, _>>()?;
    let mut r_par = vec![BigRational::zero(); t];
    for (u, nsq) in basis.iter().zip(&norms) {
        let c = dot(&r_cand, u) / nsq;
        for (pi, ui) in r_par.iter_mut().zip(u) {
            *pi += &c * ui;
        }
    }
    let r_perp: Vec<BigRational> = r_cand.iter().zip(&r_par).map(|(c, p)| c - p).collect();
    let exact_ok = r_par
        .iter()
        .zip(&r_perp)
        .zip(&r_cand)
        .all(|((p, o), c)| p + o == *c)
        && basis.iter().all(|u| dot(&r_perp, u).is_zero());
    let (ce, pe) = (dot(&r_cand, &r_cand), dot(&r_perp, &r_perp));
    let ratio = if ce.is_zero() {
        0.0
    } else {
        (&pe / &ce).to_f64().unwrap_or(0.0).clamp(0.0, 1.0)
    };
    let tol = BigRational::new(BigInt::from(1 + basis.len()), BigInt::from(Q_SCALE));
    let ortho_sr = if pe.is_zero() || pe <= BigRational::from_integer(BigInt::from(t)) * &tol * &tol
    {
        0.0
    } else {
        residual_annualized_sharpe(&r_perp, cfg.periods_per_year)?
    };
    let c_idx = crisis_indices(&incs_c, crisis_mask, cfg.crisis_quantile)?;
    let cc: Vec<f64> = c_idx.iter().map(|&i| cand[i]).collect();
    let max_corr = incs
        .iter()
        .map(|inc| {
            let ic: Vec<f64> = c_idx.iter().map(|&i| inc[i]).collect();
            pearson_corr_checked(&cc, &ic).unwrap_or_else(|| pearson_corr(cand, inc))
        })
        .fold(f64::NEG_INFINITY, f64::max);
    let max_corr = if max_corr.is_finite() { max_corr } else { 0.0 };
    Ok(OrthogonalGateResult {
        incumbent_count: incs.len(),
        basis_rank: basis.len(),
        max_crisis_corr: max_corr,
        orthogonal_sharpe_delta: ortho_sr,
        residual_energy_ratio: ratio,
        exact_orthogonality_verified: exact_ok,
        redundant: max_corr > cfg.max_crisis_corr && ortho_sr < cfg.min_orthogonal_sharpe,
    })
}
