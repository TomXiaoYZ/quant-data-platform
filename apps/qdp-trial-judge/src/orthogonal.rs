//! Exact `BigRational` Gram-Schmidt orthogonal incremental alpha gate.

use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{ToPrimitive, Zero};
use serde::{Deserialize, Serialize};

use crate::{JudgeError as JE, stats::pearson_corr, validate_finite_series};

const QUANTIZATION_SCALE: i128 = 1_000_000_000;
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
pub struct OrthogonalGateResult {
    pub incumbent_count: usize,
    pub basis_rank: usize,
    pub max_crisis_corr: f64,
    pub orthogonal_sharpe_delta: f64,
    pub residual_energy_ratio: f64,
    pub exact_orthogonality_verified: bool,
    pub redundant: bool,
}

fn quantize_rational(x: f64) -> Result<BigRational, JE> {
    if !x.is_finite() {
        return Err(JE::InvalidInput(
            "non-finite value in orthogonal gate".into(),
        ));
    }
    if x.abs() <= MAX_SCALED_ABS {
        let num = (x * (QUANTIZATION_SCALE as f64)).round() as i128;
        Ok(BigRational::new(
            BigInt::from(num),
            BigInt::from(QUANTIZATION_SCALE),
        ))
    } else {
        BigRational::from_float(x)
            .ok_or_else(|| JE::InvalidInput("cannot convert float to BigRational".into()))
    }
}

fn dot(a: &[BigRational], b: &[BigRational]) -> BigRational {
    a.iter()
        .zip(b.iter())
        .fold(BigRational::zero(), |acc, (x, y)| acc + x * y)
}

fn select_crisis_indices(
    incumbents: &[Vec<f64>],
    explicit_mask: Option<&[bool]>,
    quantile: f64,
) -> Result<Vec<usize>, JE> {
    let len = incumbents[0].len();
    if let Some(mask) = explicit_mask {
        if mask.len() != len {
            return Err(JE::InvalidInput("crisis_mask length mismatch".into()));
        }
        let idxs: Vec<usize> = mask
            .iter()
            .enumerate()
            .filter_map(|(i, &b)| b.then_some(i))
            .collect();
        if idxs.len() >= 2 {
            return Ok(idxs);
        }
    }
    let mut ranked: Vec<(usize, f64)> = (0..len)
        .map(|t| {
            (
                t,
                incumbents.iter().map(|s| s[t]).sum::<f64>() / (incumbents.len() as f64),
            )
        })
        .collect();
    ranked.sort_by(|a, b| a.1.total_cmp(&b.1));
    let k = ((len as f64 * quantile).ceil() as usize).clamp(3.min(len), len);
    let mut idxs: Vec<usize> = ranked.into_iter().take(k).map(|(i, _)| i).collect();
    idxs.sort_unstable();
    Ok(idxs)
}

/// Run exact `BigRational` Gram-Schmidt decomposition `r_cand = r_parallel + r_perp`.
pub fn evaluate_orthogonal_gate(
    candidate_returns: &[f64],
    incumbents: &[Vec<f64>],
    crisis_mask: Option<&[bool]>,
    cfg: &OrthogonalGateConfig,
) -> Result<OrthogonalGateResult, JE> {
    validate_finite_series(candidate_returns, "candidate_returns")?;
    let t = candidate_returns.len();
    if t < 3 {
        return Err(JE::InvalidInput(
            "orthogonal gate needs >= 3 observations".into(),
        ));
    }
    if incumbents.is_empty() {
        let mean = candidate_returns.iter().sum::<f64>() / (t as f64);
        let var = candidate_returns
            .iter()
            .map(|r| (r - mean).powi(2))
            .sum::<f64>()
            / ((t - 1) as f64);
        let sr = if var > 1e-24 {
            (mean / var.sqrt()) * cfg.periods_per_year.sqrt()
        } else {
            0.0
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
    for (idx, inc) in incumbents.iter().enumerate() {
        validate_finite_series(inc, &format!("incumbents[{idx}]"))?;
        if inc.len() != t {
            return Err(JE::InvalidInput(format!(
                "incumbent[{idx}] length mismatch"
            )));
        }
    }

    let mut basis: Vec<Vec<BigRational>> = Vec::with_capacity(incumbents.len());
    let mut basis_norm_sq: Vec<BigRational> = Vec::with_capacity(incumbents.len());
    for inc in incumbents {
        let mut v: Vec<BigRational> = inc
            .iter()
            .map(|&x| quantize_rational(x))
            .collect::<Result<_, _>>()?;
        for (u, u_norm_sq) in basis.iter().zip(basis_norm_sq.iter()) {
            let coeff = dot(&v, u) / u_norm_sq;
            for (vi, ui) in v.iter_mut().zip(u.iter()) {
                *vi -= &coeff * ui;
            }
        }
        let nsq = dot(&v, &v);
        if !nsq.is_zero() {
            basis.push(v);
            basis_norm_sq.push(nsq);
        }
    }

    let r_cand: Vec<BigRational> = candidate_returns
        .iter()
        .map(|&x| quantize_rational(x))
        .collect::<Result<_, _>>()?;
    let mut r_parallel = vec![BigRational::zero(); t];
    for (u, u_norm_sq) in basis.iter().zip(basis_norm_sq.iter()) {
        let coeff = dot(&r_cand, u) / u_norm_sq;
        for (pi, ui) in r_parallel.iter_mut().zip(u.iter()) {
            *pi += &coeff * ui;
        }
    }
    let r_perp: Vec<BigRational> = r_cand
        .iter()
        .zip(r_parallel.iter())
        .map(|(c, p)| c - p)
        .collect();

    let exact_reconstruct = r_parallel
        .iter()
        .zip(r_perp.iter())
        .zip(r_cand.iter())
        .all(|((p, o), c)| p + o == *c);
    let exact_ortho = basis.iter().all(|u| dot(&r_perp, u).is_zero());
    let cand_energy = dot(&r_cand, &r_cand);
    let perp_energy = dot(&r_perp, &r_perp);
    let residual_energy_ratio = if cand_energy.is_zero() {
        0.0
    } else {
        (&perp_energy / &cand_energy)
            .to_f64()
            .unwrap_or(0.0)
            .clamp(0.0, 1.0)
    };

    let perp_f64: Vec<f64> = r_perp.iter().map(|r| r.to_f64().unwrap_or(0.0)).collect();
    let cand_mean = candidate_returns.iter().sum::<f64>() / (t as f64);
    let cand_var = candidate_returns
        .iter()
        .map(|r| (r - cand_mean).powi(2))
        .sum::<f64>()
        / ((t - 1) as f64);
    let perp_mean = perp_f64.iter().sum::<f64>() / (t as f64);
    let orthogonal_sharpe_delta = if perp_energy.is_zero() || cand_var <= 1e-24 {
        0.0
    } else {
        (perp_mean / cand_var.sqrt()) * cfg.periods_per_year.sqrt()
    };

    let crisis_idxs = select_crisis_indices(incumbents, crisis_mask, cfg.crisis_quantile)?;
    let cand_crisis: Vec<f64> = crisis_idxs.iter().map(|&i| candidate_returns[i]).collect();
    let mut max_crisis_corr = f64::NEG_INFINITY;
    for inc in incumbents {
        let inc_crisis: Vec<f64> = crisis_idxs.iter().map(|&i| inc[i]).collect();
        let c_crisis = pearson_corr(&cand_crisis, &inc_crisis);
        let c_full = pearson_corr(candidate_returns, inc);
        let c = if c_crisis == 0.0 && c_full.abs() > 0.0 {
            c_full
        } else {
            c_crisis
        };
        max_crisis_corr = max_crisis_corr.max(c);
    }
    if !max_crisis_corr.is_finite() {
        max_crisis_corr = 0.0;
    }

    Ok(OrthogonalGateResult {
        incumbent_count: incumbents.len(),
        basis_rank: basis.len(),
        max_crisis_corr,
        orthogonal_sharpe_delta,
        residual_energy_ratio,
        exact_orthogonality_verified: exact_reconstruct && exact_ortho,
        redundant: max_crisis_corr > cfg.max_crisis_corr
            && orthogonal_sharpe_delta < cfg.min_orthogonal_sharpe,
    })
}
