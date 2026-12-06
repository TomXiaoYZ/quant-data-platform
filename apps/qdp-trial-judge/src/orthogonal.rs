//! Exact `BigRational::from_float` dyadic Gram orthogonal incremental alpha gate.

use crate::{
    JudgeError as JE,
    stats::{pearson_corr, pearson_corr_checked, sample_sharpe_moments},
    validate_finite_series,
};
use num_bigint::BigInt;
use num_rational::BigRational;
use num_traits::{Signed, ToPrimitive, Zero};
use serde::{Deserialize, Serialize};
type Dyadic = (Vec<BigInt>, usize);
struct BasisCol<'a>(
    &'a Dyadic,
    &'a [f64],
    Vec<BigRational>,
    BigRational,
    Vec<f64>,
);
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
fn to_dyadic(xs: &[f64]) -> Dyadic {
    let rs: Vec<_> = xs
        .iter()
        .map(|&x| BigRational::from_float(x).expect("finite"))
        .collect();
    let db = |r: &BigRational| r.denom().bits() as usize - 1;
    let sh = rs.iter().map(db).max().unwrap_or(0);
    (rs.iter().map(|r| r.numer() << (sh - db(r))).collect(), sh)
}
fn int_dot(a: &[BigInt], b: &[BigInt]) -> BigInt {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}
fn dyadic_dot(a: &Dyadic, b: &Dyadic) -> BigRational {
    BigRational::new(int_dot(&a.0, &b.0), BigInt::from(1u8) << (a.1 + b.1))
}
fn project(y: &Dyadic, basis: &[BasisCol]) -> (Vec<BigRational>, BigRational, BigInt, Vec<BigInt>) {
    let h: Vec<_> = basis.iter().map(|b| dyadic_dot(y, b.0)).collect();
    let (mut beta, mut par_e) = (vec![BigRational::zero(); basis.len()], BigRational::zero());
    for b in basis {
        let p: BigRational = b.2.iter().zip(&h).map(|(x, y)| x * y).sum();
        if !p.is_zero() {
            let c = &p / &b.3;
            par_e += &c * &p;
            for (bi, ui) in beta.iter_mut().zip(&b.2) {
                *bi += &c * ui;
            }
        }
    }
    let sh = basis.iter().map(|b| b.0.1).fold(y.1, usize::max);
    let mut den = BigInt::from(1u8);
    for c in &beta {
        if !(&den % c.denom()).is_zero() {
            den *= c.denom();
        }
    }
    let mut out: Vec<BigInt> = y.0.iter().map(|v| (v * &den) << (sh - y.1)).collect();
    for (b, c) in basis.iter().zip(&beta) {
        let (s, dsh) = (c.numer() * (&den / c.denom()), sh - b.0.1);
        for (o, bv) in out.iter_mut().zip(&b.0.0) {
            *o -= (bv * &s) << dsh;
        }
    }
    (beta, par_e, den << sh, out)
}
fn all_le_tol(ints: &[BigInt], den: &BigInt, ts: &[f64], extra: f64) -> bool {
    ints.iter().zip(ts).all(|(n, &t)| {
        n.is_zero()
            || BigRational::from_float(t + extra)
                .is_some_and(|r| r.is_positive() && n.abs() * r.denom() <= den * r.numer())
    })
}
fn ulp_tols(
    (y, sh): (&[f64], i32),
    basis: &[BasisCol],
    coeffs: &[BigRational],
) -> Option<Vec<f64>> {
    let ab: Vec<f64> = coeffs
        .iter()
        .map(|b| b.to_f64().filter(|v| v.is_finite()).map(f64::abs))
        .collect::<Option<_>>()?;
    let cf = 16.0 * ((1 + basis.len()) as f64);
    let ef = (-1074 - sh).clamp(-2100, 2100);
    let fl = cf * 2.0_f64.powi(ef / 2) * 2.0_f64.powi(ef - ef / 2);
    let delta: Vec<f64> = (0..y.len())
        .map(|t| {
            let bs: f64 = basis.iter().zip(&ab).map(|(b, &a)| a * b.1[t].abs()).sum();
            cf * f64::EPSILON * (y[t].abs() + bs) + fl
        })
        .collect();
    let ws: Vec<f64> = basis
        .iter()
        .map(|b| b.4.iter().zip(&delta).map(|(&q, &d)| q.abs() * d).sum())
        .collect();
    Some(
        delta
            .iter()
            .enumerate()
            .map(|(t, &d)| {
                1.25 * (d + basis
                    .iter()
                    .zip(&ws)
                    .map(|(b, &w)| b.4[t].abs() * w)
                    .sum::<f64>())
            })
            .collect(),
    )
}
fn max_abs(s: &[f64]) -> f64 {
    s.iter().fold(0.0_f64, |m, &v| m.max(v.abs()))
}
fn pow2_exp(s: f64) -> i32 {
    if s > 0.0 { s.log2().ceil() as i32 } else { 0 }
}
/// Exact power-of-two scaling to `(0.5, 1.0]`; two half-steps keep `2^±e` finite up to `e = 1074`.
fn scale_pow2(s: &[f64], scale: f64) -> Vec<f64> {
    let e = pow2_exp(scale);
    let (h1, h2) = (2.0_f64.powi(-(e / 2)), 2.0_f64.powi(-(e - e / 2)));
    s.iter().map(|&x| x * h1 * h2).collect()
}
fn residual_annualized_sharpe(
    (ints, den): (&[BigInt], &BigInt),
    tols: Option<&[f64]>,
    periods_per_year: f64,
) -> Result<f64, JE> {
    let t = ints.len();
    let (sum, t_big): (BigInt, BigInt) = (ints.iter().sum(), BigInt::from(t));
    let devs: Vec<BigInt> = ints.iter().map(|r| r * &t_big - &sum).collect();
    let max_d = devs.iter().fold(BigInt::zero(), |m, d| m.max(d.abs()));
    let ulp_const = tols.is_some_and(|ts| {
        let mt = ts.iter().sum::<f64>() / t as f64;
        all_le_tol(&devs, &(den * &t_big), ts, mt)
    });
    if max_d.is_zero() || ulp_const {
        return Err(JE::InvalidInput(
            "degenerate zero-variance return series".into(),
        ));
    }
    let to_fin = |n: &BigInt| {
        BigRational::new_raw(n.clone(), max_d.clone())
            .to_f64()
            .filter(|v| v.is_finite())
            .ok_or_else(|| JE::InvalidInput("non-finite orthogonal residual".into()))
    };
    let z: Vec<f64> = devs.iter().map(to_fin).collect::<Result<_, _>>()?;
    let mu_d = to_fin(&sum)?;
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
    let cand_sh = pow2_exp(max_abs(cand));
    let inc_shs: Vec<i32> = incs.iter().map(|s| pow2_exp(max_abs(s))).collect();
    let cand_n = norm_series(cand)?;
    let incs_n: Vec<Vec<f64>> = incs
        .iter()
        .map(|s| norm_series(s))
        .collect::<Result<_, _>>()?;
    let (cand, incs) = (cand_n.as_slice(), incs_n.as_slice());
    let cand_d = to_dyadic(cand);
    let inc_ds: Vec<Dyadic> = incs.iter().map(|s| to_dyadic(s)).collect();
    let mut basis: Vec<BasisCol> = Vec::new();
    for ((col, cf), sh) in inc_ds.iter().zip(incs).zip(inc_shs) {
        let (alpha, par_e, w_den, w_ints) = project(col, &basis);
        let norm = dyadic_dot(col, col) - par_e;
        let sd = norm.to_f64().unwrap_or(0.0).sqrt();
        if !norm.is_positive()
            || !sd.is_finite()
            || sd == 0.0
            || (!basis.is_empty()
                && ulp_tols((cf, sh), &basis, &alpha)
                    .is_some_and(|ts| all_le_tol(&w_ints, &w_den, &ts, 0.0)))
        {
            continue;
        }
        let q = w_ints
            .iter()
            .map(|n| {
                BigRational::new_raw(n.clone(), w_den.clone())
                    .to_f64()
                    .unwrap_or(0.0)
                    / sd
            })
            .collect();
        let mut u: Vec<BigRational> = alpha.into_iter().map(|a| -a).collect();
        u.push(BigRational::from_integer(BigInt::from(1u8)));
        basis.push(BasisCol(col, cf, u, norm, q));
    }
    let (beta, par_e, r_den, r_ints) = project(&cand_d, &basis);
    let exact_ok = basis.iter().all(|b| int_dot(&r_ints, &b.0.0).is_zero());
    let ce = dyadic_dot(&cand_d, &cand_d);
    let pe = &ce - &par_e;
    let ratio = if ce.is_zero() {
        0.0
    } else {
        (&pe / &ce).to_f64().unwrap_or(0.0).clamp(0.0, 1.0)
    };
    let tols = (!basis.is_empty())
        .then(|| ulp_tols((cand, cand_sh), &basis, &beta))
        .flatten();
    let ortho_sr = if ce.is_zero()
        || pe.is_zero()
        || tols
            .as_deref()
            .is_some_and(|ts| all_le_tol(&r_ints, &r_den, ts, 0.0))
    {
        0.0
    } else {
        residual_annualized_sharpe((&r_ints, &r_den), tols.as_deref(), cfg.periods_per_year)?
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
