//! Exact `BigRational` Gram-Schmidt orthogonal incremental alpha gate.

use crate::{
    JudgeError as JE,
    stats::{pearson_corr, pearson_corr_checked, sample_sharpe_moments},
    validate_finite_series,
};
use num_bigint::BigInt;
use num_rational::BigRational as Q;
use num_traits::{Signed, ToPrimitive, Zero};
use serde::{Deserialize, Serialize};
type Dyadic = (Vec<BigInt>, i32);
type Basis<'a> = (usize, &'a Dyadic, &'a [f64], Vec<Q>, Q, Vec<f64>);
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
fn split_f64(x: f64) -> (i64, i32) {
    let b = x.to_bits();
    let (re, f) = (((b >> 52) & 0x7ff) as i32, (b & ((1u64 << 52) - 1)) as i64);
    let m = if re == 0 { f } else { (1 << 52) | f };
    let e = if re == 0 { -1074 } else { re - 1075 };
    (if (b >> 63) != 0 { -m } else { m }, e)
}
fn pow2(e: i32) -> f64 {
    let e = e.clamp(-2100, 2100);
    2.0_f64.powi(e / 2) * 2.0_f64.powi(e - e / 2)
}
fn rat_top(n: &BigInt, d: &BigInt) -> (f64, i32) {
    let top = |x: &BigInt| {
        let b = x.bits() as i32;
        let s = (b - 54).max(0);
        (
            (x.abs() >> s as usize).to_f64().unwrap_or(0.0) * pow2(s - b),
            b,
        )
    };
    let ((mn, en), (md, ed)) = (top(n), top(d));
    (if md == 0.0 { 0.0 } else { mn / md }, en - ed)
}
fn rat_f64(n: &BigInt, d: &BigInt) -> f64 {
    let (m, e) = rat_top(n, d);
    m * pow2(e)
}
fn to_dyadic(xs: &[f64]) -> Dyadic {
    let ps: Vec<_> = xs.iter().map(|&x| split_f64(x)).collect();
    let me = ps
        .iter()
        .fold(i32::MAX, |a, p| if p.0 == 0 { a } else { a.min(p.1) });
    let me = if me == i32::MAX { 0 } else { me };
    let f = |(m, e)| BigInt::from(m) << if m == 0 { 0 } else { (e - me) as usize };
    (ps.into_iter().map(f).collect(), me)
}
fn int_dot(a: &[BigInt], b: &[BigInt]) -> BigInt {
    a.iter().zip(b).map(|(x, y)| x * y).sum()
}
fn dyadic_dot(a: &Dyadic, b: &Dyadic) -> Q {
    match (int_dot(&a.0, &b.0), a.1 + b.1) {
        (s, _) if s.is_zero() => Q::zero(),
        (s, e) if e >= 0 => Q::from_integer(s << e as usize),
        (s, e) => Q::new(s, BigInt::from(1u8) << (-e) as usize),
    }
}
fn project((yi, ye): &Dyadic, bs: &[Basis], h: &[Q]) -> (Vec<Q>, Q, BigInt, i32, Vec<BigInt>) {
    let (mut bt, mut pe) = (vec![Q::zero(); bs.len()], Q::zero());
    for b in bs {
        let p: Q = b.3.iter().zip(h).map(|(x, y)| x * y).sum();
        if !p.is_zero() {
            let c = &p / &b.4;
            pe += &c * &p;
            for (bi, ui) in bt.iter_mut().zip(&b.3) {
                *bi += &c * ui;
            }
        }
    }
    let me = bs
        .iter()
        .zip(&bt)
        .fold(*ye, |a, (b, c)| if c.is_zero() { a } else { a.min(b.1.1) });
    let mut den = BigInt::from(1u8);
    for c in &bt {
        if !(&den % c.denom()).is_zero() {
            den *= c.denom();
        }
    }
    let mut out: Vec<_> = yi
        .iter()
        .map(|v| (v * &den) << (ye - me) as usize)
        .collect();
    for (b, c) in bs.iter().zip(&bt).filter(|(_, c)| !c.is_zero()) {
        let (s, dsh) = (c.numer() * (&den / c.denom()), (b.1.1 - me) as usize);
        for (o, bv) in out.iter_mut().zip(&b.1.0) {
            *o -= (bv * &s) << dsh;
        }
    }
    (bt, pe, den, me, out)
}
fn le_tol(n: &BigInt, den: &BigInt, re: i32, tol: f64) -> bool {
    if n.is_zero() {
        return true;
    }
    let (tm, te) = split_f64(tol);
    let (l, r, sh) = (n.abs(), BigInt::from(tm) * den, te - re);
    let (lb, rb) = (l.bits() as i64, r.bits() as i64 + sh as i64);
    lb < rb || (lb == rb && (l << (-sh).max(0) as usize) <= (r << sh.max(0) as usize))
}
fn all_le(is: &[BigInt], den: &BigInt, re: i32, ts: &[f64]) -> bool {
    is.iter().zip(ts).all(|(n, &t)| le_tol(n, den, re, t))
}
fn const_tol(is: &[BigInt], den: &BigInt, re: i32, ts: &[f64]) -> bool {
    let neg = is[0].is_negative();
    if is
        .iter()
        .zip(ts)
        .any(|(n, &t)| le_tol(n, den, re, t) || n.is_negative() != neg)
    {
        return false;
    }
    let me = ts.iter().map(|&t| split_f64(t).1).fold(re, i32::min);
    let (mut lo, mut hi) = (None::<BigInt>, None::<BigInt>);
    for (n, &t) in is.iter().zip(ts) {
        let (tm, te) = split_f64(t);
        let rv = n << (re - me) as usize;
        let tv = (BigInt::from(tm) * den) << (te - me) as usize;
        let (a, b) = (&rv - &tv, rv + tv);
        lo = Some(lo.map_or(a.clone(), |c| c.max(a)));
        hi = Some(hi.map_or(b.clone(), |c| c.min(b)));
    }
    lo <= hi
}
fn exact_bound_term(c: &Q, x: f64) -> f64 {
    let (xm, xe) = split_f64(x);
    if xm == 0 || c.is_zero() {
        return 0.0;
    }
    let xm_abs = xm.unsigned_abs();
    let ((m, e), de) = if xm_abs < (1u64 << 52) {
        (rat_top(c.numer(), c.denom()), -1074)
    } else {
        (rat_top(&(c.numer() * xm_abs), c.denom()), xe - 52)
    };
    let e = (e + de).clamp(-2100, 2100);
    m * 2.0_f64.powi(e / 2) * 2.0_f64.powi(e - e / 2)
}
fn ulp_tols(y: &[f64], bs: &[Basis], cs: &[Q]) -> Option<Vec<f64>> {
    let (cf, sub) = (16.0 * ((1 + bs.len()) as f64), pow2(-1074));
    let dl: Vec<f64> = (0..y.len())
        .map(|t| {
            let yt = y[t].abs() * pow2(-52);
            let mut s = if y[t] == 0.0 { sub } else { yt.max(sub) + sub };
            for (b, c) in bs.iter().zip(cs) {
                s += exact_bound_term(c, b.2[t]);
            }
            cf * s
        })
        .collect();
    let ws: Vec<f64> = bs
        .iter()
        .map(|b| b.5.iter().zip(&dl).map(|(&q, &d)| q * d).sum())
        .collect();
    let out: Vec<f64> = dl
        .iter()
        .enumerate()
        .map(|(t, &d)| 1.25 * (d + bs.iter().zip(&ws).map(|(b, &w)| b.5[t] * w).sum::<f64>()))
        .collect();
    out.iter().all(|v| v.is_finite() && *v > 0.0).then_some(out)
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
fn residual_annualized_sharpe(
    (is, den, re): (&[BigInt], &BigInt, i32),
    ts: Option<&[f64]>,
    py: f64,
) -> Result<f64, JE> {
    let t = is.len();
    let sum: BigInt = is.iter().sum();
    let var_num = BigInt::from(t) * int_dot(is, is) - &sum * &sum;
    if var_num.is_zero() || ts.is_some_and(|ts| const_tol(is, den, re, ts)) {
        return Err(JE::InvalidInput(
            "degenerate zero-variance return series".into(),
        ));
    }
    let (sn, sd) = (BigInt::from(t - 1) * &sum * &sum, BigInt::from(t) * var_num);
    let (m, e) = rat_top(&sn, &sd);
    let sgn = if sum.is_negative() { -1.0 } else { 1.0 };
    let sr = (m * pow2(e & 1)).sqrt() * pow2(e >> 1) * py.sqrt() * sgn;
    if !sr.is_finite() {
        return Err(JE::InvalidInput("non-finite orthogonal residual".into()));
    }
    Ok(sr)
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
    let (cand_d, m) = (to_dyadic(cand), incs.len());
    let inc_ds: Vec<Dyadic> = incs.iter().map(|s| to_dyadic(s)).collect();
    let mut g = vec![vec![Q::zero(); m]; m];
    for i in 0..m {
        for j in i..m {
            let d = dyadic_dot(&inc_ds[i], &inc_ds[j]);
            (g[i][j], g[j][i]) = (d.clone(), d);
        }
    }
    let mut diag: Vec<_> = (0..m).map(|i| g[i][i].clone()).collect();
    let mut act: Vec<_> = (0..m).map(|i| g[i][i].is_positive()).collect();
    let mut basis: Vec<Basis> = Vec::new();
    while let Some(piv) = (0..m)
        .filter(|&i| act[i] && diag[i].is_positive())
        .max_by(|&a, &b| {
            (&diag[a] / &g[a][a])
                .cmp(&(&diag[b] / &g[b][b]))
                .then_with(|| b.cmp(&a))
        })
    {
        act[piv] = false;
        let h: Vec<_> = basis.iter().map(|b| g[piv][b.0].clone()).collect();
        let (a, pe, wd, we, wi) = project(&inc_ds[piv], &basis, &h);
        let norm = &g[piv][piv] - &pe;
        let dup = !basis.is_empty()
            && ulp_tols(&incs[piv], &basis, &a).is_some_and(|ts| all_le(&wi, &wd, we, &ts));
        if !norm.is_positive() || dup {
            continue;
        }
        let max_w = wi.iter().fold(BigInt::zero(), |a, v| a.max(v.abs()));
        let mut qn: Vec<f64> = wi.iter().map(|v| rat_f64(v, &max_w)).collect();
        let q_sd = qn.iter().map(|&q| q * q).sum::<f64>().sqrt();
        qn.iter_mut().for_each(|q| *q /= q_sd);
        let mut u: Vec<_> = a.into_iter().map(|x| -x).collect();
        u.push(Q::from_integer(BigInt::from(1u8)));
        basis.push((piv, &inc_ds[piv], &incs[piv], u, norm, qn));
        let col = basis.last().expect("pushed");
        for i in (0..m).filter(|&i| act[i]) {
            let p: Q = col.3.iter().zip(&basis).map(|(u, b)| u * &g[i][b.0]).sum();
            diag[i] -= (&p * &p) / &col.4;
        }
    }
    let ch: Vec<_> = basis.iter().map(|b| dyadic_dot(&cand_d, b.1)).collect();
    let (beta, par_e, rd, re, ri) = project(&cand_d, &basis, &ch);
    let exact_ok = basis.iter().all(|b| int_dot(&ri, &b.1.0).is_zero());
    let ce = dyadic_dot(&cand_d, &cand_d);
    let pe = &ce - &par_e;
    let ratio = if ce.is_zero() {
        0.0
    } else {
        let r = &pe / &ce;
        rat_f64(r.numer(), r.denom()).clamp(0.0, 1.0)
    };
    let tols = (!basis.is_empty())
        .then(|| ulp_tols(cand, &basis, &beta))
        .flatten();
    let zero_res =
        ce.is_zero() || pe.is_zero() || tols.as_deref().is_some_and(|ts| all_le(&ri, &rd, re, ts));
    let ortho_sr = if zero_res {
        0.0
    } else {
        residual_annualized_sharpe((&ri, &rd, re), tols.as_deref(), cfg.periods_per_year)?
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
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn exact_bound_term_multiplies_before_rounding() {
        let c = Q::new(1.into(), 3.into());
        assert_eq!(exact_bound_term(&c, 5.0).to_bits(), 0x3cba_aaaa_aaaa_aaab);
    }
}
