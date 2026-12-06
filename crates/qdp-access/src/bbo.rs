//! Guarded BBO quote row extraction, canonical digest, and signed [`MarketSliceCoverage`] builder.

use crate::AccessError as AE;
use crate::crypto::{MarketSliceCoverage, canonical_json_string, sha256_hex, timeline_sha256};
use crate::ledger::is_sha256_hex;
use arrow::array::TimestampMicrosecondArray as TsArr;
use arrow::array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType as DT, TimeUnit as TU};
use qdp_core::PriceDomain;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

type Res<T> = Result<T, AE>;
fn chk(ok: bool, m: &str) -> Res<()> {
    ok.then_some(())
        .ok_or_else(|| AE::InvalidArgument(m.into()))
}
fn nz(v: f64) -> u64 {
    if v == 0.0 { 0.0_f64 } else { v }.to_bits()
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AttestedBboQuote {
    pub symbol: String,
    pub bar_ts_us: i64,
    pub observed_at_us: i64,
    pub mark_price: f64,
    pub bid_price: f64,
    pub ask_price: f64,
}

pub fn attested_bbo_quotes_sha256(sym: &str, qs: &[AttestedBboQuote]) -> Res<String> {
    let mut rows = BTreeMap::new();
    for q in qs {
        let fin = q.mark_price.is_finite() && q.bid_price.is_finite() && q.ask_price.is_finite();
        let ok = q.symbol == sym && fin && q.bid_price > 0.0 && q.ask_price >= q.bid_price;
        chk(ok && q.observed_at_us <= q.bar_ts_us, "bad BBO")?;
        let r = (
            q.observed_at_us,
            nz(q.mark_price),
            nz(q.bid_price),
            nz(q.ask_price),
        );
        chk(rows.insert(q.bar_ts_us, r).is_none(), "dup BBO")?;
    }
    chk(!rows.is_empty(), "empty BBO")?;
    let v = serde_json::json!({"domain":"qdp.attested_bbo_quotes.v2","symbol":sym,"quotes":rows});
    Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
}

fn col<'a>(b: &'a RecordBatch, ns: &[&str], r: usize) -> Res<&'a dyn Array> {
    let e = || AE::InvalidArgument(ns[0].into());
    let i = ns.iter().find_map(|n| b.schema().index_of(n).ok());
    let a = b.column(i.ok_or_else(e)?).as_ref();
    (!a.is_null(r)).then_some(a).ok_or_else(e)
}
pub(crate) fn instrument_ids_col(b: &RecordBatch) -> Res<Vec<i64>> {
    let e = || AE::InvalidArgument("instrument_id".into());
    let a = b.column_by_name("instrument_id").ok_or_else(e)?;
    chk(a.data_type().is_integer(), "instrument_id")?;
    let opt = arrow::compute::CastOptions {
        safe: false,
        ..Default::default()
    };
    let c = arrow::compute::cast_with_options(a.as_ref(), &DT::Int64, &opt)?;
    let i = c.as_any().downcast_ref::<Int64Array>().ok_or_else(e)?;
    (0..i.len())
        .map(|r| (!i.is_null(r)).then(|| i.value(r)).ok_or_else(e))
        .collect()
}
fn ts_at(b: &RecordBatch, ns: &[&str], r: usize) -> Res<i64> {
    let a = col(b, ns, r)?;
    if let Some(i) = a.as_any().downcast_ref::<Int64Array>() {
        return Ok(i.value(r));
    }
    let c = arrow::compute::cast(a, &DT::Timestamp(TU::Microsecond, None))?;
    let t = c.as_any().downcast_ref::<TsArr>();
    Ok(t.ok_or_else(|| AE::InvalidArgument("ts".into()))?.value(r))
}
fn f_at(b: &RecordBatch, ns: &[&str], r: usize) -> Res<f64> {
    let v = col(b, ns, r)?
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| AE::InvalidArgument("f64".into()))?
        .value(r);
    chk(v.is_finite(), "non-finite BBO")?;
    Ok(v)
}

pub(crate) fn extract_attested_bbo_quotes(
    bs: &[RecordBatch],
    sym: &str,
    range: Option<(i64, i64)>,
    pit: &str,
    ho: Option<i64>,
) -> Res<(Vec<AttestedBboQuote>, MarketSliceCoverage, u64)> {
    chk(
        !sym.trim().is_empty() && range.is_none_or(|(a, z)| a <= z),
        "bad BBO",
    )?;
    let (mut qs, mut exp, mut del) = (Vec::new(), 0u64, 0u64);
    let (mut lo, mut hi, mut max_av) = (i64::MAX, i64::MIN, i64::MIN);
    for b in bs {
        for r in 0..b.num_rows() {
            let cs = arrow::compute::cast(col(b, &["symbol"], r)?, &DT::Utf8)?;
            let ok_s = cs
                .as_any()
                .downcast_ref::<StringArray>()
                .is_some_and(|a| a.value(r) == sym);
            chk(ok_s, "BBO symbol")?;
            let bt = ts_at(b, &["bar_ts_us", "timestamp_us"], r)?;
            let ob = ts_at(b, &["observed_at_us", "available_at_us"], r)?;
            let pt = ts_at(b, &[pit], r)?;
            chk(
                range.is_none_or(|(a, z)| bt >= a && bt <= z && ob <= z),
                "BBO range",
            )?;
            let mk = f_at(b, &["mark_price"], r)?;
            let bd = f_at(b, &["bid_price", "bid"], r)?;
            let ak = f_at(b, &["ask_price", "ask"], r)?;
            (lo, hi, max_av) = (lo.min(bt), hi.max(bt), max_av.max(pt));
            exp += u64::from(ho.is_some_and(|c| pt > c));
            del += u64::from(pt > bt);
            qs.push(AttestedBboQuote {
                symbol: sym.into(),
                bar_ts_us: bt,
                observed_at_us: ob,
                mark_price: mk,
                bid_price: bd,
                ask_price: ak,
            });
        }
    }
    qs.sort_by_key(|q| q.bar_ts_us);
    let dig = attested_bbo_quotes_sha256(sym, &qs)?;
    let ts: Vec<i64> = qs.iter().map(|q| q.bar_ts_us).collect();
    let cov = MarketSliceCoverage {
        symbols: vec![sym.into()],
        min_event_time_us: lo,
        max_event_time_us: hi,
        max_available_at_us: max_av,
        delayed_availability_rows: del,
        funding_attested: false,
        mark_attested: true,
        rows_scanned: qs.len() as u64,
        bars_sha256: dig,
        timeline_sha256: Some(timeline_sha256(&ts)),
    };
    Ok((qs, cov, exp))
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum AttestedInputRow {
    Bar(i64, [i64; 3], [f64; 5], [Option<f64>; 3], PriceDomain),
    Indicator(i64, [i64; 2], String, String),
}
pub fn attested_input_rows_sha256(xs: &[AttestedInputRow]) -> Res<String> {
    chk(!xs.is_empty(), "empty inputs")?;
    let mut rows = Vec::with_capacity(xs.len());
    for r in xs {
        let s = match r {
            AttestedInputRow::Bar(id, t, o, p, dom) => {
                let fin = o.iter().chain(p.iter().flatten()).all(|v| v.is_finite());
                let pos = *dom == PriceDomain::Signed
                    || (o[0..4].iter().all(|v| *v > 0.0) && p[1].is_none_or(|v| v > 0.0));
                let env = o[2] <= o[0].min(o[3]) && o[1] >= o[0].max(o[3]);
                let ok = fin && pos && env && o[4] >= 0.0 && p[0].is_none_or(|v| v >= 0.0);
                chk(ok && t[0] <= t[1] && t[1] <= t[2], "bar")?;
                let ds = if *dom == PriceDomain::Signed {
                    "signed"
                } else {
                    "positive_only"
                };
                serde_json::json!(["b", id, t, o.map(nz), p.map(|x| x.map(nz)), ds]).to_string()
            }
            AttestedInputRow::Indicator(id, t, sh, od) => {
                let ok = t[0] <= t[1] && is_sha256_hex(sh) && is_sha256_hex(od);
                chk(ok, "ind")?;
                serde_json::json!(["i", id, t, sh, od]).to_string()
            }
        };
        rows.push(s);
    }
    rows.sort();
    let v = serde_json::json!({"domain": "qdp.attested_inputs.v2", "rows": rows});
    Ok(sha256_hex(canonical_json_string(&v)?.as_bytes()))
}
pub(crate) fn extract_attested_input_rows(
    bs: &[RecordBatch],
    rg: Option<(i64, i64)>,
    pit: &str,
    ho: Option<i64>,
    (dom, src_has_pd, cat_doms): (Option<PriceDomain>, bool, &BTreeMap<i64, PriceDomain>),
) -> Res<(Vec<AttestedInputRow>, MarketSliceCoverage, u64)> {
    chk(rg.is_none_or(|(a, z)| a <= z), "range")?;
    let (mut out, mut syms, mut ts) = (Vec::new(), BTreeSet::new(), Vec::new());
    let (mut exp, mut del, mut w, mut fm) = (0, 0, [i64::MAX, i64::MIN, i64::MIN], [true, true]);
    for b in bs {
        let is_ind = b.schema().index_of("spec_hash").is_ok();
        let iids = instrument_ids_col(b)?;
        for (r, &iid) in iids.iter().enumerate() {
            let sa = |n: &str| -> Res<String> {
                let c = arrow::compute::cast(col(b, &[n], r)?, &DT::Utf8)?;
                let a = c.as_any().downcast_ref::<StringArray>();
                let s = a.ok_or_else(|| AE::InvalidArgument(n.into()))?.value(r);
                chk(!s.trim().is_empty(), n)?;
                Ok(s.to_owned())
            };
            let of = |n: &str| match b.schema().index_of(n).ok() {
                Some(k) if !b.column(k).is_null(r) => f_at(b, &[n], r).map(Some),
                _ => Ok(None),
            };
            syms.insert(sa("symbol")?);
            let pt = ts_at(b, &[pit], r)?;
            let av = ts_at(b, &["available_at_us", "available_at"], r)?;
            chk(av >= pt, "available_at < pit")?;
            let (et, item) = if is_ind {
                fm = [false, false];
                let ao = ts_at(b, &["as_of_time_us", "as_of_time"], r)?;
                let (sh, od) = (sa("spec_hash")?, sa("output_sha256")?);
                (ao, AttestedInputRow::Indicator(iid, [ao, av], sh, od))
            } else {
                let ot = ts_at(b, &["open_time_us", "open_time"], r)?;
                let ct = ts_at(b, &["close_time_us", "close_time"], r)?;
                let f = |n| f_at(b, &[n], r);
                let ohlcv = [f("open")?, f("high")?, f("low")?, f("close")?, f("volume")?];
                let opt = [of("turnover")?, of("mark_close")?, of("funding_rate")?];
                let rd = if b.schema().index_of("price_domain").is_ok() {
                    match sa("price_domain")?.as_str() {
                        "positive_only" => PriceDomain::PositiveOnly,
                        "signed" => PriceDomain::Signed,
                        _ => return Err(AE::InvalidArgument("price_domain".into())),
                    }
                } else {
                    chk(!src_has_pd, "price_domain projection required")?;
                    cat_doms
                        .get(&iid)
                        .copied()
                        .or(dom)
                        .unwrap_or(PriceDomain::PositiveOnly)
                };
                chk(dom.is_none_or(|d| d == rd), "price_domain")?;
                fm = [fm[0] && opt[2].is_some(), fm[1] && opt[1].is_some()];
                (ct, AttestedInputRow::Bar(iid, [ot, ct, av], ohlcv, opt, rd))
            };
            chk(rg.is_none_or(|(a, z)| et >= a && et <= z), "range")?;
            w = [w[0].min(et), w[1].max(et), w[2].max(av)];
            exp += u64::from(ho.is_some_and(|c| av > c));
            del += u64::from(av > et);
            ts.push(et);
            out.push(item);
        }
    }
    let dig = attested_input_rows_sha256(&out)?;
    ts.sort();
    let cov = MarketSliceCoverage {
        symbols: syms.into_iter().collect(),
        min_event_time_us: w[0],
        max_event_time_us: w[1],
        max_available_at_us: w[2],
        delayed_availability_rows: del,
        funding_attested: fm[0],
        mark_attested: fm[1],
        rows_scanned: ts.len() as u64,
        bars_sha256: dig,
        timeline_sha256: Some(timeline_sha256(&ts)),
    };
    Ok((out, cov, exp))
}
