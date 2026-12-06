//! Guarded BBO quote row extraction, canonical digest, and signed [`MarketSliceCoverage`] builder.

use crate::AccessError as AE;
use crate::crypto::{MarketSliceCoverage, canonical_json_string, sha256_hex, timeline_sha256};
use arrow::array::TimestampMicrosecondArray as TsArr;
use arrow::array::{Array, Float64Array, Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType as DT, TimeUnit as TU};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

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
