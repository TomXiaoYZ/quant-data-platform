//! Deterministic financial UDFs: `qdp_cast_decimal_half_up` and `qdp_ny_trading_day`.

use crate::QueryError;
use arrow::array::{AsArray, Date32Builder, Decimal128Builder};
use arrow::compute::cast;
use arrow::datatypes::{DataType as DT, Field, FieldRef, Float64Type, Int64Type, TimeUnit};
use chrono::{DateTime, Datelike, Duration, Utc};
use chrono_tz::America::New_York;
use datafusion::common::{Result as DfResult, ScalarValue as SV, exec_err, plan_err};
use datafusion::logical_expr::{
    ColumnarValue, ReturnFieldArgs, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature,
    Volatility,
};
use qdp_core::{TradingCalendar, XnysCalendar};
use std::sync::Arc;
/// Converts `f64` to unscaled `Decimal128` via `ryu` + decimal-domain `MidpointAwayFromZero`.
pub fn cast_decimal_half_up(v: f64, p: u8, s: i8) -> Result<i128, QueryError> {
    if !(1..=38).contains(&p) || s < 0 || s as u8 > p || !v.is_finite() {
        return Err(QueryError::InvalidDecimal(format!("({v}, {p}, {s})")));
    }
    decimal_str_half_up(ryu::Buffer::new().format_finite(v), p, s)
}
fn decimal_str_half_up(repr: &str, p: u8, s: i8) -> Result<i128, QueryError> {
    let err = || QueryError::InvalidDecimal(format!("`{repr}` invalid for DECIMAL({p},{s})"));
    let (neg, rest) = match repr.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, repr.strip_prefix('+').unwrap_or(repr)),
    };
    let (m, exp) = match rest.split_once(['e', 'E']) {
        Some((m, e)) => (m, e.parse::<i32>().map_err(|_| err())?),
        None => (rest, 0),
    };
    let (ip, fp) = m.split_once('.').unwrap_or((m, ""));
    let to_d = |b: u8| b.is_ascii_digit().then(|| b - b'0').ok_or_else(err);
    let digs: Vec<u8> = ip
        .bytes()
        .chain(fp.bytes())
        .map(to_d)
        .collect::<Result<_, _>>()?;
    let shift = exp - fp.len() as i32 + i32::from(s);
    let max = 10i128.checked_pow(u32::from(p)).ok_or_else(err)? - 1;
    let keep = digs.len().saturating_sub((-shift).max(0) as usize);
    let mut mag = 0i128;
    for &d in &digs[..keep] {
        mag = mag
            .checked_mul(10)
            .and_then(|v| v.checked_add(i128::from(d)))
            .ok_or_else(err)?;
    }
    if shift >= 0 && mag != 0 {
        for _ in 0..shift {
            mag = mag.checked_mul(10).filter(|&v| v <= max).ok_or_else(err)?;
        }
    } else if shift < 0
        && digs.len() >= (-shift) as usize
        && digs[digs.len() - (-shift) as usize] >= 5
    {
        mag = mag.checked_add(1).ok_or_else(err)?;
    }
    (mag <= max)
        .then_some(if mag == 0 || !neg { mag } else { -mag })
        .ok_or_else(err)
}
/// Maps UTC microsecond timestamp to NYSE (`XNYS`) trading date (`Date32` days since 1970-01-01).
pub fn ny_trading_day(ts_us: i64) -> Result<i32, QueryError> {
    ny_day(ts_us, 0)
}
fn ny_ns(x: i64) -> Result<i32, QueryError> {
    ny_day(x.div_euclid(1_000), x.rem_euclid(1_000) as u32)
}
fn ny_day(ts_us: i64, sub_ns: u32) -> Result<i32, QueryError> {
    let dt = DateTime::<Utc>::from_timestamp_micros(ts_us)
        .ok_or_else(|| QueryError::InvalidDecimal(format!("ts out of range: {ts_us}")))?;
    let ny = dt.with_timezone(&New_York).date_naive();
    let cal = XnysCalendar;
    let mut day = match cal.session_bounds(ny) {
        Some((_, close, _)) if (ts_us, sub_ns) <= (close.0, 0) => {
            return Ok(ny.num_days_from_ce() - 719_163);
        }
        Some(_) => ny + Duration::days(1),
        None => ny,
    };
    while !cal.is_session(day) {
        day += Duration::days(1);
    }
    Ok(day.num_days_from_ce() - 719_163)
}
pub fn qdp_cast_decimal_half_up_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(CastDecUdf(Signature::any(3, Volatility::Immutable)))
}
pub fn qdp_ny_trading_day_udf() -> ScalarUDF {
    ScalarUDF::new_from_impl(NyDayUdf(Signature::any(1, Volatility::Immutable)))
}
#[derive(Debug, PartialEq, Eq, Hash)]
struct CastDecUdf(Signature);
impl ScalarUDFImpl for CastDecUdf {
    fn name(&self) -> &str {
        "qdp_cast_decimal_half_up"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _: &[DT]) -> DfResult<DT> {
        plan_err!("literal precision/scale required")
    }
    fn return_field_from_args(&self, args: ReturnFieldArgs) -> DfResult<FieldRef> {
        let arg = |i: usize| -> DfResult<i64> {
            let Some(sv) = args.scalar_arguments.get(i).copied().flatten() else {
                return plan_err!("constant integer required");
            };
            match sv.cast_to(&DT::Int64)? {
                SV::Int64(Some(v)) => Ok(v),
                o => plan_err!("invalid int arg: {o}"),
            }
        };
        let p = u8::try_from(arg(1)?).map_err(|_| QueryError::InvalidDecimal("p".into()))?;
        let s = i8::try_from(arg(2)?).map_err(|_| QueryError::InvalidDecimal("s".into()))?;
        if !(1..=38).contains(&p) || s < 0 || s as u8 > p {
            return Err(QueryError::InvalidDecimal(format!("DECIMAL({p},{s})")).into());
        }
        let f = Field::new(self.name(), DT::Decimal128(p, s), true);
        Ok(Arc::new(f))
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let DT::Decimal128(p, s) = *args.return_field.data_type() else {
            return exec_err!("bad return");
        };
        let arr = args.args[0].clone().into_array(args.number_rows)?;
        let mut out =
            Decimal128Builder::with_capacity(arr.len()).with_data_type(DT::Decimal128(p, s));
        match arr.data_type() {
            DT::Null => out.append_nulls(arr.len()),
            DT::Float64 | DT::Float32 => {
                for v in cast(&arr, &DT::Float64)?.as_primitive::<Float64Type>() {
                    out.append_option(v.map(|x| cast_decimal_half_up(x, p, s)).transpose()?);
                }
            }
            DT::Int64 | DT::Int32 => {
                for v in cast(&arr, &DT::Int64)?.as_primitive::<Int64Type>() {
                    let r = v.map(|x| decimal_str_half_up(&x.to_string(), p, s));
                    out.append_option(r.transpose()?);
                }
            }
            o => return exec_err!("unsupported input: {o}"),
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}
#[derive(Debug, PartialEq, Eq, Hash)]
struct NyDayUdf(Signature);
impl ScalarUDFImpl for NyDayUdf {
    fn name(&self) -> &str {
        "qdp_ny_trading_day"
    }
    fn signature(&self) -> &Signature {
        &self.0
    }
    fn return_type(&self, _: &[DT]) -> DfResult<DT> {
        Ok(DT::Date32)
    }
    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> DfResult<ColumnarValue> {
        let mut arr = args.args[0].clone().into_array(args.number_rows)?;
        if *arr.data_type() == DT::Null {
            let mut out = Date32Builder::with_capacity(arr.len());
            out.append_nulls(arr.len());
            return Ok(ColumnarValue::Array(Arc::new(out.finish())));
        }
        let is_ns = matches!(arr.data_type(), DT::Timestamp(TimeUnit::Nanosecond, _));
        if matches!(arr.data_type(), DT::Timestamp(_, _)) && !is_ns {
            arr = cast(&arr, &DT::Timestamp(TimeUnit::Microsecond, None))?;
        } else if !is_ns && !matches!(arr.data_type(), DT::Int64) {
            return exec_err!("unsupported input: {}", arr.data_type());
        }
        let f = if is_ns { ny_ns } else { ny_trading_day };
        let mut out = Date32Builder::with_capacity(arr.len());
        for v in cast(&arr, &DT::Int64)?.as_primitive::<Int64Type>() {
            out.append_option(v.map(f).transpose()?);
        }
        Ok(ColumnarValue::Array(Arc::new(out.finish())))
    }
}
