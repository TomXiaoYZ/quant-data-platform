//! Trino-equivalent `CAST(double AS decimal(p, s))`: Java `BigDecimal.valueOf(double)`
//! (the shortest round-trip decimal string, produced here by `ryu`) followed by an exact
//! decimal `HALF_UP` at `scale`. Never `(v * 10^s).round()` (binary drift at `x.xxxxxx5`)
//! nor `rust_decimal` banker's rounding.

use crate::EtlError;

pub fn trino_double_to_decimal(value: f64, precision: u8, scale: i8) -> Result<i128, EtlError> {
    let overflow = || EtlError::DecimalOverflow {
        value,
        precision,
        scale,
    };
    if !value.is_finite()
        || !(1..=38).contains(&precision)
        || !(0..=precision as i8).contains(&scale)
    {
        return Err(overflow());
    }
    let mut buf = ryu::Buffer::new();
    let text = buf.format_finite(value);
    let (neg, body) = text.strip_prefix('-').map_or((false, text), |b| (true, b));
    let (mantissa, exp) = match body.split_once('e') {
        Some((m, e)) => (m, e.parse::<i32>().map_err(|_| overflow())?),
        None => (body, 0),
    };
    let (int, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let digits: u128 = format!("{int}{frac}").parse().map_err(|_| overflow())?;
    // value = digits * 10^(exp - |frac|); unscaled = value * 10^scale.
    let shift = exp - frac.len() as i32 + i32::from(scale);
    let unscaled = if shift >= 0 {
        10u128
            .checked_pow(shift.unsigned_abs())
            .and_then(|p| digits.checked_mul(p))
            .ok_or_else(overflow)?
    } else if shift < -38 {
        0
    } else {
        let p = 10u128.pow(shift.unsigned_abs());
        digits / p + u128::from((digits % p) * 2 >= p)
    };
    if unscaled >= 10u128.pow(u32::from(precision)) {
        return Err(overflow());
    }
    let v = unscaled as i128;
    Ok(if neg { -v } else { v })
}

/// Plain decimal text of an unscaled `Decimal128` value (`-1234, 2` → `-12.34`).
pub fn format_decimal(unscaled: i128, scale: u32) -> String {
    let p = 10u128.pow(scale);
    let (mag, sign) = (unscaled.unsigned_abs(), if unscaled < 0 { "-" } else { "" });
    match scale {
        0 => format!("{sign}{mag}"),
        _ => format!("{sign}{}.{:0w$}", mag / p, mag % p, w = scale as usize),
    }
}
