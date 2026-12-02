//! Iceberg v2 3-level predicate pruning & Appendix D single-value binary decoding.

use std::cmp::Ordering;
use std::collections::HashMap;

use chrono::{Datelike, NaiveDate};
use datafusion::common::ScalarValue as SV;
use datafusion::logical_expr::{Cast, Expr, Operator as Op, TryCast};
use iceberg::spec::{
    DataFile, Datum, Literal, ManifestFile, PartitionSpec, PrimitiveLiteral as PL,
    PrimitiveType as PT, Schema, Transform as Tr, Type,
};

type BMap = HashMap<String, Bounds>;
struct Bounds(Option<SV>, Option<SV>, bool, bool, Tr);

/// Decodes Iceberg v2 Appendix D binary single-value serialization into a [`SV`].
pub fn decode_single_value(bytes: &[u8], ty: &PT) -> Option<SV> {
    let d = Datum::try_from_bytes(bytes, ty.clone()).ok()?;
    prim_to_sv(Some(d.data_type()), d.literal())
}

fn prim_to_sv(ty: Option<&PT>, lit: &PL) -> Option<SV> {
    Some(match (ty, lit) {
        (_, PL::Boolean(b)) => SV::Boolean(Some(*b)),
        (Some(PT::Date), PL::Int(v)) => SV::Date32(Some(*v)),
        (_, PL::Int(v)) => SV::Int32(Some(*v)),
        (Some(PT::Timestamp), PL::Long(v)) => SV::TimestampMicrosecond(Some(*v), None),
        (Some(PT::Timestamptz), PL::Long(v)) => {
            SV::TimestampMicrosecond(Some(*v), Some("+00:00".into()))
        }
        (_, PL::Long(v)) => SV::Int64(Some(*v)),
        (_, PL::Float(v)) => SV::Float32(Some(v.0)),
        (_, PL::Double(v)) => SV::Float64(Some(v.0)),
        (_, PL::String(s)) => SV::Utf8(Some(s.clone())),
        (
            Some(PT::Decimal {
                precision: p,
                scale: s,
            }),
            PL::Int128(v),
        ) => SV::Decimal128(Some(*v), u8::try_from(*p).ok()?, i8::try_from(*s).ok()?),
        (_, PL::Int128(v)) => SV::Decimal128(Some(*v), 38, 0),
        _ => return None,
    })
}

/// Level 1 pruning against Manifest-List `field 507` partition summaries.
pub fn manifest_may_match(
    mf: &ManifestFile,
    spec: &PartitionSpec,
    s: &Schema,
    fs: &[Expr],
) -> bool {
    let Some(sums) = &mf.partitions else {
        return true;
    };
    if fs.is_empty() || sums.len() != spec.fields().len() {
        return true;
    }
    let mut map = HashMap::new();
    for (pf, sum) in spec.fields().iter().zip(sums) {
        let Some(src) = s.field_by_id(pf.source_id) else {
            continue;
        };
        let Ok(Type::Primitive(pt)) = pf.transform.result_type(&src.field_type) else {
            continue;
        };
        let lo = sum
            .lower_bound
            .as_deref()
            .and_then(|b| decode_single_value(b, &pt));
        let hi = sum
            .upper_bound
            .as_deref()
            .and_then(|b| decode_single_value(b, &pt));
        let no_b = sum.lower_bound.is_none() && sum.upper_bound.is_none();
        let all_n = sum.contains_null && no_b && sum.contains_nan != Some(true);
        map.insert(
            src.name.clone(),
            Bounds(lo, hi, sum.contains_null, all_n, pf.transform),
        );
    }
    fs.iter().all(|f| eval_expr(f, &map))
}

/// Level 2 pruning against Manifest Entry partition values and `DataFile` column statistics.
pub fn data_file_may_match(
    df: &DataFile,
    spec: Option<&PartitionSpec>,
    s: &Schema,
    fs: &[Expr],
) -> bool {
    if fs.is_empty() {
        return true;
    }
    let mut map = HashMap::new();
    let stat = |m: &HashMap<i32, Datum>, id| {
        m.get(&id)
            .and_then(|d| prim_to_sv(Some(d.data_type()), d.literal()))
    };
    for f in s.as_struct().fields() {
        let (lo, hi) = (stat(df.lower_bounds(), f.id), stat(df.upper_bounds(), f.id));
        let ns = df.null_value_counts().get(&f.id).copied();
        let vs = df
            .value_counts()
            .get(&f.id)
            .copied()
            .unwrap_or(df.record_count());
        let all_n = ns.is_some_and(|n| vs > 0 && n >= vs);
        if lo.is_some() || hi.is_some() || ns.is_some() {
            let b = Bounds(lo, hi, ns.is_none_or(|n| n > 0), all_n, Tr::Identity);
            map.insert(f.name.clone(), b);
        }
    }
    for (pf, pv) in spec
        .into_iter()
        .flat_map(|sp| sp.fields().iter().zip(df.partition().fields()))
    {
        let Some(src) = s.field_by_id(pf.source_id) else {
            continue;
        };
        let pt = match pf.transform.result_type(&src.field_type).ok() {
            Some(Type::Primitive(p)) => Some(p),
            _ => None,
        };
        let v = pv.as_ref().and_then(|l| match l {
            Literal::Primitive(p) => prim_to_sv(pt.as_ref(), p),
            _ => None,
        });
        if matches!(pf.transform, Tr::Identity) || !map.contains_key(&src.name) {
            let b = Bounds(v.clone(), v, pv.is_none(), pv.is_none(), pf.transform);
            map.insert(src.name.clone(), b);
        }
    }
    fs.iter().all(|f| eval_expr(f, &map))
}

fn col_of(e: &Expr) -> Option<&str> {
    match e {
        Expr::Column(c) => Some(c.name()),
        _ => None,
    }
}

fn lit_of(e: &Expr) -> Option<SV> {
    match e {
        Expr::Literal(v, _) => Some(v.clone()),
        Expr::Cast(Cast { expr, field }) | Expr::TryCast(TryCast { expr, field }) => {
            lit_of(expr)?.cast_to(field.data_type()).ok()
        }
        _ => None,
    }
}

fn eval_expr(e: &Expr, m: &BMap) -> bool {
    match e {
        Expr::BinaryExpr(b) if b.op == Op::And => eval_expr(&b.left, m) && eval_expr(&b.right, m),
        Expr::BinaryExpr(b) if b.op == Op::Or => eval_expr(&b.left, m) || eval_expr(&b.right, m),
        Expr::BinaryExpr(b) => match (
            col_of(&b.left),
            lit_of(&b.right),
            lit_of(&b.left),
            col_of(&b.right),
        ) {
            (Some(c), Some(l), _, _) => eval_cmp(c, b.op, &l, m),
            (_, _, Some(l), Some(c)) => {
                let r = match b.op {
                    Op::Lt => Op::Gt,
                    Op::LtEq => Op::GtEq,
                    Op::Gt => Op::Lt,
                    Op::GtEq => Op::LtEq,
                    o => o,
                };
                eval_cmp(c, r, &l, m)
            }
            _ => true,
        },
        Expr::Between(b) if !b.negated => {
            match (col_of(&b.expr), lit_of(&b.low), lit_of(&b.high)) {
                (Some(c), Some(lo), Some(hi)) => {
                    eval_cmp(c, Op::GtEq, &lo, m) && eval_cmp(c, Op::LtEq, &hi, m)
                }
                _ => true,
            }
        }
        Expr::InList(i) if !i.negated && !i.list.is_empty() => col_of(&i.expr).is_none_or(|c| {
            i.list
                .iter()
                .any(|x| lit_of(x).is_none_or(|l| eval_cmp(c, Op::Eq, &l, m)))
        }),
        Expr::IsNull(x) => col_of(x).and_then(|c| m.get(c)).is_none_or(|b| b.2),
        Expr::IsNotNull(x) => col_of(x).and_then(|c| m.get(c)).is_none_or(|b| !b.3),
        _ => true,
    }
}

fn eval_cmp(col: &str, op: Op, raw: &SV, map: &BMap) -> bool {
    let Some(b) = map.get(col) else { return true };
    if raw.is_null() || b.3 {
        return false;
    }
    let Some(lit) = project_lit(raw, b.4) else {
        return true;
    };
    let (op, rel) = match b.4 {
        Tr::Identity => (op, false),
        Tr::Year | Tr::Month | Tr::Day | Tr::Truncate(_) => match op {
            Op::Lt => (Op::LtEq, true),
            Op::Gt => (Op::GtEq, true),
            Op::NotEq => return true,
            o => (o, false),
        },
        _ => return true,
    };
    let clo = b.0.as_ref().and_then(|lo| cmp_sv(&lit, lo));
    let chi = b.1.as_ref().and_then(|hi| cmp_sv(&lit, hi));
    match op {
        Op::Eq => clo != Some(Ordering::Less) && chi != Some(Ordering::Greater),
        Op::NotEq if !rel => {
            !(clo == Some(Ordering::Equal) && chi == Some(Ordering::Equal) && !b.2)
        }
        Op::Lt => clo.is_none_or(|c| c == Ordering::Greater),
        Op::LtEq => clo != Some(Ordering::Less),
        Op::Gt => chi.is_none_or(|c| c == Ordering::Less),
        Op::GtEq => chi != Some(Ordering::Greater),
        _ => true,
    }
}

fn project_lit(lit: &SV, t: Tr) -> Option<SV> {
    let days = || match lit {
        SV::Date32(Some(d)) => Some(*d),
        SV::TimestampMicrosecond(Some(u), _) => Some(u.div_euclid(86_400_000_000) as i32),
        _ => None,
    };
    let date = || NaiveDate::from_num_days_from_ce_opt(days()? + 719_163);
    match t {
        Tr::Identity => Some(lit.clone()),
        Tr::Day => days().map(|d| SV::Date32(Some(d))),
        Tr::Year => date().map(|d| SV::Int32(Some(d.year() - 1970))),
        Tr::Month => date().map(|d| SV::Int32(Some((d.year() - 1970) * 12 + d.month0() as i32))),
        Tr::Truncate(w) => match lit {
            SV::Utf8(Some(s)) | SV::Utf8View(Some(s)) => {
                Some(SV::Utf8(Some(s.chars().take(w as usize).collect())))
            }
            _ => None,
        },
        _ => None,
    }
}

fn cmp_sv(a: &SV, b: &SV) -> Option<Ordering> {
    let norm = |v: &SV| match v {
        SV::Int32(Some(x)) => SV::Int64(Some(i64::from(*x))),
        SV::Float32(Some(x)) => SV::Float64(Some(f64::from(*x))),
        SV::Utf8View(Some(s)) | SV::LargeUtf8(Some(s)) => SV::Utf8(Some(s.clone())),
        o => o.clone(),
    };
    match (norm(a), norm(b)) {
        (SV::TimestampMicrosecond(Some(x), t1), SV::TimestampMicrosecond(Some(y), t2))
            if t1 == t2 =>
        {
            Some(x.cmp(&y))
        }
        (SV::Decimal128(Some(x), _, sx), SV::Decimal128(Some(y), _, sy)) => {
            let sc = |v: i128, d: i8| v.checked_mul(10i128.checked_pow(d as u32)?);
            match sx.cmp(&sy) {
                Ordering::Equal => Some(x.cmp(&y)),
                Ordering::Less => Some(sc(x, sy - sx)?.cmp(&y)),
                Ordering::Greater => Some(x.cmp(&sc(y, sx - sy)?)),
            }
        }
        (na, nb) if na.data_type() == nb.data_type() => na.partial_cmp(&nb),
        _ => None,
    }
}
