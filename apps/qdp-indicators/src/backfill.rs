//! Per-instrument parallel backfill over the same `update` fold that live runs use.

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Array, Int64Builder, StringBuilder,
    TimestampMicrosecondArray,
};
use arrow::datatypes::{DataType, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;
use qdp_core::{ClosedBar, InstrumentId, TimestampUs};
use rayon::prelude::*;

use crate::ctx::CtxProvider;
use crate::kernel::{DynIndicator, IndicatorError};
use crate::value::{FieldKind, FieldValue, IndicatorOutput, IndicatorSpecMeta};

/// One bar's features, keyed by the bar's instrument and `open_time`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FeatureRow {
    pub instrument_id: InstrumentId,
    pub open_time: TimestampUs,
    pub output: IndicatorOutput,
}

/// Backfill result: rows ordered by `(instrument_id, open_time)` and each instrument's latest
/// checkpoint (instruments with a checkpoint but no new bars keep their input checkpoint).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct BackfillOutput {
    pub rows: Vec<FeatureRow>,
    pub checkpoints: BTreeMap<InstrumentId, Vec<u8>>,
}

/// Groups bars by instrument, orders each group by `open_time` and folds groups in parallel.
pub struct BackfillRunner<'a> {
    indicator: &'a dyn DynIndicator,
    ctx: &'a dyn CtxProvider,
}

type Group<'b> = (InstrumentId, Vec<&'b ClosedBar>);

impl<'a> BackfillRunner<'a> {
    pub fn new(indicator: &'a dyn DynIndicator, ctx: &'a dyn CtxProvider) -> Self {
        Self { indicator, ctx }
    }

    /// Rayon-parallel across instruments; byte-identical to [`Self::run_sequential`].
    pub fn run(
        &self,
        bars: &[ClosedBar],
        checkpoints: &BTreeMap<InstrumentId, Vec<u8>>,
    ) -> Result<BackfillOutput, IndicatorError> {
        let groups = group(bars)?;
        let folded = groups
            .par_iter()
            .map(|(id, bars)| self.fold(*id, bars, checkpoints.get(id)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(assemble(folded, checkpoints))
    }

    /// Single-threaded reference path over the same grouping and fold.
    pub fn run_sequential(
        &self,
        bars: &[ClosedBar],
        checkpoints: &BTreeMap<InstrumentId, Vec<u8>>,
    ) -> Result<BackfillOutput, IndicatorError> {
        let groups = group(bars)?;
        let folded = groups
            .iter()
            .map(|(id, bars)| self.fold(*id, bars, checkpoints.get(id)))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(assemble(folded, checkpoints))
    }

    fn fold(
        &self,
        id: InstrumentId,
        bars: &[&ClosedBar],
        checkpoint: Option<&Vec<u8>>,
    ) -> Result<(InstrumentId, Vec<FeatureRow>, Vec<u8>), IndicatorError> {
        let mut state = match checkpoint {
            Some(bytes) => self.indicator.load_state(bytes)?,
            None => self.indicator.init_state(),
        };
        let mut rows = Vec::with_capacity(bars.len());
        for bar in bars {
            let ctx = self.ctx.ctx_for(bar);
            let output = self.indicator.update(&mut state, bar, ctx.as_ref())?;
            let open_time = bar.open_time;
            rows.push(FeatureRow {
                instrument_id: id,
                open_time,
                output,
            });
        }
        Ok((id, rows, self.indicator.dump_state(&state)?))
    }
}

/// Stable-sorts each instrument's bars by `open_time` and rejects repeated `open_time`s.
fn group(bars: &[ClosedBar]) -> Result<Vec<Group<'_>>, IndicatorError> {
    let mut by_id: BTreeMap<InstrumentId, Vec<&ClosedBar>> = BTreeMap::new();
    for bar in bars {
        by_id.entry(bar.instrument_id).or_default().push(bar);
    }
    let mut groups = Vec::with_capacity(by_id.len());
    for (id, mut group) in by_id {
        group.sort_by_key(|b| b.open_time);
        if let Some(w) = group.windows(2).find(|w| w[0].open_time == w[1].open_time) {
            let open_time = w[1].open_time;
            return Err(IndicatorError::NonMonotonicBars {
                instrument: id,
                open_time,
            });
        }
        groups.push((id, group));
    }
    Ok(groups)
}

fn assemble(
    folded: Vec<(InstrumentId, Vec<FeatureRow>, Vec<u8>)>,
    input: &BTreeMap<InstrumentId, Vec<u8>>,
) -> BackfillOutput {
    let mut out = BackfillOutput {
        rows: Vec::new(),
        checkpoints: input.clone(),
    };
    for (id, rows, checkpoint) in folded {
        out.rows.extend(rows);
        out.checkpoints.insert(id, checkpoint);
    }
    out
}

impl BackfillOutput {
    /// Arrow export: `instrument_id`, `open_time` (UTC microseconds), then one nullable column per
    /// declared output field in name order. Undeclared fields or kind mismatches are errors.
    pub fn to_record_batch(&self, spec: &IndicatorSpecMeta) -> Result<RecordBatch, IndicatorError> {
        let outputs = spec.outputs();
        for row in &self.rows {
            for (name, value) in &row.output.fields {
                if !outputs.get(name).is_some_and(|k| k.admits(value)) {
                    let field = name.clone();
                    return Err(IndicatorError::OutputKindMismatch { field });
                }
            }
        }
        let ids = self.rows.iter().map(|r| r.instrument_id.as_i64());
        let times = self.rows.iter().map(|r| r.open_time.as_micros());
        let mut fields = vec![
            Field::new("instrument_id", DataType::Int64, false),
            Field::new(
                "open_time",
                DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                false,
            ),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from_iter_values(ids)),
            Arc::new(TimestampMicrosecondArray::from_iter_values(times).with_timezone("UTC")),
        ];
        for (name, kind) in outputs {
            let values = self.rows.iter().map(|r| r.output.get(name));
            let (data_type, column) = column(*kind, values);
            fields.push(Field::new(name, data_type, true));
            columns.push(column);
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)
            .map_err(|e| IndicatorError::Arrow(e.to_string()))
    }
}

fn column<'v>(
    kind: FieldKind,
    values: impl Iterator<Item = Option<&'v FieldValue>>,
) -> (DataType, ArrayRef) {
    match kind {
        FieldKind::F64 => {
            let mut b = Float64Builder::new();
            values.for_each(|v| b.append_option(v.and_then(FieldValue::as_f64)));
            (DataType::Float64, Arc::new(b.finish()))
        }
        FieldKind::I64 => {
            let mut b = Int64Builder::new();
            for v in values {
                b.append_option(match v {
                    Some(FieldValue::I64(x)) => Some(*x),
                    _ => None,
                });
            }
            (DataType::Int64, Arc::new(b.finish()))
        }
        FieldKind::Bool => {
            let mut b = BooleanBuilder::new();
            for v in values {
                b.append_option(match v {
                    Some(FieldValue::Bool(x)) => Some(*x),
                    _ => None,
                });
            }
            (DataType::Boolean, Arc::new(b.finish()))
        }
        FieldKind::Tag => {
            let mut b = StringBuilder::new();
            for v in values {
                b.append_option(match v {
                    Some(FieldValue::Tag(x)) => Some(x.as_str()),
                    _ => None,
                });
            }
            (DataType::Utf8, Arc::new(b.finish()))
        }
    }
}
