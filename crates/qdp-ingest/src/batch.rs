//! Apache Arrow `RecordBatch` builders for bitemporal sealed bars and revision replays.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
    UInt64Array,
};
use arrow::datatypes::{DataType as DT, Field, Schema, TimeUnit};
use arrow::record_batch::RecordBatch;

use crate::{IngestError, RevisionRecord, SealedBarRecord};

pub fn sealed_bar_arrow_schema() -> Arc<Schema> {
    let ts = DT::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    let mut fields = Vec::with_capacity(19);
    for n in ["source", "venue", "symbol", "interval_code"] {
        fields.push(Field::new(n, DT::Utf8, false));
    }
    fields.push(Field::new("instrument_id", DT::Int64, false));
    for n in ["event_time_us", "close_time_us", "available_at_us"] {
        fields.push(Field::new(n, ts.clone(), false));
    }
    for n in ["open", "high", "low", "close", "volume"] {
        fields.push(Field::new(n, DT::Float64, false));
    }
    for n in ["turnover", "mark_close", "funding_rate"] {
        fields.push(Field::new(n, DT::Float64, true));
    }
    fields.push(Field::new("revision_seq", DT::UInt64, false));
    fields.push(Field::new("is_revision", DT::Boolean, false));
    fields.push(Field::new("content_sha256", DT::Utf8, false));
    Arc::new(Schema::new(fields))
}

pub fn sealed_bars_to_record_batch(bars: &[SealedBarRecord]) -> Result<RecordBatch, IngestError> {
    encode_rows(bars, false)
}

pub fn revisions_to_record_batch(revs: &[RevisionRecord]) -> Result<RecordBatch, IngestError> {
    let rows: Vec<SealedBarRecord> = revs
        .iter()
        .map(|r| SealedBarRecord {
            key: r.key.clone(),
            bar: r.new_bar,
            revision_seq: r.revision_seq,
            content_sha256: r.new_content_sha256.clone(),
        })
        .collect();
    encode_rows(&rows, true)
}

fn encode_rows(rows: &[SealedBarRecord], force_rev: bool) -> Result<RecordBatch, IngestError> {
    let ts = |f: fn(&SealedBarRecord) -> i64| -> ArrayRef {
        Arc::new(
            TimestampMicrosecondArray::from_iter_values(rows.iter().map(f)).with_timezone("UTC"),
        )
    };
    let s = |f: fn(&SealedBarRecord) -> &str| -> ArrayRef {
        Arc::new(StringArray::from_iter_values(rows.iter().map(f)))
    };
    let fl = |f: fn(&SealedBarRecord) -> f64| -> ArrayRef {
        Arc::new(Float64Array::from_iter_values(rows.iter().map(f)))
    };
    let opt = |f: fn(&SealedBarRecord) -> Option<f64>| -> ArrayRef {
        Arc::new(Float64Array::from_iter(rows.iter().map(f)))
    };
    let cols: Vec<ArrayRef> = vec![
        s(|r| &r.key.source),
        s(|r| &r.key.venue),
        s(|r| &r.key.symbol),
        s(|r| r.key.interval.as_str()),
        Arc::new(Int64Array::from_iter_values(
            rows.iter().map(|r| r.bar.instrument_id.0),
        )),
        ts(|r| r.bar.open_time.0),
        ts(|r| r.bar.close_time.0),
        ts(|r| r.bar.available_at.0),
        fl(|r| r.bar.open),
        fl(|r| r.bar.high),
        fl(|r| r.bar.low),
        fl(|r| r.bar.close),
        fl(|r| r.bar.volume),
        opt(|r| r.bar.turnover),
        opt(|r| r.bar.mark_close),
        opt(|r| r.bar.funding_rate),
        Arc::new(UInt64Array::from_iter_values(
            rows.iter().map(|r| r.revision_seq),
        )),
        Arc::new(BooleanArray::from_iter(
            rows.iter().map(|r| Some(force_rev || r.revision_seq > 0)),
        )),
        s(|r| &r.content_sha256),
    ];
    Ok(RecordBatch::try_new(sealed_bar_arrow_schema(), cols)?)
}
