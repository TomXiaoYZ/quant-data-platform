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
    let f = |n, dt, nul| Field::new(n, dt, nul);
    Arc::new(Schema::new(vec![
        f("source", DT::Utf8, false),
        f("venue", DT::Utf8, false),
        f("symbol", DT::Utf8, false),
        f("interval_code", DT::Utf8, false),
        f("instrument_id", DT::Int64, false),
        f("event_time_us", ts.clone(), false),
        f("close_time_us", ts.clone(), false),
        f("available_at_us", ts, false),
        f("open", DT::Float64, false),
        f("high", DT::Float64, false),
        f("low", DT::Float64, false),
        f("close", DT::Float64, false),
        f("volume", DT::Float64, false),
        f("turnover", DT::Float64, true),
        f("mark_close", DT::Float64, true),
        f("funding_rate", DT::Float64, true),
        f("revision_seq", DT::UInt64, false),
        f("is_revision", DT::Boolean, false),
        f("content_sha256", DT::Utf8, false),
    ]))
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
        let v: Vec<i64> = rows.iter().map(f).collect();
        Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC"))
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
    let inst = Int64Array::from_iter_values(rows.iter().map(|r| r.bar.instrument_id.0));
    let rseq = UInt64Array::from_iter_values(rows.iter().map(|r| r.revision_seq));
    let rev = BooleanArray::from_iter(rows.iter().map(|r| Some(force_rev || r.revision_seq > 0)));
    let cols: Vec<ArrayRef> = vec![
        s(|r| &r.key.source),
        s(|r| &r.key.venue),
        s(|r| &r.key.symbol),
        s(|r| r.key.interval.as_str()),
        Arc::new(inst),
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
        Arc::new(rseq),
        Arc::new(rev),
        s(|r| &r.content_sha256),
    ];
    Ok(RecordBatch::try_new(sealed_bar_arrow_schema(), cols)?)
}
