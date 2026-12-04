//! Bounded-memory SEC `companyfacts` parser: `serde_json::Deserializer::from_reader` with
//! custom `DeserializeSeed`s drills into `facts.{ns}.{concept}.units.{unit}[]` for the six core
//! concepts only and skips every other subtree with `IgnoredAny`, so resident memory scales
//! with the target facts of one company instead of the partition size.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::io::{BufReader, Read};
use std::sync::Arc;

use arrow::array::{ArrayRef, Date32Array, Float64Array, StringArray};
use arrow::array::{RecordBatch, TimestampMicrosecondArray};
use arrow::datatypes::{DataType as DT, Field, Schema, TimeUnit};
use chrono::{NaiveDate, TimeZone};
use chrono_tz::America::New_York;
use qdp_core::TimestampUs;
use serde::Deserialize;
use serde::de::{self, DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use sha2::{Digest, Sha256};

use crate::{EtlError, normalize_cik, parse_strict_date};

/// The six `(namespace, concept)` pairs materialized into `silver.sec_fundamentals`.
pub const FACT_CONCEPTS: [(&str, &str); 6] = [
    ("dei", "EntityCommonStockSharesOutstanding"),
    ("us-gaap", "Revenues"),
    (
        "us-gaap",
        "RevenueFromContractWithCustomerExcludingAssessedTax",
    ),
    ("us-gaap", "NetIncomeLoss"),
    ("us-gaap", "Assets"),
    ("us-gaap", "StockholdersEquity"),
];

/// `(cik10, accession_number)` → acceptance time from the submissions index (later upserts win).
pub type AcceptedIndex = HashMap<(String, String), TimestampUs>;

#[derive(Debug, Clone, Copy)]
pub struct XbrlStreamConfig {
    /// Live ingestion time; becomes `available_at_us` (never back-filled to `period_end`).
    pub ingested_at: TimestampUs,
    pub batch_rows: usize,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct XbrlStats {
    pub companies: u64,
    pub companies_without_cik: u64,
    pub facts_seen: u64,
    pub duplicates: u64,
    pub rows_emitted: u64,
}

pub fn fundamentals_schema() -> Arc<Schema> {
    let ts = DT::Timestamp(TimeUnit::Microsecond, Some("UTC".into()));
    Arc::new(Schema::new(vec![
        Field::new("cik", DT::Utf8, false),
        Field::new("concept", DT::Utf8, false),
        Field::new("unit", DT::Utf8, false),
        Field::new("period_start", DT::Date32, true),
        Field::new("period_end", DT::Date32, false),
        Field::new("value", DT::Float64, false),
        Field::new("accession_number", DT::Utf8, false),
        Field::new("filed_at_us", ts.clone(), false),
        Field::new("available_at_us", ts, false),
    ]))
}

#[derive(Deserialize)]
struct Fact {
    start: Option<String>,
    end: String,
    val: f64,
    accn: String,
    filed: String,
}

struct Pending {
    ns: String,
    concept: &'static str,
    unit: String,
    fact: Fact,
}

#[derive(Default)]
struct Columns {
    cik: Vec<String>,
    concept: Vec<String>,
    unit: Vec<String>,
    start: Vec<Option<i32>>,
    end: Vec<i32>,
    value: Vec<f64>,
    accn: Vec<String>,
    filed_at: Vec<i64>,
}

type Sink<'s> = &'s mut dyn FnMut(RecordBatch) -> Result<(), EtlError>;

struct Ctx<'s> {
    cfg: XbrlStreamConfig,
    accepted: &'s AcceptedIndex,
    sink: Sink<'s>,
    seen: HashSet<[u8; 32]>,
    ciks: HashSet<String>,
    pending: Vec<Pending>,
    cols: Columns,
    stats: XbrlStats,
    failure: Option<EtlError>,
}

fn epoch_days(d: NaiveDate) -> i32 {
    (d - NaiveDate::default()).num_days() as i32
}

impl Ctx<'_> {
    fn fail<E: de::Error>(&mut self, e: EtlError) -> E {
        let msg = e.to_string();
        self.failure = Some(e);
        E::custom(msg)
    }

    fn finish_company(&mut self, cik: Option<String>) -> Result<(), EtlError> {
        let pending = std::mem::take(&mut self.pending);
        let Some(cik) = cik else {
            self.stats.companies_without_cik += 1;
            return Ok(());
        };
        // One document per CIK per partition keeps the first-wins dedup scope (and memory) to
        // a single company; a repeated CIK fails closed instead of silently diverging.
        if !self.ciks.insert(cik.clone()) {
            return Err(EtlError::Xbrl(format!(
                "CIK {cik} appears twice in one partition"
            )));
        }
        self.seen.clear();
        self.stats.companies += 1;
        for p in pending {
            let f = p.fact;
            let key = (&cik, &p.ns, p.concept, &p.unit, &f.start, &f.end, &f.accn);
            let digest: [u8; 32] = Sha256::digest(serde_json::to_vec(&key)?).into();
            if !self.seen.insert(digest) {
                self.stats.duplicates += 1;
                continue;
            }
            let filed_at = match self.accepted.get(&(cik.clone(), f.accn.clone())) {
                Some(ts) => *ts,
                None => end_of_day_ny(parse_strict_date(&f.filed)?)?,
            };
            let c = &mut self.cols;
            let start = f.start.as_deref().map(parse_strict_date).transpose()?;
            c.start.push(start.map(epoch_days));
            c.end.push(epoch_days(parse_strict_date(&f.end)?));
            c.cik.push(cik.clone());
            c.concept.push(format!("{}:{}", p.ns, p.concept));
            c.unit.push(p.unit);
            c.value.push(f.val);
            c.accn.push(f.accn);
            c.filed_at.push(filed_at.0);
            if self.cols.end.len() >= self.cfg.batch_rows {
                self.flush()?;
            }
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<(), EtlError> {
        if self.cols.end.is_empty() {
            return Ok(());
        }
        let c = std::mem::take(&mut self.cols);
        let n = c.end.len();
        // Spec §2.2: `available_at = max(filed_at, ingested_at)`, so a same-day P1a-5m row waits.
        let ingested = self.cfg.ingested_at.0;
        let available: Vec<i64> = c.filed_at.iter().map(|f| (*f).max(ingested)).collect();
        let ts = |v: Vec<i64>| -> ArrayRef {
            Arc::new(TimestampMicrosecondArray::from(v).with_timezone("UTC"))
        };
        let cols: Vec<ArrayRef> = vec![
            Arc::new(StringArray::from(c.cik)),
            Arc::new(StringArray::from(c.concept)),
            Arc::new(StringArray::from(c.unit)),
            Arc::new(Date32Array::from(c.start)),
            Arc::new(Date32Array::from(c.end)),
            Arc::new(Float64Array::from(c.value)),
            Arc::new(StringArray::from(c.accn)),
            ts(c.filed_at),
            ts(available),
        ];
        let batch = RecordBatch::try_new(fundamentals_schema(), cols)?;
        self.stats.rows_emitted += n as u64;
        (self.sink)(batch)
    }
}

/// P1a-5m: without an indexed acceptance time the filing is known at 23:59:59 New York time.
fn end_of_day_ny(d: NaiveDate) -> Result<TimestampUs, EtlError> {
    d.and_hms_opt(23, 59, 59)
        .and_then(|t| New_York.from_local_datetime(&t).single())
        .map(|t| TimestampUs(t.timestamp_micros()))
        .ok_or_else(|| EtlError::InvalidDate(d.to_string()))
}

/// Streams a partition (a JSON array of `companyfacts` documents) and hands
/// `RecordBatch`es of at most `batch_rows` rows to `sink`. Duplicate keys
/// `(cik, ns, concept, unit, start, end, accn)` keep the first occurrence.
pub fn stream_companyfacts_partition<R: Read>(
    reader: R,
    cfg: XbrlStreamConfig,
    accepted: &AcceptedIndex,
    sink: &mut dyn FnMut(RecordBatch) -> Result<(), EtlError>,
) -> Result<XbrlStats, EtlError> {
    let mut ctx = Ctx {
        cfg,
        accepted,
        sink,
        seen: HashSet::new(),
        ciks: HashSet::new(),
        pending: Vec::new(),
        cols: Columns::default(),
        stats: XbrlStats::default(),
        failure: None,
    };
    let mut de = serde_json::Deserializer::from_reader(BufReader::with_capacity(1 << 16, reader));
    let res = Seed(&mut ctx, Level::Partition)
        .deserialize(&mut de)
        .and_then(|()| de.end());
    if let Some(e) = ctx.failure.take() {
        return Err(e);
    }
    res?;
    ctx.flush()?;
    Ok(ctx.stats)
}

/// Position in the `companyfacts` tree; anything off the target path is `IgnoredAny`.
enum Level {
    Partition,
    Company,
    Facts,
    Ns(String),
    Concept(String, &'static str),
    Units(String, &'static str),
    FactList(String, &'static str, String),
}

struct Seed<'c, 's>(&'c mut Ctx<'s>, Level);

impl<'de> DeserializeSeed<'de> for Seed<'_, '_> {
    type Value = ();
    fn deserialize<D: Deserializer<'de>>(self, d: D) -> Result<(), D::Error> {
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Seed<'_, '_> {
    type Value = ();
    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("SEC companyfacts JSON")
    }

    fn visit_unit<E: de::Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<(), A::Error> {
        match self.1 {
            Level::Partition => {
                while seq
                    .next_element_seed(Seed(&mut *self.0, Level::Company))?
                    .is_some()
                {}
            }
            Level::FactList(ns, concept, unit) => {
                while let Some(fact) = seq.next_element::<Fact>()? {
                    self.0.stats.facts_seen += 1;
                    let (ns, unit) = (ns.clone(), unit.clone());
                    self.0.pending.push(Pending {
                        ns,
                        concept,
                        unit,
                        fact,
                    });
                }
            }
            _ => return Err(de::Error::invalid_type(de::Unexpected::Seq, &self)),
        }
        Ok(())
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<(), A::Error> {
        let mut cik = None;
        while let Some(key) = map.next_key::<String>()? {
            let next = match (&self.1, key.as_str()) {
                (Level::Company, "cik") => {
                    let raw = match map.next_value::<serde_json::Value>()? {
                        serde_json::Value::String(s) => s,
                        serde_json::Value::Null => continue,
                        v => v.to_string(),
                    };
                    cik = Some(normalize_cik(&raw).map_err(|e| self.0.fail::<A::Error>(e))?);
                    continue;
                }
                (Level::Company, "facts") => Some(Level::Facts),
                (Level::Facts, _) => Some(Level::Ns(key.clone())),
                (Level::Ns(ns), concept) => FACT_CONCEPTS
                    .iter()
                    .find(|(n, c)| n == ns && *c == concept)
                    .map(|(_, c)| Level::Concept(ns.clone(), c)),
                (Level::Concept(ns, c), "units") => Some(Level::Units(ns.clone(), c)),
                (Level::Units(ns, c), _) => Some(Level::FactList(ns.clone(), c, key.clone())),
                _ => None,
            };
            match next {
                Some(level) => map.next_value_seed(Seed(&mut *self.0, level))?,
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        match self.1 {
            Level::Company => self.0.finish_company(cik).map_err(|e| self.0.fail(e)),
            _ => Ok(()),
        }
    }
}
