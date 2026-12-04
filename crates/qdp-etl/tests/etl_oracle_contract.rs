//! Oracle contract tests for the qdp-etl batch kernels.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::io::Read;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use arrow::array::{Array, AsArray, RecordBatch};
use arrow::datatypes::{DataType, Float64Type, TimestampMicrosecondType};
use chrono::NaiveDate;
use peak_alloc::PeakAlloc;
use qdp_core::{InstrumentId, TimestampUs, TradingCalendar, XnysCalendar};
use qdp_etl::{
    AcceptedIndex, ActionClass, ActionType, AssetSnapshot, CorporateAction, DailyBar, EtlError,
    GoldRow, InstrumentKind, InstrumentVersion, RawAction, Scd2Builder, SecRow, SecVersionTable,
    SymbolContinuity, XbrlStreamConfig, adjustment_factor, build_equity_daily_adj, format_decimal,
    gold_rows_to_record_batch, invariant_hashes, normalize_actions, parse_strict_date,
    py_json_dumps, resolve_action_instruments, rle_compress, sha256_hex,
    stream_companyfacts_partition, synthetic_instrument_id, trino_double_to_decimal, utc_key,
    verify_invariants,
};

#[global_allocator]
static PEAK: PeakAlloc = PeakAlloc;

const TWO_GIB: u64 = 2 * 1024 * 1024 * 1024;
const MIB: usize = 1024 * 1024;
const FACTS_PER_CONCEPT: u64 = 64;
const TARGETS: [&str; 6] = [
    "EntityCommonStockSharesOutstanding",
    "Revenues",
    "RevenueFromContractWithCustomerExcludingAssessedTax",
    "NetIncomeLoss",
    "Assets",
    "StockholdersEquity",
];

/// Streams an endless-looking `companyfacts` partition (`[doc, doc, ...]`) of at least
/// `target` bytes without touching disk: ~4 MiB of non-target concepts per company plus the
/// six core concepts (one duplicate fact each, and an `ifrs-full:Revenues` decoy).
struct XbrlFirehose {
    target: u64,
    emitted: u64,
    companies: u64,
    noise: Vec<u8>,
    buf: Vec<u8>,
    pos: usize,
    done: bool,
}

impl XbrlFirehose {
    fn new(target: u64) -> Self {
        let mut noise = Vec::with_capacity(4 * MIB + 4096);
        let mut i = 0u64;
        while noise.len() < 4 * MIB {
            let facts: Vec<String> = (0..24)
                .map(|j| format!(r#"{{"start":"2023-01-01","end":"2023-12-31","val":{},"accn":"0000000000-24-{j:06}","fy":2024,"fp":"FY","form":"10-K","filed":"2024-02-01","frame":"CY2023"}}"#, i * 31 + j))
                .collect();
            noise.extend_from_slice(format!(r#""NoiseConcept{i}":{{"label":"Noise {i}","description":"{}","units":{{"USD":[{}]}}}},"#, "x".repeat(512), facts.join(",")).as_bytes());
            i += 1;
        }
        let (emitted, companies, buf, pos, done) = (0, 0, b"[".to_vec(), 0, false);
        Self {
            target,
            emitted,
            companies,
            noise,
            buf,
            pos,
            done,
        }
    }

    fn render_company(&mut self) {
        let n = self.companies;
        self.companies += 1;
        self.buf.clear();
        if n > 0 {
            self.buf.push(b',');
        }
        let cik = 1000 + n;
        let concept = |k: usize| {
            let (name, unit) = (TARGETS[k], if k == 0 { "shares" } else { "USD" });
            let mut facts: Vec<String> = (0..FACTS_PER_CONCEPT)
                .map(|j| format!(r#"{{"start":"2023-01-01","end":"{}-12-31","val":{},"accn":"0000{cik:06}-24-{j:06}","fy":2024,"fp":"Q{}","form":"10-Q","filed":"2024-05-01"}}"#, 1960 + j, cik * 1000 + k as u64 * 100 + j, j % 4 + 1))
                .collect();
            facts.push(facts[0].clone());
            format!(
                r#""{name}":{{"label":"{name}","units":{{"{unit}":[{}]}}}}"#,
                facts.join(",")
            )
        };
        let us_gaap: Vec<String> = (1..6).map(concept).collect();
        self.buf.extend_from_slice(format!(r#"{{"cik":{cik},"entityName":"Synthetic Co {n}","facts":{{"dei":{{{}}},"ifrs-full":{{"Revenues":{{"units":{{"USD":[{{"end":"2024-01-31","val":1,"accn":"x","filed":"2024-02-01"}}]}}}}}},"us-gaap":{{"#, concept(0)).as_bytes());
        self.buf.extend_from_slice(&self.noise);
        self.buf
            .extend_from_slice(format!("{}}}}}}}", us_gaap.join(",")).as_bytes());
    }
}

impl Read for XbrlFirehose {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        if self.pos == self.buf.len() {
            if self.done {
                return Ok(0);
            }
            self.pos = 0;
            if self.emitted >= self.target {
                self.buf = b"]".to_vec();
                self.done = true;
            } else {
                self.render_company();
            }
        }
        let n = out.len().min(self.buf.len() - self.pos);
        out[..n].copy_from_slice(&self.buf[self.pos..self.pos + n]);
        self.pos += n;
        self.emitted += n as u64;
        Ok(n)
    }
}

fn rss_bytes() -> usize {
    memory_stats::memory_stats().map_or(0, |m| m.physical_mem)
}

fn column<'a, T: arrow::datatypes::ArrowPrimitiveType>(
    b: &'a RecordBatch,
    n: &str,
) -> &'a [T::Native] {
    b.column_by_name(n)
        .expect("column")
        .as_primitive::<T>()
        .values()
}

#[test]
fn streaming_xbrl_parser_processes_2gb_partition_under_512_mib_rss() {
    let (ingested_at, accepted_ts) = (1_733_230_000_000_000, 1_714_570_000_000_000);
    let key = ("0000001000".to_owned(), "0000001000-24-000003".to_owned());
    let accepted = AcceptedIndex::from([(key, TimestampUs(accepted_ts))]);
    // 2024-05-01 23:59:59 America/New_York (EDT) == 2024-05-02T03:59:59Z.
    let fallback_ts = 1_714_622_399_000_000;

    // Same-day daytime fetch without an acceptance entry: availability is lifted to the
    // 23:59:59 ET fallback filing time; a `"cik": null` archive page is skipped.
    let (day_fetch, eod) = (1_796_310_000_000_000, 1_796_360_399_000_000);
    let tiny = br#"[{"cik":null,"facts":null},{"cik":"42","facts":{"us-gaap":{"Assets":{"units":{"USD":[{"end":"2026-09-30","val":7,"accn":"a-1","filed":"2026-12-03"}]}}}}}]"#;
    let mut same_day = Vec::new();
    let cfg = XbrlStreamConfig {
        ingested_at: TimestampUs(day_fetch),
        batch_rows: 16,
    };
    let stats = stream_companyfacts_partition(&tiny[..], cfg, &AcceptedIndex::new(), &mut |b| {
        let filed = column::<TimestampMicrosecondType>(&b, "filed_at_us");
        let avail = column::<TimestampMicrosecondType>(&b, "available_at_us");
        same_day.extend(filed.iter().zip(avail).map(|(f, a)| (*f, *a)));
        Ok(())
    })
    .expect("same-day");
    assert_eq!((stats.companies, stats.companies_without_cik), (1, 1));
    assert_eq!(same_day, [(eod, eod)], "available_at_us >= filed_at_us");

    let stop = Arc::new(AtomicBool::new(false));
    let peak_rss = Arc::new(AtomicUsize::new(rss_bytes()));
    let (stop2, peak2) = (stop.clone(), peak_rss.clone());
    let sampler = std::thread::spawn(move || {
        while !stop2.load(Ordering::Relaxed) {
            peak2.fetch_max(rss_bytes(), Ordering::Relaxed);
            std::thread::sleep(Duration::from_millis(2));
        }
    });
    PEAK.reset_peak_usage();
    let alloc_base = PEAK.current_usage();

    let mut source = XbrlFirehose::new(TWO_GIB);
    let (mut rows, mut value_sum, mut max_batch, mut filed_hits, mut fallback) = (0, 0.0, 0, 0, 0);
    let cfg = XbrlStreamConfig {
        ingested_at: TimestampUs(ingested_at),
        batch_rows: 4096,
    };
    let stats = stream_companyfacts_partition(&mut source, cfg, &accepted, &mut |batch| {
        max_batch = max_batch.max(batch.num_rows());
        rows += batch.num_rows() as u64;
        value_sum += column::<Float64Type>(&batch, "value").iter().sum::<f64>();
        let avail = column::<TimestampMicrosecondType>(&batch, "available_at_us");
        assert!(
            avail.iter().all(|v| *v == ingested_at),
            "available_at_us must be ingested_at"
        );
        let filed = column::<TimestampMicrosecondType>(&batch, "filed_at_us");
        filed_hits += filed.iter().filter(|v| **v == accepted_ts).count() as u64;
        fallback += filed.iter().filter(|v| **v == fallback_ts).count() as u64;
        let concepts = batch
            .column_by_name("concept")
            .expect("concept")
            .as_string::<i32>();
        assert!(
            concepts
                .iter()
                .flatten()
                .all(|c| !c.starts_with("ifrs-full:"))
        );
        assert_eq!(
            batch
                .column_by_name("period_start")
                .expect("start")
                .null_count(),
            0
        );
        Ok(())
    })
    .expect("stream parse");
    stop.store(true, Ordering::Relaxed);
    sampler.join().expect("sampler");

    let peak_rss = peak_rss.load(Ordering::Relaxed).max(rss_bytes()) / MIB;
    let alloc_peak = PEAK.peak_usage().saturating_sub(alloc_base) / MIB;
    let (fed, companies) = (source.emitted, source.companies);
    assert!(fed >= TWO_GIB, "fed only {fed} bytes");
    assert_eq!(stats.companies, companies);
    let expected_rows = companies * 6 * FACTS_PER_CONCEPT;
    assert_eq!((stats.rows_emitted, rows), (expected_rows, expected_rows));
    assert_eq!(stats.duplicates, companies * 6);
    assert_eq!(stats.facts_seen, companies * 6 * (FACTS_PER_CONCEPT + 1));
    assert!(max_batch <= 4096);
    let per_company = |n: u64| {
        (0..6 * FACTS_PER_CONCEPT)
            .map(move |x| (1000 + n) * 1000 + x / FACTS_PER_CONCEPT * 100 + x % FACTS_PER_CONCEPT)
    };
    let expected_sum: u64 = (0..companies).flat_map(per_company).sum();
    assert_eq!(value_sum, expected_sum as f64);
    assert_eq!(
        filed_hits, 6,
        "acceptance index must win over the filed date"
    );
    assert_eq!(fallback, expected_rows - 6);
    assert!(peak_rss < 512, "peak RSS {peak_rss} MiB >= 512 MiB");
    assert!(
        alloc_peak < 512,
        "allocator peak {alloc_peak} MiB >= 512 MiB"
    );
    eprintln!(
        "xbrl: {fed} bytes, {companies} companies, peak RSS {peak_rss} MiB, alloc {alloc_peak} MiB"
    );
}

fn d(s: &str) -> NaiveDate {
    NaiveDate::parse_from_str(s, "%Y-%m-%d").expect("date")
}

/// Frozen golden snapshot produced by an independent Python oracle (Trino SQL semantics,
/// `math.exp/log`, `Decimal(repr(x)).quantize(..., ROUND_HALF_UP)`): one canonical row per line.
const GOLDEN: &[&str] = &[
    "669328683069192895|REAX|2026-11-16|25.000000|25.750000|24.500000|25.250000|3000|1.000000000000|25.250000|0.010000000000000009|68625.0",
    "1511268050833783368|CCC|2026-11-16|78.562500|79.312500|78.062500|78.812500|2371|1.000000000000|78.812500|0.0007936507936507908|180269.65625",
    "3686586638422639985|DDD|2026-11-16|23.000000|23.750000|22.500000|23.250000|1000|1.000000000000|23.250000|0.010869565217391353|20875.0",
    "4836097979024055075|SIX|2026-11-16|38.350000|39.100000|37.850000|38.600000|777|1.000000000000|38.600000|0.0025974025974024872|29254.05",
    "5025631413389371790|BBB|2026-11-16|26.375000|27.125000|25.875000|26.625000|7650|1.000000000000|26.625000|0.004716981132075526|182721.875",
    "8548164121551903103|AAA|2026-11-16|26.375000|27.125000|25.875000|26.625000|15300|2.038461538462|54.274038|0.02358490566037741|710519.375",
    "669328683069192895|REAX|2026-11-17|25.250000|26.000000|24.750000|25.500000|3000|1.000000000000|25.500000|0.00990099009900991|69375.0",
    "1511268050833783368|CCC|2026-11-17|78.625000|79.375000|78.125000|78.875000|2378|1.000000000000|78.875000|0.0007930214115781098|180961.65625",
    "3686586638422639985|DDD|2026-11-17|23.250000|24.000000|22.750000|23.500000|1000|1.000000000000|23.500000|0.010752688172043001|21125.0",
    "4836097979024055075|SIX|2026-11-17|38.450000|39.200000|37.950000|38.700000|777|1.000000000000|38.700000|0.002590673575129543|29331.749999999993",
    "5025631413389371790|BBB|2026-11-17|26.500000|27.250000|26.000000|26.750000|7700|1.000000000000|26.750000|0.0046948356807512415|184896.875",
    "8548164121551903103|AAA|2026-11-17|26.500000|27.250000|26.000000|26.750000|15400|2.038461538462|54.528846|0.0046948356807512415|698621.875",
    "669328683069192895|REAX|2026-11-19|25.750000|26.500000|25.250000|26.000000|3000|1.000000000000|26.000000|0.009708737864077666|70875.0",
    "1511268050833783368|CCC|2026-11-19|78.750000|79.500000|78.250000|79.000000|2392|1.000000000000|79.000000|0.0007917656373712667|182348.28125",
    "3686586638422639985|DDD|2026-11-19|23.750000|24.500000|23.250000|24.000000|1000|1.000000000000|24.000000|0.010526315789473717|21625.0",
    "4836097979024055075|SIX|2026-11-19|38.650000|39.400000|38.150000|38.900000|777|1.000000000000|38.900000|0.002577319587628857|29487.15",
    "5025631413389371790|BBB|2026-11-19|26.750000|27.500000|26.250000|27.000000|7800|1.000000000000|27.000000|NULL|NULL",
    "8548164121551903103|AAA|2026-11-19|26.750000|27.500000|26.250000|27.000000|15600|2.038461538462|55.038462|0.0046511627906977715|674283.75",
    "669328683069192895|REAX|2026-11-20|26.000000|26.750000|25.500000|26.250000|3000|1.000000000000|26.250000|0.009615384615384581|71625.0",
    "1511268050833783368|CCC|2026-11-20|78.812500|79.562500|78.312500|79.062500|2399|1.000000000000|79.062500|0.0007911392405062223|183042.90625",
    "3686586638422639985|DDD|2026-11-20|9.873457|10.623457|9.373457|10.123457|1000|1.000000000000|10.123457|-0.5781893124999999|21168.672824999998",
    "4836097979024055075|SIX|2026-11-20|38.750000|39.500000|38.250000|39.000000|777|1.000000000000|39.000000|0.0025706940874037354|29564.850000000006",
    "5025631413389371790|BBB|2026-11-20|26.875000|27.625000|26.375000|27.125000|7850|1.000000000000|27.125000|0.004629629629629539|NULL",
    "8548164121551903103|AAA|2026-11-20|26.875000|27.625000|26.375000|27.125000|15700|2.061365600691|55.914542|0.015740740740740833|661840.625",
    "669328683069192895|REAX|2026-11-24|6.437500|7.187500|5.937500|6.687500|3000|4.000000000000|26.750000|0.009433962264151052|67134.375",
    "1511268050833783368|CCC|2026-11-24|78.937500|79.687500|78.437500|79.187500|2413|1.000000000000|79.187500|0.0007898894154818592|184434.78125",
    "3686586638422639985|DDD|2026-11-24|24.500000|25.250000|24.000000|24.750000|1000|1.000000000000|24.750000|0.010204081632652962|21668.672824999998",
    "4836097979024055075|SIX|2026-11-24|38.950000|39.700000|38.450000|39.200000|777|1.000000000000|39.200000|0.002557544757033181|29720.249999999993",
    "5025631413389371790|BBB|2026-11-24|273.500000|274.250000|273.000000|273.750000|7950|0.100000000000|27.375000|0.004587155963302836|NULL",
    "8548164121551903103|AAA|2026-11-24|27.125000|27.875000|26.625000|27.375000|15900|2.061365600691|56.429883|0.004587155963302836|636400.0",
    "669328683069192895|REAX|2026-11-27|6.562500|7.312500|6.062500|6.812500|3000|4.000000000000|27.250000|0.0092592592592593|62531.25",
    "1511268050833783368|CCC|2026-11-27|79.062500|79.812500|78.562500|79.312500|2427|1.050000000000|83.278125|0.05082807570977921|185830.15625",
    "3686586638422639985|DDD|2026-11-27|25.000000|25.750000|24.500000|25.250000|1000|1.000000000000|25.250000|0.010000000000000009|22168.672824999998",
    "4836097979024055075|SIX|2026-11-27|39.150000|39.900000|38.650000|39.400000|777|1.000000000000|39.400000|0.0025445292620864812|29875.65",
    "5025631413389371790|BBB|2026-11-27|276.000000|276.750000|275.500000|276.250000|8050|0.100000000000|27.625000|0.00454545454545463|NULL",
    "8548164121551903103|AAA|2026-11-27|27.375000|28.125000|26.875000|27.625000|16100|2.061365600691|56.945225|0.00454545454545463|610211.875",
    "669328683069192895|REAX|2026-11-30|6.625000|7.375000|6.125000|6.875000|3000|4.000000000000|27.500000|0.00917431192660545|60187.5",
    "1511268050833783368|CCC|2026-11-30|79.125000|79.875000|78.625000|79.375000|2434|1.060538473793|84.180241|0.0007880220646176994|186529.15625",
    "3686586638422639985|DDD|2026-11-30|1.750001|2.500001|1.250001|2.000001|1000|1.000000000000|2.000001|-0.9207920594059406|21243.67285",
    "4836097979024055075|SIX|2026-11-30|39.250000|40.000000|38.750000|39.500000|777|1.000000000000|39.500000|0.002538071065989911|29953.350000000006",
    "5025631413389371790|BBB|2026-11-30|277.250000|278.000000|276.750000|277.500000|8100|0.100000000000|27.750000|0.004524886877828038|NULL",
    "8548164121551903103|AAA|2026-11-30|27.500000|28.250000|27.000000|27.750000|16200|2.061365600691|57.202895|0.004524886877828038|596834.375",
    "669328683069192895|REAX|2026-12-04|6.875000|7.625000|6.375000|7.125000|3000|4.000000000000|28.500000|0.008849557522123908|50531.25",
    "1511268050833783368|CCC|2026-12-04|79.375000|80.125000|78.875000|79.625000|2462|1.060538473793|84.445376|0.0007855459544383603|189333.90625",
    "3686586638422639985|DDD|2026-12-04|26.250000|27.000000|25.750000|26.500000|1000|1.000000000000|26.500000|0.00952380952380949|22243.67285",
    "4836097979024055075|SIX|2026-12-04|39.650000|40.400000|39.150000|39.900000|777|1.000000000000|39.900000|0.002512562814070307|30264.15",
    "5025631413389371790|BBB|2026-12-04|282.250000|283.000000|281.750000|282.500000|8300|0.100000000000|28.250000|0.004444444444444473|NULL",
    "8548164121551903103|AAA|2026-12-04|28.000000|28.750000|27.500000|28.250000|16600|2.061365600691|58.233578|0.004444444444444473|541405.625",
];

const SIX_REAL_ID: i64 = 4_836_097_979_024_055_075;

fn scenario_bars(cal: &XnysCalendar) -> Vec<DailyBar> {
    let (mut out, mut day, mut i) = (Vec::new(), d("2026-09-01"), 0.0);
    while day <= d("2026-12-04") {
        if cal.is_session(day) {
            let mut add = |sym, id, close, vol| out.push(bar(sym, id, day, close, vol));
            let p = InstrumentId::from_canonical_key;
            let after = |from: &str, c: f64, k: f64| if day >= d(from) { c * k } else { c };
            add(
                "AAA",
                p("prov-AAA"),
                after("2026-11-16", 40.0 + 0.25 * i, 0.5),
                10000.0 + 100.0 * i,
            );
            if day != d("2026-11-18") {
                add(
                    "BBB",
                    p("prov-BBB"),
                    after("2026-11-24", 20.0 + 0.125 * i, 10.0),
                    5000.0 + 50.0 * i,
                );
            }
            add("CCC", p("prov-CCC"), 75.5 + 0.0625 * i, 2000.0 + 7.0 * i);
            add(
                "REAX",
                p("prov-REAX"),
                after("2026-11-23", 12.0 + 0.25 * i, 0.25),
                3000.0,
            );
            let ddd = match day.to_string().as_str() {
                "2026-11-20" => 10.1234565,
                "2026-11-30" => 2.0000005,
                _ => 10.0 + 0.25 * i,
            };
            add("DDD", p("prov-DDD"), ddd, 1000.0);
            add("SIX", InstrumentId(SIX_REAL_ID), 33.3 + 0.1 * i, 777.0);
            add("SYN", synthetic_instrument_id("SYN"), 5.0, 100.0);
            i += 1.0;
        }
        day = day.succ_opt().expect("next day");
    }
    out
}

/// Provider rows as collected from every page (one JSON object per line).
const ACTIONS: &str = r#"
{"action_id":"a1","action_type":"forward_splits","symbol":"AAA","ex_date":"2026-11-16","announced_at":"2026-11-10","new_rate":2,"old_rate":1}
{"action_id":"a2","action_type":"cash_dividends","symbol":"AAA","ex_date":"2026-11-16","announced_at":"2026-11-10","cash_amount":0.5}
{"action_id":"a3","action_type":"capital_gains_distributions","symbol":"AAA","ex_date":"2026-11-20","announced_at":"2026-11-18","short_term":0.1,"long_term":0.2}
{"action_id":"a4-zero","action_type":"capital_gains_distributions","symbol":"AAA","ex_date":"2026-11-20","announced_at":"2026-11-18","rate":0}
{"action_id":"b1","action_type":"reverse_splits","symbol":"BBB","ex_date":"2026-11-24","new_rate":1,"old_rate":10}
{"action_id":"c1","action_type":"stock_dividends","symbol":"CCC","ex_date":"2026-11-27","announced_at":"2026-11-27T12:59:00-05:00","cash_amount":1.05}
{"action_id":"c2","action_type":"cash_dividends","symbol":"CCC","ex_date":"2026-11-27","announced_at":"2026-11-27T13:30:00-05:00","cash_amount":0.75}
{"action_id":"r1","action_type":"forward_splits","symbol":"REAX","ex_date":"2026-11-23","announced_at":"2026-11-20","new_rate":4,"old_rate":1}
{"action_id":"r2","action_type":"reorganizations","symbol":"REAX","ex_date":"2026-11-23","announced_at":"2026-11-20","new_rate":4,"source_rate":1}
{"action_id":"x-yokey","action_type":"cash_dividends","symbol":"YOKEY","ex_date":"3026-03-31","cash_amount":0.1}
{"action_id":"x-short-date","action_type":"cash_dividends","symbol":"BADD","ex_date":"2026-3-1","cash_amount":0.1}
{"action_id":"x-naive-ts","action_type":"cash_dividends","symbol":"AAA","ex_date":"2026-11-20","announced_at":"2026-11-10T10:00:00","cash_amount":0.1}
{"action_id":"x-nobar","action_type":"cash_dividends","symbol":"NOBAR","ex_date":"2026-11-20","announced_at":"2026-11-10","cash_amount":0.1}
{"action_id":"x-big","action_type":"cash_dividends","symbol":"DDD","ex_date":"2026-11-30","announced_at":"2026-11-10","cash_amount":1000}
{"action_id":"x-sum1","action_type":"cash_dividends","symbol":"DDD","ex_date":"2026-12-02","announced_at":"2026-11-10","cash_amount":20}
{"action_id":"x-sum2","action_type":"cash_dividends","symbol":"DDD","ex_date":"2026-12-02","announced_at":"2026-11-10","cash_amount":20}
"#;
const NEUTRAL: &str = "delistings name_changes symbol_changes worthless_removals unit_splits cash_mergers \
    stock_mergers stock_and_cash_mergers spin_offs rights_distributions partial_calls redemptions";

fn parse_actions(lines: &str) -> Vec<RawAction> {
    let lines = lines.lines().filter(|l| !l.trim().is_empty());
    lines
        .map(|l| serde_json::from_str(l).expect("action json"))
        .collect()
}

fn scenario_actions() -> Vec<RawAction> {
    let neutral = NEUTRAL.split_whitespace().enumerate().map(|(k, ty)| {
        let ex = format!("2026-11-{:02}", 2 + k);
        format!(r#"{{"action_id":"n{k}","action_type":"{ty}","symbol":"DDD","ex_date":"{ex}"}}"#)
    });
    [
        parse_actions(ACTIONS),
        parse_actions(&neutral.collect::<Vec<_>>().join("\n")),
    ]
    .concat()
}

fn canonical(r: &GoldRow) -> String {
    let f = |v: Option<f64>| v.map_or("NULL".to_owned(), |x| format!("{x:?}"));
    let [o, h, l, c] = r.ohlc.map(|x| format_decimal(x, 6));
    let (adj, close_adj) = (
        format_decimal(r.adj_factor, 12),
        format_decimal(r.close_adj, 6),
    );
    let (id, sym, day, vol) = (r.instrument_id.0, &r.symbol, r.trade_date, r.volume);
    format!(
        "{id}|{sym}|{day}|{o}|{h}|{l}|{c}|{vol}|{adj}|{close_adj}|{}|{}",
        f(r.ret_1d),
        f(r.adv_20)
    )
}

/// qcore form, multiplied directly: per ex_date `s * (P/s) / ((P/s) - c)`.
fn qcore_factor(actions: &[CorporateAction], sym: &str, day: NaiveDate, close: TimestampUs) -> f64 {
    let mut by_date: BTreeMap<NaiveDate, (f64, f64, f64)> = BTreeMap::new();
    let visible =
        |a: &&CorporateAction| a.symbol == sym && a.action_date <= day && a.announced_at <= close;
    for a in actions.iter().filter(visible) {
        let e = by_date.entry(a.action_date).or_insert((1.0, 0.0, 0.0));
        match a.class() {
            ActionClass::Split => e.0 *= a.ratio,
            ActionClass::Dividend => (e.1, e.2) = (e.1 + a.cash, a.prev_close.expect("P")),
            _ => {}
        }
    }
    let term = |(s, c, p): &(f64, f64, f64)| {
        if *c == 0.0 {
            *s
        } else {
            s * (p / s) / (p / s - c)
        }
    };
    by_date.values().map(term).product()
}

#[test]
fn corporate_actions_18_types_and_scd2_match_golden_oracle_within_5e_13() {
    let (cal, part) = (XnysCalendar, d("2026-12-04"));
    // 18 provider types, fail-closed on anything else (even for future-dated rows).
    assert_eq!(ActionType::ALL.len(), 18);
    for t in ActionType::ALL {
        assert_eq!(t.as_str().parse::<ActionType>().expect("roundtrip"), t);
    }
    assert_eq!(ActionType::SpinOffs.class(), ActionClass::Consideration);
    assert_eq!(ActionType::StockDividends.class(), ActionClass::Split);
    let unknown =
        parse_actions(r#"{"action_type":"stock_splits","symbol":"A","ex_date":"2030-01-02"}"#);
    let err = normalize_actions(&unknown, part, &cal, &|_, _| Some(1.0));
    assert!(matches!(err, Err(EtlError::UnknownActionType(t)) if t == "stock_splits"));

    // Strict YYYY-MM-DD round trip and 1900..=2100 years.
    for bad in [
        "2026-3-1",
        "3026-03-31",
        "1899-12-31",
        "2026-02-30",
        "2026-03-31T00:00:00",
    ] {
        assert!(parse_strict_date(bad).is_err(), "{bad}");
    }
    assert_eq!(
        parse_strict_date("2026-03-31").expect("ok"),
        d("2026-03-31")
    );

    // ryu shortest repr + HALF_UP vs the drifting `(v * 1e6).round()`.
    assert_eq!((1.0000025f64 * 1e6).round() as i128, 1_000_002);
    let cases = [
        (10.1234565, 18, 6, 10_123_457i128),
        (1.0000025, 18, 6, 1_000_003),
        (2.0000005, 18, 6, 2_000_001),
        (5e-7, 18, 6, 1),
        (-2.0000005, 18, 6, -2_000_001),
        (2.675, 18, 2, 268),
        (2.0384615384615383, 24, 12, 2_038_461_538_462),
        (1e-300, 24, 12, 0),
    ];
    for (v, p, s, want) in cases {
        assert_eq!(trino_double_to_decimal(v, p, s).expect("cast"), want, "{v}");
    }
    assert!(trino_double_to_decimal(1e12, 18, 6).is_err());
    assert!(trino_double_to_decimal(f64::NAN, 18, 6).is_err());

    // Normalization over the fully collected batch.
    let bars = scenario_bars(&cal);
    let prev_close = |sym: &str, day: NaiveDate| {
        let before = bars
            .iter()
            .filter(|b| b.symbol == sym && b.trade_date < day);
        before.map(|b| b.close).next_back()
    };
    let norm = normalize_actions(&scenario_actions(), part, &cal, &prev_close).expect("normalize");
    let mut excluded: Vec<String> = norm
        .excluded
        .iter()
        .map(|e| format!("{}:{}", e.0, e.1))
        .collect();
    excluded.sort();
    assert_eq!(
        excluded,
        [
            "x-big:cash_not_below_previous_close",
            "x-naive-ts:invalid_dates",
            "x-nobar:missing_previous_close",
            "x-short-date:invalid_dates",
            "x-sum1:same_day_cash_not_below_previous_close",
            "x-sum2:same_day_cash_not_below_previous_close",
            "x-yokey:invalid_dates",
        ]
    );
    assert_eq!(norm.actions.len(), 20, "a4-zero skipped, 7 excluded");
    let kinds: HashSet<ActionType> = norm.actions.iter().map(|a| a.kind).collect();
    assert_eq!(kinds.len(), 18, "every provider type normalized");
    let bbb = norm
        .actions
        .iter()
        .find(|a| a.action_id == "b1")
        .expect("b1");
    let prior_close = cal.session_bounds(d("2026-11-23")).expect("session").1;
    assert_eq!(bbb.announced_at, prior_close, "default: prior close");

    // REAX: a same-symbol stock movement must match a same-day split ratio.
    let reax_bad = parse_actions(
        r#"
{"action_id":"s","action_type":"forward_splits","symbol":"REAX","ex_date":"2026-11-23","new_rate":4,"old_rate":1}
{"action_id":"m","action_type":"reorganizations","symbol":"REAX","ex_date":"2026-11-23","new_rate":3,"source_rate":1}"#,
    );
    let err = normalize_actions(&reax_bad, part, &cal, &prev_close);
    assert!(matches!(err, Err(EtlError::ReorgRatioMismatch { action_id, .. }) if action_id == "m"));
    let half = parse_actions(
        r#"{"action_id":"h","action_type":"reorganizations","symbol":"REAX","ex_date":"2026-11-23","new_rate":4}"#,
    );
    let err = normalize_actions(&half, part, &cal, &prev_close);
    assert!(matches!(err, Err(EtlError::InvalidReorganization(id)) if id == "h"));

    // Actions are attributed by dated SCD2 identity, not by today's ticker.
    let mut listing = Scd2Builder::default();
    let listed = ["AAA", "BBB", "CCC", "REAX", "DDD"].map(|s| snap(&format!("prov-{s}"), s, None));
    listing
        .push_day(d("2026-09-01"), d("2026-09-01"), &listed, &[])
        .expect("listing");
    let versions: Vec<InstrumentVersion> = listing.open_versions().cloned().collect();
    let acts = resolve_action_instruments(&norm.actions, &versions);

    // Half-day 13:00 ET close gates the 13:30 announcement until the next session.
    let ccc: Vec<&CorporateAction> = norm.actions.iter().filter(|a| a.symbol == "CCC").collect();
    let early_close = cal.session_bounds(d("2026-11-27")).expect("early close").1;
    let factor = adjustment_factor(&ccc, d("2026-11-27"), early_close).expect("factor");
    assert_eq!(factor, (1.05, 1.05, 0.0));
    let holiday = build_equity_daily_adj(d("2026-11-26"), &bars, &acts, &cal);
    assert!(matches!(holiday, Err(EtlError::MissingSession(_))));

    // Golden snapshot: row-level SHA-256 diff plus independent factor recomputation.
    let (mut produced, mut max_rel) = (Vec::new(), 0.0f64);
    let days = "2026-11-16 2026-11-17 2026-11-19 2026-11-20 2026-11-24 2026-11-27 2026-11-30";
    for day in days.split(' ').chain(["2026-12-04"]).map(d) {
        let rows = build_equity_daily_adj(day, &bars, &acts, &cal).expect("gold");
        assert!(rows.iter().all(|r| r.symbol != "SYN"), "no synthetic ids");
        assert!(
            rows.iter().any(|r| r.instrument_id.0 == SIX_REAL_ID),
            "SIX kept"
        );
        let close = cal.session_bounds(day).expect("session").1;
        for r in &rows {
            let oracle = qcore_factor(&norm.actions, &r.symbol, day, close);
            let rel = |v: f64| ((v - oracle) / oracle).abs();
            max_rel = max_rel
                .max(rel(r.adj_factor as f64 / 1e12))
                .max(rel(r.adj_factor_f64));
        }
        if day == d("2026-11-30") {
            let schema = gold_rows_to_record_batch(&rows).expect("batch").schema();
            let ty = |n: &str| {
                schema
                    .field_with_name(n)
                    .expect("field")
                    .data_type()
                    .clone()
            };
            let decimals = (DataType::Decimal128(24, 12), DataType::Decimal128(18, 6));
            assert_eq!((ty("adj_factor"), ty("close_adj")), decimals);
        }
        produced.extend(rows.iter().map(canonical));
    }
    let hashes = |rows: &[&str]| -> BTreeSet<String> {
        rows.iter().map(|r| sha256_hex(r.as_bytes())).collect()
    };
    let produced_refs: Vec<&str> = produced.iter().map(String::as_str).collect();
    for r in produced_refs.iter().filter(|r| !GOLDEN.contains(r)) {
        eprintln!("unexpected gold row: {r}");
    }
    let diff_rows = hashes(GOLDEN)
        .symmetric_difference(&hashes(&produced_refs))
        .count();
    assert_eq!((diff_rows, produced.len()), (0, GOLDEN.len()));
    assert!(max_rel <= 5e-13, "max relative factor error {max_rel:e}");

    // SCD2: rename continuity, carry-forward, option close, VYNT no-borrow, late-snapshot guard.
    let mut b = Scd2Builder::default();
    let day1 = [
        snap("p-old", "OLD1", Some("320193")),
        snap("p-etf", "SPYX ETF", None),
        snap("p-opt", "AAA261218C00050000", None),
        snap("p-vynt", "VYNT", None),
    ];
    assert!(push(&mut b, "2026-11-02", 0, &day1, &[]).is_empty());
    let changes = parse_actions(
        r#"
{"action_id":"nc","action_type":"symbol_changes","symbol":"OLD1","new_symbol":"NEW1","ex_date":"2026-11-03"}
{"action_id":"vy","action_type":"symbol_changes","symbol":"VYNT","new_symbol":"VYNTN","ex_date":"2026-11-03"}
{"action_id":"os","action_type":"forward_splits","symbol":"OLD1","ex_date":"2026-11-02","new_rate":2,"old_rate":1}"#,
    );
    let changes = normalize_actions(&changes, part, &cal, &prev_close).expect("changes");
    let continuity = SymbolContinuity::from_actions(&changes.actions);
    let day2 = [
        snap("p-new", "NEW1", Some("320193")),
        snap("p-vynt", "VYNT", None),
        snap("p-vyntn", "VYNTN", None),
    ];
    let mut closed = push(&mut b, "2026-11-03", 0, &day2, &continuity);
    closed.sort_by(|x, y| x.symbol.cmp(&y.symbol));
    let end = |v: &InstrumentVersion| format!("{}<={:?}", v.symbol, v.effective_to);
    let want = "AAA261218C00050000<=Some(2026-11-02) OLD1<=Some(2026-11-02)";
    assert_eq!(closed.iter().map(end).collect::<Vec<_>>().join(" "), want);
    let open: Vec<&InstrumentVersion> = b.open_versions().collect();
    let by_sym = |s: &str| *open.iter().find(|v| v.symbol == s).expect("open version");
    let (new1, alias) = (by_sym("NEW1"), InstrumentId::from_canonical_key("p-old"));
    let since = d("2026-11-03");
    assert_eq!((new1.instrument_id, new1.effective_from), (alias, since));
    assert_eq!(new1.cik.as_deref(), Some("0000320193"));
    assert_eq!(by_sym("SPYX ETF").kind, InstrumentKind::Etf);
    let vyntn = InstrumentId::from_canonical_key("p-vyntn");
    assert_eq!(by_sym("VYNTN").instrument_id, vyntn, "no borrow");

    // The OLD1 split stays with the renamed instrument (factor 2 on NEW1 bars).
    let history: Vec<_> = closed
        .into_iter()
        .chain(open.into_iter().cloned())
        .collect();
    let renamed = resolve_action_instruments(&changes.actions, &history);
    let nov4 = d("2026-11-04");
    let new_bars = [
        bar("NEW1", alias, since, 9.0, 1.0),
        bar("NEW1", alias, nov4, 9.0, 1.0),
    ];
    let gold = build_equity_daily_adj(nov4, &new_bars, &renamed, &cal).expect("renamed");
    assert_eq!(gold[0].adj_factor, 2_000_000_000_000);

    // A late snapshot cannot take NEW1; a timely one hands it over and closes the old holder.
    let squat = [snap("p-squat", "NEW1", None)];
    let holders = |b: &Scd2Builder| -> Vec<InstrumentId> {
        let new1 = b.open_versions().filter(|v| v.symbol == "NEW1");
        new1.map(|v| v.instrument_id).collect()
    };
    push(&mut b, "2026-11-04", 16, &squat, &[]);
    assert_eq!(holders(&b), [alias]);
    push(&mut b, "2026-11-05", 0, &squat, &[]);
    assert_eq!(holders(&b), [InstrumentId::from_canonical_key("p-squat")]);
    assert_ne!(synthetic_instrument_id("SIX").0, SIX_REAL_ID);

    // Ticker reuse: p-a holds AAA through D1, p-b takes it over on D2 and splits that day;
    // the split goes to p-b, only the outgoing rename stays with p-a.
    let [pa, pb] = ["p-a", "p-b"].map(InstrumentId::from_canonical_key);
    let mut reuse = Scd2Builder::default();
    push(
        &mut reuse,
        "2026-11-30",
        0,
        &[snap("p-a", "AAA", None)],
        &[],
    );
    let gone = push(
        &mut reuse,
        "2026-12-01",
        0,
        &[snap("p-b", "AAA", None)],
        &[],
    );
    let ends: Vec<_> = gone
        .iter()
        .map(|v| (v.instrument_id, v.effective_to))
        .collect();
    assert_eq!(ends, [(pa, Some(d("2026-11-30")))]);
    let reused = parse_actions(
        r#"
{"action_id":"bs","action_type":"forward_splits","symbol":"AAA","ex_date":"2026-12-01","new_rate":2,"old_rate":1}
{"action_id":"ax","action_type":"symbol_changes","symbol":"AAA","new_symbol":"AAAX","ex_date":"2026-12-01"}"#,
    );
    let reused = normalize_actions(&reused, part, &cal, &prev_close).expect("reuse");
    let history: Vec<_> = gone
        .into_iter()
        .chain(reuse.open_versions().cloned())
        .collect();
    let owners = resolve_action_instruments(&reused.actions, &history);
    let owner = |id: &str| owners.iter().find(|(_, a)| a.action_id == id).map(|o| o.0);
    assert_eq!((owner("bs"), owner("ax")), (Some(pb), Some(pa)));
    let d3 = d("2026-12-02");
    let reuse_bars = [bar("AAA", pb, d3, 9.0, 1.0), bar("AAAX", pa, d3, 9.0, 1.0)];
    let gold = build_equity_daily_adj(d3, &reuse_bars, &owners, &cal).expect("reuse gold");
    let mut factors: Vec<_> = gold
        .iter()
        .map(|r| (r.instrument_id, r.adj_factor))
        .collect();
    factors.sort();
    let mut want = [(pb, 2_000_000_000_000), (pa, 1_000_000_000_000)];
    want.sort();
    assert_eq!(factors, want, "p-a history untouched by p-b's split");

    // Rename plus reuse of the outgoing ticker in one snapshot is order independent, and an
    // old edge never hands the later owner of OLD to a new provider at NEW.
    let mut swap = Scd2Builder::default();
    push(&mut swap, "2026-11-30", 0, &[snap("p-a", "OLD", None)], &[]);
    let edge = [SymbolContinuity {
        old_symbol: "OLD".into(),
        new_symbol: "NEW".into(),
        effective: d("2026-12-01"),
    }];
    let day2 = [snap("p-b", "OLD", None), snap("p-c", "NEW", None)];
    push(&mut swap, "2026-12-01", 0, &day2, &edge);
    let holder = |b: &Scd2Builder, s: &str| {
        let v = b.open_versions().find(|v| v.symbol == s);
        v.map(|v| v.instrument_id)
    };
    assert_eq!(
        (holder(&swap, "OLD"), holder(&swap, "NEW")),
        (Some(pb), Some(pa))
    );
    push(
        &mut swap,
        "2026-12-02",
        0,
        &[snap("p-d", "NEW", None)],
        &edge,
    );
    let pd = InstrumentId::from_canonical_key("p-d");
    assert_eq!(holder(&swap, "NEW"), Some(pd), "no stale-edge merge");
}

fn push(
    b: &mut Scd2Builder,
    day: &str,
    lag: i64,
    snaps: &[AssetSnapshot],
    cont: &[SymbolContinuity],
) -> Vec<InstrumentVersion> {
    let day = d(day);
    b.push_day(day, day + chrono::Duration::days(lag), snaps, cont)
        .expect("push_day")
}

fn snap(provider_id: &str, symbol: &str, cik: Option<&str>) -> AssetSnapshot {
    let class = ["us_equity", "us_option"][usize::from(symbol.len() > 10)];
    AssetSnapshot {
        provider_id: provider_id.into(),
        symbol: symbol.into(),
        name: format!("{symbol} Inc"),
        asset_class: class.into(),
        asset_type: None,
        status: "active".into(),
        cik: cik.map(Into::into),
    }
}

fn bar(
    symbol: &str,
    instrument_id: InstrumentId,
    trade_date: NaiveDate,
    close: f64,
    v: f64,
) -> DailyBar {
    let (open, high, low, volume) = (close - 0.25, close + 0.5, close - 0.75, v as i64);
    let symbol = symbol.into();
    DailyBar {
        instrument_id,
        symbol,
        trade_date,
        open,
        high,
        low,
        close,
        volume,
    }
}

fn sec(mode: &str, ep: &str, day: NaiveDate, ts: Option<String>, sha: &str) -> SecRow {
    let req = format!("req-{mode}-{ep}-{day}-{}", ts.as_deref().unwrap_or("none"));
    let (ws, mode, ep, sha) = ("ws1".into(), mode.into(), ep.into(), sha.into());
    SecRow {
        ws,
        mode,
        ep,
        d: day,
        ts,
        req,
        sha,
    }
}

fn key(secs: i64) -> Option<String> {
    utc_key(TimestampUs(1_790_000_000_000_000 + secs * 1_000_000))
}

/// Multi-endpoint, cross-mode redundant history with reverts (A B A C), late receipts that
/// invert receive order, live rows without `received_at`, and sparse fixture snapshots.
fn redundant_history() -> Vec<SecRow> {
    let mut rows = Vec::new();
    for ep_n in 0..4i64 {
        let ep = format!("CIK{:010}.json", 320_193 + ep_n);
        for k in 0..20i64 {
            let day = d("2026-10-01") + chrono::Duration::days(k);
            let letter = ["A", "B", "A", "C", "C"][(k / 4) as usize];
            let sha = sha256_hex(format!("{ep}:{letter}:{}", ep_n % 2).as_bytes());
            // Days 7-8 arrive late (run A restarts invisible); day 9 lands after day 10, so
            // only the visibility representative `ex` keeps it.
            let first = match k {
                7 | 8 => 40 * 86_400 + k * 60,
                9 => 10 * 3600 + 2400 + ep_n * 60,
                _ => k * 3600 + ep_n * 60,
            };
            rows.push(sec("live", &ep, day, key(first), &sha));
            rows.push(sec(
                "live",
                &ep,
                day,
                (k != 11).then(|| key(first + 1800)).flatten(),
                &sha,
            ));
            if k % 3 == 0 {
                rows.push(sec("fixture", &ep, day, None, &sha));
            }
        }
    }
    rows
}

/// Every `(ep, mode filter, day, observed_before)` point read over the axes of the
/// uncompressed `axes` rows (all receipt times plus before/after/none), hashed per row.
fn pit_grid(t: &SecVersionTable, axes: &[SecRow]) -> BTreeSet<String> {
    let eps: BTreeSet<&str> = axes.iter().map(|r| r.ep.as_str()).collect();
    let mut cuts: BTreeSet<Option<String>> = axes.iter().map(|r| r.ts.clone()).collect();
    cuts.extend([None, Some("0000".into()), Some("9999".into())]);
    let lo = axes
        .iter()
        .map(|r| r.d)
        .min()
        .expect("rows")
        .pred_opt()
        .expect("pred");
    let hi = axes
        .iter()
        .map(|r| r.d)
        .max()
        .expect("rows")
        .succ_opt()
        .expect("succ");
    let mut out = BTreeSet::new();
    let modes = [Some("live"), Some("fixture"), None];
    for ((ep, mode), cut) in eps
        .iter()
        .flat_map(|e| modes.map(|m| (e, m)))
        .flat_map(|em| cuts.iter().map(move |c| (em, c)))
    {
        for day in lo.iter_days().take_while(|x| *x <= hi) {
            let got = match t.latest("ws1", ep, mode, day, cut.as_deref()) {
                Ok(r) => r.map_or("none".to_owned(), |r| r.sha.clone()),
                Err(e) => format!("err:{e}"),
            };
            out.insert(sha256_hex(
                format!("{ep}|{mode:?}|{day}|{cut:?}|{got}").as_bytes(),
            ));
        }
    }
    out
}

#[test]
fn dual_order_lossless_rle_and_out_of_order_backfill_preserve_exact_pit_reads() {
    // Invariant lines are byte-identical to Python `json.dumps` (", " separators, ensure_ascii).
    let line = (
        "ws1",
        "live",
        "CIK0000320193.json",
        ["a", "b"],
        ["a", "b", "a"],
        ["a", "b"],
    );
    let py = py_json_dumps(&line).expect("json");
    let want = r#"["ws1", "live", "CIK0000320193.json", ["a", "b"], ["a", "b", "a"], ["a", "b"]]"#;
    assert_eq!(py, want);
    let py_sha = "bd17981c51d79539f38ad6eefcf86fcc6fcbf7d6066f58f45c49d4f2b03d4207";
    assert_eq!(
        sha256_hex(py.as_bytes()),
        py_sha,
        "hashlib.sha256(json.dumps(line))"
    );
    assert_ne!(serde_json::to_string(&line).expect("compact"), py);
    assert_eq!(py_json_dumps(&["é"]).expect("json"), r#"["\u00e9"]"#);

    // Dual-order RLE over the redundant history: identical invariants and identical PIT reads.
    let full = SecVersionTable {
        rows: redundant_history(),
        sparse: BTreeSet::new(),
    };
    let truth = pit_grid(&full, &full.rows);
    let mut compact = full.clone();
    let outcome = compact.apply_rle().expect("rle");
    assert_eq!(
        outcome.invariants,
        invariant_hashes(&full.rows).expect("hashes")
    );
    let (kept, total) = (compact.rows.len(), full.rows.len());
    assert!(kept * 2 < total, "{kept} of {total} rows retained");
    assert!(!compact.sparse.is_empty());
    let diff_rows = truth
        .symmetric_difference(&pit_grid(&compact, &full.rows))
        .count();
    assert_eq!(diff_rows, 0, "diff_rows over {} reads", truth.len());

    // Fail closed: dropping a partition-order turning point changes the invariant hash.
    let mut tampered = outcome.retained.clone();
    let turning = |r: &SecRow| r.mode == "live" && r.d == d("2026-10-09");
    tampered.remove(tampered.iter().position(turning).expect("turning point"));
    let verdict = verify_invariants(&full.rows, &tampered);
    let conflict = [
        sec("live", "e", d("2026-10-01"), key(0), "A"),
        sec("live", "e", d("2026-10-01"), key(9), "B"),
    ];
    assert!(matches!(
        rle_compress(&conflict),
        Err(EtlError::SameDayConflict(..))
    ));
    assert!(matches!(verdict, Err(EtlError::RleInvariantMismatch(_))));

    // D1 -> D3 -> D2 backfill: D3 skipped unchanged A (sparse), then D2 backfills B.
    let (d1, d2, d3) = (d("2026-10-01"), d("2026-10-02"), d("2026-10-03"));
    let (ep, ep2) = ("CIK0000000001.json", "CIK0000000002.json");
    let row = |e: &str, day, secs, sha: &str| sec("live", e, day, key(secs), sha);
    let read = |t: &SecVersionTable, e: &str, day| {
        t.latest("ws1", e, None, day, None)
            .expect("read")
            .map(|r| r.sha.clone())
    };
    let p1 = vec![row(ep, d1, 0, "A"), row(ep2, d1, 1, "X")];
    let p2 = vec![row(ep, d2, 300, "B"), row(ep2, d2, 301, "X")];
    let mut out_of_order = SecVersionTable::default();
    out_of_order
        .write_partition("ws1", d1, p1.clone(), false)
        .expect("d1");
    out_of_order
        .write_partition("ws1", d3, vec![row(ep2, d3, 200, "Y")], true)
        .expect("d3");
    out_of_order
        .write_partition("ws1", d2, p2.clone(), false)
        .expect("d2");
    let mut in_order = SecVersionTable::default();
    in_order.write_partition("ws1", d1, p1, false).expect("d1");
    in_order.write_partition("ws1", d2, p2, false).expect("d2");
    let p3 = vec![row(ep, d3, 0, "A"), row(ep2, d3, 200, "Y")];
    in_order.write_partition("ws1", d3, p3, false).expect("d3");
    for (day, e) in [d1, d2, d3, d("2026-10-04")]
        .iter()
        .flat_map(|x| [(*x, ep), (*x, ep2)])
    {
        assert_eq!(
            read(&out_of_order, e, day),
            read(&in_order, e, day),
            "{e} @ {day}"
        );
    }
    assert_eq!(read(&out_of_order, ep, d3).as_deref(), Some("A"));
    let mut rewrite = SecVersionTable::default();
    for sparse in [true, false] {
        let rows = vec![row(ep2, d3, 200, "Y")];
        rewrite
            .write_partition("ws1", d3, rows, sparse)
            .expect("d3");
    }
    assert!(
        rewrite.sparse.is_empty(),
        "dense rewrite clears the sparse marker"
    );
    let truth = pit_grid(&out_of_order, &out_of_order.rows);
    let mut compact = out_of_order.clone();
    compact.apply_rle().expect("rle");
    assert_eq!(
        truth
            .symmetric_difference(&pit_grid(&compact, &out_of_order.rows))
            .count(),
        0
    );
}
