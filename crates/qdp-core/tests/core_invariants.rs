use std::fs;
use std::marker::PhantomData;
use std::path::Path;
use std::process::{Command, Output};
use std::str::FromStr;

use chrono::{NaiveDate, TimeZone, Utc};
use qdp_core::{
    AsOfCtx, ClosedBar, ClosedBarInput, CoreInvariantError, Crypto24x7Calendar, InMemoryAsOfCtx,
    InstrumentId, LicenseClass, PartialBar, PriceDomain, SessionKind, TimestampUs, TradingCalendar,
    UsFedFilingCalendar, XnysCalendar,
};
use sha2::{Digest, Sha256};

fn utc(y: i32, m: u32, d: u32, hh: u32, mm: u32, ss: u32) -> TimestampUs {
    let dt = Utc
        .with_ymd_and_hms(y, m, d, hh, mm, ss)
        .single()
        .expect("valid UTC timestamp");
    TimestampUs::from_datetime_utc(dt)
}

fn date(y: i32, m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, d).expect("valid date")
}

fn sample_bar_input() -> ClosedBarInput {
    ClosedBarInput {
        instrument_id: InstrumentId::from_canonical_key("EQ:US:AAPL"),
        open_time: utc(2024, 7, 2, 13, 30, 0),
        close_time: utc(2024, 7, 2, 20, 0, 0),
        available_at: utc(2024, 7, 2, 20, 20, 0),
        open: 216.0,
        high: 220.5,
        low: 215.1,
        close: 220.27,
        volume: 58_046_200.0,
        turnover: Some(12_700_000_000.0),
        mark_close: None,
        funding_rate: None,
    }
}

#[test]
fn instrument_id_matches_sha256_63bit_mask() {
    let keys = [
        "EQ:US:AAPL",
        "PERP:BINANCE:BTCUSDT",
        "EQ:US:MSFT",
        "high-bit-check-0",
        "high-bit-check-1",
        "high-bit-check-2",
        "high-bit-check-3",
        "",
    ];

    let mut saw_high_bit_masked = false;
    for key in keys {
        let digest = Sha256::digest(key.as_bytes());
        let raw = u64::from_be_bytes([
            digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
        ]);
        if raw & (1_u64 << 63) != 0 {
            saw_high_bit_masked = true;
        }
        let expected = (raw & (i64::MAX as u64)) as i64;
        let id1 = InstrumentId::from_canonical_key(key);
        let id2 = InstrumentId::from_canonical_key(key);

        assert_eq!(id1, id2);
        assert_eq!(id1.as_i64(), expected);
        assert!(id1.as_i64() >= 0, "sign bit must always be 0");
        assert_eq!(id1.0 as u64 & (1_u64 << 63), 0);
    }
    assert!(
        saw_high_bit_masked,
        "test vectors must exercise sign-bit masking"
    );
    assert_ne!(
        InstrumentId::from_canonical_key("EQ:US:AAPL"),
        InstrumentId::from_canonical_key("EQ:US:MSFT")
    );

    // TimestampUs deterministic UTC roundtrip
    let ts = utc(2024, 7, 2, 20, 20, 0);
    assert_eq!(
        ts.to_datetime_utc().map(TimestampUs::from_datetime_utc),
        Some(ts)
    );

    // LicenseClass export gate and strict string parsing
    assert!(LicenseClass::SyntheticPublic.export_allowed());
    assert!(LicenseClass::PublicRedistributable.export_allowed());
    assert!(!LicenseClass::InternalResearchOnly.export_allowed());
    assert!(!LicenseClass::PersonalNonRedistributable.export_allowed());
    assert!(!LicenseClass::Unknown.export_allowed());
    assert_eq!(
        LicenseClass::from_str("public_redistributable"),
        Ok(LicenseClass::PublicRedistributable)
    );
    assert_eq!(
        LicenseClass::from_str("InternalResearchOnly"),
        Ok(LicenseClass::InternalResearchOnly)
    );
    assert!(matches!(
        LicenseClass::from_str("proprietary_secret"),
        Err(CoreInvariantError::UnknownLicenseClass(_))
    ));
}

#[test]
fn closed_bar_enforces_bitemporal_and_ohlcv_bounds() {
    let valid = ClosedBar::try_new(sample_bar_input()).expect("valid bar must construct");
    assert_eq!(valid.open, 216.0);
    assert_eq!(valid.close, 220.27);
    assert!(valid.available_at >= valid.close_time);

    // Boundary: available_at == close_time and volume == 0.0 are allowed
    let mut exact_boundary = sample_bar_input();
    exact_boundary.available_at = exact_boundary.close_time;
    exact_boundary.volume = 0.0;
    assert!(ClosedBar::try_new(exact_boundary).is_ok());

    // close_time <= open_time rejected
    let mut bad_window = sample_bar_input();
    bad_window.close_time = bad_window.open_time;
    assert!(matches!(
        ClosedBar::try_new(bad_window),
        Err(CoreInvariantError::InvalidBarWindow { .. })
    ));

    // available_at < close_time rejected
    let mut lookahead = sample_bar_input();
    lookahead.available_at = TimestampUs(lookahead.close_time.0 - 1);
    assert!(matches!(
        ClosedBar::try_new(lookahead),
        Err(CoreInvariantError::AvailableBeforeClose { .. })
    ));

    // Non-positive prices rejected
    let mut zero_low = sample_bar_input();
    zero_low.low = 0.0;
    assert!(matches!(
        ClosedBar::try_new(zero_low),
        Err(CoreInvariantError::NonPositivePrice { .. })
    ));

    // OHLC envelope violations rejected
    let mut inverted_low = sample_bar_input();
    inverted_low.low = 217.0;
    assert!(matches!(
        ClosedBar::try_new(inverted_low),
        Err(CoreInvariantError::InvalidOhlcEnvelope { .. })
    ));

    let mut inverted_high = sample_bar_input();
    inverted_high.high = 219.0;
    assert!(matches!(
        ClosedBar::try_new(inverted_high),
        Err(CoreInvariantError::InvalidOhlcEnvelope { .. })
    ));

    // Negative volume rejected
    let mut neg_vol = sample_bar_input();
    neg_vol.volume = -1.0;
    assert!(matches!(
        ClosedBar::try_new(neg_vol),
        Err(CoreInvariantError::NegativeVolume { .. })
    ));

    // NaN / Inf in required and optional fields rejected
    for (field, mutate) in [
        (
            "open",
            Box::new(|b: &mut ClosedBarInput| b.open = f64::NAN)
                as Box<dyn Fn(&mut ClosedBarInput)>,
        ),
        (
            "high",
            Box::new(|b: &mut ClosedBarInput| b.high = f64::INFINITY),
        ),
        (
            "volume",
            Box::new(|b: &mut ClosedBarInput| b.volume = f64::NEG_INFINITY),
        ),
        (
            "funding_rate",
            Box::new(|b: &mut ClosedBarInput| b.funding_rate = Some(f64::NAN)),
        ),
    ] {
        let mut bar = sample_bar_input();
        mutate(&mut bar);
        assert_eq!(
            ClosedBar::try_new(bar),
            Err(CoreInvariantError::NonFiniteValue { field })
        );
    }

    // Compile-time type isolation: PartialBar must NOT implement Into or AsRef for ClosedBar
    struct IntoProbe<T>(PhantomData<T>);
    trait NotIntoClosedBar {
        fn converts_to_closed_bar(&self) -> bool {
            false
        }
    }
    impl<T> NotIntoClosedBar for &IntoProbe<T> {}
    impl<T: Into<ClosedBar>> IntoProbe<T> {
        fn converts_to_closed_bar(&self) -> bool {
            true
        }
    }

    struct AsRefProbe<T>(PhantomData<T>);
    trait NotAsRefClosedBar {
        fn refs_closed_bar(&self) -> bool {
            false
        }
    }
    impl<T> NotAsRefClosedBar for &AsRefProbe<T> {}
    impl<T: AsRef<ClosedBar>> AsRefProbe<T> {
        fn refs_closed_bar(&self) -> bool {
            true
        }
    }
    struct BarRef(ClosedBar);
    impl AsRef<ClosedBar> for BarRef {
        fn as_ref(&self) -> &ClosedBar {
            &self.0
        }
    }

    assert!(IntoProbe::<ClosedBar>(PhantomData).converts_to_closed_bar());
    assert!(!(&IntoProbe::<PartialBar>(PhantomData)).converts_to_closed_bar());
    assert!(AsRefProbe::<BarRef>(PhantomData).refs_closed_bar());
    assert!(!(&AsRefProbe::<PartialBar>(PhantomData)).refs_closed_bar());

    // PartialBar holds intraday snapshot fields independently
    let partial = PartialBar {
        instrument_id: valid.instrument_id,
        open_time: valid.open_time,
        observed_at: utc(2024, 7, 2, 15, 0, 0),
        last_price: 218.5,
        mark_price: Some(218.45),
        bid_price: Some(218.4),
        ask_price: Some(218.6),
    };
    assert_eq!(partial.instrument_id, valid.instrument_id);

    // InMemoryAsOfCtx enforces strict point-in-time cutoff
    let cutoff = utc(2024, 7, 2, 20, 20, 0);
    let mut ctx = InMemoryAsOfCtx::new(cutoff);
    ctx.insert_f64("sec", "eps_ttm", utc(2024, 5, 3, 21, 0, 0), 6.43);
    ctx.insert_f64("sec", "eps_ttm", utc(2024, 8, 2, 21, 0, 0), 6.75);
    ctx.insert_str("ref", "sector", utc(2024, 1, 1, 0, 0, 0), "Technology");
    ctx.insert_str("ref", "sector", utc(2024, 9, 1, 0, 0, 0), "FutureSector");
    ctx.set_universe_member("SP500", valid.instrument_id, utc(2024, 1, 1, 0, 0, 0), true);
    ctx.set_universe_member(
        "SP500",
        valid.instrument_id,
        utc(2024, 8, 1, 0, 0, 0),
        false,
    );

    assert_eq!(ctx.cutoff_time(), cutoff);
    assert_eq!(ctx.get_asof_f64("sec", "eps_ttm"), Some(6.43));
    assert_eq!(ctx.get_asof_str("ref", "sector"), Some("Technology"));
    assert!(ctx.is_in_pit_universe("SP500", valid.instrument_id));
}

#[test]
fn xnys_calendar_handles_regular_and_early_close_available_at() {
    let cal = XnysCalendar;
    assert_eq!(cal.calendar_id(), "XNYS");

    // Regular session during EDT (UTC-4): 09:30–16:00 ET, available_at 16:20 ET
    let edt_day = date(2024, 7, 2);
    assert!(cal.is_session(edt_day));
    assert_eq!(
        cal.session_bounds(edt_day),
        Some((
            utc(2024, 7, 2, 13, 30, 0),
            utc(2024, 7, 2, 20, 0, 0),
            SessionKind::RegularClose,
        ))
    );
    assert_eq!(
        cal.daily_bar_available_at(edt_day),
        Some(utc(2024, 7, 2, 20, 20, 0))
    );

    // Regular session during EST (UTC-5): 09:30–16:00 ET, available_at 16:20 ET
    let est_day = date(2024, 1, 16);
    assert_eq!(
        cal.session_bounds(est_day),
        Some((
            utc(2024, 1, 16, 14, 30, 0),
            utc(2024, 1, 16, 21, 0, 0),
            SessionKind::RegularClose,
        ))
    );
    assert_eq!(
        cal.daily_bar_available_at(est_day),
        Some(utc(2024, 1, 16, 21, 20, 0))
    );

    // Early closes (13:00 ET close, 13:20 ET available_at):
    // 1. Day after Thanksgiving (EST, UTC-5 -> 18:00 / 18:20 UTC)
    let black_friday = date(2024, 11, 29);
    assert_eq!(
        cal.session_bounds(black_friday),
        Some((
            utc(2024, 11, 29, 14, 30, 0),
            utc(2024, 11, 29, 18, 0, 0),
            SessionKind::EarlyClose,
        ))
    );
    assert_eq!(
        cal.daily_bar_available_at(black_friday),
        Some(utc(2024, 11, 29, 18, 20, 0))
    );

    // 2. Weekday Christmas Eve (EST, UTC-5 -> 18:00 / 18:20 UTC)
    let xmas_eve = date(2024, 12, 24);
    assert_eq!(
        cal.session_bounds(xmas_eve),
        Some((
            utc(2024, 12, 24, 14, 30, 0),
            utc(2024, 12, 24, 18, 0, 0),
            SessionKind::EarlyClose,
        ))
    );
    assert_eq!(
        cal.daily_bar_available_at(xmas_eve),
        Some(utc(2024, 12, 24, 18, 20, 0))
    );

    // 3. Day before Independence Day (EDT, UTC-4 -> 17:00 / 17:20 UTC)
    let july_3 = date(2024, 7, 3);
    assert_eq!(
        cal.session_bounds(july_3),
        Some((
            utc(2024, 7, 3, 13, 30, 0),
            utc(2024, 7, 3, 17, 0, 0),
            SessionKind::EarlyClose,
        ))
    );
    assert_eq!(
        cal.daily_bar_available_at(july_3),
        Some(utc(2024, 7, 3, 17, 20, 0))
    );

    // Closures: weekends, Good Friday, Thanksgiving, Independence Day, Juneteenth (>=2022), Christmas observed
    for closed in [
        date(2024, 7, 6),   // Saturday
        date(2024, 7, 7),   // Sunday
        date(2024, 3, 29),  // Good Friday 2024
        date(2025, 4, 18),  // Good Friday 2025
        date(2024, 7, 4),   // Independence Day
        date(2024, 11, 28), // Thanksgiving
        date(2024, 12, 25), // Christmas
        date(2022, 6, 20),  // Juneteenth observed (first NYSE year)
        date(2024, 6, 19),  // Juneteenth
        date(2021, 12, 24), // Christmas observed on Friday when Dec 25 is Saturday
    ] {
        assert!(!cal.is_session(closed), "{closed} must be closed on XNYS");
        assert_eq!(cal.session_bounds(closed), None);
        assert_eq!(cal.daily_bar_available_at(closed), None);
    }

    // NYSE kept 2021-06-18 and 2021-12-31 open (Rule 7.2 for Saturday New Year's Day)
    assert!(cal.is_session(date(2021, 6, 18)));
    assert!(cal.is_session(date(2021, 12, 31)));

    // prev_sessions skips July 4 holiday and weekend
    assert_eq!(
        cal.prev_sessions(date(2024, 7, 8), 3),
        vec![date(2024, 7, 2), date(2024, 7, 3), date(2024, 7, 5)]
    );

    // Crypto24x7Calendar runs every day 00:00-24:00 UTC
    let crypto = Crypto24x7Calendar;
    assert_eq!(crypto.calendar_id(), "CRYPTO_24X7");
    assert!(crypto.is_session(date(2024, 12, 25)));
    assert_eq!(
        crypto.session_bounds(date(2024, 12, 25)),
        Some((
            utc(2024, 12, 25, 0, 0, 0),
            utc(2024, 12, 26, 0, 0, 0),
            SessionKind::RegularClose,
        ))
    );
    assert_eq!(
        crypto.prev_sessions(date(2024, 7, 6), 2),
        vec![date(2024, 7, 4), date(2024, 7, 5)]
    );
}

#[test]
fn us_fed_filing_calendar_handles_juneteenth_and_new_year_eve_observance() {
    let cal = UsFedFilingCalendar;
    assert_eq!(cal.calendar_id(), "US_FED_FILING");

    // Weekend observance: Saturday -> Friday, Sunday -> Monday
    assert!(!cal.is_session(date(2020, 7, 3))); // 2020-07-04 Sat -> Fri
    assert!(!cal.is_session(date(2021, 7, 5))); // 2021-07-04 Sun -> Mon
    assert!(!cal.is_session(date(2021, 12, 24))); // 2021-12-25 Sat -> Fri
    assert!(!cal.is_session(date(2023, 1, 2))); // 2023-01-01 Sun -> Mon

    // Juneteenth introduced in 2021 (not observed in 2020)
    assert!(cal.is_session(date(2020, 6, 19)));
    assert!(!cal.is_session(date(2021, 6, 18))); // 2021-06-19 Sat -> Fri
    assert!(!cal.is_session(date(2022, 6, 20))); // 2022-06-19 Sun -> Mon
    assert!(!cal.is_session(date(2024, 6, 19)));

    // Cross-year New Year's Day observance: next year Jan 1 on Saturday -> Dec 31 closed
    assert!(!cal.is_session(date(2021, 12, 31))); // 2022-01-01 is Saturday
    assert!(!cal.is_session(date(2027, 12, 31))); // 2028-01-01 is Saturday
    assert!(!cal.is_session(date(2032, 12, 31))); // 2033-01-01 is Saturday
    assert!(cal.is_session(date(2024, 12, 31))); // 2025-01-01 is Wednesday

    // Federal holidays include Columbus Day and Veterans Day, exclude Good Friday and Inauguration Day
    assert!(!cal.is_session(date(2024, 10, 14))); // Columbus Day
    assert!(!cal.is_session(date(2024, 11, 11))); // Veterans Day
    assert!(cal.is_session(date(2024, 3, 29))); // Good Friday is open for federal filings
    assert!(cal.is_session(date(2021, 1, 20))); // Inauguration Day not observed
    assert!(cal.is_session(date(2033, 1, 20))); // Inauguration Day not observed

    // prev_sessions skips cross-year Dec 31 observed holiday and weekend
    assert_eq!(
        cal.prev_sessions(date(2022, 1, 3), 2),
        vec![date(2021, 12, 29), date(2021, 12, 30)]
    );
}

fn rate_bar(open: f64, high: f64, low: f64, close: f64) -> ClosedBarInput {
    ClosedBarInput {
        instrument_id: InstrumentId::from_canonical_key("RATE:EU:DEPO"),
        open,
        high,
        low,
        close,
        turnover: None,
        ..sample_bar_input()
    }
}

#[test]
fn signed_price_domain_accepts_negative_rates_and_checks_ohlc_bounds() {
    use PriceDomain::{PositiveOnly, Signed};

    let negative = rate_bar(-0.50, -0.20, -0.75, -0.30);
    let zero_spread = rate_bar(0.0, 0.0, 0.0, 0.0);
    let crossing = rate_bar(-0.10, 0.20, -0.15, 0.05);
    for input in [negative, zero_spread, crossing] {
        let bar = ClosedBar::try_new_with_domain(input, Signed).expect("signed domain admits");
        assert_eq!(bar.price_domain(), Signed);
        assert_eq!(bar.low, input.low);
        assert!(matches!(
            ClosedBar::try_new_with_domain(input, PositiveOnly),
            Err(CoreInvariantError::NonPositivePrice { .. })
        ));
        // The legacy entry point stays positive-only.
        assert!(matches!(
            ClosedBar::try_new(input),
            Err(CoreInvariantError::NonPositivePrice { .. })
        ));
    }
    let equity = ClosedBar::try_new(sample_bar_input()).expect("positive bar");
    assert_eq!(equity.price_domain(), PositiveOnly);

    // Signed still enforces the OHLC envelope and finiteness.
    assert!(matches!(
        ClosedBar::try_new_with_domain(rate_bar(-0.50, -0.80, -0.40, -0.60), Signed),
        Err(CoreInvariantError::InvalidOhlcEnvelope { .. })
    ));
    assert!(matches!(
        ClosedBar::try_new_with_domain(rate_bar(-0.50, -0.20, -0.75, -0.10), Signed),
        Err(CoreInvariantError::InvalidOhlcEnvelope { .. })
    ));
    assert_eq!(
        ClosedBar::try_new_with_domain(rate_bar(-0.5, -0.2, -0.75, f64::NAN), Signed),
        Err(CoreInvariantError::NonFiniteValue { field: "close" })
    );
    assert_eq!(
        ClosedBar::try_new_with_domain(rate_bar(-0.5, -0.2, f64::NEG_INFINITY, -0.3), Signed),
        Err(CoreInvariantError::NonFiniteValue { field: "low" })
    );

    // The wire form carries the domain, so signed bars round-trip and cannot be relabelled.
    let signed = ClosedBar::try_new_with_domain(negative, Signed).expect("signed bar");
    let json = serde_json::to_string(&signed).expect("serialize");
    assert!(json.contains(r#""price_domain":"signed""#));
    assert_eq!(serde_json::from_str::<ClosedBar>(&json).ok(), Some(signed));
    let relabelled = json.replace(r#""signed""#, r#""positive_only""#);
    assert!(serde_json::from_str::<ClosedBar>(&relabelled).is_err());

    // Sealing a partial snapshot checks its quotes against the same domain.
    let partial = PartialBar {
        instrument_id: negative.instrument_id,
        open_time: negative.open_time,
        observed_at: negative.close_time,
        last_price: -0.30,
        mark_price: None,
        bid_price: Some(-0.31),
        ask_price: Some(-0.29),
    };
    assert!(partial.seal_with_domain(negative, Signed).is_ok());
    assert!(matches!(
        partial.seal_with_domain(negative, PositiveOnly),
        Err(CoreInvariantError::NonPositivePrice { .. })
    ));
    let broken_quote = PartialBar {
        bid_price: Some(f64::NAN),
        ..partial
    };
    assert_eq!(
        broken_quote.seal_with_domain(negative, Signed),
        Err(CoreInvariantError::NonFiniteValue { field: "bid_price" })
    );
    assert_eq!(
        partial.seal_with_domain(negative, PositiveOnly),
        Err(CoreInvariantError::NonPositivePrice {
            field: "last_price",
            value: -0.30
        })
    );

    // Positive domain names the offending field, including the optional mark price.
    let equity = sample_bar_input();
    for mark in [0.0, -1.0] {
        let input = ClosedBarInput {
            mark_close: Some(mark),
            ..equity
        };
        assert_eq!(
            ClosedBar::try_new(input),
            Err(CoreInvariantError::NonPositivePrice {
                field: "mark_close",
                value: mark
            })
        );
        assert!(ClosedBar::try_new_with_domain(input, Signed).is_ok());
    }
    // Turnover may never be negative, whatever the price domain.
    let neg_turnover = ClosedBarInput {
        turnover: Some(-500.0),
        ..equity
    };
    for domain in [PositiveOnly, Signed] {
        assert_eq!(
            ClosedBar::try_new_with_domain(neg_turnover, domain),
            Err(CoreInvariantError::NegativeTurnover { turnover: -500.0 })
        );
    }

    // Sealing must stay inside the partial bar's own instrument and window.
    let other_inst = ClosedBarInput {
        instrument_id: InstrumentId::from_canonical_key("RATE:US:SOFR"),
        ..negative
    };
    assert_eq!(
        partial.seal_with_domain(other_inst, Signed),
        Err(CoreInvariantError::SealMismatch {
            field: "instrument_id"
        })
    );
    let other_window = ClosedBarInput {
        open_time: TimestampUs(negative.open_time.0 + 3_600_000_000),
        close_time: TimestampUs(negative.close_time.0 + 3_600_000_000),
        available_at: TimestampUs(negative.available_at.0 + 3_600_000_000),
        ..negative
    };
    assert_eq!(
        partial.seal_with_domain(other_window, Signed),
        Err(CoreInvariantError::SealMismatch { field: "open_time" })
    );
    let early = PartialBar {
        observed_at: TimestampUs(partial.open_time.0 - 1),
        ..partial
    };
    assert_eq!(
        early.seal_with_domain(negative, Signed),
        Err(CoreInvariantError::ObservedBeforeOpen {
            open_time: partial.open_time.0,
            observed_at: partial.open_time.0 - 1
        })
    );
}

#[test]
fn telemetry_separates_low_cardinality_metric_attrs_and_saturates_lag() {
    use qdp_core::telemetry::{TableCommitMetrics, metric, metric_attr, span_field};

    // No unbounded key may be usable as a metric attribute, and the two sets are disjoint.
    for key in [
        span_field::SNAPSHOT_ID,
        span_field::PARTITION,
        span_field::TRIAL_ID,
    ] {
        assert!(
            !metric_attr::ALL.contains(&key),
            "{key} must stay span-only"
        );
    }
    assert!(
        span_field::ALL
            .iter()
            .all(|k| !metric_attr::ALL.contains(k))
    );
    assert!(
        metric_attr::ALL
            .iter()
            .chain(&span_field::ALL)
            .all(|k| k.starts_with("qdp."))
    );

    let commit = TableCommitMetrics {
        table: "silver.equity_bar_1d".into(),
        owner: "qdp-worker".into(),
        snapshot_id: 42,
        committed_at: utc(2024, 7, 2, 20, 30, 0),
        data_available_upto: utc(2024, 7, 2, 20, 20, 0),
        added_files: 3,
        added_rows: 1_000,
        added_bytes: 65_536,
        cas_attempts: 2,
        duration_us: 1_500_000,
    };
    let points = commit.metric_points();
    assert!(points.contains(&(metric::COMMIT_DURATION.0, 1.5)));
    assert!(points.contains(&(metric::COMMIT_CAS_ATTEMPTS.0, 2.0)));
    assert!(points.contains(&(metric::TABLE_FRESHNESS_LAG.0, 600.0)));

    // Sentinel timestamps saturate instead of overflowing (debug builds would panic).
    let lag = |committed_at: i64, upto: i64| {
        let m = TableCommitMetrics {
            committed_at: TimestampUs(committed_at),
            data_available_upto: TimestampUs(upto),
            ..commit.clone()
        };
        m.metric_points()[5].1
    };
    assert_eq!(lag(i64::MAX, i64::MIN), i64::MAX as f64 / 1e6);
    assert_eq!(lag(i64::MIN, i64::MAX), i64::MIN as f64 / 1e6);
}

#[test]
fn asof_binary_search_handles_out_of_order_inserts_accurately() {
    let (t1, t2, t3) = (
        utc(2024, 1, 10, 0, 0, 0),
        utc(2024, 2, 10, 0, 0, 0),
        utc(2024, 3, 10, 0, 0, 0),
    );
    let inst = InstrumentId::from_canonical_key("EQ:US:MSFT");
    let ctx_at = |cutoff: TimestampUs| {
        let mut ctx = InMemoryAsOfCtx::new(cutoff);
        // Deliberately out of order, with a same-timestamp restatement of t2.
        for (ts, eps, label) in [(t3, 3.0, "c"), (t1, 1.0, "a"), (t2, 2.0, "b")] {
            ctx.insert_f64("sec", "eps", ts, eps);
            ctx.insert_str("ref", "label", ts, label);
        }
        ctx.insert_f64("sec", "eps", t2, 2.5);
        ctx.set_universe_member("IDX", inst, t3, false);
        ctx.set_universe_member("IDX", inst, t1, true);
        ctx
    };
    let one_us = |t: TimestampUs, d: i64| TimestampUs(t.0 + d);

    let before = ctx_at(one_us(t1, -1));
    assert_eq!(before.get_asof_f64("sec", "eps"), None);
    assert_eq!(before.get_asof_str("ref", "label"), None);
    assert!(!before.is_in_pit_universe("IDX", inst));

    let at_t1 = ctx_at(t1);
    assert_eq!(at_t1.get_asof_f64("sec", "eps"), Some(1.0));
    assert!(at_t1.is_in_pit_universe("IDX", inst));

    let at_t2 = ctx_at(t2);
    assert_eq!(at_t2.get_asof_f64("sec", "eps"), Some(2.5));
    assert_eq!(at_t2.get_asof_str("ref", "label"), Some("b"));

    let just_before_t3 = ctx_at(one_us(t3, -1));
    assert_eq!(just_before_t3.get_asof_f64("sec", "eps"), Some(2.5));
    assert!(just_before_t3.is_in_pit_universe("IDX", inst));

    let after = ctx_at(one_us(t3, 1));
    assert_eq!(after.get_asof_f64("sec", "eps"), Some(3.0));
    assert_eq!(after.get_asof_str("ref", "label"), Some("c"));
    assert!(!after.is_in_pit_universe("IDX", inst));

    assert_eq!(after.get_asof_f64("sec", "missing"), None);
    assert_eq!(after.get_asof_f64("missing", "eps"), None);
    assert!(!after.is_in_pit_universe("OTHER", inst));
}

fn run_layer_gate(manifest: &Path) -> Output {
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../scripts/check_layer_deps.py");
    Command::new("python3")
        .arg(script)
        .arg("--manifest-path")
        .arg(manifest)
        .output()
        .expect("python3 must be on PATH")
}

#[test]
fn workspace_platform_crates_never_depend_on_apps_layer() {
    let workspace = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml");
    let real = run_layer_gate(&workspace);
    assert!(
        real.status.success(),
        "{}",
        String::from_utf8_lossy(&real.stderr)
    );
    assert!(String::from_utf8_lossy(&real.stdout).contains("0 crates->apps edges"));

    // Negative fixtures, each in a fresh throwaway workspace under the cargo target tmpdir.
    let base = Path::new(env!("CARGO_TARGET_TMPDIR")).join("layer-gate-fixture");
    let fixture = |case: &str, members: &str, pkgs: &[(&str, &str)]| {
        let root = base.join(case);
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("fixture root");
        let ws = format!("[workspace]\nresolver = \"3\"\nmembers = [{members}]\n");
        fs::write(root.join("Cargo.toml"), ws).expect("fixture workspace");
        for (dir, extra) in pkgs {
            let pkg = root.join(dir);
            fs::create_dir_all(pkg.join("src")).expect("fixture dir");
            fs::write(pkg.join("src/lib.rs"), "").expect("fixture lib");
            let name = dir.rsplit('/').next().expect("package name");
            let toml = format!("[package]\nname = \"{name}\"\nedition = \"2024\"\n{extra}");
            fs::write(pkg.join("Cargo.toml"), toml).expect("fixture manifest");
        }
        let out = run_layer_gate(&root.join("Cargo.toml"));
        fs::remove_dir_all(&root).expect("fixture cleanup");
        assert_eq!(out.status.code(), Some(1), "{case} must fail the gate");
        String::from_utf8_lossy(&out.stderr).into_owned()
    };
    let app = ("apps/fixture-app", "");

    // Direct dev-dependency from a platform crate on an app.
    let direct = fixture(
        "direct",
        "\"crates/*\", \"apps/*\"",
        &[
            app,
            (
                "crates/fixture-platform",
                "[dev-dependencies]\nfixture-app = { path = \"../../apps/fixture-app\" }\n",
            ),
        ],
    );
    assert!(
        direct.contains("fixture-platform -> fixture-app (dev)"),
        "{direct}"
    );

    // Transitive path through a local bridge package that is neither crates/ nor apps/.
    let bridged = fixture(
        "bridged",
        "\"crates/*\", \"apps/*\"",
        &[
            app,
            (
                "bridge/fixture-bridge",
                "[dependencies]\nfixture-app = { path = \"../../apps/fixture-app\" }\n",
            ),
            (
                "crates/fixture-platform",
                "[build-dependencies]\nfixture-bridge = { path = \"../../bridge/fixture-bridge\" }\n",
            ),
        ],
    );
    assert!(
        bridged.contains("fixture-platform -> fixture-bridge (build) -> fixture-app (normal)"),
        "{bridged}"
    );
    // The bridge sits inside the workspace root, so cargo makes it an implicit member.
    assert!(
        bridged.contains("unclassified workspace member fixture-bridge"),
        "{bridged}"
    );

    // A declared member outside crates/ and apps/ is rejected on its own.
    let stray = fixture("stray", "\"tools/*\"", &[("tools/fixture-tool", "")]);
    assert!(
        stray.contains("unclassified workspace member fixture-tool"),
        "{stray}"
    );
}
