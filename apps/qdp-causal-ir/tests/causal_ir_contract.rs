//! Contract tests for `qdp-causal-ir`:
//! 1. Seven formal static causal type rules rejecting all six lookahead classes + arbitrary code.
//! 2. Acyclic AST compilation to `qdp-indicators::Indicator` with 1,200-bar checkpoint equivalence.
//! 3. Three-axis dynamic causal invariance auditor (`fast` < 150 ms & `full`) + poisoned L2 traps.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Mutex, MutexGuard, PoisonError};

/// Contract tests run one at a time so sibling audits do not skew the wall-clock budgets.
fn serial() -> MutexGuard<'static, ()> {
    static LOCK: Mutex<()> = Mutex::new(());
    LOCK.lock().unwrap_or_else(PoisonError::into_inner)
}

use chrono::{Datelike, Duration, NaiveDate, TimeZone, Utc};
use qdp_catalog::{AccessClass, TableOwner};
use qdp_causal_ir::audit::KeyedOut;
use qdp_causal_ir::{
    AsOfDataset, AsOfRunView, AsOfTableMeta, AsOfTarget, AuditAxis, AuditMode, CausalCatalog,
    CompileLimits, CompiledIrIndicator, CrossSectionPanel, CrossSectionTarget, DiagnosticCode,
    FundamentalFact, PanelOut, PitUniverseMeta, TemporalTarget, ThreeAxisAuditor, compile,
    compile_with_limits, synth_bars_on,
};
use qdp_core::{
    ClosedBar, ClosedBarInput, InMemoryAsOfCtx, InstrumentId, LicenseClass, PriceDomain,
    TimestampUs, TradingCalendar, XnysCalendar,
};
use qdp_indicators::{
    AsOfSeries, BackfillRunner, CtxProvider, FieldKind, FieldValue, Indicator, IndicatorError,
    IndicatorOutput, NoAsOf, Sma, assert_checkpoint_equivalence, erase, random_split_pairs,
};

fn mk_bar(
    id: InstrumentId,
    o: TimestampUs,
    c: TimestampUs,
    av: TimestampUs,
    px: f64,
    vol: f64,
) -> ClosedBar {
    ClosedBar::try_new(ClosedBarInput {
        instrument_id: id,
        open_time: o,
        close_time: c,
        available_at: av,
        open: px,
        high: px,
        low: px,
        close: px,
        volume: vol,
        turnover: None,
        mark_close: None,
        funding_rate: None,
    })
    .expect("valid bar")
}

fn demo_catalog() -> CausalCatalog {
    let mut cat = CausalCatalog::new();
    cat.register_pit_universe(PitUniverseMeta::new("us_eq_pit"))
        .expect("register us_eq_pit");
    cat.register_pit_universe(PitUniverseMeta::new("crypto_pit"))
        .expect("register crypto_pit");
    cat.register_asof_table(
        AsOfTableMeta::new("fundamentals", "available_at")
            .with_field("eps", FieldKind::F64)
            .with_field("revenue", FieldKind::F64),
    )
    .expect("register fundamentals");
    cat.register_asof_table(
        AsOfTableMeta::new("meta", "available_at").with_field("sector", FieldKind::Tag),
    )
    .expect("register meta");
    // Unchecked misconfigured table owner with forbidden `period_end` column.
    cat.register_table_owner_unchecked(&TableOwner {
        table_fqn: "bad_fundamentals".to_owned(),
        table_owner: "qdp-etl".to_owned(),
        access_class: AccessClass::Metered,
        pit_time_col: "period_end".to_owned(),
        license_class: LicenseClass::SyntheticPublic,
    });
    cat
}

fn assert_rejected(src: &str, catalog: &CausalCatalog, expected_code: &str, label: &str) {
    let err = compile("adversarial", src, catalog).expect_err(&format!(
        "case `{label}` must be rejected with {expected_code}"
    ));
    assert_eq!(
        err.code_str(),
        expected_code,
        "case `{label}` produced wrong code: {err}"
    );
    assert!(
        err.span.start.line >= 1 && err.span.start.col >= 1,
        "case `{label}` missing line/col span: {:?}",
        err.span
    );
    assert!(
        err.span.end_byte >= err.span.start_byte,
        "case `{label}` invalid byte span: {:?}",
        err.span
    );
}

#[test]
fn static_typechecker_blocks_all_six_lookahead_classes_with_exact_codes() {
    let _serial = serial();
    let cat = demo_catalog();

    // 1. T-Lag (negative lag, lead, zero diff/pct_change, non-constant lag)
    let lag_cases = [
        ("lead_call", "emit { x: lead(close, 1) };"),
        ("negative_lag", "emit { x: lag(close, -1) };"),
        ("zero_diff", "emit { x: diff(close, 0) };"),
        ("negative_pct_change", "emit { x: pct_change(close, -2) };"),
        (
            "dynamic_lag_offset",
            "let k = 3;\nemit { x: lag(close, k) };",
        ),
        ("shift_alias", "emit { x: shift(close, 1) };"),
    ];
    for (label, src) in lag_cases {
        assert_rejected(src, &cat, "E_T_LAG", label);
    }

    // 2. T-NoGlobal (unbounded global stats & invalid rolling windows)
    let global_cases = [
        ("global_mean", "emit { x: mean(close) };"),
        ("global_std", "emit { x: std(close) };"),
        ("global_zscore", "emit { x: zscore(close) };"),
        ("global_min", "emit { x: min(close) };"),
        ("global_max", "emit { x: max(close) };"),
        ("global_pca", "emit { x: pca(close) };"),
        ("zero_window", "emit { x: rolling_mean(close, 0) };"),
        ("std_window_1", "emit { x: rolling_std(close, 1) };"),
        (
            "dynamic_window",
            "let w = 5;\nemit { x: rolling_mean(close, w) };",
        ),
    ];
    for (label, src) in global_cases {
        assert_rejected(src, &cat, "E_T_NO_GLOBAL", label);
    }

    // 3. T-CrossSection (static ticker arrays, unregistered PitUniverse, mismatched universes)
    let cs_cases = [
        (
            "static_ticker_list",
            "emit { x: cs_rank(close, [\"AAPL\", \"MSFT\", \"NVDA\"]) };",
        ),
        (
            "unregistered_universe",
            "emit { x: cs_zscore(close, \"sp500_unregistered\") };",
        ),
        (
            "neutralize_static_list",
            "emit { x: cs_neutralize(close, volume, [\"BTC\", \"ETH\"]) };",
        ),
        (
            "mixed_pit_universes",
            "let a = cs_rank(close, \"us_eq_pit\");\nlet b = cs_rank(close, \"crypto_pit\");\nemit { x: a + b };",
        ),
    ];
    for (label, src) in cs_cases {
        assert_rejected(src, &cat, "E_T_CROSS_SECTION", label);
    }

    // 4. T-Resample (bare resample / unclosed htf / invalid freq or calendar)
    let resample_cases = [
        ("bare_resample", "emit { x: resample(close, \"1W\") };"),
        ("unclosed_htf", "emit { x: htf(close, \"1D\") };"),
        (
            "bad_freq",
            "emit { x: resample_closed(close, \"7Q\", \"XNYS\") };",
        ),
        (
            "bad_calendar",
            "emit { x: resample_closed(close, \"1W\", \"MARS_EX\") };",
        ),
    ];
    for (label, src) in resample_cases {
        assert_rejected(src, &cat, "E_T_RESAMPLE", label);
    }

    // 5. T-AsOf (period_end join, misconfigured catalog table, unregistered source, bare join)
    let asof_cases = [
        (
            "join_on_period_end_two_arg",
            "emit { x: asof(\"fundamentals\", \"eps\", join_on = \"period_end\") };",
        ),
        (
            "join_on_period_end_member",
            "emit { x: asof(fundamentals.eps, join_on = \"period_end\") };",
        ),
        (
            "catalog_table_with_period_end",
            "emit { x: asof(bad_fundamentals.eps) };",
        ),
        (
            "unregistered_asof_source",
            "emit { x: asof(\"unknown_filings\", \"eps\") };",
        ),
        ("bare_join", "emit { x: join(fundamentals, close) };"),
        ("unwrapped_member", "emit { x: fundamentals.eps };"),
    ];
    for (label, src) in asof_cases {
        assert_rejected(src, &cat, "E_T_ASOF", label);
    }
    let reg_err = CausalCatalog::new()
        .register_asof_table(
            AsOfTableMeta::new("sec_10q", "period_end").with_field("eps", FieldKind::F64),
        )
        .expect_err("catalog must reject period_end at registration boundary");
    assert_eq!(reg_err.code, DiagnosticCode::AsOf);

    // M1: Reject empty-field AsOf tables, empty TableOwner, undeclared fields, and duplicate named args.
    let empty_err = CausalCatalog::new()
        .register_asof_table(AsOfTableMeta::new("empty_tbl", "available_at"))
        .expect_err("catalog must reject AsOfTableMeta with no declared fields");
    assert_eq!(empty_err.code, DiagnosticCode::AsOf);
    let mut owner_cat = demo_catalog();
    let ok_owner = TableOwner {
        table_fqn: "owner_no_fields".to_owned(),
        table_owner: "qdp-etl".to_owned(),
        access_class: AccessClass::Metered,
        pit_time_col: "available_at".to_owned(),
        license_class: LicenseClass::SyntheticPublic,
    };
    owner_cat.register_table_owner_unchecked(&ok_owner);
    assert_rejected(
        "emit { x: asof(owner_no_fields.eps) };",
        &owner_cat,
        "E_T_ASOF",
        "empty_table_owner_rejected",
    );
    owner_cat
        .register_table_owner_with_fields(&ok_owner, [("eps".to_owned(), FieldKind::F64)])
        .expect("register owner with explicit fields");
    compile(
        "owner_with_fields",
        "emit { x: asof(owner_no_fields.eps) };",
        &owner_cat,
    )
    .expect("compile after registering explicit fields");
    assert_rejected(
        "emit { x: asof(fundamentals.misspelled_col) };",
        &cat,
        "E_T_ASOF",
        "undeclared_asof_field",
    );
    assert_rejected(
        "emit { x: asof(\"fundamentals\", \"eps\", join_on = \"period_end\", join_on = \"available_at\") };",
        &cat,
        "E_SYNTAX",
        "duplicate_join_on_named_arg",
    );

    // 6. T-BarBoundary (unsealed/partial/future bar fields)
    let boundary_cases = [
        ("partial_close", "emit { x: partial_close };"),
        ("unsealed_high", "emit { x: unsealed_high };"),
        ("next_close", "emit { x: next_close };"),
        ("future_open", "emit { x: future_open };"),
        ("partial_bar_member", "emit { x: partial_bar.last_price };"),
        ("intraday_last_price", "emit { x: last_price };"),
    ];
    for (label, src) in boundary_cases {
        assert_rejected(src, &cat, "E_T_BAR_BOUNDARY", label);
    }

    // 7. T-NoArbitraryCode (dynamic script constructs at statement and expression levels)
    let code_cases = [
        ("eval_expr", "emit { x: eval(\"close + 1\") };"),
        ("exec_expr", "let a = exec(\"import os\");\nemit { x: a };"),
        (
            "python_expr",
            "emit { x: python(\"df['close'].shift(-1)\") };",
        ),
        ("sql_expr", "emit { x: sql(\"SELECT close FROM bars\") };"),
        ("import_stmt", "import os;\nemit { x: close };"),
        ("def_stmt", "def leak(x):\nemit { x: close };"),
    ];
    for (label, src) in code_cases {
        assert_rejected(src, &cat, "E_T_NO_ARBITRARY_CODE", label);
    }

    // Acyclic & structural invariants (forward ref, self-cycle, duplicates, limits)
    assert_rejected(
        "let a = b + 1.0;\nlet b = close;\nemit { x: a };",
        &cat,
        "E_FORWARD_OR_CYCLE_REF",
        "forward_ref",
    );
    assert_rejected(
        "let a = a + 1.0;\nemit { x: a };",
        &cat,
        "E_FORWARD_OR_CYCLE_REF",
        "self_cycle",
    );
    assert_rejected(
        "let a = close;\nlet a = open;\nemit { x: a };",
        &cat,
        "E_DUPLICATE_BINDING",
        "dup_let",
    );
    assert_rejected(
        "emit { x: close, x: open };",
        &cat,
        "E_DUPLICATE_EMIT",
        "dup_emit",
    );
    assert_rejected(
        "emit { x: unknown_var };",
        &cat,
        "E_UNDECLARED_IDENT",
        "undeclared",
    );
    let tiny = CompileLimits {
        max_ast_nodes: 4,
        ..CompileLimits::default()
    };
    let limit_err = compile_with_limits(
        "too_many_nodes",
        "emit { x: (close + open) * (high - low) + volume };",
        &cat,
        tiny,
    )
    .expect_err("must enforce max_ast_nodes");
    assert_eq!(limit_err.code_str(), "E_LIMIT_EXCEEDED");

    // M3: Long left-associative binary chain exceeding max_ast_depth must fail with E_LIMIT_EXCEEDED.
    let chain_terms = vec!["close"; 70].join(" + ");
    let chain_src = format!("emit {{ x: {chain_terms} }};");
    assert_rejected(
        &chain_src,
        &cat,
        "E_LIMIT_EXCEEDED",
        "left_assoc_depth_chain",
    );
}

fn xnys_daily_bars(inst: InstrumentId, count: usize) -> Vec<ClosedBar> {
    let cal = XnysCalendar;
    let mut date = NaiveDate::from_ymd_opt(2020, 1, 2).expect("valid start date");
    let mut bars = Vec::with_capacity(count);
    let mut price = 100.0f64;
    let mut i = 0usize;
    while bars.len() < count {
        if let Some((open_t, close_t, _)) = cal.session_bounds(date) {
            let drift = ((i % 13) as f64 - 5.5) * 0.004;
            price = (price * (1.0 + drift)).max(10.0);
            let open = (price * 0.997).max(1.0);
            let high = open.max(price) * 1.008;
            let low = (open.min(price) * 0.992).max(1.0);
            let avail = cal.daily_bar_available_at(date).unwrap_or(close_t);
            let bar = ClosedBar::try_new(ClosedBarInput {
                instrument_id: inst,
                open_time: open_t,
                close_time: close_t,
                available_at: avail,
                open,
                high,
                low,
                close: price,
                volume: 100_000.0 + (i as f64) * 25.0,
                turnover: Some(price * 100_000.0),
                mark_close: Some(price),
                funding_rate: Some(0.0001),
            })
            .expect("valid XNYS bar");
            bars.push(bar);
            i += 1;
        }
        date += Duration::days(1);
    }
    bars
}

#[test]
fn compiled_ast_executes_on_fold_kernel_and_passes_checkpoint_equivalence() {
    let _serial = serial();
    let cat = demo_catalog();
    let src = r#"
        // Composite causal indicator covering lag, rolling, smoothing, expanding,
        // calendar-sealed weekly resample, point-in-time AsOf fundamentals, and Tag bands.
        let ret1 = pct_change(close, 1);
        let sma20 = rolling_mean(close, 20);
        let z20 = rolling_zscore(close, 20);
        let ema12 = rolling_ema(close, 12);
        let rma14 = rolling_rma(high - low, 14);
        let exp_mu = expanding_mean(ret1);
        let exp_sd = expanding_std(ret1);
        let weekly_close = resample_closed(close, "1W", "XNYS");
        let weekly_vol = resample_closed(volume, "1W", "XNYS", "sum");
        let eps = asof(fundamentals.eps);
        let pe = close / eps;
        let zero_div_guard = close / (close - close);
        let regime = if_else(
            z20 > 1.25,
            "upper_band",
            if_else(z20 < -1.25, "lower_band", "neutral")
        );
        emit {
            ret1: ret1,
            sma20: sma20,
            z20: z20,
            ema12: ema12,
            rma14: rma14,
            exp_mu: exp_mu,
            exp_sd: exp_sd,
            weekly_close: weekly_close,
            weekly_vol: weekly_vol,
            pe: pe,
            zero_div_guard: zero_div_guard,
            regime: regime,
            is_above_weekly: close > weekly_close,
        };
    "#;

    let compiled = compile("composite_causal_v2", src, &cat).expect("valid Causal-IR v2 program");
    assert_eq!(compiled.spec().warmup_bars(), 20);
    assert_eq!(
        compiled.spec().outputs().get("regime"),
        Some(&FieldKind::Tag)
    );
    assert_eq!(
        compiled.spec().outputs().get("is_above_weekly"),
        Some(&FieldKind::Bool)
    );

    let inst = InstrumentId::from_canonical_key("XNYS:TEST");
    let bars = xnys_daily_bars(inst, 1_200);
    let mut asof = AsOfSeries::new();
    for q in 0..20 {
        let idx = (q * 60).min(bars.len() - 1);
        asof.insert_f64(
            "fundamentals",
            "eps",
            bars[idx].available_at,
            2.0 + 0.25 * q as f64,
        );
    }

    let dyn_ind = erase(compiled.clone());
    let splits = random_split_pairs(bars.len(), 24, 0x2026_1205);
    assert_checkpoint_equivalence(dyn_ind.as_ref(), &bars, &asof, &splits);

    // Verify runtime semantics: zero-division -> Null, Tag outputs match z20 thresholds,
    // and resample_closed never leaks mid-week before the week's final trading session closes.
    let mut state = compiled.init_state();
    let mut outputs = Vec::with_capacity(bars.len());
    for bar in &bars {
        let view = asof.ctx_for(bar);
        outputs.push(compiled.update(&mut state, bar, view.as_ref()));
    }
    assert!(
        outputs
            .iter()
            .all(|o| o.get("zero_div_guard") == Some(&FieldValue::Null)),
        "division by zero must deterministically emit Null"
    );
    let tags: BTreeSet<String> = outputs
        .iter()
        .filter_map(|o| match o.get("regime") {
            Some(FieldValue::Tag(t)) => Some(t.clone()),
            _ => None,
        })
        .collect();
    assert!(tags.contains("neutral"), "expected neutral regime tags");

    // Check mid-week sealing invariant on ISO week 3 (2020-01-13 Mon .. 2020-01-17 Fri):
    // Mon-Thu must retain week 2's Friday close; Friday close must seal week 3's close.
    let w2_fri_idx = bars
        .iter()
        .position(|b| {
            b.open_time.to_datetime_utc().map(|d| d.date_naive())
                == NaiveDate::from_ymd_opt(2020, 1, 10)
        })
        .expect("2020-01-10 Friday bar present");
    let w2_close = FieldValue::f64_or_null(bars[w2_fri_idx].close);
    assert_eq!(outputs[w2_fri_idx].get("weekly_close"), Some(&w2_close));
    for offset in 1..=4 {
        // Mon 1/13 .. Thu 1/16 are mid-week: must still show prior sealed week 2 close!
        assert_eq!(
            outputs[w2_fri_idx + offset].get("weekly_close"),
            Some(&w2_close),
            "mid-week bar offset {offset} leaked unclosed weekly value"
        );
    }
    let w3_fri_idx = w2_fri_idx + 5; // Fri 2020-01-17
    assert_eq!(
        outputs[w3_fri_idx].get("weekly_close"),
        Some(&FieldValue::f64_or_null(bars[w3_fri_idx].close)),
        "Friday session close must seal the week's resample_closed value"
    );

    // H4: Canonical spec_hash is whitespace/comment-invariant and changes on catalog column edits
    // (rejecting checkpoints from a different disclosure or PIT column binding).
    let src_a = r#"emit { pe: close / asof(fundamentals.eps), r: cs_rank(close, "us_eq_pit") };"#;
    let src_ws = "// comment\nemit {\n  pe:   close  /  asof( fundamentals.eps ),\n  r: cs_rank(  close ,\n    \"us_eq_pit\" )\n};\n";
    let i_a = compile("canon_hash", src_a, &cat).expect("i_a");
    let i_ws = compile("canon_hash", src_ws, &cat).expect("i_ws");
    assert_eq!(i_a.spec().spec_hash(), i_ws.spec().spec_hash());
    let mut cat_filed = demo_catalog();
    cat_filed
        .register_asof_table(
            AsOfTableMeta::new("fundamentals", "filed_at").with_field("eps", FieldKind::F64),
        )
        .expect("filed_at");
    let i_filed = compile("canon_hash", src_a, &cat_filed).expect("i_filed");
    assert_ne!(i_a.spec().spec_hash(), i_filed.spec().spec_hash());
    let dyn_a = erase(i_a);
    let dyn_filed = erase(i_filed);
    let ckpt_a = dyn_a
        .dump_state(&dyn_a.init_state())
        .expect("dump checkpoint");
    assert!(matches!(
        dyn_filed.load_state(&ckpt_a),
        Err(IndicatorError::SpecMismatch { .. })
    ));
    let mut cat_pit = demo_catalog();
    let mut u_alt = PitUniverseMeta::new("us_eq_pit");
    u_alt.available_at_col = "disclosed_at".into();
    cat_pit.register_pit_universe(u_alt).expect("alt pit");
    let i_pit = compile("canon_hash", src_a, &cat_pit).expect("i_pit");
    assert_ne!(dyn_a.spec().spec_hash(), i_pit.spec().spec_hash());
    assert!(matches!(
        erase(i_pit).load_state(&ckpt_a),
        Err(IndicatorError::SpecMismatch { .. })
    ));

    // H1: Late old bar (Mon close disclosed Wed, Tue close disclosed Tue) must NOT leak into Tue
    // for lag, rolling, ema, expanding, or cross-section, and checkpoint resume must match.
    let late_ind = compile(
        "late_guard",
        r#"emit { l1: lag(close, 1), r2: rolling_mean(close, 2), e2: rolling_ema(close, 2), em: expanding_mean(close) };"#,
        &cat,
    )
    .expect("compile late_guard");
    let d0 = Utc
        .with_ymd_and_hms(2024, 4, 1, 0, 0, 0)
        .single()
        .expect("d0")
        .timestamp_micros();
    let day = 86_400_000_000i64;
    let mk_b = |id, od: i64, avd: i64, px: f64| {
        let (o, c, av) = (
            TimestampUs(d0 + od * day),
            TimestampUs(d0 + (od + 1) * day),
            TimestampUs(d0 + avd * day),
        );
        mk_bar(id, o, c, av, px, 100.0)
    };
    let run_late = |mon_px: f64| {
        let bs = [
            mk_b(inst, 0, 3, mon_px), // Mon bar, disclosed Wed!
            mk_b(inst, 1, 2, 200.0),  // Tue bar, disclosed Tue!
            mk_b(inst, 2, 3, 300.0),  // Wed bar, disclosed Wed!
        ];
        let mut st = late_ind.init_state();
        let outs: Vec<_> = bs
            .iter()
            .map(|b| late_ind.update(&mut st, b, NoAsOf.ctx_for(b).as_ref()))
            .collect();
        // Verify checkpoint round-trip between Bar 0 and Bar 1 matches bit-for-bit.
        let dyn_l = erase(late_ind.clone());
        let mut ds1 = dyn_l.init_state();
        let o0 = dyn_l
            .update(&mut ds1, &bs[0], NoAsOf.ctx_for(&bs[0]).as_ref())
            .expect("o0");
        let ck = dyn_l.dump_state(&ds1).expect("ck");
        let mut ds2 = dyn_l.load_state(&ck).expect("load");
        let o1 = dyn_l
            .update(&mut ds2, &bs[1], NoAsOf.ctx_for(&bs[1]).as_ref())
            .expect("o1");
        let o2 = dyn_l
            .update(&mut ds2, &bs[2], NoAsOf.ctx_for(&bs[2]).as_ref())
            .expect("o2");
        assert_eq!(vec![o0, o1, o2], outs);
        outs
    };
    let l_lo = run_late(100.0);
    let l_hi = run_late(9_999.0);
    // Tue (index 1) must be byte-identical regardless of Mon's Wed-disclosed close!
    assert_eq!(l_lo[1].canonical_bytes(), l_hi[1].canonical_bytes());
    assert_eq!(l_lo[1].get("l1"), Some(&FieldValue::Null));
    assert_eq!(l_lo[1].get("r2"), Some(&FieldValue::Null));
    assert_eq!(l_lo[1].get("e2"), Some(&FieldValue::Null));
    assert_eq!(l_lo[1].get("em"), Some(&FieldValue::f64_or_null(200.0)));
    // Wed (index 2) now legally sees Mon + Tue + Wed.
    assert_eq!(l_lo[2].get("l1"), Some(&FieldValue::f64_or_null(200.0)));
    assert_ne!(l_lo[2].get("em"), l_hi[2].get("em"));

    // H1 panel: Late Mon bar on A must NOT leak into Tue's `cs_rank(lag(close, 1))`.
    let cs_lag = compile(
        "cs_lag",
        r#"emit { r: cs_rank(lag(close, 1), "us_eq_pit") };"#,
        &cat,
    )
    .expect("cs_lag");
    let run_panel_late = |mon_a: f64| {
        let ts = vec![TimestampUs(d0), TimestampUs(d0 + day)];
        let mut p = CrossSectionPanel::new("us_eq_pit", ts.clone());
        let (a, b, c) = (
            InstrumentId::from_canonical_key("LATE:A"),
            InstrumentId::from_canonical_key("LATE:B"),
            InstrumentId::from_canonical_key("LATE:C"),
        );
        for id in [a, b, c] {
            p.set_pit_member(id, ts[0], true);
        }
        p.insert_bar(mk_b(a, 0, 3, mon_a)); // A Mon disclosed Wed
        p.insert_bar(mk_b(a, 1, 2, 50.0));
        p.insert_bar(mk_b(b, 0, 1, 20.0));
        p.insert_bar(mk_b(b, 1, 2, 25.0));
        p.insert_bar(mk_b(c, 0, 1, 40.0));
        p.insert_bar(mk_b(c, 1, 2, 45.0));
        (cs_lag.evaluate_cross_section(&p), a, b, c, ts[1])
    };
    let (pl1, la, lb, lc, tue_t) = run_panel_late(10.0);
    let (pl2, _, _, _, _) = run_panel_late(9_999.0);
    for id in [la, lb, lc] {
        assert_eq!(pl1[&id][&tue_t], pl2[&id][&tue_t]);
    }
    assert_eq!(pl1[&la][&tue_t].get("r"), Some(&FieldValue::Null));

    // H2: PIT membership bitemporal axes (pre-announcement vs retroactive correction & revision).
    let rank_ind = compile(
        "pit_bi",
        r#"emit { r: cs_rank(close, "us_eq_pit") };"#,
        &cat,
    )
    .expect("pit_bi");
    let (mon, tue, wed, thu) = (
        TimestampUs(d0),
        TimestampUs(d0 + day),
        TimestampUs(d0 + 2 * day),
        TimestampUs(d0 + 3 * day),
    );
    let (pa, pb, pc) = (
        InstrumentId::from_canonical_key("PIT:A"),
        InstrumentId::from_canonical_key("PIT:B"),
        InstrumentId::from_canonical_key("PIT:C"),
    );
    // Case 2a: C announced Mon (avail=Mon), effective after Tue close (Wed) -> NOT in pool on Tue!
    let mut p_pre = CrossSectionPanel::new("us_eq_pit", vec![mon, tue, wed]);
    p_pre.set_pit_member(pa, mon, true);
    p_pre.set_pit_member(pb, mon, true);
    p_pre.set_pit_interval(pc, TimestampUs(wed.0 + 1), None, mon, true);
    for (id, px) in [(pa, 10.0), (pb, 20.0), (pc, 30.0)] {
        for od in 0..3 {
            p_pre.insert_bar(mk_b(id, od, od + 1, px));
        }
    }
    let out_pre = rank_ind.evaluate_cross_section(&p_pre);
    assert_eq!(out_pre[&pc][&tue].get("r"), Some(&FieldValue::Null));
    assert_eq!(
        out_pre[&pb][&tue].get("r"),
        Some(&FieldValue::f64_or_null(1.0))
    );
    assert_eq!(
        out_pre[&pc][&wed].get("r"),
        Some(&FieldValue::f64_or_null(1.0))
    );
    assert_eq!(
        out_pre[&pb][&wed].get("r"),
        Some(&FieldValue::f64_or_null(0.5))
    );

    // Case 2b: C effective Mon, disclosed/corrected Wed -> Tue real-time excludes C,
    // while Thu retrospective recalculation of Tue includes C; Wed revision [Mon, Tue) excludes Tue!
    let wed_disclose = TimestampUs(d0 + 3 * day);
    let mut p_ret = CrossSectionPanel::new("us_eq_pit", vec![mon, tue, wed, thu]);
    p_ret.set_pit_member(pa, mon, true);
    p_ret.set_pit_member(pb, mon, true);
    p_ret.set_pit_interval(pc, mon, None, wed_disclose, true);
    for (id, px) in [(pa, 10.0), (pb, 20.0), (pc, 30.0)] {
        for od in 0..4 {
            p_ret.insert_bar(mk_b(id, od, od + 1, px));
        }
    }
    let tue_rt = rank_ind.evaluate_cross_section(&p_ret);
    assert_eq!(tue_rt[&pc][&tue].get("r"), Some(&FieldValue::Null));
    assert_eq!(
        tue_rt[&pb][&tue].get("r"),
        Some(&FieldValue::f64_or_null(1.0))
    );
    let tue_as_tue = rank_ind.evaluate_cross_section_at(&p_ret, tue, TimestampUs(d0 + 2 * day));
    assert_eq!(tue_as_tue[&pc].get("r"), Some(&FieldValue::Null));
    let tue_as_thu = rank_ind.evaluate_cross_section_at(&p_ret, tue, TimestampUs(d0 + 4 * day));
    assert_eq!(
        tue_as_thu[&pc].get("r"),
        Some(&FieldValue::f64_or_null(1.0))
    );
    assert_eq!(
        tue_as_thu[&pb].get("r"),
        Some(&FieldValue::f64_or_null(0.5))
    );
    // Revision override: later available_at revises [Mon, None) to [Mon, Tue) -> excluded at (Tue, Thu).
    p_ret.set_pit_interval(
        pc,
        mon,
        Some(tue),
        TimestampUs(d0 + 3 * day + 60_000_000),
        true,
    );
    let tue_rev = rank_ind.evaluate_cross_section_at(&p_ret, tue, TimestampUs(d0 + 4 * day));
    assert_eq!(tue_rev[&pc].get("r"), Some(&FieldValue::Null));

    // H3: Single-instrument update without panel context MUST emit Null (never 0.5 / 0.0),
    // and degenerate panels (all-tied rank, zero-variance continuous expose) emit Null.
    let cs_no_panel = compile(
        "cs_null",
        r#"let r = cs_rank(close, "us_eq_pit"); let n = cs_neutralize(close, asof(meta.sector), "us_eq_pit"); emit { r: r, n: n, ma: rolling_mean(r, 2) };"#,
        &cat,
    )
    .expect("cs_null");
    let mut mem_ctx = InMemoryAsOfCtx::new(bars[0].available_at);
    mem_ctx.set_universe_member("us_eq_pit", inst, TimestampUs(0), true);
    mem_ctx.insert_str("meta", "sector", TimestampUs(0), "tech");
    let mut st_np = cs_no_panel.init_state();
    let o_np1 = cs_no_panel.update(&mut st_np, &bars[0], &mem_ctx);
    let o_np2 = cs_no_panel.update(&mut st_np, &bars[1], &mem_ctx);
    for o in [&o_np1, &o_np2] {
        assert_eq!(o.get("r"), Some(&FieldValue::Null));
        assert_eq!(o.get("n"), Some(&FieldValue::Null));
        assert_eq!(o.get("ma"), Some(&FieldValue::Null));
    }
    let mut p_tie = CrossSectionPanel::new("us_eq_pit", vec![mon]);
    for id in [pa, pb, pc] {
        p_tie.set_pit_member(id, mon, true);
        p_tie.insert_bar(mk_b(id, 0, 1, 50.0));
    }
    let out_tie = rank_ind.evaluate_cross_section(&p_tie);
    for id in [pa, pb, pc] {
        assert_eq!(out_tie[&id][&mon].get("r"), Some(&FieldValue::Null));
    }
    let neut_zero = compile(
        "neut_z",
        r#"emit { n: cs_neutralize(close, volume, "us_eq_pit") };"#,
        &cat,
    )
    .expect("neut_z");
    let out_nz = neut_zero.evaluate_cross_section(&p_tie);
    for id in [pa, pb, pc] {
        assert_eq!(out_nz[&id][&mon].get("n"), Some(&FieldValue::Null));
    }

    // M2: XNYS weekend/off-hours bars do not fabricate buckets; straddling bars do not pollute prior bucket.
    let xnys_1d = compile(
        "xnys_1d",
        r#"emit { d: resample_closed(close, "1D", "XNYS") };"#,
        &cat,
    )
    .expect("xnys_1d");
    let mut st_1d = xnys_1d.init_state();
    let (fri_o, fri_c, _) = XnysCalendar
        .session_bounds(NaiveDate::from_ymd_opt(2024, 1, 5).expect("fri"))
        .expect("fri session");
    let fri_bar = mk_bar(inst, fri_o, fri_c, fri_c, 100.0, 10.0);
    let sat_o = TimestampUs(
        Utc.with_ymd_and_hms(2024, 1, 6, 0, 0, 0)
            .single()
            .expect("sat")
            .timestamp_micros(),
    );
    let sat_c = TimestampUs(sat_o.0 + day);
    let sat_bar = mk_bar(inst, sat_o, sat_c, sat_c, 999.0, 10.0);
    let mut st_sat = xnys_1d.init_state();
    assert_eq!(
        xnys_1d
            .update(&mut st_sat, &sat_bar, NoAsOf.ctx_for(&sat_bar).as_ref())
            .get("d"),
        Some(&FieldValue::Null)
    );
    assert_eq!(
        xnys_1d
            .update(&mut st_1d, &fri_bar, NoAsOf.ctx_for(&fri_bar).as_ref())
            .get("d"),
        Some(&FieldValue::f64_or_null(100.0))
    );
    assert_eq!(
        xnys_1d
            .update(&mut st_1d, &sat_bar, NoAsOf.ctx_for(&sat_bar).as_ref())
            .get("d"),
        Some(&FieldValue::f64_or_null(100.0))
    );
    let fed_1d = compile(
        "fed_1d",
        r#"emit { d: resample_closed(close, "1D", "US_FED_FILING") };"#,
        &cat,
    )
    .expect("fed_1d");
    assert_eq!(
        fed_1d
            .update(
                &mut fed_1d.init_state(),
                &sat_bar,
                NoAsOf.ctx_for(&sat_bar).as_ref()
            )
            .get("d"),
        Some(&FieldValue::Null)
    );
    let xnys_5m = compile(
        "xnys_5m",
        r#"emit { c: resample_closed(close, "5m", "XNYS") };"#,
        &cat,
    )
    .expect("xnys_5m");
    let (oo, oc) = (
        TimestampUs(fri_c.0 + 3_600_000_000),
        TimestampUs(fri_c.0 + 3_900_000_000),
    );
    let off_bar = mk_bar(inst, oo, oc, oc, 777.0, 1.0);
    assert_eq!(
        xnys_5m
            .update(
                &mut xnys_5m.init_state(),
                &off_bar,
                NoAsOf.ctx_for(&off_bar).as_ref()
            )
            .get("c"),
        Some(&FieldValue::Null)
    );
    // Straddling bar crossing 5m bucket end must not contaminate previous bucket.
    let rs_5m = compile(
        "rs_5m",
        r#"emit { c: resample_closed(close, "5m", "CRYPTO_24X7") };"#,
        &cat,
    )
    .expect("rs_5m");
    let mut st_5m = rs_5m.init_state();
    let mk_m = |m0: i64, m1: i64, px: f64| {
        let (o, c) = (
            TimestampUs(d0 + m0 * 60_000_000),
            TimestampUs(d0 + m1 * 60_000_000),
        );
        mk_bar(inst, o, c, c, px, 1.0)
    };
    let (b_a, b_straddle, b_next) = (mk_m(0, 3, 100.0), mk_m(3, 7, 999.0), mk_m(7, 10, 200.0));
    assert_eq!(
        rs_5m
            .update(&mut st_5m, &b_a, NoAsOf.ctx_for(&b_a).as_ref())
            .get("c"),
        Some(&FieldValue::Null)
    );
    assert_eq!(
        rs_5m
            .update(
                &mut st_5m,
                &b_straddle,
                NoAsOf.ctx_for(&b_straddle).as_ref()
            )
            .get("c"),
        Some(&FieldValue::Null)
    );
    // Bucket 1 seals at 10m; straddling 999.0 never entered bucket 0 or bucket 1!
    assert_eq!(
        rs_5m
            .update(&mut st_5m, &b_next, NoAsOf.ctx_for(&b_next).as_ref())
            .get("c"),
        Some(&FieldValue::f64_or_null(200.0))
    );
}

/// Poisoned L2 indicator #1: peeks one bar into the future (`bars[i + 1].close`).
struct PoisonedFuturePeekL2;

impl TemporalTarget for PoisonedFuturePeekL2 {
    fn name(&self) -> &str {
        "poisoned_future_peek_l2"
    }

    fn evaluate_series(&self, bars: &[ClosedBar], _ctx: &dyn CtxProvider) -> Vec<IndicatorOutput> {
        (0..bars.len())
            .map(|i| {
                let leak = bars
                    .get(i + 1)
                    .map(|b| (b.close - bars[i].close) / bars[i].close);
                IndicatorOutput::new().with_f64("alpha", leak)
            })
            .collect()
    }
}

/// Poisoned L2 indicator #2: static survivor-bias cross-section rank using instruments alive at t_end.
struct PoisonedSurvivorshipL2;

impl CrossSectionTarget for PoisonedSurvivorshipL2 {
    fn name(&self) -> &str {
        "poisoned_survivorship_l2"
    }

    fn evaluate_panel(
        &self,
        panel: &CrossSectionPanel,
    ) -> BTreeMap<InstrumentId, BTreeMap<TimestampUs, IndicatorOutput>> {
        let Some(&t_end) = panel.timestamps.last() else {
            return BTreeMap::new();
        };
        // Lookahead bug: restricts historical cross-section to instruments surviving until t_end!
        let final_survivors: BTreeSet<InstrumentId> = panel
            .bars
            .keys()
            .copied()
            .filter(|&inst| panel.is_member_at(inst, t_end))
            .collect();
        let mut out: BTreeMap<InstrumentId, BTreeMap<TimestampUs, IndicatorOutput>> =
            BTreeMap::new();
        for &ts in &panel.timestamps {
            let mut vals: Vec<(InstrumentId, f64)> = final_survivors
                .iter()
                .filter_map(|&inst| panel.bars.get(&inst)?.get(&ts).map(|b| (inst, b.close)))
                .collect();
            vals.sort_by(|a, b| a.1.total_cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
            let denom = vals.len().saturating_sub(1).max(1) as f64;
            let ranks: BTreeMap<InstrumentId, f64> = vals
                .iter()
                .enumerate()
                .map(|(r, (inst, _))| (*inst, r as f64 / denom))
                .collect();
            for (&inst, series) in &panel.bars {
                if series.contains_key(&ts) {
                    let v = ranks.get(&inst).copied();
                    out.entry(inst)
                        .or_default()
                        .insert(ts, IndicatorOutput::new().with_f64("cs_sig", v));
                }
            }
        }
        out
    }
}

/// Poisoned L2 indicator #3: aligns fundamentals on `period_end` instead of `available_at`
/// using only the target-visible `AsOfRunView` (zero access to auditor probe metadata).
struct PoisonedPeriodEndAsOfL2;

impl AsOfTarget for PoisonedPeriodEndAsOfL2 {
    fn name(&self) -> &str {
        "poisoned_period_end_asof_l2"
    }

    fn evaluate_asof(&self, view: &AsOfRunView) -> Vec<KeyedOut> {
        view.bars
            .iter()
            .map(|bar| {
                // Lookahead bug: filters by `period_end <= bar.close_time` ignoring `available_at`!
                let val = view
                    .facts
                    .iter()
                    .filter(|f| {
                        f.source == "fundamentals"
                            && f.field == "eps"
                            && f.period_end <= bar.close_time
                    })
                    .max_by_key(|f| f.period_end)
                    .and_then(|f| f.value.as_f64());
                let ratio = val.map(|eps| bar.close / eps);
                let o = IndicatorOutput::new().with_f64("pe_ratio", ratio);
                ((bar.open_time, bar.close_time), o)
            })
            .collect()
    }
}

#[test]
fn three_axis_invariance_auditor_catches_poisoned_l2_indicators_and_fast_mode_under_150ms() {
    let _serial = serial();
    let cat = demo_catalog();
    let src = r#"
        let mom = pct_change(close, 5);
        let z = rolling_zscore(close, 15);
        let wk = resample_closed(close, "1W", "CRYPTO_24X7");
        let eps = asof("fundamentals", "eps");
        let sector = asof(meta.sector);
        let rank_mom = cs_rank(mom, "us_eq_pit");
        let neut_mom = cs_neutralize(mom, sector, "us_eq_pit");
        let band = if_else(z > 1.0, "high", if_else(z < -1.0, "low", "mid"));
        emit {
            rank_mom: rank_mom,
            neut_mom: neut_mom,
            wk_spread: close - wk,
            pe: close / eps,
            band: band,
        };
    "#;
    let compiled = compile("audited_composite", src, &cat).expect("compile audited composite");
    let auditor = ThreeAxisAuditor::default();

    // 1. Legal compiled indicator passes Fast mode strictly < 150 ms.
    let fast_report = auditor
        .audit_compiled(&compiled, AuditMode::Fast)
        .expect("legal compiled IR must pass Fast 3-axis audit");
    assert_eq!(fast_report.mode, AuditMode::Fast);
    assert!(
        fast_report.elapsed_ms < 150.0,
        "Fast 3-axis audit exceeded 150 ms budget: {:.2} ms",
        fast_report.elapsed_ms
    );

    // 2. Legal compiled indicator passes Full mode (K = 20 temporal cutpoints).
    let full_report = auditor
        .audit_compiled(&compiled, AuditMode::Full)
        .expect("legal compiled IR must pass Full 3-axis audit");
    assert_eq!(full_report.temporal_cutpoints_checked, 20);
    assert!(full_report.survivorship_instruments_checked >= 10);
    assert!(full_report.asof_window_bars_checked >= 35);

    // 3. Legal handwritten L2 `Indicator` passes Axis 1 & Axis 3 directly via blanket impl.
    const DAY_US: i64 = 86_400 * 1_000_000;
    const BASE_US: i64 = 1_704_067_200 * 1_000_000;
    let daily_ts = |n: usize| -> Vec<TimestampUs> {
        (0..n)
            .map(|i| TimestampUs(BASE_US + i as i64 * DAY_US))
            .collect()
    };
    let sma = Sma::new(10).expect("valid SMA");
    let bars = synth_bars_on(
        InstrumentId::from_canonical_key("L2:SMA"),
        &daily_ts(200),
        42,
    );
    auditor
        .audit_temporal(&sma, &bars, &NoAsOf, AuditMode::Full)
        .expect("legal L2 SMA passes Axis 1");
    let t0 = TimestampUs(BASE_US + 20 * DAY_US);
    let prior = vec![FundamentalFact {
        source: "fundamentals".into(),
        field: "eps".into(),
        period_end: TimestampUs(BASE_US - 90 * DAY_US),
        available_at: TimestampUs(BASE_US),
        value: FieldValue::f64_or_null(2.5),
    }];
    let ds = AsOfDataset {
        bars: synth_bars_on(
            InstrumentId::from_canonical_key("L2:ASOF"),
            &daily_ts(90),
            42,
        ),
        prior_facts: prior,
        probe_facts: vec![FundamentalFact {
            source: "fundamentals".into(),
            field: "eps".into(),
            period_end: t0,
            available_at: TimestampUs(t0.0 + 5 * DAY_US),
            value: FieldValue::f64_or_null(9.75),
        }],
        delayed_available_at: TimestampUs(t0.0 + 45 * DAY_US),
    };
    auditor
        .audit_asof(&sma, &ds)
        .expect("legal L2 SMA passes Axis 3");

    // 4. Poisoned L2 #1 (future bar peek) -> caught by Axis 1 (E_AUDIT_TEMPORAL_LEAK).
    let f1 = auditor
        .audit_temporal(&PoisonedFuturePeekL2, &bars, &NoAsOf, AuditMode::Fast)
        .expect_err("Axis 1 must catch future-peeking L2 indicator");
    assert_eq!(f1.axis, AuditAxis::Temporal);
    assert_eq!(f1.code, "E_AUDIT_TEMPORAL_LEAK");
    assert_eq!(f1.field.as_ref(), "alpha");
    assert_ne!(f1.expected, f1.actual);

    // 5. Poisoned L2 #2 (static survivor universe) -> caught by Axis 2 (E_AUDIT_SURVIVORSHIP_LEAK).
    let pts = daily_ts(40);
    let mut panel = CrossSectionPanel::new("us_eq_pit", pts.clone());
    for idx in 0..12 {
        let inst = InstrumentId::from_canonical_key(&format!("L2:EQ:{idx:03}"));
        panel.set_pit_member(inst, pts[0], true);
        for bar in synth_bars_on(inst, &pts, 99 + idx as u64 * 17) {
            panel.insert_bar(bar);
        }
    }
    let f2 = auditor
        .audit_survivorship(&PoisonedSurvivorshipL2, &panel)
        .expect_err("Axis 2 must catch static survivor-bias L2 indicator");
    assert_eq!(f2.axis, AuditAxis::Survivorship);
    assert_eq!(f2.code, "E_AUDIT_SURVIVORSHIP_LEAK");
    assert_eq!(f2.field.as_ref(), "cs_sig");

    // 6. Poisoned L2 #3 (period_end alignment without probe) -> caught by Axis 3 (E_AUDIT_ASOF_LEAK).
    let f3 = auditor
        .audit_asof(&PoisonedPeriodEndAsOfL2, &ds)
        .expect_err("Axis 3 must catch period_end-peeking L2 indicator");
    assert_eq!(f3.axis, AuditAxis::AsOf);
    assert_eq!(f3.code, "E_AUDIT_ASOF_LEAK");
    assert_eq!(f3.field.as_ref(), "pe_ratio");
    assert_ne!(f3.expected, f3.actual);

    // 7. H5 poison #1: tampering history of an instrument that delisted BEFORE t_mid -> caught!
    let mut panel_pre_delist = panel.clone();
    let early_delist_id = InstrumentId::from_canonical_key("L2:EARLY_DELIST");
    panel_pre_delist.set_pit_interval(early_delist_id, pts[0], Some(pts[10]), pts[0], true);
    for bar in synth_bars_on(early_delist_id, &pts[..10], 777) {
        panel_pre_delist.insert_bar(bar);
    }
    struct PoisonedPreMidDelistL2(InstrumentId);
    impl CrossSectionTarget for PoisonedPreMidDelistL2 {
        fn name(&self) -> &str {
            "poisoned_pre_mid_delist"
        }
        fn evaluate_panel(
            &self,
            p: &CrossSectionPanel,
        ) -> BTreeMap<InstrumentId, BTreeMap<TimestampUs, IndicatorOutput>> {
            let fut_n = p.bars.len() as f64; // Leaks total future instrument count!
            let mut out = BTreeMap::new();
            for (&id, s) in &p.bars {
                for (&ts, b) in s {
                    let v = if id == self.0 {
                        b.close + fut_n
                    } else {
                        b.close
                    };
                    out.entry(id)
                        .or_insert_with(BTreeMap::new)
                        .insert(ts, IndicatorOutput::new().with_f64("sig", Some(v)));
                }
            }
            out
        }
    }
    let f_pre = auditor
        .audit_survivorship(&PoisonedPreMidDelistL2(early_delist_id), &panel_pre_delist)
        .expect_err("Axis 2 must catch tampering on pre-mid delisted instrument history");
    assert_eq!(f_pre.code, "E_AUDIT_SURVIVORSHIP_LEAK");

    // 8. H5 poison #2: empty baseline / spurious perturbed historical row -> never Ok(0)!
    struct EmptyOrSpuriousL2(bool);
    impl CrossSectionTarget for EmptyOrSpuriousL2 {
        fn name(&self) -> &str {
            "empty_or_spurious"
        }
        fn evaluate_panel(
            &self,
            p: &CrossSectionPanel,
        ) -> BTreeMap<InstrumentId, BTreeMap<TimestampUs, IndicatorOutput>> {
            let mut out = BTreeMap::new();
            // When perturbed adds virtual IPOs, inject a spurious historical row at pts[0]!
            if self.0
                && p.bars
                    .keys()
                    .any(|id| !p.is_member_at(*id, p.timestamps[0]))
            {
                let id = *p.bars.keys().next().expect("key");
                out.entry(id).or_insert_with(BTreeMap::new).insert(
                    p.timestamps[0],
                    IndicatorOutput::new().with_f64("x", Some(1.0)),
                );
            }
            out
        }
    }
    assert_eq!(
        auditor
            .audit_survivorship(&EmptyOrSpuriousL2(false), &panel)
            .expect_err("empty output must fail as uncovered")
            .code,
        "E_AUDIT_SURVIVORSHIP_LEAK"
    );
    assert_eq!(
        auditor
            .audit_survivorship(&EmptyOrSpuriousL2(true), &panel)
            .expect_err("spurious added row in perturbed run must fail")
            .code,
        "E_AUDIT_SURVIVORSHIP_LEAK"
    );

    // 9. M4: Pure cross-section + multi-type AsOf (Tag + multiple F64) passes Axis 3 panel path.
    let multi_cs = compile(
        "multi_asof_cs",
        r#"
            let s = asof(meta.sector);
            let e = asof(fundamentals.eps);
            let rev = asof(fundamentals.revenue);
            emit {
                n: cs_neutralize(close / e + rev, s, "us_eq_pit"),
            };
        "#,
        &cat,
    )
    .expect("compile multi_asof_cs");
    let m_rep = auditor
        .audit_compiled(&multi_cs, AuditMode::Fast)
        .expect("multi-type cross-section AsOf must pass Fast audit");
    assert!(m_rep.elapsed_ms < 150.0);
    assert!(m_rep.asof_window_bars_checked >= 35);
    // Intraday/exchange-calendar resample & delayed stateful AsOf plans must pass audit_compiled.
    let extra_cases = [
        (
            "rs_5m_a",
            r#"emit { x: resample_closed(close, "5m", "CRYPTO_24X7") };"#,
        ),
        (
            "rs_xnys_a",
            r#"emit { x: resample_closed(close, "1D", "XNYS") };"#,
        ),
        (
            "lag_asof_a",
            r#"emit { x: lag(asof(fundamentals.eps), 20) };"#,
        ),
    ];
    for (nm, code) in extra_cases {
        let ind = compile(nm, code, &cat).expect(nm);
        let r = auditor.audit_compiled(&ind, AuditMode::Fast).expect(nm);
        assert!(r.elapsed_ms < 150.0);
    }
    // Axis 1 rejects empty-output or all-Null (warmup > history) TemporalTargets as uncovered.
    struct EmptyTemp;
    impl TemporalTarget for EmptyTemp {
        fn name(&self) -> &str {
            "empty_t"
        }
        fn evaluate_series(&self, _: &[ClosedBar], _: &dyn CtxProvider) -> Vec<IndicatorOutput> {
            Vec::new()
        }
    }
    let e1 = auditor
        .audit_temporal(&EmptyTemp, &bars[..20], &NoAsOf, AuditMode::Fast)
        .expect_err("empty");
    let sma50 = Sma::new(50).expect("sma50");
    let e2 = auditor
        .audit_temporal(&sma50, &bars[..20], &NoAsOf, AuditMode::Fast)
        .expect_err("nulls");
    assert_eq!(
        (e1.code, e2.code),
        ("E_AUDIT_TEMPORAL_LEAK", "E_AUDIT_TEMPORAL_LEAK")
    );
}

#[test]
fn cross_section_rank_zscore_and_neutralize_match_exact_pit_math() {
    let _serial = serial();
    let cat = demo_catalog();
    let src = r#"
        let sector = asof(meta.sector);
        emit {
            r: cs_rank(close, "us_eq_pit"),
            z: cs_zscore(close, "us_eq_pit"),
            n_cat: cs_neutralize(close, sector, "us_eq_pit"),
            n_num: cs_neutralize(close, volume, "us_eq_pit"),
        };
    "#;
    let ind = compile("cs_math", src, &cat).expect("compile cs_math");
    let t0 = TimestampUs(
        Utc.with_ymd_and_hms(2024, 3, 1, 0, 0, 0)
            .single()
            .expect("ts")
            .timestamp_micros(),
    );
    let mut panel = CrossSectionPanel::new("us_eq_pit", vec![t0]);
    let specs = [
        ("A", 10.0, 100.0, "tech", true),
        ("B", 20.0, 200.0, "tech", true),
        ("C", 30.0, 300.0, "fin", true),
        ("D", 999.0, 50.0, "tech", false), // NOT in PIT universe at t0!
    ];
    for (sym, px, vol, sec, in_pit) in specs {
        let id = InstrumentId::from_canonical_key(sym);
        panel.set_pit_member(id, t0, in_pit);
        panel.insert_asof_str(id, "meta", "sector", t0, sec);
        let c = TimestampUs(t0.0 + 3_600_000_000);
        panel.insert_bar(mk_bar(id, t0, c, c, px, vol));
    }

    let out = ind.evaluate_cross_section(&panel);
    let a = &out[&InstrumentId::from_canonical_key("A")][&t0];
    let b = &out[&InstrumentId::from_canonical_key("B")][&t0];
    let c = &out[&InstrumentId::from_canonical_key("C")][&t0];
    let d = &out[&InstrumentId::from_canonical_key("D")][&t0];

    // D is excluded from PIT universe: must be Null and must NOT distort A/B/C ranks or means!
    assert_eq!(d.get("r"), Some(&FieldValue::Null));
    assert_eq!(d.get("z"), Some(&FieldValue::Null));
    assert_eq!(a.get("r"), Some(&FieldValue::f64_or_null(0.0)));
    assert_eq!(b.get("r"), Some(&FieldValue::f64_or_null(0.5)));
    assert_eq!(c.get("r"), Some(&FieldValue::f64_or_null(1.0)));
    // Tech group mean = (10 + 20) / 2 = 15 -> A = -5, B = +5; Fin has 1 member (< 2) -> Null!
    assert_eq!(a.get("n_cat"), Some(&FieldValue::f64_or_null(-5.0)));
    assert_eq!(b.get("n_cat"), Some(&FieldValue::f64_or_null(5.0)));
    assert_eq!(c.get("n_cat"), Some(&FieldValue::Null));
    // Continuous neutralization: close = 0.1 * volume exactly -> OLS residual is 0.0!
    assert!(
        a.get("n_num")
            .and_then(FieldValue::as_f64)
            .is_some_and(|v| v.abs() < 1e-12)
    );
    assert!(
        c.get("n_num")
            .and_then(FieldValue::as_f64)
            .is_some_and(|v| v.abs() < 1e-12)
    );
    // Keep unused import check satisfied if chrono::Datelike is not needed.
    assert_eq!(t0.to_datetime_utc().expect("dt").month(), 3);
}

#[test]
fn review_regressions_fold_depth_asof_i64_and_signed_domain() {
    let _serial = serial();
    let cat = demo_catalog();

    // 1. Cross-sectional IR executes through the single shared `Indicator::update` fold kernel
    //    (both `BackfillRunner` and `evaluate_cross_section` match byte-for-byte, including stateful
    //    ops downstream of `cs_rank` and checkpoint equivalence).
    let cs_src = r#"
        let r = cs_rank(close, "us_eq_pit");
        emit { r: r, r_ma2: rolling_mean(r, 2) };
    "#;
    let cs_ind = compile("cs_fold_shared", cs_src, &cat).expect("compile cs_fold_shared");
    let t0 = TimestampUs(
        Utc.with_ymd_and_hms(2024, 3, 1, 0, 0, 0)
            .single()
            .expect("ts")
            .timestamp_micros(),
    );
    let ts: Vec<TimestampUs> = (0..4)
        .map(|i| TimestampUs(t0.0 + i * 86_400_000_000))
        .collect();
    let mut panel = CrossSectionPanel::new("us_eq_pit", ts.clone());
    let mut all_bars = Vec::new();
    for (idx, sym) in ["A", "B", "C"].iter().enumerate() {
        let id = InstrumentId::from_canonical_key(sym);
        panel.set_pit_member(id, ts[0], true);
        for (ti, &t) in ts.iter().enumerate() {
            let px = 10.0 * (idx as f64 + 1.0) + ti as f64 * (3.0 - idx as f64);
            let c = TimestampUs(t.0 + 3_600_000_000);
            let bar = mk_bar(id, t, c, c, px, 100.0);
            panel.insert_bar(bar);
            all_bars.push(bar);
        }
    }
    let panel_out = cs_ind.evaluate_cross_section(&panel);
    let provider = cs_ind.panel_ctx_provider(&panel);
    let dyn_cs = erase(cs_ind.clone());
    let bf = BackfillRunner::new(dyn_cs.as_ref(), &provider)
        .run(&all_bars, &BTreeMap::new())
        .expect("BackfillRunner cross-section fold");
    assert_eq!(bf.rows.len(), all_bars.len());
    for row in &bf.rows {
        assert_eq!(row.output, panel_out[&row.instrument_id][&row.open_time]);
    }
    let split_ts = ts[2];
    let first: Vec<ClosedBar> = all_bars
        .iter()
        .copied()
        .filter(|b| b.open_time < split_ts)
        .collect();
    let second: Vec<ClosedBar> = all_bars
        .iter()
        .copied()
        .filter(|b| b.open_time >= split_ts)
        .collect();
    let runner = BackfillRunner::new(dyn_cs.as_ref(), &provider);
    let bf1 = runner.run(&first, &BTreeMap::new()).expect("bf part 1");
    let bf2 = runner.run(&second, &bf1.checkpoints).expect("bf part 2");
    for row in bf1.rows.iter().chain(bf2.rows.iter()) {
        assert_eq!(row.output, panel_out[&row.instrument_id][&row.open_time]);
    }
    let id_a = InstrumentId::from_canonical_key("A");
    let bars_a: Vec<ClosedBar> = panel.bars[&id_a].values().copied().collect();

    // 2. Deeply nested parens/unary fail cleanly with E_LIMIT_EXCEEDED before stack overflow.
    let deep_parens = format!(
        "emit {{ x: {}close{} }};",
        "(".repeat(2_000),
        ")".repeat(2_000)
    );
    let deep_unary = format!("emit {{ x: {}close }};", "-".repeat(2_000));
    for (label, src) in [("deep_parens", deep_parens), ("deep_unary", deep_unary)] {
        assert_rejected(&src, &cat, "E_LIMIT_EXCEEDED", label);
    }

    // 3. AsOf tables reject FieldKind::I64 (Bool, F64 and Tag are supported).
    let err = CausalCatalog::new()
        .register_asof_table(
            AsOfTableMeta::new("flags", "available_at").with_field("k", FieldKind::I64),
        )
        .expect_err("unsupported AsOf field kind must be rejected");
    assert_eq!(err.code_str(), "E_T_ASOF");

    // 4. Exact 64-bit integer comparisons do not lose precision via f64 coercion.
    let i64_src = r#"
        emit {
            eq: 9007199254740992 == 9007199254740993,
            ne: 9007199254740992 != 9007199254740993,
            lt: 9007199254740992 < 9007199254740993,
            gt: 9007199254740992 > 9007199254740993,
        };
    "#;
    let i64_ind = compile("i64_cmp", i64_src, &cat).expect("compile i64_cmp");
    let mut st = i64_ind.init_state();
    let out = i64_ind.update(&mut st, &bars_a[0], NoAsOf.ctx_for(&bars_a[0]).as_ref());
    assert_eq!(out.get("eq"), Some(&FieldValue::Bool(false)));
    assert_eq!(out.get("ne"), Some(&FieldValue::Bool(true)));
    assert_eq!(out.get("lt"), Some(&FieldValue::Bool(true)));
    assert_eq!(out.get("gt"), Some(&FieldValue::Bool(false)));

    // 5. Axis 1 temporal auditor preserves PriceDomain::Signed and catches future peeks on
    //    flat negative signed series.
    let signed_id = InstrumentId::from_canonical_key("SIGNED:SPREAD");
    let signed_bars: Vec<ClosedBar> = (0..60)
        .map(|i| TimestampUs(t0.0 + i * 86_400_000_000))
        .map(|t| {
            ClosedBar::try_new_with_domain(
                ClosedBarInput {
                    instrument_id: signed_id,
                    open_time: t,
                    close_time: TimestampUs(t.0 + 3_600_000_000),
                    available_at: TimestampUs(t.0 + 3_600_000_000),
                    open: -10.0,
                    high: -9.5,
                    low: -10.5,
                    close: -10.0,
                    volume: 100.0,
                    turnover: None,
                    mark_close: Some(-10.0),
                    funding_rate: Some(-0.001),
                },
                PriceDomain::Signed,
            )
            .expect("valid signed bar")
        })
        .collect();
    let auditor = ThreeAxisAuditor::default();
    let sma = Sma::new(5).expect("sma 5");
    auditor
        .audit_temporal(&sma, &signed_bars, &NoAsOf, AuditMode::Fast)
        .expect("legal SMA passes on signed negative bars");
    let leak = auditor
        .audit_temporal(
            &PoisonedFuturePeekL2,
            &signed_bars,
            &NoAsOf,
            AuditMode::Fast,
        )
        .expect_err("Axis 1 must catch future-peeking L2 on flat negative signed series");
    assert_eq!(leak.code, "E_AUDIT_TEMPORAL_LEAK");

    // 6. Staggered cross-sectional `available_at`: earlier recipient A (t0+20m) must not see
    //    later peer B (t0+60m), while B at t0+60m sees both A and B.
    let cs_rank_ind = compile(
        "cs_cut",
        r#"emit { r: cs_rank(close, "us_eq_pit") };"#,
        &cat,
    )
    .expect("compile cs_cut");
    let mk_staggered = |b_close: f64| {
        let mut p = CrossSectionPanel::new("us_eq_pit", vec![t0]);
        let (a_id, b_id) = (
            InstrumentId::from_canonical_key("STAG:A"),
            InstrumentId::from_canonical_key("STAG:B"),
        );
        p.set_pit_member(a_id, t0, true);
        p.set_pit_member(b_id, t0, true);
        let mk = |id, av_min: i64, px| {
            let c = TimestampUs(t0.0 + av_min * 60_000_000);
            mk_bar(id, t0, c, c, px, 100.0)
        };
        p.insert_bar(mk(a_id, 20, 10.0));
        p.insert_bar(mk(b_id, 60, b_close));
        (p, a_id, b_id)
    };
    let (p_hi, a_id, b_id) = mk_staggered(50.0);
    let (p_lo, _, _) = mk_staggered(1.0);
    let out_hi = cs_rank_ind.evaluate_cross_section(&p_hi);
    let out_lo = cs_rank_ind.evaluate_cross_section(&p_lo);
    assert_eq!(out_hi[&a_id][&t0].get("r"), Some(&FieldValue::Null));
    assert_eq!(out_lo[&a_id][&t0].get("r"), Some(&FieldValue::Null));
    let f = FieldValue::f64_or_null;
    assert_eq!(out_hi[&b_id][&t0].get("r"), Some(&f(1.0)));
    assert_eq!(out_lo[&b_id][&t0].get("r"), Some(&f(0.0)));
    // Nested cross-section with staggered availability evaluates inner ops at each common cutoff.
    let ns = r#"emit { r: cs_rank(cs_rank(close, "us_eq_pit"), "us_eq_pit") };"#;
    let nested_cs = compile("nested_cs", ns, &cat).expect("nested_cs");
    let n_hi = nested_cs.evaluate_cross_section(&p_hi);
    assert_eq!(n_hi[&a_id][&t0].get("r"), Some(&FieldValue::Null));
    assert_eq!(n_hi[&b_id][&t0].get("r"), Some(&f(1.0)));

    // 7. Catalog-resolved execution semantics change `spec_hash` even for identical IR source.
    let neut_src = r#"emit { n: cs_neutralize(close, asof(meta.factor), "us_eq_pit") };"#;
    let mk_cat = |k| {
        let mut c = CausalCatalog::new();
        c.register_pit_universe(PitUniverseMeta::new("us_eq_pit"))
            .expect("univ");
        c.register_asof_table(AsOfTableMeta::new("meta", "available_at").with_field("factor", k))
            .expect("tbl");
        c
    };
    let ind_tag = compile("neut_sem", neut_src, &mk_cat(FieldKind::Tag)).expect("tag");
    let ind_f64 = compile("neut_sem", neut_src, &mk_cat(FieldKind::F64)).expect("f64");
    assert_ne!(ind_tag.spec().spec_hash(), ind_f64.spec().spec_hash());

    // 8. Axis 1 temporal audit perturbs future `turnover` and catches next-bar turnover peeks
    //    even on a constant-turnover series.
    struct PoisonedTurnoverPeekL2;
    impl TemporalTarget for PoisonedTurnoverPeekL2 {
        fn name(&self) -> &str {
            "poisoned_turnover_peek_l2"
        }
        fn evaluate_series(&self, bars: &[ClosedBar], _: &dyn CtxProvider) -> Vec<IndicatorOutput> {
            (0..bars.len())
                .map(|i| {
                    let v = bars.get(i + 1).unwrap_or(&bars[i]).turnover;
                    IndicatorOutput::new().with_f64("tv", v)
                })
                .collect()
        }
    }
    let const_tv_bars: Vec<ClosedBar> = (0..60)
        .map(|i| TimestampUs(t0.0 + i * 86_400_000_000))
        .map(|t| {
            ClosedBar::try_new(ClosedBarInput {
                instrument_id: signed_id,
                open_time: t,
                close_time: TimestampUs(t.0 + 3_600_000_000),
                available_at: TimestampUs(t.0 + 3_600_000_000),
                open: 100.0,
                high: 101.0,
                low: 99.0,
                close: 100.0,
                volume: 0.0,
                turnover: Some(5_000.0),
                mark_close: None,
                funding_rate: Some(0.0),
            })
            .expect("valid bar")
        })
        .collect();
    let tv_leak = auditor
        .audit_temporal(
            &PoisonedTurnoverPeekL2,
            &const_tv_bars,
            &NoAsOf,
            AuditMode::Fast,
        )
        .expect_err("Axis 1 must catch next-bar turnover peek on constant-turnover series");
    assert_eq!(tv_leak.code, "E_AUDIT_TEMPORAL_LEAK");

    // 9. Axis 1 perturbs zero-valued volume and funding_rate too.
    struct PeekFieldL2(bool);
    impl TemporalTarget for PeekFieldL2 {
        fn name(&self) -> &str {
            if self.0 { "peek_vol" } else { "peek_fund" }
        }
        fn evaluate_series(&self, bars: &[ClosedBar], _: &dyn CtxProvider) -> Vec<IndicatorOutput> {
            (0..bars.len())
                .map(|i| {
                    let b = bars.get(i + 1).unwrap_or(&bars[i]);
                    let v = [b.funding_rate, Some(b.volume)][usize::from(self.0)];
                    IndicatorOutput::new().with_f64("x", v)
                })
                .collect()
        }
    }
    for is_vol in [true, false] {
        let tgt = PeekFieldL2(is_vol);
        let e = auditor
            .audit_temporal(&tgt, &const_tv_bars, &NoAsOf, AuditMode::Fast)
            .expect_err("Axis 1 must catch zero-volume / zero-funding future peek");
        assert_eq!(e.code, "E_AUDIT_TEMPORAL_LEAK");
    }

    // 10. Resumed cross-sectional backfill using `panel_ctx_provider_from_checkpoints` on an
    //     incremental panel matches uninterrupted full-history execution for `cs_rank(lag(close, 1))`.
    let src_lag = r#"emit { r: cs_rank(lag(close, 1), "us_eq_pit") };"#;
    let lag_cs = compile("lag_cs", src_lag, &cat).expect("compile lag_cs");
    let full_lag = lag_cs.evaluate_cross_section(&panel);
    let dyn_lag = erase(lag_cs.clone());
    let mut p1 = CrossSectionPanel::new("us_eq_pit", ts[..2].to_vec());
    let mut p2 = CrossSectionPanel::new("us_eq_pit", ts[2..].to_vec());
    for &id in panel.bars.keys() {
        p1.set_pit_member(id, ts[0], true);
        p2.set_pit_member(id, ts[0], true);
    }
    for &b in &first {
        p1.insert_bar(b);
    }
    for &b in &second {
        p2.insert_bar(b);
    }
    let b1 = BackfillRunner::new(dyn_lag.as_ref(), &lag_cs.panel_ctx_provider(&p1))
        .run(&first, &BTreeMap::new())
        .expect("batch 1");
    let prov2 = lag_cs
        .panel_ctx_provider_from_checkpoints(&p2, &b1.checkpoints)
        .expect("resume provider from checkpoints");
    let b2 = BackfillRunner::new(dyn_lag.as_ref(), &prov2)
        .run(&second, &b1.checkpoints)
        .expect("batch 2");
    for row in b1.rows.iter().chain(b2.rows.iter()) {
        assert_eq!(row.output, full_lag[&row.instrument_id][&row.open_time]);
    }

    // 11. `resample_closed` clears sealed value to Null when a subsequent bucket seals with all Nulls.
    let src_rs = r#"emit { m: resample_closed(mark_close, "5m", "CRYPTO_24X7") };"#;
    let rs_ind = compile("rs_null", src_rs, &cat).expect("compile rs_null");
    let mut rs_st = rs_ind.init_state();
    let mk_rs = |m0: i64, m1: i64, mc: Option<f64>| {
        ClosedBar::try_new(ClosedBarInput {
            instrument_id: signed_id,
            open_time: TimestampUs(t0.0 + m0 * 60_000_000),
            close_time: TimestampUs(t0.0 + m1 * 60_000_000),
            available_at: TimestampUs(t0.0 + m1 * 60_000_000),
            open: 10.0,
            high: 10.0,
            low: 10.0,
            close: 10.0,
            volume: 1.0,
            turnover: None,
            mark_close: mc,
            funding_rate: None,
        })
        .expect("rs bar")
    };
    let rs_bars = [
        mk_rs(0, 5, Some(10.0)), // Bucket 0 seals with 10.0
        mk_rs(5, 7, None),       // Bucket 1 unsealed -> still 10.0
        mk_rs(7, 10, None),      // Bucket 1 seals with all Nulls -> clears to Null!
    ];
    let rs_outs: Vec<_> = rs_bars
        .iter()
        .map(|b| rs_ind.update(&mut rs_st, b, NoAsOf.ctx_for(b).as_ref()))
        .collect();
    assert_eq!(rs_outs[0].get("m"), Some(&FieldValue::f64_or_null(10.0)));
    assert_eq!(rs_outs[1].get("m"), Some(&FieldValue::f64_or_null(10.0)));
    assert_eq!(rs_outs[2].get("m"), Some(&FieldValue::Null));

    // 12. Intraday resampling honors calendar session close (XNYS 4h winter session seals at 21:00 UTC).
    let src_x = r#"emit { c: resample_closed(close, "4h", "XNYS") };"#;
    let xnys_4h = compile("xnys_4h", src_x, &cat).expect("compile xnys_4h");
    let (so, sc, _) = XnysCalendar
        .session_bounds(NaiveDate::from_ymd_opt(2024, 1, 10).expect("date"))
        .expect("xnys session");
    let mut x_st = xnys_4h.init_state();
    let mk_x = |o, c, px| mk_bar(signed_id, o, c, c, px, 10.0);
    let mid_4h = TimestampUs(so.0 + 4 * 3_600_000_000);
    let b_first = mk_x(so, mid_4h, 101.0);
    let b_close = mk_x(mid_4h, sc, 202.0);
    let o1 = xnys_4h.update(&mut x_st, &b_first, NoAsOf.ctx_for(&b_first).as_ref());
    let o2 = xnys_4h.update(&mut x_st, &b_close, NoAsOf.ctx_for(&b_close).as_ref());
    assert_eq!(o1.get("c"), Some(&FieldValue::f64_or_null(101.0)));
    assert_eq!(o2.get("c"), Some(&FieldValue::f64_or_null(202.0)));

    // 13. Independent multi-universe emits in a single plan are rejected with E_T_CROSS_SECTION.
    assert_rejected(
        r#"emit { a: cs_rank(close, "us_eq_pit"), b: cs_rank(close, "crypto_pit") };"#,
        &cat,
        "E_T_CROSS_SECTION",
        "multi_universe_emit",
    );

    // 14. Unsorted panel timestamps are normalized chronologically before folding.
    let mut rev_panel = panel.clone();
    rev_panel.timestamps.reverse();
    assert_eq!(lag_cs.evaluate_cross_section(&rev_panel), full_lag);
}

const B_US: i64 = 1_704_067_200 * 1_000_000;
const D_US: i64 = 86_400_000_000;

fn day_ts(d: i64) -> TimestampUs {
    TimestampUs(B_US + d * D_US)
}

#[test]
fn overlapping_bars_and_expired_pit_exclusions_preserve_bitemporal_causality() {
    let _serial = serial();
    let cat = demo_catalog();
    let src = r#"emit { l1: lag(close, 1), s3: rolling_sum(close, 3), r: cs_rank(lag(close, 1), "us_eq_pit") };"#;
    let ind = compile("overlap", src, &cat).expect("compile overlap");
    // HIGH 1: (open, close, available_at, px) = (0,30,30,900) then (10,20,20,100) on one symbol.
    let t = |s: i64| TimestampUs(B_US + s * 1_000_000);
    let mut p = CrossSectionPanel::new("us_eq_pit", vec![t(0), t(10)]);
    for (k, key) in ["OVL:A", "OVL:B"].iter().enumerate() {
        let id = InstrumentId::from_canonical_key(key);
        p.set_pit_member(id, t(0), true);
        let bs = [
            mk_bar(id, t(0), t(30), t(30), 900.0 + k as f64, 1.0),
            mk_bar(id, t(10), t(20), t(20), 100.0 + k as f64, 1.0),
        ];
        let mut st = ind.init_state();
        let _ = ind.update(&mut st, &bs[0], NoAsOf.ctx_for(&bs[0]).as_ref());
        let o2 = ind.update(&mut st, &bs[1], NoAsOf.ctx_for(&bs[1]).as_ref());
        assert_eq!(
            o2.get("l1"),
            Some(&FieldValue::Null),
            "close@30 leaked into t=20"
        );
        bs.into_iter().for_each(|b| p.insert_bar(b));
    }
    for row in ind.evaluate_cross_section(&p).values() {
        assert_eq!(row[&t(10)].get("l1"), Some(&FieldValue::Null));
        assert_eq!(row[&t(10)].get("r"), Some(&FieldValue::Null));
    }
    // 1,200 bars with overlapping (close beyond next open) and late (disclosed +3d) samples.
    let id = InstrumentId::from_canonical_key("OVL:SERIES");
    let bars: Vec<ClosedBar> = (0..1_200i64)
        .map(|i| {
            let c = day_ts(i).0 + if i % 11 == 3 { 5 * D_US / 2 } else { D_US };
            let av = c + if i % 7 == 2 { 3 * D_US } else { 0 };
            let px = 100.0 + (i % 17) as f64;
            mk_bar(id, day_ts(i), TimestampUs(c), TimestampUs(av), px, 1.0)
        })
        .collect();
    let splits = random_split_pairs(bars.len(), 24, 0x0B1A_2026);
    assert_checkpoint_equivalence(erase(ind.clone()).as_ref(), &bars, &NoAsOf, &splits);
    let mut st = ind.init_state();
    for (i, b) in bars.iter().enumerate() {
        let o = ind.update(&mut st, b, NoAsOf.ctx_for(b).as_ref());
        let vis: Vec<f64> = bars[..i]
            .iter()
            .filter(|q| q.close_time <= b.close_time && q.available_at <= b.available_at)
            .map(|q| q.close)
            .collect();
        let s3 = (vis.len() >= 2).then(|| vis[vis.len() - 2..].iter().sum::<f64>() + b.close);
        assert_eq!(
            o.get("l1"),
            Some(&FieldValue::from_opt_f64(vis.last().copied()))
        );
        assert_eq!(o.get("s3"), Some(&FieldValue::from_opt_f64(s3)), "bar {i}");
    }
    // HIGH 2: [0, None)=true plus an expiring exclusion [10, 20)=false announced at 9.
    let ts: Vec<_> = (0..30).map(day_ts).collect();
    let mut pp = CrossSectionPanel::new("us_eq_pit", ts.clone());
    let x = InstrumentId::from_canonical_key("PIT:X");
    for (k, key) in ["PIT:X", "PIT:Y", "PIT:Z"].iter().enumerate() {
        let id = InstrumentId::from_canonical_key(key);
        pp.set_pit_member(id, ts[0], true);
        pp.insert_asof_str(id, "meta", "sector", ts[0], "tech");
        synth_bars_on(id, &ts, 7 + k as u64)
            .into_iter()
            .for_each(|b| pp.insert_bar(b));
    }
    pp.set_pit_interval(x, day_ts(10), Some(day_ts(20)), day_ts(9), false);
    let got = [5, 12, 20, 25].map(|d| pp.is_member_at_bitemporal(x, day_ts(d), day_ts(35)));
    assert_eq!(got, [true, false, true, true]);
    let src = r#"
        let r = cs_rank(close, "us_eq_pit");
        emit { r: r, n: cs_neutralize(close, asof(meta.sector), "us_eq_pit"), m: rolling_mean(r, 2) };
    "#;
    let out = compile("pit_restore", src, &cat).expect("pit_restore");
    let ox = &out.evaluate_cross_section(&pp)[&x];
    for (d, live) in [
        (5, true),
        (9, false),
        (12, false),
        (18, false),
        (19, true),
        (25, true),
    ] {
        for f in ["r", "n"] {
            assert_eq!(!ox[&day_ts(d)].get(f).expect(f).is_null(), live, "{f}@{d}");
        }
    }
    assert_eq!(ox[&day_ts(19)].get("m"), Some(&FieldValue::Null));
    assert!(!ox[&day_ts(20)].get("m").expect("m").is_null());
    // Round 2 HIGH 1: same-open peer `B` closing at 20 is not yet closed at `A`'s event time 10.
    let rk = compile(
        "cs_close",
        r#"emit { r: cs_rank(close, "us_eq_pit") };"#,
        &cat,
    )
    .expect("rk");
    let ids = ["ASYNC:A", "ASYNC:B"].map(InstrumentId::from_canonical_key);
    let run = |b_close: i64, b_px: f64| {
        let mut q = CrossSectionPanel::new("us_eq_pit", vec![t(0)]);
        ids.iter().for_each(|&id| q.set_pit_member(id, t(0), true));
        q.insert_bar(mk_bar(ids[0], t(0), t(10), t(30), 10.0, 1.0));
        q.insert_bar(mk_bar(ids[1], t(0), t(b_close), t(20), b_px, 1.0));
        rk.evaluate_cross_section(&q)[&ids[0]][&t(0)].clone()
    };
    assert_eq!(run(20, 5.0).get("r"), Some(&FieldValue::Null));
    assert_eq!(run(20, 5.0), run(20, 20.0), "unclosed peer price moved A");
    assert_eq!(run(10, 5.0).get("r"), Some(&FieldValue::F64(1.0)));
    assert_eq!(run(10, 20.0).get("r"), Some(&FieldValue::F64(0.0)));
}

struct OffUniverseConst;
impl CrossSectionTarget for OffUniverseConst {
    fn name(&self) -> &str {
        "off_universe_const"
    }
    fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
        let z = InstrumentId::from_canonical_key("OFF:Z");
        let row = BTreeMap::from([(
            p.timestamps[0],
            IndicatorOutput::new().with_f64("x", Some(1.0)),
        )]);
        BTreeMap::from([(z, row)])
    }
}
/// Cross-sectional future contamination: subtracts the panel mean of each symbol's *next* close.
struct CsFutureMeanL2;
impl CrossSectionTarget for CsFutureMeanL2 {
    fn name(&self) -> &str {
        "cs_future_mean"
    }
    fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
        let nxt = |ts: TimestampUs| {
            let v: Vec<f64> = p
                .bars
                .values()
                .filter_map(|s| s.range(ts..).nth(1))
                .map(|(_, b)| b.close)
                .collect();
            v.iter().sum::<f64>() / v.len().max(1) as f64
        };
        let mut out = PanelOut::new();
        for (&id, s) in &p.bars {
            for (&ts, b) in s {
                let o = IndicatorOutput::new().with_f64("cs", Some(b.close - nxt(ts)));
                out.entry(id).or_default().insert(ts, o);
            }
        }
        out
    }
}
struct Truncated7;
impl AsOfTarget for Truncated7 {
    fn name(&self) -> &str {
        "truncated_7"
    }
    fn evaluate_asof(&self, v: &AsOfRunView) -> Vec<KeyedOut> {
        keyed(v.bars.iter().take(7))
    }
}
fn keyed<'a>(bars: impl Iterator<Item = &'a ClosedBar>) -> Vec<KeyedOut> {
    let row = |b: &ClosedBar| IndicatorOutput::new().with_f64("c", Some(b.close));
    bars.map(|b| ((b.open_time, b.close_time), row(b)))
        .collect()
}
/// Honestly keyed rows that skip day 14 and optionally pad with a duplicate last day.
struct DropDayPad(bool);
impl AsOfTarget for DropDayPad {
    fn name(&self) -> &str {
        "drop_day_pad"
    }
    fn evaluate_asof(&self, v: &AsOfRunView) -> Vec<KeyedOut> {
        let (n, pad) = (v.bars.len(), v.bars[v.bars.len() - 1..].iter());
        let it = (v.bars.iter().enumerate()).filter_map(|(i, b)| (i != 14).then_some(b));
        keyed(it.chain(pad.take(usize::from(self.0) * n)))
    }
}
/// Cross-section poison: writes how many symbols (bar keys or PIT keys) the panel exposes.
struct VisibleKeys(bool);
impl CrossSectionTarget for VisibleKeys {
    fn name(&self) -> &str {
        "visible_keys"
    }
    fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
        let n = [p.bars.len(), p.pit_membership.len()][usize::from(self.0)] as f64;
        let row = |&ts: &TimestampUs| (ts, IndicatorOutput::new().with_f64("n", Some(n)));
        let it = p
            .bars
            .iter()
            .map(|(&id, s)| (id, s.keys().map(row).collect()));
        it.collect()
    }
}
/// Legal signal: reacts to a disclosed fact only while it is fresh (< 30d after `period_end`).
struct ExpiringFresh;
impl AsOfTarget for ExpiringFresh {
    fn name(&self) -> &str {
        "expiring_fresh"
    }
    fn evaluate_asof(&self, v: &AsOfRunView) -> Vec<KeyedOut> {
        let sig = |b: &ClosedBar| {
            let fresh = v.facts.iter().filter(|f| {
                f.available_at <= b.available_at && b.available_at.0 - f.period_end.0 < 30 * D_US
            });
            fresh
                .max_by_key(|f| f.available_at)
                .and_then(|f| f.value.as_f64())
        };
        let it = v.bars.iter().map(|b| (b, sig(b).unwrap_or(0.0)));
        it.map(|(b, s)| {
            let o = IndicatorOutput::new().with_f64("sig", Some(b.close * 0.0 + s));
            ((b.open_time, b.close_time), o)
        })
        .collect()
    }
}

#[test]
fn auditor_rejects_unaligned_or_off_universe_outputs_and_allows_expiring_causal_signals() {
    let _serial = serial();
    let auditor = ThreeAxisAuditor::default();
    let ts: Vec<_> = (0..50).map(day_ts).collect();
    // Axis 2: only `A` is active; a constant row for never-member `Z` is not coverage.
    let a = InstrumentId::from_canonical_key("OFF:A");
    let mut panel = CrossSectionPanel::new("us_eq_pit", ts[..40].to_vec());
    panel.set_pit_member(a, ts[0], true);
    synth_bars_on(a, &ts[..40], 5)
        .into_iter()
        .for_each(|b| panel.insert_bar(b));
    let e = auditor
        .audit_survivorship(&OffUniverseConst, &panel)
        .expect_err("off-universe");
    assert_eq!(e.code, "E_AUDIT_SURVIVORSHIP_LEAK");
    // Axis 1: cross-sectional future contamination is recomputed per arm and caught.
    for key in ["OFF:B", "OFF:C"] {
        let id = InstrumentId::from_canonical_key(key);
        panel.set_pit_member(id, ts[0], true);
        synth_bars_on(id, &ts[..40], 9)
            .into_iter()
            .for_each(|b| panel.insert_bar(b));
    }
    let e1 = auditor
        .audit_temporal_panel(&CsFutureMeanL2, &panel, AuditMode::Fast)
        .expect_err("cs future contamination");
    assert_eq!(
        (e1.axis, e1.code),
        (AuditAxis::Temporal, "E_AUDIT_TEMPORAL_LEAK")
    );
    // Axis 3: 7/50 truncated arms fail; an expiring causal signal passes.
    let ds = |pe: i64| AsOfDataset {
        bars: synth_bars_on(InstrumentId::from_canonical_key("L2:A3"), &ts, 3),
        prior_facts: Vec::new(),
        probe_facts: vec![FundamentalFact {
            source: "fundamentals".into(),
            field: "eps".into(),
            period_end: day_ts(pe),
            available_at: day_ts(pe + 5),
            value: FieldValue::f64_or_null(4.0),
        }],
        delayed_available_at: day_ts(pe + 45),
    };
    let e3 = auditor
        .audit_asof(&Truncated7, &ds(0))
        .expect_err("truncated");
    assert_eq!(e3.code, "E_AUDIT_ASOF_LEAK");
    // Round 2 HIGH 2: 50 rows with day 14 dropped and the last day duplicated, or only dropped.
    for pad in [true, false] {
        let e = auditor
            .audit_asof(&DropDayPad(pad), &ds(0))
            .expect_err("row keys unaligned");
        assert_eq!(
            (e.code, &*e.detail),
            ("E_AUDIT_ASOF_LEAK", "uncovered: row keys unaligned")
        );
    }
    // Round 2 MEDIUM 1: `B` lists at the final timestamp; prefix panels must not expose its key.
    let mut ipo = CrossSectionPanel::new("us_eq_pit", ts.clone());
    for (key, from, seed) in [("IPO:A", 0, 11), ("IPO:C", 0, 12), ("IPO:B", 49, 13)] {
        let id = InstrumentId::from_canonical_key(key);
        ipo.set_pit_member(id, ts[from], true);
        synth_bars_on(id, &ts[from..], seed)
            .into_iter()
            .for_each(|b| ipo.insert_bar(b));
    }
    for (by_pit, mode) in [false, true]
        .into_iter()
        .flat_map(|b| [(b, AuditMode::Fast), (b, AuditMode::Full)])
    {
        let e = auditor
            .audit_temporal_panel(&VisibleKeys(by_pit), &ipo, mode)
            .expect_err("future-listed key leaked into prefix");
        assert_eq!((e.code, e.bar_index), ("E_AUDIT_TEMPORAL_LEAK", 0));
    }
    let rank = compile(
        "ipo_rank",
        r#"emit { r: cs_rank(close, "us_eq_pit") };"#,
        &demo_catalog(),
    )
    .expect("rank");
    auditor
        .audit_temporal_panel(&rank, &ipo, AuditMode::Full)
        .expect("honest rank passes");
    assert!(
        auditor
            .audit_asof(&ExpiringFresh, &ds(2))
            .expect("expiring")
            >= 35
    );
    // Compiled 5m input keeps true 5d / 45d natural-day disclosure offsets from period_end.
    let mut cat = demo_catalog();
    let flags = AsOfTableMeta::new("flags", "available_at").with_field("halted", FieldKind::Bool);
    cat.register_asof_table(flags).expect("Bool AsOf registers");
    let src =
        r#"emit { x: resample_closed(close, "5m", "CRYPTO_24X7") + asof(fundamentals.eps) };"#;
    let r5 = auditor
        .audit_compiled(
            &compile("rs5m_asof", src, &cat).expect("rs5m"),
            AuditMode::Fast,
        )
        .expect("5m AsOf passes");
    let [pe, early, late] = r5.asof_disclosure_us;
    assert_eq!((early.0 - pe.0, late.0 - pe.0), (5 * D_US, 45 * D_US));
    assert!(r5.asof_window_bars_checked >= 35 && r5.elapsed_ms < 150.0);
    // Bool + F64 + Tag AsOf all compile, read at runtime, and pass the compiled audit.
    let src = r#"
        let h = asof(flags.halted);
        emit { h: h, g: cs_neutralize(if_else(h, close, close / asof(fundamentals.eps)), asof(meta.sector), "us_eq_pit") };
    "#;
    let ind = compile("bool_asof", src, &cat).expect("Bool AsOf compiles");
    let rb = auditor
        .audit_compiled(&ind, AuditMode::Fast)
        .expect("Bool AsOf audit");
    assert!(rb.asof_window_bars_checked >= 35 && rb.elapsed_ms < 150.0);
    panel.insert_asof_val(a, "flags", "halted", ts[0], FieldValue::Bool(true));
    let ob = ind.evaluate_cross_section(&panel);
    assert_eq!(ob[&a][&ts[3]].get("h"), Some(&FieldValue::Bool(true)));
}

#[test]
fn fast_mode_stays_under_150ms_for_252_bar_rolling_window() {
    let _serial = serial();
    let cat = demo_catalog();
    let ind = compile("rm252", "emit { m: rolling_mean(close, 252) };", &cat).expect("rm252");
    let auditor = ThreeAxisAuditor::default();
    for _ in 0..3 {
        let r = auditor
            .audit_compiled(&ind, AuditMode::Fast)
            .expect("rm252 Fast audit");
        assert!(
            r.elapsed_ms < 150.0,
            "rolling_mean(close, 252) Fast took {:.1} ms",
            r.elapsed_ms
        );
    }
}

#[test]
fn intraday_pit_membership_changes_take_effect_at_bar_close_cross_section() {
    let _serial = serial();
    let cat = demo_catalog();
    let src = r#"
        let r = cs_rank(close, "us_eq_pit");
        emit { r: r, r2: cs_rank(r, "us_eq_pit"), ma2: rolling_mean(r, 2) };
    "#;
    let ind = compile("intra_pit", src, &cat).expect("compile intra_pit");
    let t = |s: i64| TimestampUs(B_US + s * 1_000_000);
    let (a, b) = (
        InstrumentId::from_canonical_key("INTRA:A"),
        InstrumentId::from_canonical_key("INTRA:B"),
    );
    let base_panel = || {
        let mut p = CrossSectionPanel::new("us_eq_pit", vec![t(0), t(10)]);
        p.set_pit_member(a, t(0), true);
        p.insert_bar(mk_bar(a, t(0), t(10), t(10), 10.0, 10.0));
        p.insert_bar(mk_bar(b, t(0), t(10), t(10), 20.0, 10.0));
        p.insert_bar(mk_bar(a, t(10), t(20), t(20), 10.0, 10.0));
        p.insert_bar(mk_bar(b, t(10), t(20), t(20), 20.0, 10.0));
        p
    };
    // 1. Intraday exit at t=5 (avail=3): finite [0,5)=true and overlay [5,None)=false both -> Null.
    for overlay in [false, true] {
        let mut p = base_panel();
        if overlay {
            p.set_pit_interval(b, t(0), None, t(0), true);
            p.set_pit_interval(b, t(5), None, t(3), false);
        } else {
            p.set_pit_interval(b, t(0), Some(t(5)), t(3), true);
        }
        let out = ind.evaluate_cross_section(&p);
        for id in [a, b] {
            assert_eq!(out[&id][&t(0)].get("r"), Some(&FieldValue::Null));
            assert_eq!(out[&id][&t(0)].get("r2"), Some(&FieldValue::Null));
        }
        let ctx = ind.panel_ctx_provider(&p);
        let b0 = p.bars[&a][&t(0)];
        assert!(ctx.ctx_for(&b0).is_in_pit_universe("us_eq_pit", a));
        assert!(!ctx.ctx_for(&b0).is_in_pit_universe("us_eq_pit", b));
    }
    // 2. Intraday entry at t=5 (avail=3): close t=10 sees A=0.0, B=1.0, nested r2 & rolling ma2.
    let mut p_in = base_panel();
    p_in.set_pit_interval(b, t(5), None, t(3), true);
    let out_in = ind.evaluate_cross_section(&p_in);
    let f = FieldValue::f64_or_null;
    assert_eq!(out_in[&a][&t(0)].get("r"), Some(&f(0.0)));
    assert_eq!(out_in[&b][&t(0)].get("r"), Some(&f(1.0)));
    assert_eq!(out_in[&a][&t(0)].get("r2"), Some(&f(0.0)));
    assert_eq!(out_in[&b][&t(0)].get("r2"), Some(&f(1.0)));
    assert_eq!(out_in[&a][&t(10)].get("ma2"), Some(&f(0.0)));
    assert_eq!(out_in[&b][&t(10)].get("ma2"), Some(&f(1.0)));
    let ctx_in = ind.panel_ctx_provider(&p_in);
    let b0 = p_in.bars[&b][&t(0)];
    assert!(ctx_in.ctx_for(&b0).is_in_pit_universe("us_eq_pit", b));
    let all_bars: Vec<_> = p_in
        .bars
        .values()
        .flat_map(|s| s.values().copied())
        .collect();
    let bf = BackfillRunner::new(erase(ind.clone()).as_ref(), &ctx_in)
        .run(&all_bars, &BTreeMap::new())
        .expect("backfill intraday pit");
    for row in &bf.rows {
        assert_eq!(row.output, out_in[&row.instrument_id][&row.open_time]);
    }
    // 3. Axis 2 active instrument count aligns with bar close_time (not open_time).
    let auditor = ThreeAxisAuditor::default();
    let ts: Vec<_> = (0..10).map(|k| t(k * 20)).collect();
    let mk_a2 = |enter_intraday: bool| {
        let mut p = CrossSectionPanel::new("us_eq_pit", ts.clone());
        for (i, id) in [a, b].into_iter().enumerate() {
            for k in 0..10i64 {
                let (o, c) = (t(k * 20), t(k * 20 + 10));
                p.insert_bar(mk_bar(id, o, c, c, 10.0 * (i + 1) as f64 + k as f64, 10.0));
                if enter_intraday {
                    p.set_pit_interval(
                        id,
                        t(k * 20 + 5),
                        Some(t(k * 20 + 15)),
                        t(k * 20 + 3),
                        true,
                    );
                } else {
                    p.set_pit_interval(id, o, Some(t(k * 20 + 5)), o, true);
                }
            }
        }
        p
    };
    assert_eq!(
        auditor.audit_survivorship(&ind, &mk_a2(true)).expect("a2"),
        2
    );
    let e_exit = auditor
        .audit_survivorship(&ind, &mk_a2(false))
        .expect_err("intraday-exited members have zero close-time coverage");
    assert_eq!(e_exit.code, "E_AUDIT_SURVIVORSHIP_LEAK");
}

#[test]
fn axis1_prefix_cutoff_resists_late_disclosed_decoy_bar_metadata_leak() {
    let _serial = serial();
    struct MetaKeyLeak(u8);
    impl CrossSectionTarget for MetaKeyLeak {
        fn name(&self) -> &str {
            "meta_key_leak"
        }
        fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
            let n = match self.0 {
                0 => p.bars.len(),
                1 => p.pit_membership.len(),
                2 => p.asof.len(),
                _ => p.timestamps.len(),
            } as f64;
            let row = |&ts: &TimestampUs| (ts, IndicatorOutput::new().with_f64("n", Some(n)));
            p.bars
                .iter()
                .map(|(&id, s)| (id, s.keys().map(row).collect()))
                .collect()
        }
    }
    let ts: Vec<_> = (0..50).map(day_ts).collect();
    let (a, b, c) = (
        InstrumentId::from_canonical_key("DEC:A"),
        InstrumentId::from_canonical_key("DEC:B"),
        InstrumentId::from_canonical_key("DEC:C"),
    );
    let mut panel = CrossSectionPanel::new("us_eq_pit", ts.clone());
    panel.set_pit_member(a, ts[0], true);
    panel.insert_asof_val(a, "fundamentals", "eps", ts[0], FieldValue::F64(2.0));
    synth_bars_on(a, &ts, 21)
        .into_iter()
        .for_each(|bar| panel.insert_bar(bar));
    panel.set_pit_member(b, ts[49], true);
    panel.insert_asof_val(b, "fundamentals", "eps", ts[49], FieldValue::F64(4.0));
    synth_bars_on(b, &ts[49..], 22)
        .into_iter()
        .for_each(|bar| panel.insert_bar(bar));
    // Unrelated decoy C: open=day0, close=day1, disclosed at day60 (no PIT or AsOf records).
    panel.insert_bar(mk_bar(c, day_ts(0), day_ts(1), day_ts(60), 42.0, 10.0));

    let auditor = ThreeAxisAuditor::default();
    for kind in [0u8, 1, 2, 3] {
        for mode in [AuditMode::Fast, AuditMode::Full] {
            let err = auditor
                .audit_temporal_panel(&MetaKeyLeak(kind), &panel, mode)
                .expect_err("decoy late bar must not hide future bars/PIT/AsOf key leak");
            assert_eq!(
                (err.axis, err.code, err.bar_index),
                (AuditAxis::Temporal, "E_AUDIT_TEMPORAL_LEAK", 0)
            );
        }
    }
    let honest = compile(
        "decoy_honest",
        r#"emit { ma: rolling_mean(close, 3), pe: close / asof(fundamentals.eps) };"#,
        &demo_catalog(),
    )
    .expect("compile decoy_honest");
    for mode in [AuditMode::Fast, AuditMode::Full] {
        auditor
            .audit_temporal_panel(&honest, &panel, mode)
            .expect("honest causal indicator passes Axis 1 with late-disclosed decoy bar");
    }
}

#[test]
fn axis1_prefix_preserves_past_scheduled_timestamps_under_late_disclosure() {
    let _serial = serial();
    struct PrevSchedClose(bool);
    impl CrossSectionTarget for PrevSchedClose {
        fn name(&self) -> &str {
            if self.0 { "prev_cal" } else { "prev_day" }
        }
        fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
            let mut out = PanelOut::new();
            for (&id, s) in &p.bars {
                let row = out.entry(id).or_default();
                for (i, &t) in p.timestamps.iter().enumerate() {
                    let Some(cur) = s.get(&t) else { continue };
                    let prev_t = if self.0 {
                        i.checked_sub(1).map(|j| p.timestamps[j])
                    } else {
                        Some(TimestampUs(t.0 - D_US))
                    };
                    let val = prev_t
                        .and_then(|pt| s.get(&pt))
                        .filter(|pb| {
                            pb.close_time <= cur.close_time && pb.available_at <= cur.available_at
                        })
                        .map(|pb| pb.close);
                    row.insert(t, IndicatorOutput::new().with_f64("prev_close", val));
                }
            }
            out
        }
    }
    let ts: Vec<_> = (0..50).map(day_ts).collect();
    let id = InstrumentId::from_canonical_key("CAL:A");
    let mut panel = CrossSectionPanel::new("us_eq_pit", ts.clone());
    panel.set_pit_member(id, ts[0], true);
    for i in 0..50i64 {
        let close = day_ts(i + 1);
        let avail = if i % 5 == 3 {
            TimestampUs(close.0 + 4 * D_US)
        } else {
            close
        };
        panel.insert_bar(mk_bar(id, day_ts(i), close, avail, 100.0 + i as f64, 10.0));
    }
    let by_cal = PrevSchedClose(true);
    let by_day = PrevSchedClose(false);
    let full_cal = by_cal.evaluate_panel(&panel);
    assert_eq!(full_cal, by_day.evaluate_panel(&panel));
    assert_eq!(
        full_cal[&id][&ts[4]].get("prev_close"),
        Some(&FieldValue::Null)
    );
    assert_eq!(
        full_cal[&id][&ts[2]].get("prev_close"),
        Some(&FieldValue::F64(101.0))
    );
    let auditor = ThreeAxisAuditor::default();
    for (mode, want) in [(AuditMode::Fast, 4), (AuditMode::Full, 20)] {
        assert_eq!(
            auditor
                .audit_temporal_panel(&by_cal, &panel, mode)
                .expect("calendar prev-day passes"),
            want
        );
        assert_eq!(
            auditor
                .audit_temporal_panel(&by_day, &panel, mode)
                .expect("natural-day prev-day passes"),
            want
        );
    }
}

/// Poison: inside the second-quartile branch it peeks the last-written fundamentals record
/// (period-end order, ignoring disclosure time); other quartiles emit 0.
struct Q2PeekLastEps(CompiledIrIndicator);
impl CrossSectionTarget for Q2PeekLastEps {
    fn name(&self) -> &str {
        "q2_peek_last_eps"
    }
    fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
        let mut out = self.0.evaluate_cross_section(p);
        for (&id, rows) in &mut out {
            let last = p.asof.get(&(id, "fundamentals".into(), "eps".into()));
            let peek = last
                .and_then(|l| l.last())
                .map_or(FieldValue::Null, |r| r.1.clone());
            for o in rows.values_mut() {
                let hit = matches!(o.get("r"), Some(FieldValue::F64(r)) if (0.25..0.5).contains(r));
                let q = if hit {
                    peek.clone()
                } else {
                    FieldValue::F64(0.0)
                };
                *o = IndicatorOutput::new().with("q", q);
            }
        }
        out
    }
}

#[test]
fn fast_mode_covers_interior_quartile_asof_branches_under_budget() {
    let _serial = serial();
    let (cat, auditor) = (demo_catalog(), ThreeAxisAuditor::default());
    let q2 = |other: &str| {
        format!(
            r#"let r = cs_rank(close, "us_eq_pit");
            emit {{ q: if_else(r >= 0.25 && r < 0.5, asof(fundamentals.eps), {other}) }};"#
        )
    };
    let legal = [("q2_null", q2("0 / 0")), ("q2_zero", q2("0"))];
    for (nm, src) in &legal {
        let ind = compile(nm, src, &cat).expect(nm);
        for mode in [AuditMode::Fast, AuditMode::Full] {
            let rep = auditor.audit_compiled(&ind, mode).unwrap_or_else(|e| {
                panic!("{nm} {mode:?}: second-quartile AsOf branch must be covered: {e}")
            });
            assert!(rep.asof_window_bars_checked > 0, "{nm} {mode:?}");
            if mode == AuditMode::Fast {
                assert!(rep.elapsed_ms < 150.0, "{nm} Fast {:.2} ms", rep.elapsed_ms);
            }
        }
    }
    let rank = compile(
        "q2_rank",
        r#"let r = cs_rank(close, "us_eq_pit"); emit { r: r };"#,
        &cat,
    )
    .expect("compile q2_rank");
    let plan_src = compile("q2_plan", &legal[1].1, &cat).expect("compile q2_plan");
    let poison = Q2PeekLastEps(rank);
    for mode in [AuditMode::Fast, AuditMode::Full] {
        let err = auditor
            .audit_planned((&poison, plan_src.plan()), mode)
            .expect_err("second-quartile period_end peek must be caught");
        assert_eq!(
            (err.axis, err.code),
            (AuditAxis::AsOf, "E_AUDIT_ASOF_LEAK"),
            "{mode:?}: {err}"
        );
    }
}

/// Poison: evaluates the legal plan after replacing the named `earnings` fields with their
/// last-written record from the first disclosure on (ignores disclosure time).
struct PeekLastEarnings(CompiledIrIndicator, &'static [&'static str]);
impl CrossSectionTarget for PeekLastEarnings {
    fn name(&self) -> &str {
        "peek_last_earnings"
    }
    fn evaluate_panel(&self, p: &CrossSectionPanel) -> PanelOut {
        let mut q = p.clone();
        for ((_, s, f), l) in &mut q.asof {
            if s == "earnings" && self.1.contains(&f.as_str()) {
                *l = vec![(l[0].0, l[l.len() - 1].1.clone())];
            }
        }
        self.0.evaluate_cross_section(&q)
    }
}

#[test]
fn multi_asof_staggered_probes_catch_gated_second_field_and_canceling_leaks() {
    let _serial = serial();
    let (mut cat, auditor) = (demo_catalog(), ThreeAxisAuditor::default());
    cat.register_asof_table(
        AsOfTableMeta::new("earnings", "available_at")
            .with_field("estimate", FieldKind::F64)
            .with_field("reported", FieldKind::F64),
    )
    .expect("register earnings");
    let gate = |op: &str| {
        format!(
            "emit {{ x: if_else(asof(earnings.estimate) {op} 5, asof(earnings.reported), 0) }};"
        )
    };
    let cases: [(&str, String, &'static [&'static str]); 3] = [
        ("gate_gt", gate(">"), &["reported"]),
        ("gate_lt", gate("<"), &["reported"]),
        (
            "cmp",
            "emit { x: asof(earnings.reported) > asof(earnings.estimate) };".into(),
            &["reported", "estimate"],
        ),
    ];
    for (nm, src, peek) in &cases {
        let ind = compile(nm, src, &cat).expect(nm);
        let poison = PeekLastEarnings(compile(nm, src, &cat).expect(nm), peek);
        for mode in [AuditMode::Fast, AuditMode::Full] {
            let rep = auditor
                .audit_compiled(&ind, mode)
                .unwrap_or_else(|e| panic!("{nm} {mode:?}: legal multi-AsOf must pass: {e}"));
            assert!(rep.asof_window_bars_checked > 0, "{nm} {mode:?}");
            let err = auditor
                .audit_planned((&poison, ind.plan()), mode)
                .expect_err("staggered per-ref probes must catch the peek");
            assert_eq!(
                (err.axis, err.code),
                (AuditAxis::AsOf, "E_AUDIT_ASOF_LEAK"),
                "{nm} {mode:?}: {err}"
            );
        }
    }
    let composite = r#"
        let mom = pct_change(close, 5);
        let z = rolling_zscore(close, 15);
        let wk = resample_closed(close, "1W", "CRYPTO_24X7");
        let sector = asof(meta.sector);
        emit {
            rank_mom: cs_rank(mom, "us_eq_pit"),
            neut_mom: cs_neutralize(mom, sector, "us_eq_pit"),
            wk_spread: close - wk,
            pe: close / asof("fundamentals", "eps"),
            band: if_else(z > 1.0, "high", if_else(z < -1.0, "low", "mid")),
        };
    "#;
    let timed = [
        ("composite", composite),
        ("rm252", "emit { m: rolling_mean(close, 252) };"),
    ];
    for (nm, src) in timed {
        let ind = compile(nm, src, &cat).expect(nm);
        auditor.audit_compiled(&ind, AuditMode::Fast).expect(nm); // untimed warm-up
        for _ in 0..3 {
            let ms = auditor
                .audit_compiled(&ind, AuditMode::Fast)
                .expect(nm)
                .elapsed_ms;
            println!("{nm} Fast {ms:.2} ms");
            assert!(ms < 150.0, "{nm} Fast took {ms:.2} ms");
        }
    }
}
