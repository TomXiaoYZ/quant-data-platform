//! End-to-end adversarial, fault-injection, and contract test suite for `apps/qdp-exec`.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use ed25519_dalek::SigningKey as EdSigningKey;
use p256::ecdsa::SigningKey as P256SigningKey;
use qdp_core::{InstrumentId, TimestampUs};
use qdp_exec::{
    AccountSnapshot, AlertEvent, BypassAlertDispatcher, BypassAlertSink, CircuitBreakerState,
    DualLockFile, DualLockPayload, ExecConfig, ExecError, ExecRuntimeState, ExecutionEngine,
    FsMailboxStore, Gate2DualLockConfig, HardwareCredentialPublicKey, IdleMarginAction,
    IdleMarginConversion, IdleMarginDirection, IdleMarginPolicy, IdleMarginReceipt,
    InMemoryMailboxStore, InstrumentMapping, IntentWal, KillAction, KillOrderAck, KillOrderPayload,
    LIVE_BUILD_COMPILED, MailboxPrefixes, MailboxStore, NoopAlertSink, OrderAck, OrderRequest,
    OrderSide, OrderStatus, PromotionPayload, StopLossOrderAck, StopLossOrderRequest,
    UnitNavConfig, VenueAdapter, VenueError, VenuePosition, WEBAUTHN_FLAG_UP, WEBAUTHN_FLAG_UV,
    WebAuthnVerifierConfig, sign_dual_lock_file, sign_kill_order_ed25519, sign_kill_order_p256,
    sign_promotion_package,
};
use qdp_strategy::{ExecutionPreference, StopLossHint, TargetPortfolio};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

const BASE_NOW: i64 = 1_765_000_000;
const RP_ID: &str = "exec.qdp.local";
const ORIGIN: &str = "https://exec.qdp.local";

#[derive(Debug, Clone, Default)]
struct FaultConfig {
    timeout_before_accept_remaining: usize,
    timeout_after_fill_remaining: usize,
    accept_and_timeout_remaining: usize,
    hide_first_n_queries: usize,
    reject_duplicate_client_id: bool,
    drop_stop_readback: bool,
    tamper_stop_readback_price_factor: Option<f64>,
    override_stop_readback_symbol: Option<String>,
    hide_positions_in_snapshot: bool,
    stale_position_qty: Option<(String, f64)>,
    fail_venue_unavailable: bool,
}

#[derive(Debug, Clone)]
struct SimState {
    total_equity: f64,
    available_margin: f64,
    yield_bearing_balance: f64,
    positions: BTreeMap<String, VenuePosition>,
    mark_prices: BTreeMap<String, f64>,
    orders_by_client_id: BTreeMap<String, OrderAck>,
    submitted_order_log: Vec<OrderRequest>,
    stop_losses: BTreeMap<String, Vec<StopLossOrderAck>>,
    next_order_seq: u64,
    faults: FaultConfig,
}

#[derive(Debug, Clone)]
struct SimulatedVenueAdapter {
    name: String,
    inner: Arc<Mutex<SimState>>,
}

impl SimulatedVenueAdapter {
    fn new(name: impl Into<String>, initial_equity: f64) -> Self {
        Self {
            name: name.into(),
            inner: Arc::new(Mutex::new(SimState {
                total_equity: initial_equity,
                available_margin: initial_equity,
                yield_bearing_balance: 0.0,
                positions: BTreeMap::new(),
                mark_prices: BTreeMap::new(),
                orders_by_client_id: BTreeMap::new(),
                submitted_order_log: Vec::new(),
                stop_losses: BTreeMap::new(),
                next_order_seq: 1,
                faults: FaultConfig::default(),
            })),
        }
    }

    fn lock_state(&self) -> Result<std::sync::MutexGuard<'_, SimState>, VenueError> {
        self.inner
            .lock()
            .map_err(|_| VenueError::Transport("sim mutex poisoned".into()))
    }

    fn set_mark_price(&self, symbol: &str, price: f64) -> Result<(), VenueError> {
        let mut st = self.lock_state()?;
        st.mark_prices.insert(symbol.to_string(), price);
        if let Some(pos) = st.positions.get_mut(symbol) {
            pos.mark_price = price;
        }
        Ok(())
    }

    fn set_equity(&self, total_equity: f64, available_margin: f64) -> Result<(), VenueError> {
        let mut st = self.lock_state()?;
        st.total_equity = total_equity;
        st.available_margin = available_margin;
        Ok(())
    }

    fn set_faults(&self, faults: FaultConfig) -> Result<(), VenueError> {
        self.lock_state()?.faults = faults;
        Ok(())
    }

    fn submitted_orders(&self) -> Result<Vec<OrderRequest>, VenueError> {
        Ok(self.lock_state()?.submitted_order_log.clone())
    }
}

#[async_trait]
impl VenueAdapter for SimulatedVenueAdapter {
    fn venue_name(&self) -> &str {
        &self.name
    }

    async fn fetch_account_snapshot(&self) -> Result<AccountSnapshot, VenueError> {
        let st = self.lock_state()?;
        if st.faults.fail_venue_unavailable {
            return Err(VenueError::Transport("simulated venue outage".into()));
        }
        let mut positions = if st.faults.hide_positions_in_snapshot {
            BTreeMap::new()
        } else {
            st.positions.clone()
        };
        if let Some((sym, stale_qty)) = &st.faults.stale_position_qty
            && let Some(pos) = positions.get_mut(sym)
        {
            pos.quantity = *stale_qty;
        }
        Ok(AccountSnapshot {
            total_equity: st.total_equity,
            available_margin: st.available_margin,
            yield_bearing_balance: st.yield_bearing_balance,
            positions,
        })
    }

    async fn submit_order(&self, req: &OrderRequest) -> Result<OrderAck, VenueError> {
        let mut st = self.lock_state()?;
        if st.faults.fail_venue_unavailable {
            return Err(VenueError::Transport("simulated venue outage".into()));
        }
        if st.faults.timeout_before_accept_remaining > 0 {
            st.faults.timeout_before_accept_remaining -= 1;
            return Err(VenueError::Timeout(
                "simulated timeout before accept".into(),
            ));
        }
        if st.faults.reject_duplicate_client_id
            && st.orders_by_client_id.contains_key(&req.client_order_id)
        {
            return Err(VenueError::Rejected("duplicate client_order_id".into()));
        }
        if st.faults.accept_and_timeout_remaining > 0 {
            st.faults.accept_and_timeout_remaining -= 1;
            let seq = st.next_order_seq;
            st.next_order_seq += 1;
            let ack = OrderAck {
                client_order_id: req.client_order_id.clone(),
                venue_order_id: format!("sim-ord-{seq}"),
                symbol: req.symbol.clone(),
                side: req.side,
                status: OrderStatus::Accepted,
                filled_qty: 0.0,
                avg_fill_price: 0.0,
            };
            st.submitted_order_log.push(req.clone());
            st.orders_by_client_id
                .insert(req.client_order_id.clone(), ack);
            return Err(VenueError::Timeout("timeout after accept".into()));
        }
        let price = st
            .mark_prices
            .get(&req.symbol)
            .copied()
            .or(req.limit_price)
            .ok_or_else(|| VenueError::Rejected(format!("no mark price for {}", req.symbol)))?;
        let cur_qty = st.positions.get(&req.symbol).map_or(0.0, |p| p.quantity);
        let signed_delta = match req.side {
            OrderSide::Buy => req.quantity,
            OrderSide::Sell => -req.quantity,
        };
        if req.reduce_only
            && (!((cur_qty > 0.0 && signed_delta < 0.0) || (cur_qty < 0.0 && signed_delta > 0.0))
                || signed_delta.abs() > cur_qty.abs() + 1e-9)
        {
            return Err(VenueError::Rejected("reduce_only violation".into()));
        }
        let seq = st.next_order_seq;
        st.next_order_seq += 1;
        let ack = OrderAck {
            client_order_id: req.client_order_id.clone(),
            venue_order_id: format!("sim-ord-{seq}"),
            symbol: req.symbol.clone(),
            side: req.side,
            filled_qty: req.quantity,
            avg_fill_price: price,
            status: OrderStatus::Filled,
        };
        st.submitted_order_log.push(req.clone());
        st.orders_by_client_id
            .insert(req.client_order_id.clone(), ack.clone());
        let new_qty = cur_qty + signed_delta;
        if new_qty.abs() <= 1e-12 {
            st.positions.remove(&req.symbol);
        } else {
            st.positions.insert(
                req.symbol.clone(),
                VenuePosition {
                    symbol: req.symbol.clone(),
                    quantity: new_qty,
                    mark_price: price,
                },
            );
        }
        if st.faults.timeout_after_fill_remaining > 0 {
            st.faults.timeout_after_fill_remaining -= 1;
            return Err(VenueError::Timeout("simulated timeout after fill".into()));
        }
        Ok(ack)
    }

    async fn query_order_by_client_id(
        &self,
        client_order_id: &str,
    ) -> Result<Option<OrderAck>, VenueError> {
        let mut st = self.lock_state()?;
        if st.faults.hide_first_n_queries > 0 {
            st.faults.hide_first_n_queries -= 1;
            return Ok(None);
        }
        Ok(st.orders_by_client_id.get(client_order_id).cloned())
    }

    async fn place_stop_loss(
        &self,
        req: &StopLossOrderRequest,
    ) -> Result<StopLossOrderAck, VenueError> {
        let mut st = self.lock_state()?;
        let seq = st.next_order_seq;
        st.next_order_seq += 1;
        let ack = StopLossOrderAck {
            client_order_id: req.client_order_id.clone(),
            venue_order_id: format!("sim-sl-{seq}"),
            symbol: req.symbol.clone(),
            side: req.side,
            quantity: req.quantity,
            trigger_price: req.trigger_price,
            trigger_type: req.trigger_type,
            reduce_only: req.reduce_only,
        };
        st.stop_losses
            .entry(req.symbol.clone())
            .or_default()
            .push(ack.clone());
        Ok(ack)
    }

    async fn fetch_open_stop_losses(
        &self,
        symbol: &str,
    ) -> Result<Vec<StopLossOrderAck>, VenueError> {
        let st = self.lock_state()?;
        if st.faults.drop_stop_readback {
            return Ok(Vec::new());
        }
        let mut list = st.stop_losses.get(symbol).cloned().unwrap_or_default();
        if let Some(factor) = st.faults.tamper_stop_readback_price_factor {
            for sl in &mut list {
                sl.trigger_price *= factor;
            }
        }
        if let Some(wrong_sym) = &st.faults.override_stop_readback_symbol {
            for sl in &mut list {
                sl.symbol = wrong_sym.clone();
            }
        }
        Ok(list)
    }

    async fn cancel_stop_loss(&self, symbol: &str, venue_order_id: &str) -> Result<(), VenueError> {
        let mut st = self.lock_state()?;
        if let Some(list) = st.stop_losses.get_mut(symbol) {
            list.retain(|sl| sl.venue_order_id != venue_order_id);
        }
        Ok(())
    }

    async fn cancel_all_open_orders(&self, symbol: Option<&str>) -> Result<usize, VenueError> {
        let mut st = self.lock_state()?;
        if st.faults.fail_venue_unavailable {
            return Err(VenueError::Transport("simulated venue outage".into()));
        }
        Ok(match symbol {
            Some(sym) => st.stop_losses.remove(sym).map_or(0, |v| v.len()),
            None => {
                let n: usize = st.stop_losses.values().map(Vec::len).sum();
                st.stop_losses.clear();
                n
            }
        })
    }

    async fn convert_idle_margin(
        &self,
        req: &IdleMarginConversion,
    ) -> Result<IdleMarginReceipt, VenueError> {
        let mut st = self.lock_state()?;
        let amt = match req.direction {
            IdleMarginDirection::ConvertToYield => {
                let a = req.amount.min(st.available_margin.max(0.0));
                st.available_margin -= a;
                st.yield_bearing_balance += a;
                a
            }
            IdleMarginDirection::RedeemToCash => {
                let a = req.amount.min(st.yield_bearing_balance.max(0.0));
                st.yield_bearing_balance -= a;
                st.available_margin += a;
                a
            }
        };
        Ok(IdleMarginReceipt {
            direction: req.direction,
            converted_amount: amt,
        })
    }
}

struct SlowAlertSink {
    delay: Duration,
    attempts: Arc<AtomicUsize>,
}

#[async_trait]
impl BypassAlertSink for SlowAlertSink {
    async fn send(&self, _event: AlertEvent) -> Result<(), String> {
        self.attempts.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(self.delay).await;
        Ok(())
    }
}

fn sample_promotion_payload(package_id: &str, now: i64) -> PromotionPayload {
    PromotionPayload {
        package_id: package_id.to_string(),
        strategy_id: "dual_ma_funding_v1".to_string(),
        strategy_code_sha256: sha256_hex(b"strategy-code-v1"),
        image_digest: format!("sha256:{}", sha256_hex(b"qdp-exec-image-v1")),
        indicator_hashes: vec![sha256_hex(b"ema-fast-12"), sha256_hex(b"ema-slow-26")],
        survivor_verdict_hash: sha256_hex(b"survivor-verdict-001"),
        holdout_zero_read_proof_hash: sha256_hex(b"holdout-zero-read-proof-001"),
        max_leverage: 3.0,
        max_drawdown_limit: 0.35,
        issued_at_secs: now - 60,
        expires_at_secs: now + 3600,
    }
}

fn write_dual_lock(
    path: &Path,
    package_id: &str,
    start: i64,
    end: i64,
    approver_key: &EdSigningKey,
) {
    let lock = sign_dual_lock_file(
        DualLockPayload {
            package_id: package_id.to_string(),
            approved_by: "ops-signer-1".to_string(),
            window_start_secs: start,
            window_end_secs: end,
        },
        approver_key,
    )
    .expect("sign dual lock");
    let bytes = serde_json::to_vec(&lock).expect("serialize dual lock");
    fs::write(path, bytes).expect("write dual lock file");
}

fn build_mappings() -> BTreeMap<InstrumentId, InstrumentMapping> {
    let mut map = BTreeMap::new();
    map.insert(
        InstrumentId::from_canonical_key("BTCUSDT-PERP"),
        InstrumentMapping {
            instrument_id: InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            venue_symbol: "BTCUSDT-PERP".to_string(),
            price_ratio: 1.0,
            contract_size: 1.0,
            lot_size: 0.01,
            min_notional: 50.0,
            max_spread_bps: 25.0,
        },
    );
    map.insert(
        InstrumentId::from_canonical_key("ETHUSDT-PERP"),
        InstrumentMapping {
            instrument_id: InstrumentId::from_canonical_key("ETHUSDT-PERP"),
            venue_symbol: "ETHUSDT-PERP".to_string(),
            price_ratio: 1.0,
            contract_size: 1.0,
            lot_size: 0.1,
            min_notional: 50.0,
            max_spread_bps: 25.0,
        },
    );
    map
}

fn build_config(
    state_dir: &Path,
    lock_file: &Path,
    live_build_enabled: bool,
    root_key: &EdSigningKey,
    p256_key: &P256SigningKey,
    ed_hw_key: &EdSigningKey,
) -> ExecConfig {
    let mut creds = BTreeMap::new();
    creds.insert(
        "yubikey-p256-1".to_string(),
        HardwareCredentialPublicKey::Es256P256 {
            sec1_hex: hex::encode(p256_key.verifying_key().to_encoded_point(false).as_bytes()),
        },
    );
    creds.insert(
        "touchid-ed25519-1".to_string(),
        HardwareCredentialPublicKey::Ed25519 {
            verifying_key_hex: hex::encode(ed_hw_key.verifying_key().to_bytes()),
        },
    );

    ExecConfig {
        rebalance_window_secs: 45 * 60,
        stop_price_tolerance_bps: 10.0,
        state_dir: state_dir.to_path_buf(),
        root_verifying_key: root_key.verifying_key(),
        gate2_lock: Gate2DualLockConfig {
            live_build_enabled,
            lock_file_path: lock_file.to_path_buf(),
            approver_verifying_key: root_key.verifying_key(),
        },
        webauthn: WebAuthnVerifierConfig {
            rp_id: RP_ID.to_string(),
            expected_origin: Some(ORIGIN.to_string()),
            trusted_credentials: creds,
        },
        mailbox_prefixes: MailboxPrefixes::default(),
        unit_nav: UnitNavConfig::default(),
        idle_margin: IdleMarginPolicy::default(),
        instrument_mappings: build_mappings(),
    }
}

fn classify_lsof_output(
    label: &str,
    code: Option<i32>,
    stdout: &str,
    stderr: &str,
) -> Result<(), String> {
    let Some(exit_code) = code else {
        return Err(format!("lsof ({label}) terminated by signal"));
    };
    if !stderr.trim().is_empty() {
        return Err(format!(
            "lsof ({label}) emitted unexpected stderr: {stderr}"
        ));
    }
    if !stdout.trim().is_empty() {
        return Err(format!("lsof ({label}) emitted non-empty stdout: {stdout}"));
    }
    match exit_code {
        0 | 1 => Ok(()),
        other => Err(format!(
            "lsof ({label}) exited abnormally with code {other}"
        )),
    }
}

fn assert_zero_inbound_listening_sockets() {
    let pid = std::process::id().to_string();
    for (label, args) in [
        (
            "TCP LISTEN",
            vec!["-w", "-nP", "-a", "-p", &pid, "-iTCP", "-sTCP:LISTEN"],
        ),
        ("UDP", vec!["-w", "-nP", "-a", "-p", &pid, "-iUDP"]),
    ] {
        let out = Command::new("lsof")
            .args(&args)
            .output()
            .expect("lsof must execute for fail-closed zero-inbound socket observation");
        let stdout = String::from_utf8_lossy(&out.stdout);
        let stderr = String::from_utf8_lossy(&out.stderr);
        classify_lsof_output(label, out.status.code(), &stdout, &stderr)
            .expect("zero-inbound socket probe must pass");
    }
}

#[tokio::test]
async fn zero_trust_mailbox_wal_and_unit_nav_guards_end_to_end() {
    let tmp = TempDir::new().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let lock_file = tmp.path().join("gate2.lock.json");

    let root_key = EdSigningKey::from_bytes(&[7u8; 32]);
    let rogue_key = EdSigningKey::from_bytes(&[99u8; 32]);
    let p256_key = P256SigningKey::from_slice(&[11u8; 32]).expect("p256 key");
    let rogue_p256_key = P256SigningKey::from_slice(&[22u8; 32]).expect("rogue p256 key");
    let ed_hw_key = EdSigningKey::from_bytes(&[33u8; 32]);

    let mailbox = InMemoryMailboxStore::new();
    let venue = SimulatedVenueAdapter::new("sim-perp", 100_000.0);
    venue
        .set_mark_price("BTCUSDT-PERP", 50_000.0)
        .expect("set btc mark");
    venue
        .set_mark_price("ETHUSDT-PERP", 2_500.0)
        .expect("set eth mark");

    // Part 1: Offline Ed25519 PromotionPackage + LIVE_BUILD & Gate 2 dual lock
    let valid_payload = sample_promotion_payload("pkg-001", BASE_NOW);
    let valid_pkg = sign_promotion_package(valid_payload.clone(), &root_key).expect("sign promo");

    // 1a. Forged signature rejected.
    let forged_pkg = sign_promotion_package(valid_payload.clone(), &rogue_key).expect("sign rogue");
    mailbox
        .put_bytes(
            "inbox/promotions/01-forged.json",
            serde_json::to_vec(&forged_pkg).expect("json"),
        )
        .await
        .expect("put forged");

    // 1b. Tampered payload rejected.
    let mut tampered_pkg = valid_pkg.clone();
    tampered_pkg.payload.max_leverage = 25.0;
    mailbox
        .put_bytes(
            "inbox/promotions/02-tampered.json",
            serde_json::to_vec(&tampered_pkg).expect("json"),
        )
        .await
        .expect("put tampered");

    // 1c. Valid signature but LIVE_BUILD=false rejected.
    mailbox
        .put_bytes(
            "inbox/promotions/03-valid.json",
            serde_json::to_vec(&valid_pkg).expect("json"),
        )
        .await
        .expect("put valid");
    write_dual_lock(
        &lock_file,
        "pkg-001",
        BASE_NOW - 60,
        BASE_NOW + 600,
        &root_key,
    );

    let cfg_no_live = build_config(
        &state_dir, &lock_file, false, &root_key, &p256_key, &ed_hw_key,
    );
    let mut eng_no_live = ExecutionEngine::new(
        cfg_no_live,
        venue.clone(),
        mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("engine");
    let rep_no_live = eng_no_live.poll_mailbox_once(BASE_NOW).await.expect("poll");
    assert!(rep_no_live.activated_packages.is_empty());
    assert_eq!(rep_no_live.rejected_promotions.len(), 3);
    assert_eq!(*eng_no_live.runtime_state(), ExecRuntimeState::Standby);

    // 1d. LIVE_BUILD=true but expired dual-lock window rejected.
    write_dual_lock(
        &lock_file,
        "pkg-001",
        BASE_NOW - 600,
        BASE_NOW - 1,
        &root_key,
    );
    let cfg_live = build_config(
        &state_dir, &lock_file, true, &root_key, &p256_key, &ed_hw_key,
    );
    let slow_attempts = Arc::new(AtomicUsize::new(0));
    let slow_dispatcher = BypassAlertDispatcher::with_timeout(
        Arc::new(SlowAlertSink {
            delay: Duration::from_secs(5),
            attempts: Arc::clone(&slow_attempts),
        }),
        Duration::from_millis(80),
    );
    let mut engine = ExecutionEngine::new(
        cfg_live.clone(),
        venue.clone(),
        mailbox.clone(),
        100_000.0,
        slow_dispatcher,
    )
    .expect("engine live");
    let rep_expired_lock = engine.poll_mailbox_once(BASE_NOW).await.expect("poll");
    assert!(rep_expired_lock.activated_packages.is_empty());
    assert_eq!(*engine.runtime_state(), ExecRuntimeState::Standby);

    // 1e. Missing dual-lock file rejected.
    fs::remove_file(&lock_file).expect("remove lock");
    let rep_missing_lock = engine.poll_mailbox_once(BASE_NOW).await.expect("poll");
    assert!(rep_missing_lock.activated_packages.is_empty());

    // 1f. Valid signature + LIVE_BUILD=true + valid maintenance window activates!
    write_dual_lock(
        &lock_file,
        "pkg-001",
        BASE_NOW - 60,
        BASE_NOW + 600,
        &root_key,
    );
    let rep_ok = engine.poll_mailbox_once(BASE_NOW).await.expect("poll");
    assert_eq!(rep_ok.activated_packages, vec!["pkg-001".to_string()]);
    assert!(matches!(
        engine.runtime_state(),
        ExecRuntimeState::Active { package_id, .. } if package_id == "pkg-001"
    ));

    // Clean up rejected promotion test fixtures.
    mailbox
        .delete("inbox/promotions/01-forged.json")
        .await
        .expect("del");
    mailbox
        .delete("inbox/promotions/02-tampered.json")
        .await
        .expect("del");

    // Part 2: Guards 1, 2, 3, 4 (multi-sleeve netting, window lock, sub-lot, fsync WAL)
    let mut mark_prices = BTreeMap::new();
    mark_prices.insert("BTCUSDT-PERP".to_string(), 50_000.0);
    mark_prices.insert("ETHUSDT-PERP".to_string(), 2_500.0);
    let spreads = BTreeMap::new();

    let mut portfolio = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
    // Multi-sleeve signed netting: +0.60 and -0.20 => net +0.40 BTC.
    portfolio
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "trend",
            0.60,
            ExecutionPreference::Taker,
        )
        .expect("sleeve 1");
    portfolio
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "hedge",
            -0.20,
            ExecutionPreference::Maker,
        )
        .expect("sleeve 2");
    portfolio
        .set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(47_500.0, true, true).expect("sl"),
        )
        .expect("set sl");
    // Sub-lot dust on ETH: 0.01 ETH * $2500 = $25 < $50 min_notional and < 0.1 lot_size.
    portfolio
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("ETHUSDT-PERP"),
            "dust",
            0.01,
            ExecutionPreference::Maker,
        )
        .expect("dust sleeve");

    // Guard 2: Post-close window > 45m rejected.
    let err_window = engine
        .execute_rebalance(
            "reb-window-late",
            &portfolio,
            BASE_NOW - 46 * 60,
            BASE_NOW,
            &mark_prices,
            &spreads,
        )
        .await
        .expect_err("window > 45m must fail");
    assert!(matches!(
        err_window,
        ExecError::RebalanceWindowClosed { .. }
    ));

    // Guard 4: Inject network timeout AFTER remote fill; WAL must prevent duplicate order on retry
    // and across simulated process restart!
    venue
        .set_faults(FaultConfig {
            timeout_after_fill_remaining: 1,
            ..Default::default()
        })
        .expect("set timeout fault");

    let t0 = Instant::now();
    let err_timeout = engine
        .execute_rebalance(
            "reb-001",
            &portfolio,
            BASE_NOW - 60,
            BASE_NOW,
            &mark_prices,
            &spreads,
        )
        .await
        .expect_err("first attempt should surface timeout");
    assert!(matches!(err_timeout, ExecError::Venue(_)));
    assert_eq!(venue.submitted_orders().expect("orders").len(), 1);
    assert_eq!(engine.wal().pending_intents().len(), 1);

    // Simulate process crash & restart by creating a fresh ExecutionEngine pointing at the same
    // state_dir and re-activating.
    let mut restarted = ExecutionEngine::new(
        cfg_live.clone(),
        venue.clone(),
        mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("restarted engine");
    mailbox
        .put_bytes(
            "inbox/promotions/04-rebind.json",
            serde_json::to_vec(&valid_pkg).expect("json"),
        )
        .await
        .expect("put rebind");
    let _ = restarted
        .poll_mailbox_once(BASE_NOW)
        .await
        .expect("reactivate");

    // Re-run the exact same rebalance_id after restart: WAL reconciles the remote fill and submits
    // ZERO duplicate orders!
    let reb1 = restarted
        .execute_rebalance(
            "reb-001",
            &portfolio,
            BASE_NOW - 60,
            BASE_NOW + 5,
            &mark_prices,
            &spreads,
        )
        .await
        .expect("idempotent recovery rebalance");
    assert_eq!(
        venue.submitted_orders().expect("orders").len(),
        1,
        "WAL must guarantee zero duplicate orders across timeout & restart"
    );
    assert!(restarted.wal().pending_intents().is_empty());
    assert!(reb1.executed_orders.is_empty());
    assert_eq!(reb1.sub_lot_skipped.len(), 1);
    assert_eq!(reb1.sub_lot_skipped[0].symbol, "ETHUSDT-PERP");
    assert_eq!(reb1.verified_stop_symbols, vec!["BTCUSDT-PERP".to_string()]);
    assert!(matches!(
        reb1.idle_margin_action,
        IdleMarginAction::ConvertedToYield { amount } if amount > 0.0
    ));

    // Compact WAL: terminal intents removed, leaving 0 pending records.
    let compacted = restarted.compact_wal().expect("compact wal");
    assert_eq!(compacted, 1);
    assert!(restarted.wal().pending_intents().is_empty());

    // Guard 8 check: slow alert sink never blocked execution (< 1s vs 5s sink delay) and timed out
    // with zero retries.
    assert!(t0.elapsed() < Duration::from_secs(1));
    tokio::time::sleep(Duration::from_millis(120)).await;
    let alert_stats = engine.alerts().stats();
    assert!(alert_stats.dropped_timeout >= 1);
    assert!(slow_attempts.load(Ordering::SeqCst) >= 1);

    // Part 3: Guard 5 — Two-step flip + MarkPrice stop-loss readback => UNPROTECTED
    let mut flip_portfolio =
        TargetPortfolio::new(TimestampUs::from_micros((BASE_NOW + 60) * 1_000_000));
    flip_portfolio
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "flip",
            -0.30,
            ExecutionPreference::Taker,
        )
        .expect("flip short");
    flip_portfolio
        .set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(52_500.0, false, true).expect("short sl"),
        )
        .expect("set short sl");

    let reb_flip = restarted
        .execute_rebalance(
            "reb-flip-002",
            &flip_portfolio,
            BASE_NOW,
            BASE_NOW + 60,
            &mark_prices,
            &spreads,
        )
        .await
        .expect("two-step flip");
    assert_eq!(reb_flip.executed_orders.len(), 2);
    let orders_after_flip = venue.submitted_orders().expect("orders");
    let leg_close = &orders_after_flip[orders_after_flip.len() - 2];
    let leg_open = &orders_after_flip[orders_after_flip.len() - 1];
    assert_eq!(leg_close.side, OrderSide::Sell);
    assert!(
        leg_close.reduce_only,
        "flip leg 1 must be reduce_only close"
    );
    assert!((leg_close.quantity - 0.40).abs() < 1e-9);
    assert_eq!(leg_open.side, OrderSide::Sell);
    assert!(!leg_open.reduce_only, "flip leg 2 opens opposite side");
    assert!((leg_open.quantity - 0.30).abs() < 1e-9);

    // Now inject missing stop-loss readback => immediate UNPROTECTED & freeze all new opens!
    venue
        .set_faults(FaultConfig {
            drop_stop_readback: true,
            ..Default::default()
        })
        .expect("drop readback fault");
    let mut add_portfolio =
        TargetPortfolio::new(TimestampUs::from_micros((BASE_NOW + 120) * 1_000_000));
    add_portfolio
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "add",
            -0.40,
            ExecutionPreference::Taker,
        )
        .expect("add short");
    add_portfolio
        .set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(52_500.0, false, true).expect("sl"),
        )
        .expect("sl");

    let err_unprot = restarted
        .execute_rebalance(
            "reb-unprot-003",
            &add_portfolio,
            BASE_NOW + 60,
            BASE_NOW + 120,
            &mark_prices,
            &spreads,
        )
        .await
        .expect_err("missing stop readback must trigger UNPROTECTED");
    assert!(matches!(err_unprot, ExecError::UnprotectedPosition { .. }));
    assert!(matches!(
        restarted.runtime_state(),
        ExecRuntimeState::Unprotected { symbol, .. } if symbol == "BTCUSDT-PERP"
    ));

    // Subsequent rebalance is frozen while UNPROTECTED, and idle margin conversion is blocked.
    let err_frozen = restarted
        .execute_rebalance(
            "reb-after-unprot",
            &add_portfolio,
            BASE_NOW + 60,
            BASE_NOW + 130,
            &mark_prices,
            &spreads,
        )
        .await
        .expect_err("new opens must stay frozen while UNPROTECTED");
    assert!(matches!(err_frozen, ExecError::UnprotectedPosition { .. }));
    assert!(matches!(
        restarted
            .evaluate_idle_margin_gate()
            .await
            .expect("idle gate"),
        IdleMarginAction::BlockedRestricted { .. }
    ));

    // Part 4: Guard 6 — Cash-flow-immune Unit NAV (-25% HALF / -35% HARD_KILL)
    let nav_tmp = TempDir::new().expect("nav tempdir");
    let nav_lock = nav_tmp.path().join("gate2.lock.json");
    write_dual_lock(
        &nav_lock,
        "pkg-nav",
        BASE_NOW - 60,
        BASE_NOW + 3600,
        &root_key,
    );
    let nav_mailbox = FsMailboxStore::new(nav_tmp.path().join("mailbox")).expect("fs mailbox");
    let nav_venue = SimulatedVenueAdapter::new("sim-nav", 100_000.0);
    nav_venue
        .set_mark_price("BTCUSDT-PERP", 50_000.0)
        .expect("btc mark");
    let nav_cfg = build_config(
        &nav_tmp.path().join("state"),
        &nav_lock,
        true,
        &root_key,
        &p256_key,
        &ed_hw_key,
    );
    let mut nav_engine = ExecutionEngine::new(
        nav_cfg,
        nav_venue.clone(),
        nav_mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("nav engine");

    let nav_pkg = sign_promotion_package(sample_promotion_payload("pkg-nav", BASE_NOW), &root_key)
        .expect("sign nav pkg");
    nav_mailbox
        .put_bytes(
            "inbox/promotions/nav.json",
            serde_json::to_vec(&nav_pkg).expect("json"),
        )
        .await
        .expect("put nav pkg");
    let _ = nav_engine
        .poll_mailbox_once(BASE_NOW)
        .await
        .expect("activate");

    // External withdrawal of $50,000 (50% of equity): Unit NAV stays 1.0, zero false breaker!
    nav_engine
        .record_cash_flow(-50_000.0)
        .expect("record withdrawal");
    nav_venue
        .set_equity(50_000.0, 50_000.0)
        .expect("set post-withdrawal equity");
    let mut p_nav = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
    p_nav
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "s1",
            0.40,
            ExecutionPreference::Taker,
        )
        .expect("s1");
    p_nav
        .set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(47_500.0, true, true).expect("sl"),
        )
        .expect("set sl");
    let r_cf = nav_engine
        .execute_rebalance(
            "nav-cf",
            &p_nav,
            BASE_NOW,
            BASE_NOW + 10,
            &mark_prices,
            &spreads,
        )
        .await
        .expect("cashflow immune rebalance");
    assert!((r_cf.unit_nav - 1.0).abs() < 1e-9);
    assert!((r_cf.position_scale - 1.0).abs() < 1e-9);
    assert!(matches!(
        nav_engine.nav_breaker().state(),
        CircuitBreakerState::Normal
    ));

    // Real trading drawdown of -26% (50k -> 37k) triggers -25% HALF: exposure halved & yield gated!
    nav_venue
        .set_equity(37_000.0, 37_000.0)
        .expect("drawdown -26%");
    let r_half = nav_engine
        .execute_rebalance(
            "nav-half",
            &p_nav,
            BASE_NOW,
            BASE_NOW + 20,
            &mark_prices,
            &spreads,
        )
        .await
        .expect("half rebalance");
    assert!((r_half.position_scale - 0.5).abs() < 1e-9);
    assert!(matches!(
        nav_engine.nav_breaker().state(),
        CircuitBreakerState::Half { .. }
    ));
    assert!(matches!(
        r_half.idle_margin_action,
        IdleMarginAction::BlockedRestricted { .. }
    ));
    let pos_half = nav_venue
        .fetch_account_snapshot()
        .await
        .expect("snap")
        .positions
        .get("BTCUSDT-PERP")
        .expect("btc pos")
        .quantity;
    assert!(
        (pos_half - 0.20).abs() < 1e-9,
        "HALF must scale 0.40 -> 0.20"
    );

    // Shadow NAV recovery: +10% live return at 0.5x corresponds to +20% shadow return (0.74 * 1.20 = 0.888 >= 0.85) => recovers to Normal!
    nav_venue
        .set_equity(40_700.0, 40_700.0)
        .expect("recovery equity");
    let r_rec = nav_engine
        .execute_rebalance(
            "nav-rec",
            &p_nav,
            BASE_NOW,
            BASE_NOW + 30,
            &mark_prices,
            &spreads,
        )
        .await
        .expect("recovery rebalance");
    assert!(matches!(
        nav_engine.nav_breaker().state(),
        CircuitBreakerState::Normal
    ));
    assert!((r_rec.position_scale - 1.0).abs() < 1e-9);

    // Real drawdown of -36% (50k -> 32k) triggers local -35% HARD_KILL: auto-flatten & halt!
    nav_venue
        .set_equity(32_000.0, 32_000.0)
        .expect("hard kill equity");
    let r_hk = nav_engine
        .execute_rebalance(
            "nav-hk",
            &p_nav,
            BASE_NOW,
            BASE_NOW + 40,
            &mark_prices,
            &spreads,
        )
        .await
        .expect("hard kill rebalance");
    assert!(r_hk.hard_kill_triggered);
    assert!(matches!(
        nav_engine.runtime_state(),
        ExecRuntimeState::HardKilled { .. }
    ));
    assert!(
        nav_venue
            .fetch_account_snapshot()
            .await
            .expect("snap")
            .positions
            .is_empty(),
        "HARD_KILL must flatten all venue positions locally"
    );

    // Part 5: WebAuthn KillOrder 5-step verification (adversarial + HALT_NEW/FLATTEN)
    let kill_tmp = TempDir::new().expect("kill tempdir");
    let kill_state = kill_tmp.path().join("state");
    let kill_lock = kill_tmp.path().join("gate2.lock.json");
    write_dual_lock(
        &kill_lock,
        "pkg-kill",
        BASE_NOW - 60,
        BASE_NOW + 3600,
        &root_key,
    );
    let kill_mailbox = InMemoryMailboxStore::new();
    let kill_venue = SimulatedVenueAdapter::new("sim-kill", 100_000.0);
    kill_venue
        .set_mark_price("BTCUSDT-PERP", 50_000.0)
        .expect("btc mark");
    let kill_cfg = build_config(
        &kill_state,
        &kill_lock,
        true,
        &root_key,
        &p256_key,
        &ed_hw_key,
    );
    let mut kill_engine = ExecutionEngine::new(
        kill_cfg.clone(),
        kill_venue.clone(),
        kill_mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("kill engine");

    let kill_pkg =
        sign_promotion_package(sample_promotion_payload("pkg-kill", BASE_NOW), &root_key)
            .expect("sign kill pkg");
    kill_mailbox
        .put_bytes(
            "inbox/promotions/kill.json",
            serde_json::to_vec(&kill_pkg).expect("json"),
        )
        .await
        .expect("put");
    let _ = kill_engine
        .poll_mailbox_once(BASE_NOW)
        .await
        .expect("activate");
    let _ = kill_engine
        .execute_rebalance(
            "open-before-kill",
            &p_nav,
            BASE_NOW,
            BASE_NOW + 5,
            &mark_prices,
            &spreads,
        )
        .await
        .expect("open pos");
    assert!(
        !kill_venue
            .fetch_account_snapshot()
            .await
            .expect("snap")
            .positions
            .is_empty()
    );

    // 5a. Forged P-256 signature.
    let bad_sig = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW,
            expires_at_secs: BASE_NOW + 300,
            action: KillAction::Flatten,
            reason: "forged".into(),
        },
        "yubikey-p256-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        1,
        &rogue_p256_key,
    )
    .expect("sign bad");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/01-forged.json",
            serde_json::to_vec(&bad_sig).expect("json"),
        )
        .await
        .expect("put");

    // 5b. TTL > 600s rejected.
    let bad_ttl = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW,
            expires_at_secs: BASE_NOW + 601,
            action: KillAction::Flatten,
            reason: "ttl too long".into(),
        },
        "yubikey-p256-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        2,
        &p256_key,
    )
    .expect("sign ttl");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/02-ttl.json",
            serde_json::to_vec(&bad_ttl).expect("json"),
        )
        .await
        .expect("put");

    // 5c. Expired (now > expires_at) rejected.
    let bad_exp = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW - 400,
            expires_at_secs: BASE_NOW - 1,
            action: KillAction::Flatten,
            reason: "expired".into(),
        },
        "yubikey-p256-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        3,
        &p256_key,
    )
    .expect("sign exp");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/03-exp.json",
            serde_json::to_vec(&bad_exp).expect("json"),
        )
        .await
        .expect("put");

    // 5d. UV == 0 (missing UserVerified bit) rejected.
    let bad_uv = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW,
            expires_at_secs: BASE_NOW + 300,
            action: KillAction::Flatten,
            reason: "no uv".into(),
        },
        "yubikey-p256-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP, // UV intentionally unset!
        4,
        &p256_key,
    )
    .expect("sign no uv");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/04-no-uv.json",
            serde_json::to_vec(&bad_uv).expect("json"),
        )
        .await
        .expect("put");

    // 5e. rpIdHash mismatch rejected.
    let bad_rp = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW,
            expires_at_secs: BASE_NOW + 300,
            action: KillAction::Flatten,
            reason: "wrong rp".into(),
        },
        "yubikey-p256-1",
        "evil.attacker.example",
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        5,
        &p256_key,
    )
    .expect("sign wrong rp");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/05-bad-rp.json",
            serde_json::to_vec(&bad_rp).expect("json"),
        )
        .await
        .expect("put");

    // 5f. Attempt to inject risk-increasing action ("OPEN_LONG") rejected at deserialization.
    let mut bad_action_val = serde_json::to_value(&bad_uv).expect("val");
    bad_action_val["payload"]["action"] = serde_json::json!("OPEN_LONG");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/06-open-action.json",
            serde_json::to_vec(&bad_action_val).expect("json"),
        )
        .await
        .expect("put");

    let adv_poll = kill_engine
        .poll_mailbox_once(BASE_NOW)
        .await
        .expect("poll adv");
    assert!(adv_poll.executed_kill_orders.is_empty());
    assert_eq!(adv_poll.rejected_kill_orders.len(), 6);
    assert!(matches!(
        kill_engine.runtime_state(),
        ExecRuntimeState::Active { .. }
    ));

    // Clean adversarial fixtures.
    for k in kill_mailbox
        .list_prefix("inbox/kill_orders/")
        .await
        .expect("list")
    {
        kill_mailbox.delete(&k).await.expect("del");
    }

    // 5g. Valid P-256 ES256 HALT_NEW (nonce=1) => HaltedNew + ACKED_BY_EXEC.
    let valid_halt = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW,
            expires_at_secs: BASE_NOW + 300,
            action: KillAction::HaltNew,
            reason: "operator pause".into(),
        },
        "yubikey-p256-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        10,
        &p256_key,
    )
    .expect("sign halt");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/10-halt.json",
            serde_json::to_vec(&valid_halt).expect("json"),
        )
        .await
        .expect("put");
    let halt_poll = kill_engine
        .poll_mailbox_once(BASE_NOW)
        .await
        .expect("poll halt");
    assert_eq!(halt_poll.executed_kill_orders.len(), 1);
    assert_eq!(
        halt_poll.executed_kill_orders[0].status,
        KillOrderAck::STATUS_ACKED_BY_EXEC
    );
    assert_eq!(
        halt_poll.executed_kill_orders[0].action,
        KillAction::HaltNew
    );
    assert!(matches!(
        kill_engine.runtime_state(),
        ExecRuntimeState::HaltedNew { nonce: 1, .. }
    ));
    let ack1_bytes = kill_mailbox
        .get_bytes("telemetry/acks/kill-ack-1.json")
        .await
        .expect("ack 1 in telemetry");
    let ack1: KillOrderAck = serde_json::from_slice(&ack1_bytes).expect("parse ack 1");
    assert_eq!(ack1.status, "ACKED_BY_EXEC");

    // 5h. Replay of nonce=1 after simulated process restart MUST be rejected!
    let mut kill_engine_restarted = ExecutionEngine::new(
        kill_cfg,
        kill_venue.clone(),
        kill_mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("restarted kill engine");
    assert_eq!(kill_engine_restarted.nonce_store().last_executed_nonce(), 1);
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/11-replay.json",
            serde_json::to_vec(&valid_halt).expect("json"),
        )
        .await
        .expect("put replay");
    let replay_poll = kill_engine_restarted
        .poll_mailbox_once(BASE_NOW + 10)
        .await
        .expect("poll replay");
    assert!(replay_poll.executed_kill_orders.is_empty());
    assert_eq!(replay_poll.rejected_kill_orders.len(), 1);
    kill_mailbox
        .delete("inbox/kill_orders/11-replay.json")
        .await
        .expect("del");

    // 5i. Valid Ed25519 hardware passkey FLATTEN (nonce=2) => flattens positions + ACKED_BY_EXEC.
    let valid_flatten = sign_kill_order_ed25519(
        KillOrderPayload {
            nonce: 2,
            issued_at_secs: BASE_NOW + 10,
            expires_at_secs: BASE_NOW + 310,
            action: KillAction::Flatten,
            reason: "emergency flatten".into(),
        },
        "touchid-ed25519-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        11,
        &ed_hw_key,
    )
    .expect("sign flatten");
    kill_mailbox
        .put_bytes(
            "inbox/kill_orders/12-flatten.json",
            serde_json::to_vec(&valid_flatten).expect("json"),
        )
        .await
        .expect("put flatten");
    let flat_poll = kill_engine_restarted
        .poll_mailbox_once(BASE_NOW + 15)
        .await
        .expect("poll flatten");
    assert_eq!(flat_poll.executed_kill_orders.len(), 1);
    assert_eq!(flat_poll.executed_kill_orders[0].status, "ACKED_BY_EXEC");
    assert_eq!(
        flat_poll.executed_kill_orders[0].flattened_symbols,
        vec!["BTCUSDT-PERP".to_string()]
    );
    assert!(
        kill_venue
            .fetch_account_snapshot()
            .await
            .expect("snap")
            .positions
            .is_empty()
    );
    assert!(matches!(
        kill_engine_restarted.runtime_state(),
        ExecRuntimeState::Flattened { nonce: 2, .. }
    ));

    // Part 6: Zero inbound listening TCP/UDP sockets runtime verification
    assert_zero_inbound_listening_sockets();
}

async fn activate_signed_package(
    eng: &mut ExecutionEngine<SimulatedVenueAdapter, InMemoryMailboxStore>,
    mailbox: &InMemoryMailboxStore,
    pkg_id: &str,
    root_key: &EdSigningKey,
    now: i64,
) {
    let pkg =
        sign_promotion_package(sample_promotion_payload(pkg_id, now), root_key).expect("sign");
    let key = format!("inbox/promotions/{pkg_id}.json");
    mailbox
        .put_bytes(&key, serde_json::to_vec(&pkg).expect("json"))
        .await
        .expect("put");
    let r = eng.poll_mailbox_once(now).await.expect("activate");
    assert_eq!(r.activated_packages, vec![pkg_id.to_string()]);
}

#[tokio::test]
async fn stop_price_tamper_challenge_tamper_and_idle_margin_redeem() {
    let tmp = TempDir::new().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let lock_file = tmp.path().join("gate2.lock.json");
    let root_key = EdSigningKey::from_bytes(&[41u8; 32]);
    let p256_key = P256SigningKey::from_slice(&[42u8; 32]).expect("p256");
    let ed_hw_key = EdSigningKey::from_bytes(&[43u8; 32]);
    write_dual_lock(
        &lock_file,
        "pkg-extra",
        BASE_NOW - 60,
        BASE_NOW + 3600,
        &root_key,
    );

    let mailbox = InMemoryMailboxStore::new();
    let venue = SimulatedVenueAdapter::new("sim-extra", 100_000.0);
    venue
        .set_mark_price("BTCUSDT-PERP", 50_000.0)
        .expect("mark");
    let cfg = build_config(
        &state_dir, &lock_file, true, &root_key, &p256_key, &ed_hw_key,
    );
    let mut engine = ExecutionEngine::new(
        cfg,
        venue.clone(),
        mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("engine");

    let pkg = sign_promotion_package(sample_promotion_payload("pkg-extra", BASE_NOW), &root_key)
        .expect("sign");
    mailbox
        .put_bytes(
            "inbox/promotions/extra.json",
            serde_json::to_vec(&pkg).expect("json"),
        )
        .await
        .expect("put");
    let _ = engine.poll_mailbox_once(BASE_NOW).await.expect("activate");

    // 1. Tampered KillOrder payload after valid WebAuthn signing -> challenge mismatch rejected.
    let mut tampered_kill = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW,
            expires_at_secs: BASE_NOW + 120,
            action: KillAction::HaltNew,
            reason: "original".into(),
        },
        "yubikey-p256-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        1,
        &p256_key,
    )
    .expect("sign");
    tampered_kill.payload.action = KillAction::Flatten;
    mailbox
        .put_bytes(
            "inbox/kill_orders/tampered.json",
            serde_json::to_vec(&tampered_kill).expect("json"),
        )
        .await
        .expect("put");
    let poll = engine.poll_mailbox_once(BASE_NOW).await.expect("poll");
    assert!(poll.executed_kill_orders.is_empty());
    assert_eq!(poll.rejected_kill_orders.len(), 1);
    assert!(poll.rejected_kill_orders[0].1.contains("challenge"));
    mailbox
        .delete("inbox/kill_orders/tampered.json")
        .await
        .expect("del");

    // 2. Idle margin high-watermark convert + low-watermark redeem back to cash.
    let conv = engine.evaluate_idle_margin_gate().await.expect("high wm");
    assert!(matches!(conv, IdleMarginAction::ConvertedToYield { amount } if amount > 0.0));
    venue
        .set_equity(100_000.0, 10_000.0)
        .expect("low avail margin");
    let redeem = engine.evaluate_idle_margin_gate().await.expect("low wm");
    assert!(matches!(redeem, IdleMarginAction::RedeemedToCash { amount } if amount > 0.0));

    // 3. Wide spread skips order cleanly; stop-loss trigger price mismatch triggers UNPROTECTED.
    let mut mark_prices = BTreeMap::new();
    mark_prices.insert("BTCUSDT-PERP".to_string(), 50_000.0);
    let mut wide_spreads = BTreeMap::new();
    wide_spreads.insert("BTCUSDT-PERP".to_string(), 50.0);

    let mut portfolio = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
    portfolio
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "s1",
            0.20,
            ExecutionPreference::Taker,
        )
        .expect("s1");
    portfolio
        .set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(48_000.0, true, true).expect("sl"),
        )
        .expect("set sl");

    let r_spread = engine
        .execute_rebalance(
            "reb-spread",
            &portfolio,
            BASE_NOW,
            BASE_NOW + 10,
            &mark_prices,
            &wide_spreads,
        )
        .await
        .expect("spread skip");
    assert_eq!(r_spread.spread_skipped, vec!["BTCUSDT-PERP".to_string()]);
    assert!(r_spread.executed_orders.is_empty());

    venue
        .set_faults(FaultConfig {
            tamper_stop_readback_price_factor: Some(0.95), // 500 bps off > 10 bps tolerance
            ..Default::default()
        })
        .expect("tamper stop price");
    let err_price = engine
        .execute_rebalance(
            "reb-tamper-stop",
            &portfolio,
            BASE_NOW,
            BASE_NOW + 20,
            &mark_prices,
            &BTreeMap::new(),
        )
        .await
        .expect_err("tampered stop price must freeze as UNPROTECTED");
    assert!(matches!(err_price, ExecError::UnprotectedPosition { .. }));
    assert!(matches!(
        engine.runtime_state(),
        ExecRuntimeState::Unprotected { symbol, .. } if symbol == "BTCUSDT-PERP"
    ));
}

#[tokio::test]
async fn codex_review_hardening_regression() {
    let tmp = TempDir::new().expect("tempdir");
    let state_dir = tmp.path().join("state");
    let lock_file = tmp.path().join("gate2.lock.json");
    let root_key = EdSigningKey::from_bytes(&[51u8; 32]);
    let p256_key = P256SigningKey::from_slice(&[52u8; 32]).expect("p256");
    let ed_hw_key = EdSigningKey::from_bytes(&[53u8; 32]);
    write_dual_lock(
        &lock_file,
        "pkg-hard",
        BASE_NOW - 60,
        BASE_NOW + 3600,
        &root_key,
    );

    let mailbox = InMemoryMailboxStore::new();
    let venue = SimulatedVenueAdapter::new("sim-hard", 100_000.0);
    venue
        .set_mark_price("BTCUSDT-PERP", 50_000.0)
        .expect("mark");
    let cfg = build_config(
        &state_dir, &lock_file, true, &root_key, &p256_key, &ed_hw_key,
    );
    let mut engine = ExecutionEngine::new(
        cfg.clone(),
        venue.clone(),
        mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("engine");

    // Signed package with max_leverage = 1.0
    let mut payload = sample_promotion_payload("pkg-hard", BASE_NOW);
    payload.max_leverage = 1.0;
    let pkg = sign_promotion_package(payload, &root_key).expect("sign");
    mailbox
        .put_bytes(
            "inbox/promotions/hard.json",
            serde_json::to_vec(&pkg).expect("json"),
        )
        .await
        .expect("put");
    let _ = engine.poll_mailbox_once(BASE_NOW).await.expect("activate");

    let mut mark_prices = BTreeMap::new();
    mark_prices.insert("BTCUSDT-PERP".to_string(), 50_000.0);

    // 1. Over-leverage (> 1.0x) rejected fail-closed.
    let mut over_lev = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
    over_lev
        .set_sleeve_weight(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "s1",
            3.0,
            ExecutionPreference::Taker,
        )
        .expect("w");
    over_lev
        .set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(47_500.0, true, true).expect("sl"),
        )
        .expect("sl");
    let err_lev = engine
        .execute_rebalance(
            "reb-lev",
            &over_lev,
            BASE_NOW,
            BASE_NOW + 5,
            &mark_prices,
            &BTreeMap::new(),
        )
        .await
        .expect_err("over-leverage must be rejected");
    assert!(matches!(err_lev, ExecError::TradingHalted { .. }));

    // 1b. Missing StopLossHint on risk-increasing order rejected fail-closed.
    let mut no_sl = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
    no_sl
        .set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "s1",
            0.20,
            ExecutionPreference::Taker,
        )
        .expect("q");
    let err_no_sl = engine
        .execute_rebalance(
            "reb-no-sl",
            &no_sl,
            BASE_NOW,
            BASE_NOW + 6,
            &mark_prices,
            &BTreeMap::new(),
        )
        .await
        .expect_err("missing StopLossHint must be rejected");
    assert!(matches!(err_no_sl, ExecError::UnprotectedPosition { .. }));

    // 2. Unit NAV HALF state survives restart & torn WAL tail is cleanly recovered.
    venue.set_equity(74_000.0, 74_000.0).expect("dd -26%");
    let mut ok_p = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
    ok_p.set_sleeve_qty(
        InstrumentId::from_canonical_key("BTCUSDT-PERP"),
        "s1",
        0.20,
        ExecutionPreference::Taker,
    )
    .expect("q");
    ok_p.set_stop_loss(
        InstrumentId::from_canonical_key("BTCUSDT-PERP"),
        StopLossHint::new(47_500.0, true, true).expect("sl"),
    )
    .expect("sl");
    let _ = engine
        .execute_rebalance(
            "reb-half-persist",
            &ok_p,
            BASE_NOW,
            BASE_NOW + 10,
            &mark_prices,
            &BTreeMap::new(),
        )
        .await
        .expect("half");
    assert!(matches!(
        engine.nav_breaker().state(),
        CircuitBreakerState::Half { .. }
    ));

    // Simulate a mid-write crash leaving an unterminated torn JSON tail in intent.wal.
    let wal_path = state_dir.join("intent.wal");
    let mut wal_bytes = fs::read(&wal_path).expect("read wal");
    wal_bytes.extend_from_slice(b"{\"client_order_id\":\"torn-tail-no-newline");
    fs::write(&wal_path, wal_bytes).expect("write torn wal");

    let mut restarted = ExecutionEngine::new(
        cfg.clone(),
        venue.clone(),
        mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("restarted engine must recover torn WAL tail and reload NAV state");
    assert!(matches!(
        restarted.nav_breaker().state(),
        CircuitBreakerState::Half { .. }
    ));
    assert!((restarted.nav_breaker().position_scale() - 0.5).abs() < 1e-9);

    // 3. Executed HALT_NEW persists across restart and blocks reactivation.
    let halt_cmd = sign_kill_order_p256(
        KillOrderPayload {
            nonce: 1,
            issued_at_secs: BASE_NOW,
            expires_at_secs: BASE_NOW + 300,
            action: KillAction::HaltNew,
            reason: "persist halt".into(),
        },
        "yubikey-p256-1",
        RP_ID,
        ORIGIN,
        WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
        1,
        &p256_key,
    )
    .expect("sign halt");
    mailbox
        .put_bytes(
            "inbox/kill_orders/halt-persist.json",
            serde_json::to_vec(&halt_cmd).expect("json"),
        )
        .await
        .expect("put");
    let _ = restarted
        .poll_mailbox_once(BASE_NOW + 15)
        .await
        .expect("poll");
    assert!(matches!(
        restarted.runtime_state(),
        ExecRuntimeState::HaltedNew { nonce: 1, .. }
    ));

    let after_restart = ExecutionEngine::new(
        cfg,
        venue,
        mailbox.clone(),
        100_000.0,
        BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
    )
    .expect("restart after halt");
    assert!(matches!(
        after_restart.runtime_state(),
        ExecRuntimeState::HaltedNew { nonce: 1, .. }
    ));
}

#[tokio::test]
async fn round2_review_verdict_regressions() {
    let root_key = EdSigningKey::from_bytes(&[61u8; 32]);
    let p256_key = P256SigningKey::from_slice(&[62u8; 32]).expect("p256");
    let ed_hw_key = EdSigningKey::from_bytes(&[63u8; 32]);
    let mut mark_prices = BTreeMap::new();
    mark_prices.insert("BTCUSDT-PERP".to_string(), 50_000.0);
    mark_prices.insert("ETHUSDT-PERP".to_string(), 2_500.0);

    // -------------------------------------------------------------------------
    // HIGH 5: Complete newline-terminated corrupt WAL record must fail-closed & preserve file
    // -------------------------------------------------------------------------
    {
        let wal_tmp = TempDir::new().expect("wal tmp");
        let wal_path = wal_tmp.path().join("intent.wal");
        let corrupt = b"{\"broken_json\": true\n";
        fs::write(&wal_path, corrupt).expect("write corrupt wal");
        let err = IntentWal::open(&wal_path).expect_err("newline-terminated corrupt WAL must fail");
        assert!(matches!(err, ExecError::Wal(_)));
        assert_eq!(
            fs::read(&wal_path).expect("read preserved wal"),
            corrupt,
            "corrupt committed WAL must be preserved untouched as forensic evidence"
        );
    }

    // -------------------------------------------------------------------------
    // HIGH 1: HALF must verify actual account-wide exposure reduction (empty target stays false)
    // -------------------------------------------------------------------------
    {
        let tmp = TempDir::new().expect("h1 tmp");
        let lock = tmp.path().join("gate2.lock.json");
        write_dual_lock(&lock, "pkg-h1", BASE_NOW - 60, BASE_NOW + 3600, &root_key);
        let mailbox = InMemoryMailboxStore::new();
        let venue = SimulatedVenueAdapter::new("sim-h1", 100_000.0);
        venue
            .set_mark_price("BTCUSDT-PERP", 50_000.0)
            .expect("mark");
        let cfg = build_config(
            &tmp.path().join("state"),
            &lock,
            true,
            &root_key,
            &p256_key,
            &ed_hw_key,
        );
        let mut eng = ExecutionEngine::new(
            cfg,
            venue.clone(),
            mailbox.clone(),
            100_000.0,
            BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
        )
        .expect("eng");
        activate_signed_package(&mut eng, &mailbox, "pkg-h1", &root_key, BASE_NOW).await;

        // Open 1.0 BTC long.
        let mut p1 = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
        p1.set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "s",
            1.0,
            ExecutionPreference::Taker,
        )
        .expect("q");
        p1.set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(47_000.0, true, true).expect("sl"),
        )
        .expect("sl");
        let _ = eng
            .execute_rebalance(
                "h1-open",
                &p1,
                BASE_NOW,
                BASE_NOW + 5,
                &mark_prices,
                &BTreeMap::new(),
            )
            .await
            .expect("open 1 BTC");

        // Equity drops to 74,000 (-26% -> HALF); submit EMPTY portfolio -> exposure_halved MUST stay false!
        venue.set_equity(74_000.0, 74_000.0).expect("dd -26%");
        let empty = TargetPortfolio::new(TimestampUs::from_micros((BASE_NOW + 10) * 1_000_000));
        let _ = eng
            .execute_rebalance(
                "h1-empty",
                &empty,
                BASE_NOW,
                BASE_NOW + 10,
                &mark_prices,
                &BTreeMap::new(),
            )
            .await
            .expect("empty rebalance");
        assert!(matches!(
            eng.nav_breaker().state(),
            CircuitBreakerState::Half {
                exposure_halved: false,
                ..
            }
        ));

        // Now submit portfolio reducing 1.0 BTC -> 0.5 BTC (scaled by 0.5) => exposure_halved becomes true!
        let _ = eng
            .execute_rebalance(
                "h1-reduce",
                &p1,
                BASE_NOW,
                BASE_NOW + 15,
                &mark_prices,
                &BTreeMap::new(),
            )
            .await
            .expect("halve btc");
        assert!(matches!(
            eng.nav_breaker().state(),
            CircuitBreakerState::Half {
                exposure_halved: true,
                ..
            }
        ));
    }

    // -------------------------------------------------------------------------
    // HIGH 2: Stop readback/reuse must reject mismatched symbol and latch UNPROTECTED
    // -------------------------------------------------------------------------
    {
        let tmp = TempDir::new().expect("h2 tmp");
        let lock = tmp.path().join("gate2.lock.json");
        write_dual_lock(&lock, "pkg-h2", BASE_NOW - 60, BASE_NOW + 3600, &root_key);
        let mailbox = InMemoryMailboxStore::new();
        let venue = SimulatedVenueAdapter::new("sim-h2", 100_000.0);
        venue
            .set_mark_price("BTCUSDT-PERP", 50_000.0)
            .expect("mark");
        venue
            .set_faults(FaultConfig {
                override_stop_readback_symbol: Some("ETHUSDT-PERP".to_string()),
                ..Default::default()
            })
            .expect("fault");
        let cfg = build_config(
            &tmp.path().join("state"),
            &lock,
            true,
            &root_key,
            &p256_key,
            &ed_hw_key,
        );
        let mut eng = ExecutionEngine::new(
            cfg,
            venue,
            mailbox.clone(),
            100_000.0,
            BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
        )
        .expect("eng");
        activate_signed_package(&mut eng, &mailbox, "pkg-h2", &root_key, BASE_NOW).await;

        let mut p = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
        p.set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "s",
            0.2,
            ExecutionPreference::Taker,
        )
        .expect("q");
        p.set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(47_000.0, true, true).expect("sl"),
        )
        .expect("sl");
        let err = eng
            .execute_rebalance(
                "h2-sym",
                &p,
                BASE_NOW,
                BASE_NOW + 5,
                &mark_prices,
                &BTreeMap::new(),
            )
            .await
            .expect_err("wrong-symbol stop must be rejected");
        assert!(matches!(err, ExecError::UnprotectedPosition { .. }));
        assert!(matches!(
            eng.runtime_state(),
            ExecRuntimeState::Unprotected { .. }
        ));
    }

    // -------------------------------------------------------------------------
    // HIGH 3: Fill-vs-position visibility lag retains protection obligation until visible
    // -------------------------------------------------------------------------
    {
        let tmp = TempDir::new().expect("h3 tmp");
        let lock = tmp.path().join("gate2.lock.json");
        write_dual_lock(&lock, "pkg-h3", BASE_NOW - 60, BASE_NOW + 3600, &root_key);
        let mailbox = InMemoryMailboxStore::new();
        let venue = SimulatedVenueAdapter::new("sim-h3", 100_000.0);
        venue
            .set_mark_price("BTCUSDT-PERP", 50_000.0)
            .expect("mark");
        venue
            .set_faults(FaultConfig {
                timeout_after_fill_remaining: 1,
                hide_positions_in_snapshot: true,
                ..Default::default()
            })
            .expect("fault");
        let cfg = build_config(
            &tmp.path().join("state"),
            &lock,
            true,
            &root_key,
            &p256_key,
            &ed_hw_key,
        );
        let mut eng = ExecutionEngine::new(
            cfg,
            venue.clone(),
            mailbox.clone(),
            100_000.0,
            BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
        )
        .expect("eng");
        activate_signed_package(&mut eng, &mailbox, "pkg-h3", &root_key, BASE_NOW).await;

        let mut p = TargetPortfolio::new(TimestampUs::from_micros(BASE_NOW * 1_000_000));
        p.set_sleeve_qty(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            "s",
            0.2,
            ExecutionPreference::Taker,
        )
        .expect("q");
        p.set_stop_loss(
            InstrumentId::from_canonical_key("BTCUSDT-PERP"),
            StopLossHint::new(47_000.0, true, true).expect("sl"),
        )
        .expect("sl");
        let _ = eng
            .execute_rebalance(
                "h3-lag",
                &p,
                BASE_NOW,
                BASE_NOW + 5,
                &mark_prices,
                &BTreeMap::new(),
            )
            .await
            .expect_err("timeout");

        // Reconcile while snapshot still hides position -> WAL MUST remain Pending!
        let _ = eng
            .reconcile_pending_wal(BASE_NOW + 10)
            .await
            .expect("reconcile");
        assert_eq!(eng.wal().pending_intents().len(), 1);

        // Once position becomes visible, reconciliation mounts stop and closes WAL intent.
        venue
            .set_faults(FaultConfig::default())
            .expect("clear fault");
        let rec = eng
            .reconcile_pending_wal(BASE_NOW + 15)
            .await
            .expect("reconcile visible");
        assert_eq!(rec.len(), 1);
        assert!(eng.wal().pending_intents().is_empty());
        assert!(
            !venue
                .fetch_open_stop_losses("BTCUSDT-PERP")
                .await
                .expect("stops")
                .is_empty()
        );
    }

    // -------------------------------------------------------------------------
    // HIGH 4 + MEDIUM 1 + MEDIUM 3: Multi-FLATTEN ACK retention, future issued_at rejection,
    //                               and tampered Gate 2 dual-lock rejection
    // -------------------------------------------------------------------------
    {
        let tmp = TempDir::new().expect("h4 tmp");
        let state_dir = tmp.path().join("state");
        let lock = tmp.path().join("gate2.lock.json");

        // MEDIUM 3: Tampered dual-lock file rejected.
        write_dual_lock(&lock, "pkg-h4", BASE_NOW - 60, BASE_NOW + 3600, &root_key);
        let mut tampered_lock: DualLockFile =
            serde_json::from_str(&fs::read_to_string(&lock).expect("read")).expect("parse");
        tampered_lock.payload.approved_by = "attacker".to_string();
        fs::write(&lock, serde_json::to_vec(&tampered_lock).expect("json")).expect("write");

        let mailbox = InMemoryMailboxStore::new();
        let venue = SimulatedVenueAdapter::new("sim-h4", 100_000.0);
        venue
            .set_mark_price("BTCUSDT-PERP", 50_000.0)
            .expect("mark");
        let cfg = build_config(&state_dir, &lock, true, &root_key, &p256_key, &ed_hw_key);
        let mut eng = ExecutionEngine::new(
            cfg.clone(),
            venue.clone(),
            mailbox.clone(),
            100_000.0,
            BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
        )
        .expect("eng");

        // Compile-time LIVE_BUILD constant tracks the `live-build` Cargo feature flag.
        const {
            assert!(LIVE_BUILD_COMPILED == cfg!(feature = "live-build"));
        }

        let pkg = sign_promotion_package(sample_promotion_payload("pkg-h4", BASE_NOW), &root_key)
            .expect("sign");
        mailbox
            .put_bytes(
                "inbox/promotions/h4.json",
                serde_json::to_vec(&pkg).expect("json"),
            )
            .await
            .expect("put");
        let r_tamper = eng.poll_mailbox_once(BASE_NOW).await.expect("poll");
        assert!(r_tamper.activated_packages.is_empty());

        // MEDIUM 1: Future-issued PromotionPackage & KillOrder rejected.
        let mut future_promo = sample_promotion_payload("pkg-h4-future", BASE_NOW);
        future_promo.issued_at_secs = BASE_NOW + 60;
        let future_pkg = sign_promotion_package(future_promo, &root_key).expect("sign");
        mailbox
            .put_bytes(
                "inbox/promotions/h4-future.json",
                serde_json::to_vec(&future_pkg).expect("json"),
            )
            .await
            .expect("put");
        let future_kill = sign_kill_order_p256(
            KillOrderPayload {
                nonce: 1,
                issued_at_secs: BASE_NOW + 60,
                expires_at_secs: BASE_NOW + 300,
                action: KillAction::HaltNew,
                reason: "future".into(),
            },
            "yubikey-p256-1",
            RP_ID,
            ORIGIN,
            WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
            1,
            &p256_key,
        )
        .expect("sign");
        mailbox
            .put_bytes(
                "inbox/kill_orders/00-future.json",
                serde_json::to_vec(&future_kill).expect("json"),
            )
            .await
            .expect("put");
        let r_fut = eng.poll_mailbox_once(BASE_NOW).await.expect("poll");
        assert!(r_fut.activated_packages.is_empty());
        assert!(r_fut.executed_kill_orders.is_empty());
        mailbox
            .delete("inbox/promotions/h4-future.json")
            .await
            .expect("del");
        mailbox
            .delete("inbox/kill_orders/00-future.json")
            .await
            .expect("del");

        // Restore valid signed dual-lock & activate.
        write_dual_lock(&lock, "pkg-h4", BASE_NOW - 60, BASE_NOW + 3600, &root_key);
        let r_act = eng.poll_mailbox_once(BASE_NOW).await.expect("activate");
        assert_eq!(r_act.activated_packages, vec!["pkg-h4".to_string()]);

        // HIGH 4: Back-to-back FLATTENs (nonce 1 & 2) while venue is unavailable -> both ACKs preserved!
        venue
            .set_faults(FaultConfig {
                fail_venue_unavailable: true,
                ..Default::default()
            })
            .expect("outage");
        for nonce in [1u64, 2u64] {
            let cmd = sign_kill_order_p256(
                KillOrderPayload {
                    nonce,
                    issued_at_secs: BASE_NOW,
                    expires_at_secs: BASE_NOW + 300,
                    action: KillAction::Flatten,
                    reason: format!("flatten-{nonce}"),
                },
                "yubikey-p256-1",
                RP_ID,
                ORIGIN,
                WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV,
                nonce as u32,
                &p256_key,
            )
            .expect("sign");
            mailbox
                .put_bytes(
                    &format!("inbox/kill_orders/0{nonce}-flat.json"),
                    serde_json::to_vec(&cmd).expect("json"),
                )
                .await
                .expect("put");
        }
        let _ = eng
            .poll_mailbox_once(BASE_NOW + 10)
            .await
            .expect("poll during outage");
        assert!(matches!(
            eng.runtime_state(),
            ExecRuntimeState::Flattening { .. }
        ));

        // Restart after original TTL expired (BASE_NOW + 900) and venue recovers -> BOTH nonces 1 & 2 ACKed!
        venue
            .set_faults(FaultConfig::default())
            .expect("venue recovers");
        let mut restarted = ExecutionEngine::new(
            cfg,
            venue,
            mailbox.clone(),
            100_000.0,
            BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
        )
        .expect("restart");
        let rec_poll = restarted
            .poll_mailbox_once(BASE_NOW + 900)
            .await
            .expect("poll recovery");
        assert_eq!(rec_poll.executed_kill_orders.len(), 2);
        assert!(
            mailbox
                .get_bytes("telemetry/acks/kill-ack-1.json")
                .await
                .is_ok()
        );
        assert!(
            mailbox
                .get_bytes("telemetry/acks/kill-ack-2.json")
                .await
                .is_ok()
        );
    }
}

#[tokio::test]
async fn m4_2b_half_add_protection_lag_flatten_nonce_and_lsof_status_regressions() {
    let root_key = EdSigningKey::from_bytes(&[71u8; 32]);
    let p256_key = P256SigningKey::from_slice(&[72u8; 32]).expect("p256");
    let ed_hw_key = EdSigningKey::from_bytes(&[73u8; 32]);
    let btc = InstrumentId::from_canonical_key("BTCUSDT-PERP");
    let empty = BTreeMap::new();
    let mk_target = |ts: i64, qty: f64, stop: f64| {
        let mut p = TargetPortfolio::new(TimestampUs::from_micros(ts * 1_000_000));
        p.set_sleeve_qty(btc, "s", qty, ExecutionPreference::Taker)
            .expect("q");
        p.set_stop_loss(btc, StopLossHint::new(stop, true, true).expect("sl"))
            .expect("sl");
        p
    };
    let mk_eng = |tmp: &TempDir, pkg: &str| {
        let lock = tmp.path().join("gate2.lock.json");
        write_dual_lock(&lock, pkg, BASE_NOW - 60, BASE_NOW + 3600, &root_key);
        let (mb, venue) = (
            InMemoryMailboxStore::new(),
            SimulatedVenueAdapter::new(pkg, 100_000.0),
        );
        venue.set_mark_price("BTCUSDT-PERP", 50_000.0).expect("px");
        let cfg = build_config(
            &tmp.path().join("state"),
            &lock,
            true,
            &root_key,
            &p256_key,
            &ed_hw_key,
        );
        let eng = ExecutionEngine::new(
            cfg,
            venue.clone(),
            mb.clone(),
            100_000.0,
            BypassAlertDispatcher::new(Arc::new(NoopAlertSink)),
        )
        .expect("eng");
        (eng, venue, mb)
    };

    // 1. MEDIUM 4: Exact lsof exit-code & signal classification regressions.
    assert!(classify_lsof_output("TCP", Some(0), "", "").is_ok());
    assert!(classify_lsof_output("TCP", Some(1), "", "").is_ok());
    assert!(classify_lsof_output("TCP", Some(2), "", "").is_err());
    assert!(classify_lsof_output("TCP", None, "", "").is_err());
    assert!(classify_lsof_output("UDP", Some(1), "", "permission denied").is_err());
    assert!(classify_lsof_output("TCP", Some(0), "CMD PID\nqdp 1 *:8080 (LISTEN)\n", "").is_err());

    // 2. HIGH 1: Price drop + add in HALF stays false; async HALF reduction confirms on next cycle.
    {
        let tmp = TempDir::new().expect("h1");
        let (mut eng, venue, mb) = mk_eng(&tmp, "pkg-2b-h1");
        activate_signed_package(&mut eng, &mb, "pkg-2b-h1", &root_key, BASE_NOW).await;
        let mut marks = BTreeMap::from([("BTCUSDT-PERP".to_string(), 50_000.0)]);
        let (t0, t1) = (
            mk_target(BASE_NOW, 1.0, 45_000.0),
            mk_target(BASE_NOW + 10, 2.2, 18_000.0),
        );
        let _ = eng
            .execute_rebalance("h1-i", &t0, BASE_NOW, BASE_NOW + 5, &marks, &empty)
            .await
            .expect("o");
        venue.set_equity(74_000.0, 74_000.0).expect("dd -26%");
        venue.set_mark_price("BTCUSDT-PERP", 20_000.0).expect("px");
        marks.insert("BTCUSDT-PERP".to_string(), 20_000.0);
        let _ = eng
            .execute_rebalance("h1-a", &t1, BASE_NOW, BASE_NOW + 10, &marks, &empty)
            .await
            .expect("a");
        let qty =
            venue.fetch_account_snapshot().await.expect("s").positions["BTCUSDT-PERP"].quantity;
        assert!((qty - 1.1).abs() < 1e-9);
        assert!(matches!(
            eng.nav_breaker().state(),
            CircuitBreakerState::Half {
                exposure_halved: false,
                ..
            }
        ));
        venue
            .set_faults(FaultConfig {
                timeout_after_fill_remaining: 1,
                ..Default::default()
            })
            .expect("fault");
        let th = mk_target(BASE_NOW + 15, 1.0, 18_000.0);
        let _ = eng
            .execute_rebalance("h1-r1", &th, BASE_NOW, BASE_NOW + 15, &marks, &empty)
            .await
            .expect_err("to");
        venue.set_faults(FaultConfig::default()).expect("clear");
        let _ = eng
            .execute_rebalance("h1-r2", &th, BASE_NOW, BASE_NOW + 20, &marks, &empty)
            .await
            .expect("ok");
        assert!(matches!(
            eng.nav_breaker().state(),
            CircuitBreakerState::Half {
                exposure_halved: true,
                ..
            }
        ));
    }

    // 3. HIGH 3: Add-position visibility lag (1.0 + 0.4 filled, stale 1.0) & compact() close retention.
    {
        let tmp = TempDir::new().expect("h3");
        let (mut eng, venue, mb) = mk_eng(&tmp, "pkg-2b-h3");
        activate_signed_package(&mut eng, &mb, "pkg-2b-h3", &root_key, BASE_NOW).await;
        let marks = BTreeMap::from([("BTCUSDT-PERP".to_string(), 50_000.0)]);
        let (t1, t2) = (
            mk_target(BASE_NOW, 1.0, 47_000.0),
            mk_target(BASE_NOW + 10, 1.4, 47_500.0),
        );
        let _ = eng
            .execute_rebalance("h3-o", &t1, BASE_NOW, BASE_NOW + 5, &marks, &empty)
            .await
            .expect("o");
        let mut f = FaultConfig {
            timeout_after_fill_remaining: 1,
            stale_position_qty: Some(("BTCUSDT-PERP".into(), 1.0)),
            ..Default::default()
        };
        venue.set_faults(f.clone()).expect("fault");
        let _ = eng
            .execute_rebalance("h3-a", &t2, BASE_NOW, BASE_NOW + 10, &marks, &empty)
            .await
            .expect_err("to");
        let _ = eng.reconcile_pending_wal(BASE_NOW + 15).await.expect("lag");
        assert_eq!(eng.wal().pending_intents().len(), 1);
        f.timeout_after_fill_remaining = 0;
        f.stale_position_qty = Some(("BTCUSDT-PERP".into(), -1.4));
        venue.set_faults(f).expect("opp");
        let _ = eng.reconcile_pending_wal(BASE_NOW + 17).await.expect("opp");
        assert_eq!(eng.wal().pending_intents().len(), 1);
        venue.set_faults(FaultConfig::default()).expect("clear");
        let rec = eng.reconcile_pending_wal(BASE_NOW + 20).await.expect("ok");
        assert_eq!(rec.len(), 1);
        assert!(eng.wal().pending_intents().is_empty());
        let stops = venue
            .fetch_open_stop_losses("BTCUSDT-PERP")
            .await
            .expect("sl");
        assert!(stops.iter().any(|s| (s.quantity - 1.4).abs() < 1e-9));

        use qdp_exec::wal::{IntentStatus, IntentWal, OrderIntentRecord, OrderLegKind};
        let wal_path = tmp.path().join("compact_evidence.wal");
        let mut wal = IntentWal::open(&wal_path).expect("wal");
        let mk_rec = |cid: &str, ro: bool, st: IntentStatus, qty: f64, fq: Option<f64>, sl| {
            OrderIntentRecord {
                client_order_id: cid.into(),
                rebalance_id: "r".into(),
                symbol: "BTCUSDT-PERP".into(),
                leg_kind: if ro {
                    OrderLegKind::HardKillFlatten
                } else {
                    OrderLegKind::Direct
                },
                side: if ro { OrderSide::Sell } else { OrderSide::Buy },
                quantity: qty,
                filled_qty: fq,
                reduce_only: ro,
                pre_order_qty: Some(0.0),
                stop_loss: sl,
                status: st,
                venue_order_id: None,
                updated_at_secs: BASE_NOW,
            }
        };
        let sl = Some(StopLossHint::new(45_000.0, true, true).expect("sl"));
        let _ = wal
            .record_pending(mk_rec(
                "z-open",
                false,
                IntentStatus::Pending,
                1.0,
                None,
                sl,
            ))
            .expect("o");
        let _ = wal
            .record_pending(mk_rec(
                "a-c1",
                true,
                IntentStatus::Cancelled,
                1.0,
                Some(0.4),
                None,
            ))
            .expect("c1");
        let _ = wal
            .record_pending(mk_rec(
                "a-c2",
                true,
                IntentStatus::Filled,
                0.6,
                Some(0.6),
                None,
            ))
            .expect("c2");
        assert_eq!(wal.compact().expect("compact"), 0);
        assert!(
            IntentWal::open(&wal_path)
                .expect("reload")
                .has_subsequent_full_close("z-open", 1.0)
        );
    }

    // 4. HIGH 4: Crash between pending_flattens (nonce=7) and nonce_store (0) aligns nonce=7 BEFORE liquidation/ACK.
    {
        let tmp = TempDir::new().expect("h4");
        let state_dir = tmp.path().join("state");
        fs::create_dir_all(&state_dir).expect("mkdir");
        fs::write(
            state_dir.join("pending_flattens.json"),
            r#"[{"nonce":7,"reason":"crash-gap-flatten"}]"#,
        )
        .expect("seed");
        let (mut eng, _venue, mb) = mk_eng(&tmp, "pkg-2b-h4");
        assert_eq!(eng.nonce_store().last_executed_nonce(), 7);
        let poll = eng.poll_mailbox_once(BASE_NOW + 30).await.expect("flatten");
        assert_eq!(poll.executed_kill_orders.len(), 1);
        assert!(matches!(
            eng.runtime_state(),
            ExecRuntimeState::Flattened { nonce: 7, .. }
        ));
        assert!(mb.get_bytes("telemetry/acks/kill-ack-7.json").await.is_ok());

        let fl = WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV;
        let put_kill = |nonce: u64, action: KillAction| {
            let p = KillOrderPayload {
                nonce,
                issued_at_secs: BASE_NOW,
                expires_at_secs: BASE_NOW + 300,
                action,
                reason: format!("k-{nonce}"),
            };
            serde_json::to_vec(
                &sign_kill_order_p256(
                    p,
                    "yubikey-p256-1",
                    RP_ID,
                    ORIGIN,
                    fl,
                    nonce as u32,
                    &p256_key,
                )
                .expect("sign"),
            )
            .expect("json")
        };
        mb.put_bytes(
            "inbox/kill_orders/kill-10.json",
            put_kill(10, KillAction::HaltNew),
        )
        .await
        .expect("put10");
        mb.put_bytes(
            "inbox/kill_orders/kill-9.json",
            put_kill(9, KillAction::Flatten),
        )
        .await
        .expect("put9");
        mb.put_bytes(
            "inbox/kill_orders/kill-7.json",
            put_kill(7, KillAction::HaltNew),
        )
        .await
        .expect("put7");
        let rep = eng.poll_mailbox_once(BASE_NOW + 40).await.expect("poll");
        assert_eq!(rep.executed_kill_orders.len(), 2);
        assert_eq!(rep.rejected_kill_orders.len(), 1);
        assert_eq!(eng.nonce_store().last_executed_nonce(), 10);
        assert!(matches!(
            eng.runtime_state(),
            ExecRuntimeState::Flattened { nonce: 9, .. }
        ));
    }
}

#[derive(Clone)]
struct FaultyMailbox {
    inner: InMemoryMailboxStore,
    fail_key: String,
}

#[async_trait]
impl MailboxStore for FaultyMailbox {
    async fn list_prefix(&self, prefix: &str) -> Result<Vec<String>, ExecError> {
        self.inner.list_prefix(prefix).await
    }
    async fn get_bytes(&self, key: &str) -> Result<Vec<u8>, ExecError> {
        if key == self.fail_key {
            return Err(ExecError::Mailbox(format!("simulated read error: {key}")));
        }
        self.inner.get_bytes(key).await
    }
    async fn put_bytes(&self, key: &str, bytes: Vec<u8>) -> Result<(), ExecError> {
        self.inner.put_bytes(key, bytes).await
    }
    async fn delete(&self, key: &str) -> Result<(), ExecError> {
        self.inner.delete(key).await
    }
}

fn new_eng<M: MailboxStore>(
    cfg: ExecConfig,
    venue: SimulatedVenueAdapter,
    mb: M,
) -> ExecutionEngine<SimulatedVenueAdapter, M> {
    let al = BypassAlertDispatcher::new(Arc::new(NoopAlertSink));
    ExecutionEngine::new(cfg, venue, mb, 100_000.0, al).expect("eng")
}

async fn reb<M: MailboxStore>(
    e: &mut ExecutionEngine<SimulatedVenueAdapter, M>,
    id: &str,
    p: &TargetPortfolio,
    now: i64,
    m: &BTreeMap<String, f64>,
) -> Result<qdp_exec::engine::RebalanceReport, ExecError> {
    e.execute_rebalance(id, p, BASE_NOW, now, m, &BTreeMap::new())
        .await
}

#[tokio::test]
async fn m4_2c_r3_verdict_closure_regressions() {
    let rk = EdSigningKey::from_bytes(&[81u8; 32]);
    let pk = P256SigningKey::from_slice(&[82u8; 32]).expect("p256");
    let ek = EdSigningKey::from_bytes(&[83u8; 32]);
    let btc = InstrumentId::from_canonical_key("BTCUSDT-PERP");
    let m50 = BTreeMap::from([("BTCUSDT-PERP".to_string(), 50_000.0)]);
    let mk_t = |ts: i64, qty: f64, stop: f64| {
        let mut p = TargetPortfolio::new(TimestampUs::from_micros(ts * 1_000_000));
        p.set_sleeve_qty(btc, "s", qty, ExecutionPreference::Taker)
            .expect("q");
        p.set_stop_loss(btc, StopLossHint::new(stop, true, true).expect("sl"))
            .expect("sl");
        p
    };
    let mk_env = |tmp: &TempDir, pkg: &str| {
        let lock = tmp.path().join("gate2.lock.json");
        write_dual_lock(&lock, pkg, BASE_NOW - 60, BASE_NOW + 3600, &rk);
        let v = SimulatedVenueAdapter::new(pkg, 100_000.0);
        v.set_mark_price("BTCUSDT-PERP", 50_000.0).expect("px");
        let c = build_config(&tmp.path().join("state"), &lock, true, &rk, &pk, &ek);
        (c, InMemoryMailboxStore::new(), v)
    };
    let mk_f = |pre, post, stale: Option<f64>| FaultConfig {
        timeout_before_accept_remaining: pre,
        timeout_after_fill_remaining: post,
        stale_position_qty: stale.map(|q| ("BTCUSDT-PERP".into(), q)),
        ..Default::default()
    };
    let halved = |e: &ExecutionEngine<SimulatedVenueAdapter, InMemoryMailboxStore>| {
        matches!(
            e.nav_breaker().state(),
            CircuitBreakerState::Half {
                exposure_halved: true,
                ..
            }
        )
    };

    // 1. MEDIUM 1: lsof strict empty stdout on Some(0) (single-line non-empty stdout must fail).
    assert!(classify_lsof_output("TCP", Some(0), "", "").is_ok());
    assert!(classify_lsof_output("TCP", Some(1), "", "").is_ok());
    assert!(classify_lsof_output("TCP", Some(0), "SINGLE-LINE-HEADER-ONLY\n", "").is_err());

    // 2. HIGH 1: Stale low snapshot (0.4, 0 trades) in HALF keeps exposure_halved == false;
    //    multi-cycle real reduction fills (1.1 -> 0.8 -> 0.5) confirm exposure_halved == true.
    let b = BASE_NOW;
    {
        let tmp = TempDir::new().expect("h1");
        let (cfg, mb, v) = mk_env(&tmp, "pkg-2c-h1");
        let mut eng = new_eng(cfg, v.clone(), mb.clone());
        activate_signed_package(&mut eng, &mb, "pkg-2c-h1", &rk, b).await;
        let mut m = m50.clone();
        let (t0, t1) = (mk_t(b, 1.0, 45e3), mk_t(b + 10, 2.2, 18e3));
        assert!(reb(&mut eng, "c1-i", &t0, b + 5, &m).await.is_ok());
        v.set_equity(74_000.0, 74_000.0).expect("dd");
        v.set_mark_price("BTCUSDT-PERP", 20_000.0).expect("px");
        m.insert("BTCUSDT-PERP".into(), 20_000.0);
        assert!(reb(&mut eng, "c1-a", &t1, b + 10, &m).await.is_ok());
        v.set_faults(mk_f(0, 0, Some(0.4))).expect("stale");
        let ep = TargetPortfolio::new(TimestampUs::from_micros((b + 15) * 1_000_000));
        let rs = reb(&mut eng, "c1-s", &ep, b + 15, &m).await.expect("s");
        assert!(rs.executed_orders.is_empty() && !halved(&eng));
        v.set_faults(FaultConfig::default()).expect("clear");
        let (t2, t3) = (mk_t(b + 20, 1.6, 18e3), mk_t(b + 25, 1.0, 18e3));
        assert!(reb(&mut eng, "c1-r1", &t2, b + 20, &m).await.is_ok() && !halved(&eng));
        assert!(reb(&mut eng, "c1-r2", &t3, b + 25, &m).await.is_ok() && halved(&eng));
    }

    // 3. HIGH 2: Unreadable kill-order object does not block readable FLATTEN/HALT_NEW & error is surfaced.
    {
        let tmp = TempDir::new().expect("h2");
        let (cfg, inner, v) = mk_env(&tmp, "pkg-2c-h2");
        let mb = FaultyMailbox {
            inner: inner.clone(),
            fail_key: "inbox/kill_orders/00-bad.json".into(),
        };
        let mut eng = new_eng(cfg, v, mb);
        let fl = WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV;
        let mk_k = |n: u64, action: KillAction| {
            let p = KillOrderPayload {
                nonce: n,
                issued_at_secs: b,
                expires_at_secs: b + 300,
                action,
                reason: format!("k-{n}"),
            };
            serde_json::to_vec(
                &sign_kill_order_p256(p, "yubikey-p256-1", RP_ID, ORIGIN, fl, n as u32, &pk)
                    .expect("s"),
            )
            .expect("j")
        };
        let (k10, k9) = (mk_k(10, KillAction::HaltNew), mk_k(9, KillAction::Flatten));
        for (k, raw) in [
            ("inbox/kill_orders/00-bad.json", b"x".to_vec()),
            ("inbox/kill_orders/kill-10.json", k10),
            ("inbox/kill_orders/kill-9.json", k9),
        ] {
            inner.put_bytes(k, raw).await.expect("put");
        }
        assert!(eng.poll_mailbox_once(b + 10).await.is_err());
        assert_eq!(eng.nonce_store().last_executed_nonce(), 10);
        assert!(matches!(
            eng.runtime_state(),
            ExecRuntimeState::Flattened { nonce: 9, .. }
        ));
        for a in [
            "telemetry/acks/kill-ack-9.json",
            "telemetry/acks/kill-ack-10.json",
        ] {
            assert!(inner.get_bytes(a).await.is_ok());
        }
    }

    // 4. HIGH 3: Legacy WAL missing `pre_order_qty` stays Pending (fail-closed) on stale 1.0 snapshot.
    {
        let tmp = TempDir::new().expect("h3");
        let (cfg, mb, v) = mk_env(&tmp, "pkg-2c-h3");
        let mut eng = new_eng(cfg.clone(), v.clone(), mb.clone());
        activate_signed_package(&mut eng, &mb, "pkg-2c-h3", &rk, b).await;
        let (t1, t2) = (mk_t(b, 1.0, 47e3), mk_t(b + 10, 1.4, 47_500.0));
        assert!(reb(&mut eng, "c3-o", &t1, b + 5, &m50).await.is_ok());
        v.set_faults(mk_f(0, 1, Some(1.0))).expect("f");
        assert!(reb(&mut eng, "c3-a", &t2, b + 10, &m50).await.is_err());
        let wp = cfg.state_dir.join("intent.wal");
        let raw = fs::read_to_string(&wp).expect("r");
        fs::write(&wp, raw.replace(",\"pre_order_qty\":1.0", "")).expect("w");
        let mut re = new_eng(cfg, v, mb);
        assert!(re.reconcile_pending_wal(b + 15).await.is_ok());
        assert_eq!(re.wal().pending_intents().len(), 1);
    }

    // 5. MEDIUM 2: Pre-accept timeout recovers on restart+retry; post-accept timeout deduplicates.
    {
        let tmp = TempDir::new().expect("m2");
        let (cfg, mb, v) = mk_env(&tmp, "pkg-2c-m2");
        let mut eng = new_eng(cfg.clone(), v.clone(), mb.clone());
        activate_signed_package(&mut eng, &mb, "pkg-2c-m2", &rk, b).await;
        let (t1, t2) = (mk_t(b, 1.0, 45e3), mk_t(b + 20, 1.5, 45_500.0));
        v.set_faults(mk_f(1, 0, None)).expect("pre");
        assert!(reb(&mut eng, "c5-pre", &t1, b + 5, &m50).await.is_err());
        assert!(
            v.submitted_orders().expect("o").is_empty() && eng.wal().pending_intents().len() == 1
        );
        let mut r1 = new_eng(cfg.clone(), v.clone(), mb.clone());
        activate_signed_package(&mut r1, &mb, "pkg-2c-m2", &rk, b).await;
        let ok1 = reb(&mut r1, "c5-pre", &t1, b + 10, &m50).await.expect("ok");
        assert!(
            ok1.executed_orders.len() == 1
                && v.submitted_orders().expect("o").len() == 1
                && r1.wal().pending_intents().is_empty()
        );

        v.set_faults(mk_f(0, 1, None)).expect("post");
        assert!(reb(&mut r1, "c5-post", &t2, b + 20, &m50).await.is_err());
        assert_eq!(v.submitted_orders().expect("o").len(), 2);
        let mut r2 = new_eng(cfg, v.clone(), mb.clone());
        activate_signed_package(&mut r2, &mb, "pkg-2c-m2", &rk, b).await;
        let ok2 = reb(&mut r2, "c5-post", &t2, b + 25, &m50)
            .await
            .expect("dedup");
        assert!(
            ok2.executed_orders.is_empty()
                && v.submitted_orders().expect("o").len() == 2
                && r2.wal().pending_intents().is_empty()
        );
    }
}

#[tokio::test]
async fn m4_2d_r4_verdict_three_high_regressions() {
    let rk = EdSigningKey::from_bytes(&[91u8; 32]);
    let pk = P256SigningKey::from_slice(&[92u8; 32]).expect("p256");
    let ek = EdSigningKey::from_bytes(&[93u8; 32]);
    let btc = InstrumentId::from_canonical_key("BTCUSDT-PERP");
    let b = BASE_NOW;
    let m50 = BTreeMap::from([("BTCUSDT-PERP".to_string(), 50_000.0)]);
    let mk_t = |ts: i64, qty: f64, stop: f64| {
        let mut p = TargetPortfolio::new(TimestampUs::from_micros(ts * 1_000_000));
        p.set_sleeve_qty(btc, "s", qty, ExecutionPreference::Taker)
            .expect("q");
        p.set_stop_loss(btc, StopLossHint::new(stop, true, true).expect("sl"))
            .expect("sl");
        p
    };
    let mk_env = |tmp: &TempDir, pkg: &str| {
        let lock = tmp.path().join("gate2.lock.json");
        write_dual_lock(&lock, pkg, b - 60, b + 3600, &rk);
        let v = SimulatedVenueAdapter::new(pkg, 100_000.0);
        v.set_mark_price("BTCUSDT-PERP", 50_000.0).expect("px");
        let c = build_config(&tmp.path().join("state"), &lock, true, &rk, &pk, &ek);
        (c, InMemoryMailboxStore::new(), v)
    };

    // 1. HIGH 1: Accepted resting order is NEVER resubmitted on None->Accepted query transition,
    //    and duplicate-ID Rejected while original is Accepted NEVER drops WAL pending tracking.
    {
        let tmp = TempDir::new().expect("d-h1");
        let (cfg, mb, v) = mk_env(&tmp, "pkg-2d-h1");
        let mut eng = new_eng(cfg, v.clone(), mb.clone());
        activate_signed_package(&mut eng, &mb, "pkg-2d-h1", &rk, b).await;
        let t1 = mk_t(b, 1.0, 45e3);
        let f_acc = FaultConfig {
            accept_and_timeout_remaining: 1,
            ..Default::default()
        };
        v.set_faults(f_acc).expect("f");
        assert!(reb(&mut eng, "d1-acc", &t1, b + 5, &m50).await.is_err());
        assert!(
            v.submitted_orders().expect("o").len() == 1 && eng.wal().pending_intents().len() == 1
        );
        // 1st query (reconcile) returns None, 2nd query (submit_leg) returns Accepted -> no resubmit!
        let f_hide1 = FaultConfig {
            hide_first_n_queries: 1,
            ..Default::default()
        };
        v.set_faults(f_hide1).expect("f");
        assert!(reb(&mut eng, "d1-acc", &t1, b + 10, &m50).await.is_ok());
        assert!(
            v.submitted_orders().expect("o").len() == 1 && eng.wal().pending_intents().len() == 1
        );
        // Both pre-queries return None, duplicate submit returns Rejected, post-query sees Accepted -> WAL stays Pending!
        let f_dup = FaultConfig {
            hide_first_n_queries: 2,
            reject_duplicate_client_id: true,
            ..Default::default()
        };
        v.set_faults(f_dup).expect("f");
        assert!(reb(&mut eng, "d1-acc", &t1, b + 15, &m50).await.is_ok());
        assert!(
            v.submitted_orders().expect("o").len() == 1 && eng.wal().pending_intents().len() == 1
        );
    }

    // 2. HIGH 2: Unreadable lower-nonce FLATTEN + readable HALT_NEW -> immediately persists
    //    HaltedNew (survives restart & TTL) without advancing nonce; later FLATTEN still runs.
    {
        let tmp = TempDir::new().expect("d-h2");
        let (cfg, inner, v) = mk_env(&tmp, "pkg-2d-h2");
        let mb = FaultyMailbox {
            inner: inner.clone(),
            fail_key: "inbox/kill_orders/kill-9.json".into(),
        };
        let mut eng = new_eng(cfg.clone(), v.clone(), mb);
        let fl = WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV;
        let mk_k = |n: u64, action: KillAction| {
            let p = KillOrderPayload {
                nonce: n,
                issued_at_secs: b,
                expires_at_secs: b + 300,
                action,
                reason: format!("k-{n}"),
            };
            serde_json::to_vec(
                &sign_kill_order_p256(p, "yubikey-p256-1", RP_ID, ORIGIN, fl, n as u32, &pk)
                    .expect("s"),
            )
            .expect("j")
        };
        inner
            .put_bytes(
                "inbox/kill_orders/kill-9.json",
                mk_k(9, KillAction::Flatten),
            )
            .await
            .expect("9");
        inner
            .put_bytes(
                "inbox/kill_orders/kill-10.json",
                mk_k(10, KillAction::HaltNew),
            )
            .await
            .expect("10");
        assert!(eng.poll_mailbox_once(b + 10).await.is_err());
        assert!(matches!(
            eng.runtime_state(),
            ExecRuntimeState::HaltedNew { .. }
        ));
        assert_eq!(eng.nonce_store().last_executed_nonce(), 0);
        // Restart persists HaltedNew without advancing nonce; new opening rejected even after TTL!
        let mut re = new_eng(cfg, v, inner.clone());
        assert!(matches!(
            re.runtime_state(),
            ExecRuntimeState::HaltedNew { .. }
        ));
        assert_eq!(re.nonce_store().last_executed_nonce(), 0);
        assert!(
            reb(&mut re, "d2-blk", &mk_t(b + 500, 1.0, 45e3), b + 500, &m50)
                .await
                .is_err()
        );
        // Once kill-9 becomes readable, both FLATTEN (9) and HALT_NEW (10) execute and publish ACKs!
        assert!(re.poll_mailbox_once(b + 20).await.is_ok());
        assert_eq!(re.nonce_store().last_executed_nonce(), 10);
        assert!(matches!(
            re.runtime_state(),
            ExecRuntimeState::Flattened { nonce: 9, .. }
        ));
        for a in [
            "telemetry/acks/kill-ack-9.json",
            "telemetry/acks/kill-ack-10.json",
        ] {
            assert!(inner.get_bytes(a).await.is_ok());
        }
    }

    // 3. HIGH 3: Zero starting positions + equity drop to HALF + first buy 1.1 -> exposure_halved == false.
    {
        let tmp = TempDir::new().expect("d-h3");
        let (cfg, mb, v) = mk_env(&tmp, "pkg-2d-h3");
        let mut eng = new_eng(cfg, v.clone(), mb.clone());
        activate_signed_package(&mut eng, &mb, "pkg-2d-h3", &rk, b).await;
        v.set_equity(74_000.0, 74_000.0).expect("dd");
        assert!(
            reb(&mut eng, "d3-open", &mk_t(b + 5, 2.2, 45e3), b + 5, &m50)
                .await
                .is_ok()
        );
        assert!(matches!(
            eng.nav_breaker().state(),
            CircuitBreakerState::Half {
                exposure_halved: false,
                ..
            }
        ));
    }
}

#[tokio::test]
async fn m4_2e_r5_verdict_final_two_gaps_regression() {
    let rk = EdSigningKey::from_bytes(&[95u8; 32]);
    let pk = P256SigningKey::from_slice(&[96u8; 32]).expect("p256");
    let ek = EdSigningKey::from_bytes(&[97u8; 32]);
    let btc = InstrumentId::from_canonical_key("BTCUSDT-PERP");
    let b = BASE_NOW;
    let m50 = BTreeMap::from([("BTCUSDT-PERP".to_string(), 50_000.0)]);
    let mk_t = |ts: i64, qty: f64, stop: f64| {
        let mut p = TargetPortfolio::new(TimestampUs::from_micros(ts * 1_000_000));
        p.set_sleeve_qty(btc, "s", qty, ExecutionPreference::Taker)
            .expect("q");
        p.set_stop_loss(btc, StopLossHint::new(stop, true, true).expect("sl"))
            .expect("sl");
        p
    };
    let mk_env = |tmp: &TempDir, pkg: &str| {
        let lock = tmp.path().join("gate2.lock.json");
        write_dual_lock(&lock, pkg, b - 60, b + 3600, &rk);
        let v = SimulatedVenueAdapter::new(pkg, 100_000.0);
        v.set_mark_price("BTCUSDT-PERP", 50_000.0).expect("px");
        let c = build_config(&tmp.path().join("state"), &lock, true, &rk, &pk, &ek);
        (c, InMemoryMailboxStore::new(), v)
    };

    // 1. HIGH 1: Retry of Pending intent gets duplicate Rejected while 3rd query STILL returns Ok(None)
    //    -> WAL MUST stay Pending (1) and original order remains Accepted on venue.
    {
        let tmp = TempDir::new().expect("e-h1");
        let (cfg, mb, v) = mk_env(&tmp, "pkg-2e-h1");
        let mut eng = new_eng(cfg, v.clone(), mb.clone());
        activate_signed_package(&mut eng, &mb, "pkg-2e-h1", &rk, b).await;
        let t1 = mk_t(b + 5, 1.0, 45e3);
        let f1 = FaultConfig {
            accept_and_timeout_remaining: 1,
            ..Default::default()
        };
        v.set_faults(f1).expect("f1");
        assert!(reb(&mut eng, "e1-acc", &t1, b + 5, &m50).await.is_err());
        let cid = eng.wal().pending_intents()[0].client_order_id.clone();
        let f3 = FaultConfig {
            hide_first_n_queries: 3,
            reject_duplicate_client_id: true,
            ..Default::default()
        };
        v.set_faults(f3).expect("f3");
        assert!(reb(&mut eng, "e1-acc", &t1, b + 10, &m50).await.is_err());
        assert_eq!(eng.wal().pending_intents().len(), 1);
        let ord = v
            .query_order_by_client_id(&cid)
            .await
            .expect("q")
            .expect("ord");
        assert_eq!(ord.status, OrderStatus::Accepted);
    }

    // 2. MEDIUM 1 (strictly monotonic timestamps b+10 -> b+50 -> b+80):
    //    Unreadable FLATTEN (13, TTL 200s) + readable HALT_NEW (14, TTL 45s) ->
    //    at b+80 (after HALT_NEW TTL expired!), FLATTEN 13 runs, BOTH ACK 13 & ACK 14 publish, watermark=14!
    {
        let tmp = TempDir::new().expect("e-m1");
        let (cfg, inner, v) = mk_env(&tmp, "pkg-2e-m1");
        let mb = FaultyMailbox {
            inner: inner.clone(),
            fail_key: "inbox/kill_orders/kill-13.json".into(),
        };
        let mut eng = new_eng(cfg.clone(), v.clone(), mb);
        let fl = WEBAUTHN_FLAG_UP | WEBAUTHN_FLAG_UV;
        let mk_k = |n: u64, ttl: i64, action: KillAction| {
            let p = KillOrderPayload {
                nonce: n,
                issued_at_secs: b,
                expires_at_secs: b + ttl,
                action,
                reason: format!("k-{n}"),
            };
            serde_json::to_vec(
                &sign_kill_order_p256(p, "yubikey-p256-1", RP_ID, ORIGIN, fl, n as u32, &pk)
                    .expect("s"),
            )
            .expect("j")
        };
        let (k13, k14) = (
            mk_k(13, 200, KillAction::Flatten),
            mk_k(14, 45, KillAction::HaltNew),
        );
        for (k, raw) in [
            ("inbox/kill_orders/kill-13.json", k13),
            ("inbox/kill_orders/kill-14.json", k14),
        ] {
            inner.put_bytes(k, raw).await.expect("put");
        }
        assert!(eng.poll_mailbox_once(b + 10).await.is_err());
        assert!(matches!(
            eng.runtime_state(),
            ExecRuntimeState::HaltedNew { .. }
        ));
        assert_eq!(eng.nonce_store().last_executed_nonce(), 0);

        let mut re = new_eng(cfg, v, inner.clone());
        let blk = mk_t(b + 50, 1.0, 45e3);
        assert!(reb(&mut re, "e2-blk", &blk, b + 50, &m50).await.is_err());
        assert!(re.poll_mailbox_once(b + 80).await.is_ok());
        assert_eq!(re.nonce_store().last_executed_nonce(), 14);
        assert!(matches!(
            re.runtime_state(),
            ExecRuntimeState::Flattened { nonce: 13, .. }
        ));
        for a in [
            "telemetry/acks/kill-ack-13.json",
            "telemetry/acks/kill-ack-14.json",
        ] {
            assert!(inner.get_bytes(a).await.is_ok());
        }
    }
}
