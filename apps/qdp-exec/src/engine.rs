//! Zero-trust live execution engine integrating all eight runtime guards, unidirectional
//! object-storage mailbox polling, offline Ed25519 + Gate 2 activation, and WebAuthn `KillOrder`
//! 5-step verification.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use ed25519_dalek::VerifyingKey as EdVerifyingKey;
use qdp_core::InstrumentId;
use qdp_strategy::{StopLossHint, TargetPortfolio, TargetUnits};
use serde::{Deserialize, Serialize};

use crate::alert::{AlertEvent, AlertSeverity, BypassAlertDispatcher};
use crate::crypto::{
    Gate2DualLockConfig, KillAction, KillOrderEnvelope, NonceStore, PromotionPackage,
    WebAuthnVerifierConfig, verify_gate2_dual_lock, verify_kill_order, verify_promotion_package,
};
use crate::error::{ExecError, VenueError};
use crate::mailbox::{KillOrderAck, MailboxPrefixes, MailboxStore};
use crate::nav::{CircuitBreakerState, UnitNavCircuitBreaker, UnitNavConfig};
use crate::venue::{
    AccountSnapshot, IdleMarginConversion, IdleMarginDirection, InstrumentMapping, OrderAck,
    OrderRequest, OrderSide, OrderStatus, OrderType, StopLossOrderRequest, StopTriggerType,
    VenueAdapter,
};
use crate::wal::{
    IntentStatus, IntentWal, OrderIntentRecord, OrderLegKind, atomic_write_json,
    deterministic_client_order_id,
};

const QTY_EPS: f64 = 1e-12;

/// High/low watermark configuration for idle margin yield conversion.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct IdleMarginPolicy {
    /// Convert idle margin to yield when `available_margin / total_equity > high_watermark_ratio`.
    pub high_watermark_ratio: f64,
    /// Target available margin ratio after converting excess into yield.
    pub target_buffer_ratio: f64,
    /// Redeem yield back to cash when `available_margin / total_equity < low_watermark_ratio`.
    pub low_watermark_ratio: f64,
    /// Minimum conversion notional to avoid dust conversions.
    pub min_conversion_amount: f64,
}

impl Default for IdleMarginPolicy {
    fn default() -> Self {
        Self {
            high_watermark_ratio: 0.40,
            target_buffer_ratio: 0.25,
            low_watermark_ratio: 0.15,
            min_conversion_amount: 100.0,
        }
    }
}

/// Top-level configuration for [`ExecutionEngine`].
#[derive(Debug, Clone)]
pub struct ExecConfig {
    /// Maximum allowed seconds after bar close to accept a rebalance (default: 45 minutes).
    pub rebalance_window_secs: i64,
    /// Maximum allowed stop-loss readback trigger-price discrepancy in basis points.
    pub stop_price_tolerance_bps: f64,
    /// Local state directory holding `intent.wal` and `nonce.json`.
    pub state_dir: PathBuf,
    /// Offline Ed25519 root public key for `PromotionPackage` verification.
    pub root_verifying_key: EdVerifyingKey,
    /// Gate 2 local dual-lock configuration (`LIVE_BUILD` + maintenance-window lock file).
    pub gate2_lock: Gate2DualLockConfig,
    /// WebAuthn hardware passkey verifier config for `KillOrder` verification.
    pub webauthn: WebAuthnVerifierConfig,
    /// Unidirectional object-storage mailbox prefixes.
    pub mailbox_prefixes: MailboxPrefixes,
    /// Local Unit NAV circuit breaker thresholds.
    pub unit_nav: UnitNavConfig,
    /// Idle margin yield conversion watermarks.
    pub idle_margin: IdleMarginPolicy,
    /// Research `InstrumentId` -> execution symbol & microstructure mapping.
    pub instrument_mappings: BTreeMap<InstrumentId, InstrumentMapping>,
}

/// Runtime lifecycle state of [`ExecutionEngine`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecRuntimeState {
    Standby,
    Active {
        package_id: String,
        strategy_id: String,
        max_leverage: f64,
        max_drawdown_limit: f64,
    },
    Unprotected {
        symbol: String,
        reason: String,
    },
    HaltedNew {
        nonce: u64,
        reason: String,
    },
    Flattening {
        nonce: u64,
        reason: String,
    },
    Flattened {
        nonce: u64,
        reason: String,
    },
    HardKilled {
        drawdown: f64,
    },
}

/// Audit summary of a single unidirectional mailbox poll cycle.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MailboxPollReport {
    pub activated_packages: Vec<String>,
    pub rejected_promotions: Vec<(String, String)>,
    pub executed_kill_orders: Vec<KillOrderAck>,
    pub rejected_kill_orders: Vec<(String, String)>,
}

/// Reason a symbol order was skipped during microstructure pre-checks.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SubLotSkipped {
    pub symbol: String,
    pub requested_delta_qty: f64,
    pub reason: String,
}

/// Outcome of the idle margin conversion gate.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "action", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum IdleMarginAction {
    Noop,
    BlockedRestricted { reason: String },
    ConvertedToYield { amount: f64 },
    RedeemedToCash { amount: f64 },
}

/// Summary of one rebalance execution cycle.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RebalanceReport {
    pub rebalance_id: String,
    pub executed_orders: Vec<OrderAck>,
    pub recovered_orders: Vec<OrderAck>,
    pub sub_lot_skipped: Vec<SubLotSkipped>,
    pub spread_skipped: Vec<String>,
    pub verified_stop_symbols: Vec<String>,
    pub unit_nav: f64,
    pub drawdown: f64,
    pub position_scale: f64,
    pub hard_kill_triggered: bool,
    pub idle_margin_action: IdleMarginAction,
}

struct LegSpec<'a> {
    rebalance_id: &'a str,
    symbol: &'a str,
    leg_kind: OrderLegKind,
    side: OrderSide,
    lots: u64,
    quantity: f64,
    pre_order_qty: Option<f64>,
    order_type: OrderType,
    reduce_only: bool,
    stop_loss: Option<StopLossHint>,
    limit_price: Option<f64>,
    now_secs: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct PendingFlattenOp {
    nonce: u64,
    reason: String,
}

#[derive(Debug)]
struct NettedSymbolTarget {
    mapping: InstrumentMapping,
    target_qty: f64,
    is_taker: bool,
    stop_loss: Option<StopLossHint>,
}

/// Zero-trust air-gapped execution engine (0 inbound network ports).
pub struct ExecutionEngine<V: VenueAdapter, M: MailboxStore> {
    config: ExecConfig,
    venue: V,
    mailbox: M,
    wal: IntentWal,
    nonce_store: NonceStore,
    nav_breaker: UnitNavCircuitBreaker,
    alerts: BypassAlertDispatcher,
    runtime_state: ExecRuntimeState,
}

impl<V: VenueAdapter, M: MailboxStore> ExecutionEngine<V, M> {
    /// Initializes the execution engine, replaying durable WAL and monotonic nonce state from
    /// `config.state_dir`. Opens zero inbound network sockets.
    pub fn new(
        config: ExecConfig,
        venue: V,
        mailbox: M,
        initial_equity: f64,
        alerts: BypassAlertDispatcher,
    ) -> Result<Self, ExecError> {
        let wal = IntentWal::open(config.state_dir.join("intent.wal"))?;
        let nonce_store = NonceStore::open(config.state_dir.join("nonce.json"))?;
        let nav_path = config.state_dir.join("nav_state.json");
        let nav_breaker =
            UnitNavCircuitBreaker::load_or_init(&nav_path, initial_equity, config.unit_nav)?;
        let state_path = config.state_dir.join("runtime_state.json");
        let persisted_state = load_runtime_state(&state_path)?;
        let pending_flattens =
            load_pending_flattens(&config.state_dir.join("pending_flattens.json"))?;
        let pending_acks = load_pending_acks(&config.state_dir.join("pending_acks.json"))?;
        let deferred_halt_acks =
            load_pending_acks(&config.state_dir.join("deferred_halt_acks.json"))?;
        let pending_halt_ack = pending_acks
            .iter()
            .rev()
            .find(|a| a.action == KillAction::HaltNew);
        let runtime_state = match (nav_breaker.state(), persisted_state) {
            (CircuitBreakerState::HardKill { drawdown, .. }, _) => ExecRuntimeState::HardKilled {
                drawdown: *drawdown,
            },
            (_, _) if !pending_flattens.is_empty() => {
                let last = &pending_flattens[pending_flattens.len() - 1];
                ExecRuntimeState::Flattening {
                    nonce: last.nonce,
                    reason: last.reason.clone(),
                }
            }
            (
                _,
                Some(
                    st @ (ExecRuntimeState::HaltedNew { .. }
                    | ExecRuntimeState::Flattening { .. }
                    | ExecRuntimeState::Flattened { .. }
                    | ExecRuntimeState::HardKilled { .. }
                    | ExecRuntimeState::Unprotected { .. }),
                ),
            ) => st,
            (_, _) if let Some(ack) = pending_halt_ack => ExecRuntimeState::HaltedNew {
                nonce: ack.nonce,
                reason: "recovered pending HALT_NEW acknowledgement".into(),
            },
            (_, _) if let Some(ack) = deferred_halt_acks.last() => ExecRuntimeState::HaltedNew {
                nonce: nonce_store.last_executed_nonce(),
                reason: format!("recovered deferred HALT_NEW(nonce={})", ack.nonce),
            },
            _ => ExecRuntimeState::Standby,
        };
        let mut engine = Self {
            config,
            venue,
            mailbox,
            wal,
            nonce_store,
            nav_breaker,
            alerts,
            runtime_state,
        };
        // Align durable anti-replay nonce watermark across ALL persisted pending_flattens,
        // pending_acks, and emergency runtime states BEFORE any liquidation, ACK publication, or
        // queue cleanup can run.
        let max_accepted_nonce = pending_flattens
            .iter()
            .map(|op| op.nonce)
            .chain(pending_acks.iter().map(|a| a.nonce))
            .chain(match &engine.runtime_state {
                ExecRuntimeState::HaltedNew { nonce, .. }
                | ExecRuntimeState::Flattening { nonce, .. }
                | ExecRuntimeState::Flattened { nonce, .. } => Some(*nonce),
                _ => None,
            })
            .max();
        if let Some(max_nonce) = max_accepted_nonce
            && max_nonce > engine.nonce_store.last_executed_nonce()
        {
            engine.nonce_store.advance(max_nonce)?;
        }
        if (pending_halt_ack.is_some() || !deferred_halt_acks.is_empty())
            && matches!(engine.runtime_state, ExecRuntimeState::HaltedNew { .. })
        {
            save_runtime_state(&state_path, &engine.runtime_state)?;
        }
        Ok(engine)
    }

    pub fn runtime_state(&self) -> &ExecRuntimeState {
        &self.runtime_state
    }
    pub fn nav_breaker(&self) -> &UnitNavCircuitBreaker {
        &self.nav_breaker
    }
    pub fn wal(&self) -> &IntentWal {
        &self.wal
    }
    pub fn nonce_store(&self) -> &NonceStore {
        &self.nonce_store
    }
    pub fn alerts(&self) -> &BypassAlertDispatcher {
        &self.alerts
    }
    fn emit_alert(&self, severity: AlertSeverity, category: &str, message: String, ts: i64) {
        self.alerts.dispatch(AlertEvent {
            severity,
            category: category.into(),
            message,
            timestamp_secs: ts,
        });
    }

    /// Records an external deposit (`> 0`) or withdrawal (`< 0`) into the cash-flow-immune Unit
    /// NAV tracker so transfers never trigger false drawdown circuit breakers.
    pub fn record_cash_flow(&mut self, delta_cash: f64) -> Result<(), ExecError> {
        self.nav_breaker.record_cash_flow(delta_cash)?;
        self.nav_breaker
            .persist(&self.config.state_dir.join("nav_state.json"))
    }

    /// Compacts the durable Intent WAL on disk, keeping only non-terminal intents.
    pub fn compact_wal(&mut self) -> Result<usize, ExecError> {
        self.wal.compact()
    }

    /// Polls the unidirectional object-storage mailbox once:
    /// 1. Processes risk-reducing WebAuthn `KillOrder` messages first (5-step verification).
    /// 2. Processes risk-increasing Ed25519 `PromotionPackage` messages with local Gate 2 dual lock.
    pub async fn poll_mailbox_once(
        &mut self,
        now_secs: i64,
    ) -> Result<MailboxPollReport, ExecError> {
        let mut report = MailboxPollReport::default();

        // Retry any previously persisted kill acknowledgements and obsolete-stop cancellations.
        let _ = self.flush_pending_acks().await;
        let _ = self.flush_pending_stop_cancels().await;

        // If an earlier local HARD_KILL or accepted FLATTEN failed transiently, keep trading halted
        // and automatically retry flattening residual positions independently of message TTL.
        match self.runtime_state.clone() {
            ExecRuntimeState::Standby
            | ExecRuntimeState::Active { .. }
            | ExecRuntimeState::HaltedNew { .. }
            | ExecRuntimeState::Unprotected { .. } => {
                // Keep reconciling pending opening fills (and protecting them) plus monitoring
                // local & signed drawdown limits across all non-liquidated states.
                if !self.wal.pending_intents().is_empty() {
                    let _ = self.reconcile_pending_wal(now_secs).await;
                }
                let _ = self.check_local_hard_kill_only(now_secs).await;
            }
            ExecRuntimeState::HardKilled { .. } => {
                if self.retry_emergency_flatten(now_secs).await.is_ok()
                    && let Ok(acks) = self.complete_pending_flattens(now_secs).await
                {
                    report.executed_kill_orders.extend(acks);
                }
            }
            ExecRuntimeState::Flattening { .. } => {
                if let Ok(acks) = self.complete_pending_flattens(now_secs).await {
                    report.executed_kill_orders.extend(acks);
                }
            }
            ExecRuntimeState::Flattened { .. } => {}
        }

        // 1. Risk-reducing KillOrders take strict priority in ascending signed nonce order.
        let kill_keys = self
            .mailbox
            .list_prefix(&self.config.mailbox_prefixes.kill_order_prefix)
            .await?;
        let mut queued_kills: Vec<(String, KillOrderEnvelope)> = Vec::new();
        let mut kill_read_err: Option<ExecError> = None;
        for key in kill_keys {
            match self.mailbox.get_bytes(&key).await {
                Ok(bytes) => match serde_json::from_slice::<KillOrderEnvelope>(&bytes) {
                    Ok(env) => queued_kills.push((key, env)),
                    Err(err) => report
                        .rejected_kill_orders
                        .push((key, format!("invalid kill order JSON/action: {err}"))),
                },
                Err(err) => {
                    report
                        .rejected_kill_orders
                        .push((key, format!("mailbox read error: {err}")));
                    kill_read_err.get_or_insert(err);
                }
            }
        }
        queued_kills.sort_by_key(|(k, env)| (env.payload.nonce, k.clone()));
        for (key, envelope) in queued_kills {
            if let Err(err) = verify_kill_order(
                &envelope,
                self.nonce_store.last_executed_nonce(),
                now_secs,
                &self.config.webauthn,
            ) {
                report.rejected_kill_orders.push((key, err.to_string()));
                continue;
            }

            // Step 5: Latch restricted state (HaltedNew or Flattening) and persist nonce BEFORE
            // venue I/O so an accepted FLATTEN is automatically retried even if venue outage
            // outlasts the original message TTL.
            let nonce = envelope.payload.nonce;
            let action = envelope.payload.action;
            let reason = envelope.payload.reason.clone();
            let already_liquidating = matches!(
                self.runtime_state,
                ExecRuntimeState::Flattening { .. }
                    | ExecRuntimeState::Flattened { .. }
                    | ExecRuntimeState::HardKilled { .. }
            );
            // When an unreadable mailbox object exists in this batch and we are not yet
            // liquidating, immediately persist HaltedNew and durably record a deferred ACK
            // WITHOUT advancing last_executed_nonce past the unread object, so any lower-nonce
            // FLATTEN still executes once readable and this HALT_NEW still publishes its ACK even
            // if its original TTL expires before mailbox recovery.
            if kill_read_err.is_some() && action == KillAction::HaltNew && !already_liquidating {
                let ack = KillOrderAck {
                    status: KillOrderAck::STATUS_ACKED_BY_EXEC.to_string(),
                    nonce,
                    action,
                    acked_at_secs: now_secs,
                    flattened_symbols: Vec::new(),
                    cancelled_orders: 0,
                };
                self.enqueue_deferred_halt_ack(&ack)?;
                if !matches!(self.runtime_state, ExecRuntimeState::HaltedNew { .. }) {
                    let wm = self.nonce_store.last_executed_nonce();
                    self.set_and_persist_runtime_state(ExecRuntimeState::HaltedNew {
                        nonce: wm,
                        reason: format!("provisional_halt_new(nonce={nonce}): {reason}"),
                    })?;
                }
                let _ = self.mailbox.delete(&key).await;
                continue;
            }
            let acks = match action {
                KillAction::HaltNew => {
                    let ack = KillOrderAck {
                        status: KillOrderAck::STATUS_ACKED_BY_EXEC.to_string(),
                        nonce,
                        action,
                        acked_at_secs: now_secs,
                        flattened_symbols: Vec::new(),
                        cancelled_orders: 0,
                    };
                    // Durably queue ACK BEFORE persisting HaltedNew / advancing nonce / deleting
                    // the inbox message so a crash at any point still delivers ACKED_BY_EXEC even
                    // if the original command later expires.
                    self.enqueue_pending_ack(&ack)?;
                    if !already_liquidating {
                        self.set_and_persist_runtime_state(ExecRuntimeState::HaltedNew {
                            nonce,
                            reason: reason.clone(),
                        })?;
                    }
                    self.nonce_store.advance(nonce)?;
                    let _ = self.mailbox.delete(&key).await;
                    vec![ack]
                }
                KillAction::Flatten => {
                    // Append this accepted FLATTEN nonce to the durable multi-nonce queue BEFORE
                    // advancing nonce or deleting the inbox object, so back-to-back FLATTENs never
                    // overwrite an earlier pending nonce's ACK obligation.
                    self.enqueue_pending_flatten(PendingFlattenOp {
                        nonce,
                        reason: reason.clone(),
                    })?;
                    if !matches!(self.runtime_state, ExecRuntimeState::HardKilled { .. }) {
                        self.set_and_persist_runtime_state(ExecRuntimeState::Flattening {
                            nonce,
                            reason: reason.clone(),
                        })?;
                    }
                    self.nonce_store.advance(nonce)?;
                    let _ = self.mailbox.delete(&key).await;
                    match self.complete_pending_flattens(now_secs).await {
                        Ok(acks) => acks,
                        Err(err) => {
                            self.emit_alert(
                                AlertSeverity::Critical,
                                "FLATTEN_DEFERRED_RETRY",
                                format!("flatten nonce={nonce} deferred due to venue error: {err}"),
                                now_secs,
                            );
                            Vec::new()
                        }
                    }
                }
            };
            let _ = self.flush_pending_acks().await;

            self.emit_alert(
                AlertSeverity::Critical,
                "KILL_ORDER_EXECUTED",
                format!("executed {action:?} nonce={nonce}"),
                now_secs,
            );
            report.executed_kill_orders.extend(acks);
        }
        if let Some(err) = kill_read_err {
            return Err(err);
        }
        // Mailbox read succeeded with no unread objects: promote any deferred HALT_NEW ACKs
        // (persisted during an earlier read outage) into pending_acks and advance nonce watermark.
        let deferred_path = self.config.state_dir.join("deferred_halt_acks.json");
        let deferred_acks = load_pending_acks(&deferred_path)?;
        if !deferred_acks.is_empty() {
            for ack in &deferred_acks {
                self.enqueue_pending_ack(ack)?;
                if ack.nonce > self.nonce_store.last_executed_nonce() {
                    self.nonce_store.advance(ack.nonce)?;
                }
            }
            save_pending_acks(&deferred_path, &[])?;
            let _ = self.flush_pending_acks().await;
            report.executed_kill_orders.extend(deferred_acks);
        }

        // 2. Risk-increasing PromotionPackages (blocked if already halted/flattened/hard-killed).
        let promo_keys = self
            .mailbox
            .list_prefix(&self.config.mailbox_prefixes.promotion_prefix)
            .await?;
        for key in promo_keys {
            if matches!(
                self.runtime_state,
                ExecRuntimeState::Unprotected { .. }
                    | ExecRuntimeState::HaltedNew { .. }
                    | ExecRuntimeState::Flattening { .. }
                    | ExecRuntimeState::Flattened { .. }
                    | ExecRuntimeState::HardKilled { .. }
            ) {
                report.rejected_promotions.push((
                    key,
                    format!(
                        "cannot activate promotion while in {:?}",
                        self.runtime_state
                    ),
                ));
                continue;
            }
            let bytes = self.mailbox.get_bytes(&key).await?;
            let pkg: PromotionPackage = match serde_json::from_slice(&bytes) {
                Ok(p) => p,
                Err(err) => {
                    report
                        .rejected_promotions
                        .push((key, format!("invalid promotion package JSON: {err}")));
                    continue;
                }
            };
            if let Err(err) =
                verify_promotion_package(&pkg, &self.config.root_verifying_key, now_secs)
            {
                report.rejected_promotions.push((key, err.to_string()));
                continue;
            }
            if let Err(err) =
                verify_gate2_dual_lock(&self.config.gate2_lock, &pkg.payload.package_id, now_secs)
            {
                report.rejected_promotions.push((key, err.to_string()));
                continue;
            }

            let pkg_id = pkg.payload.package_id.clone();
            self.nav_breaker
                .set_signed_max_drawdown(pkg.payload.max_drawdown_limit);
            self.nav_breaker
                .persist(&self.config.state_dir.join("nav_state.json"))?;
            self.runtime_state = ExecRuntimeState::Active {
                package_id: pkg_id.clone(),
                strategy_id: pkg.payload.strategy_id.clone(),
                max_leverage: pkg.payload.max_leverage,
                max_drawdown_limit: pkg.payload.max_drawdown_limit,
            };
            self.mailbox.delete(&key).await?;
            self.emit_alert(
                AlertSeverity::Info,
                "PROMOTION_ACTIVATED",
                format!("activated package {pkg_id}"),
                now_secs,
            );
            report.activated_packages.push(pkg_id);
        }

        Ok(report)
    }

    /// Retries emergency liquidation while keeping trading halted whenever a prior `HardKilled`
    /// or `FLATTEN` sequence failed transiently with residual venue exposure.
    pub async fn retry_emergency_flatten(
        &mut self,
        now_secs: i64,
    ) -> Result<(Vec<String>, usize), ExecError> {
        if !matches!(
            self.runtime_state,
            ExecRuntimeState::HardKilled { .. }
                | ExecRuntimeState::HaltedNew { .. }
                | ExecRuntimeState::Flattening { .. }
                | ExecRuntimeState::Flattened { .. }
        ) {
            return Ok((Vec::new(), 0));
        }
        self.flatten_all_positions(
            &format!("emergency-retry-{now_secs}"),
            OrderLegKind::HardKillFlatten,
            now_secs,
        )
        .await
    }

    /// Reconciles all `Pending` intents in the WAL against the venue by `client_order_id`
    /// (called automatically at the start of each rebalance and safe to invoke on restart).
    pub async fn reconcile_pending_wal(
        &mut self,
        now_secs: i64,
    ) -> Result<Vec<OrderAck>, ExecError> {
        let (recovered, _, _) = self.reconcile_pending_wal_detailed(now_secs).await?;
        Ok(recovered)
    }

    async fn reconcile_pending_wal_detailed(
        &mut self,
        now_secs: i64,
    ) -> Result<(Vec<OrderAck>, Vec<String>, Vec<String>), ExecError> {
        let mut recovered = Vec::new();
        let mut live_on_venue = Vec::new();
        let mut protected_symbols = Vec::new();
        for intent in self.wal.pending_intents() {
            if let Some(ack) = self
                .venue
                .query_order_by_client_id(&intent.client_order_id)
                .await?
            {
                let next_status = match ack.status {
                    OrderStatus::Filled => IntentStatus::Filled,
                    OrderStatus::Cancelled => IntentStatus::Cancelled,
                    OrderStatus::Rejected => IntentStatus::Rejected,
                    OrderStatus::Accepted => {
                        live_on_venue.push(intent.client_order_id.clone());
                        // Protect confirmed asynchronous partial opening fills while keeping the
                        // resting maker order and pending WAL intent intact.
                        if !intent.reduce_only
                            && ack.filled_qty > QTY_EPS
                            && let Some(sl_hint) = intent.stop_loss
                        {
                            let snap = self.venue.fetch_account_snapshot().await?;
                            let expected_sign = match intent.side {
                                OrderSide::Buy => 1.0_f64,
                                OrderSide::Sell => -1.0_f64,
                            };
                            if let Some(pos) = snap.positions.get(&intent.symbol)
                                && pos.quantity.abs() > QTY_EPS
                                && pos.quantity.signum() == expected_sign
                            {
                                self.place_and_verify_stop_loss(
                                    &intent.rebalance_id,
                                    &intent.symbol,
                                    pos.quantity,
                                    sl_hint,
                                    false,
                                    now_secs,
                                )
                                .await?;
                                protected_symbols.push(intent.symbol.clone());
                            }
                        }
                        continue;
                    }
                };
                let has_opening_fill = next_status == IntentStatus::Filled
                    || (next_status == IntentStatus::Cancelled && ack.filled_qty > QTY_EPS);
                if has_opening_fill {
                    // Verify protective stop BEFORE marking the WAL intent terminal so a crash,
                    // transient snapshot error, or fill-vs-position visibility lag never retires
                    // the protection obligation.
                    if !intent.reduce_only
                        && let Some(sl_hint) = intent.stop_loss
                    {
                        let snap = self.venue.fetch_account_snapshot().await?;
                        let filled_signed = match intent.side {
                            OrderSide::Buy => ack.filled_qty,
                            OrderSide::Sell => -ack.filled_qty,
                        };
                        let expected_min_abs =
                            intent.pre_order_qty.map(|pre| (pre + filled_signed).abs());
                        let visible_qty = snap
                            .positions
                            .get(&intent.symbol)
                            .map_or(0.0, |p| p.quantity);
                        let direction_matches = visible_qty.abs() > QTY_EPS
                            && visible_qty.signum() == filled_signed.signum();
                        if direction_matches {
                            // Always protect confirmed visible same-direction exposure immediately
                            // (including when a prior stop executed during add recovery), while
                            // retaining Pending until full expected_min_abs is covered.
                            self.place_and_verify_stop_loss(
                                &intent.rebalance_id,
                                &intent.symbol,
                                visible_qty,
                                sl_hint,
                                false,
                                now_secs,
                            )
                            .await?;
                            protected_symbols.push(intent.symbol.clone());
                        }
                        let full_exposure_covered = direction_matches
                            && expected_min_abs
                                .is_some_and(|min_abs| visible_qty.abs() + 1e-9 >= min_abs);
                        let fully_closed = expected_min_abs.is_some_and(|min_abs| {
                            self.wal
                                .has_subsequent_full_close(&intent.client_order_id, min_abs)
                        });
                        if !full_exposure_covered && !fully_closed {
                            // Fill confirmed on venue but full post-fill position is not yet
                            // visible in account snapshot (e.g. stale pre-add qty returned):
                            // retain Pending protection obligation until full exposure is covered.
                            live_on_venue.push(intent.client_order_id);
                            continue;
                        }
                    }
                    self.record_half_fill(
                        &intent.client_order_id,
                        &intent.symbol,
                        intent.reduce_only,
                        intent.pre_order_qty,
                        intent.side,
                        ack.filled_qty,
                    )?;
                    self.wal.mark_terminal_with_filled(
                        &intent.client_order_id,
                        next_status,
                        Some(ack.venue_order_id.clone()),
                        (ack.filled_qty > QTY_EPS).then_some(ack.filled_qty),
                        now_secs,
                    )?;
                    if next_status == IntentStatus::Filled {
                        recovered.push(ack);
                    }
                } else {
                    self.wal.mark_terminal_with_filled(
                        &intent.client_order_id,
                        next_status,
                        Some(ack.venue_order_id.clone()),
                        (ack.filled_qty > QTY_EPS).then_some(ack.filled_qty),
                        now_secs,
                    )?;
                }
            }
        }
        Ok((recovered, live_on_venue, protected_symbols))
    }

    /// Executes a full guarded rebalance cycle consuming `qdp-strategy::TargetPortfolio`.
    pub async fn execute_rebalance(
        &mut self,
        rebalance_id: &str,
        portfolio: &TargetPortfolio,
        bar_close_secs: i64,
        now_secs: i64,
        mark_prices: &BTreeMap<String, f64>,
        spreads_bps: &BTreeMap<String, f64>,
    ) -> Result<RebalanceReport, ExecError> {
        // Gate 0: must be Active; extract signed leverage ceiling.
        // Even in HaltedNew or Unprotected, still evaluate local/signed hard-kill before rejecting.
        let max_leverage = match &self.runtime_state {
            ExecRuntimeState::Active { max_leverage, .. } => *max_leverage,
            ExecRuntimeState::Standby | ExecRuntimeState::HaltedNew { .. } => {
                let _ = self.check_local_hard_kill_only(now_secs).await;
                return Err(ExecError::TradingHalted {
                    reason: format!("engine state is {:?}", self.runtime_state),
                });
            }
            ExecRuntimeState::Unprotected { symbol, reason } => {
                let (sym, rsn) = (symbol.clone(), reason.clone());
                let _ = self.check_local_hard_kill_only(now_secs).await;
                return Err(ExecError::UnprotectedPosition {
                    symbol: sym,
                    reason: rsn,
                });
            }
            other => {
                return Err(ExecError::TradingHalted {
                    reason: format!("engine state is {other:?}"),
                });
            }
        };

        // Guard 2: Post-close rebalance time window lock.
        let elapsed_secs = now_secs - bar_close_secs;
        if elapsed_secs < 0 || elapsed_secs > self.config.rebalance_window_secs {
            self.emit_alert(
                AlertSeverity::Warning,
                "REBALANCE_WINDOW_CLOSED",
                format!(
                    "rebalance {rebalance_id} rejected: elapsed={elapsed_secs}s > max={}s",
                    self.config.rebalance_window_secs
                ),
                now_secs,
            );
            return Err(ExecError::RebalanceWindowClosed {
                elapsed_secs,
                max_window_secs: self.config.rebalance_window_secs,
            });
        }

        // Guard 4 (recovery): Reconcile pending WAL intents and immediately protect any recovered
        // risk-increasing fills before evaluating ordinary deltas.
        let (recovered_orders, live_on_venue_ids, _recovered_protected) =
            self.reconcile_pending_wal_detailed(now_secs).await?;

        // Fetch fresh venue snapshot & evaluate Guard 6 (local Unit NAV + signed drawdown ceiling)
        // BEFORE blocking on outstanding intents so emergency liquidation is never starved.
        let snapshot = self.venue.fetch_account_snapshot().await?;
        let nav_update = self
            .nav_breaker
            .update_equity(snapshot.total_equity, now_secs)?;
        if matches!(nav_update.state, CircuitBreakerState::Half { .. }) {
            let baseline = self.account_gross_notional(&snapshot, Some(mark_prices));
            let base_pos = account_abs_positions(&snapshot);
            self.nav_breaker.record_half_baseline(baseline, base_pos);
        }
        self.nav_breaker
            .persist(&self.config.state_dir.join("nav_state.json"))?;

        if nav_update.transitioned_to_half {
            self.emit_alert(
                AlertSeverity::Warning,
                "UNIT_NAV_HALF",
                format!(
                    "Unit NAV drawdown {:.2}% triggered HALF exposure",
                    nav_update.drawdown * 100.0
                ),
                now_secs,
            );
        }

        if nav_update.transitioned_to_hard_kill
            || matches!(nav_update.state, CircuitBreakerState::HardKill { .. })
        {
            self.set_and_persist_runtime_state(ExecRuntimeState::HardKilled {
                drawdown: nav_update.drawdown,
            })?;
            let _ = self
                .flatten_all_positions(
                    &format!("hard-kill-{rebalance_id}"),
                    OrderLegKind::HardKillFlatten,
                    now_secs,
                )
                .await?;
            self.emit_alert(
                AlertSeverity::Critical,
                "UNIT_NAV_HARD_KILL",
                format!(
                    "Unit NAV drawdown {:.2}% triggered local HARD_KILL flatten & halt",
                    nav_update.drawdown * 100.0
                ),
                now_secs,
            );
            return Ok(RebalanceReport {
                rebalance_id: rebalance_id.to_string(),
                executed_orders: Vec::new(),
                recovered_orders,
                sub_lot_skipped: Vec::new(),
                spread_skipped: Vec::new(),
                verified_stop_symbols: Vec::new(),
                unit_nav: nav_update.unit_nav,
                drawdown: nav_update.drawdown,
                position_scale: 0.0,
                hard_kill_triggered: true,
                idle_margin_action: IdleMarginAction::BlockedRestricted {
                    reason: "HARD_KILL active".into(),
                },
            });
        }

        // Block ordinary execution whenever ANY resting/uncertain pending intent remains unsettled,
        // EXCEPT an exact same-rebalance pre-accept timeout where venue query returned None AND
        // the account snapshot confirms zero position change since pre_order_qty (provably no fill).
        let unsettled_pending: Vec<String> = self
            .wal
            .pending_intents()
            .into_iter()
            .filter(|i| {
                let is_unseen_pre_accept_retry = i.rebalance_id == rebalance_id
                    && !live_on_venue_ids.contains(&i.client_order_id)
                    && i.pre_order_qty.is_some_and(|pre| {
                        let cur = snapshot
                            .positions
                            .get(&i.symbol)
                            .map_or(0.0, |p| p.quantity);
                        (cur - pre).abs() <= QTY_EPS
                    });
                !is_unseen_pre_accept_retry
            })
            .map(|i| i.client_order_id)
            .collect();
        if !live_on_venue_ids.is_empty() || !unsettled_pending.is_empty() {
            // Protect any already-filled partial positions without cancelling resting maker orders.
            let partial_stops: Vec<(String, f64, StopLossHint)> = portfolio
                .targets
                .iter()
                .filter_map(|(&inst_id, inst_target)| {
                    let mapping = self.config.instrument_mappings.get(&inst_id)?;
                    let sl_hint = inst_target.stop_loss?;
                    let pos = snapshot.positions.get(&mapping.venue_symbol)?;
                    let hint_matches_direction = (pos.quantity > QTY_EPS
                        && sl_hint.is_long_stop_below)
                        || (pos.quantity < -QTY_EPS && !sl_hint.is_long_stop_below);
                    hint_matches_direction
                        .then(|| (mapping.venue_symbol.clone(), pos.quantity, sl_hint))
                })
                .collect();
            for (sym, qty, sl_hint) in partial_stops {
                self.place_and_verify_stop_loss(rebalance_id, &sym, qty, sl_hint, false, now_secs)
                    .await?;
            }
            return Err(ExecError::TradingHalted {
                reason: format!(
                    "outstanding pending intents must settle before rebalance `{rebalance_id}`: live={live_on_venue_ids:?}, pending={unsettled_pending:?}"
                ),
            });
        }

        let position_scale = self.nav_breaker.position_scale();

        // Guard 1: Cross-instrument mapping & multi-sleeve signed in-memory netting.
        // Apply `price_ratio` only to `Quantity` sleeves; `Weight` sleeves are already converted
        // directly into venue contract units via `(weight * equity) / (mark_price * contract_size)`.
        let mut netted: BTreeMap<String, NettedSymbolTarget> = BTreeMap::new();
        let mut stop_hints: BTreeMap<String, (Option<StopLossHint>, Option<StopLossHint>)> =
            BTreeMap::new();
        for (&inst_id, inst_target) in &portfolio.targets {
            let mapping = self
                .config
                .instrument_mappings
                .get(&inst_id)
                .ok_or_else(|| {
                    ExecError::InvalidInput(format!(
                        "missing InstrumentMapping for instrument_id {}",
                        inst_id.as_i64()
                    ))
                })?;
            let mark_price = mark_prices
                .get(&mapping.venue_symbol)
                .copied()
                .ok_or_else(|| {
                    ExecError::InvalidInput(format!(
                        "missing mark price for venue symbol `{}`",
                        mapping.venue_symbol
                    ))
                })?;
            if mark_price <= 0.0 || !mark_price.is_finite() || mapping.contract_size <= 0.0 {
                return Err(ExecError::InvalidInput(format!(
                    "invalid mark_price/contract_size for `{}`",
                    mapping.venue_symbol
                )));
            }
            let mut inst_qty = 0.0_f64;
            for sleeve in inst_target.sleeves.values() {
                inst_qty += match sleeve.units {
                    TargetUnits::Quantity => sleeve.target_value * mapping.price_ratio,
                    TargetUnits::Weight => {
                        (sleeve.target_value * snapshot.total_equity)
                            / (mark_price * mapping.contract_size)
                    }
                };
            }

            let entry = netted
                .entry(mapping.venue_symbol.clone())
                .or_insert_with(|| NettedSymbolTarget {
                    mapping: mapping.clone(),
                    target_qty: 0.0,
                    is_taker: false,
                    stop_loss: None,
                });
            entry.target_qty += inst_qty;
            entry.is_taker |= portfolio.is_any_taker(inst_id);
            if let Some(sl) = portfolio.stop_loss(inst_id) {
                let slot = stop_hints.entry(mapping.venue_symbol.clone()).or_default();
                if sl.is_long_stop_below {
                    slot.0 = Some(sl);
                } else {
                    slot.1 = Some(sl);
                }
            }
        }

        // Apply Unit NAV exposure scaling (1.0 in Normal, 0.5 in Half) and resolve stop-loss
        // hints against the final netted direction so opposing instruments never overwrite it.
        for (sym, target) in &mut netted {
            target.target_qty *= position_scale;
            if let Some((long_sl, short_sl)) = stop_hints.get(sym) {
                target.stop_loss = if target.target_qty > QTY_EPS {
                    *long_sl
                } else if target.target_qty < -QTY_EPS {
                    *short_sl
                } else {
                    None
                };
            }
        }

        // Track live projected positions across ALL symbols (including symbols not in `netted` or
        // skipped by spread/sub-lot guards) so every risk-increasing leg is checked against actual
        // retained exposure and the signed `max_leverage` ceiling.
        let mut live_positions: BTreeMap<String, (f64, f64, f64)> = BTreeMap::new();
        for (sym, pos) in &snapshot.positions {
            let cs = self
                .config
                .instrument_mappings
                .values()
                .find(|m| m.venue_symbol == *sym)
                .map_or(1.0, |m| m.contract_size);
            let mp = mark_prices.get(sym).copied().unwrap_or(pos.mark_price);
            live_positions.insert(sym.clone(), (pos.quantity, mp, cs));
        }
        for (sym, target) in &netted {
            let mp = mark_prices.get(sym).copied().unwrap_or(0.0);
            live_positions
                .entry(sym.clone())
                .or_insert((0.0, mp, target.mapping.contract_size));
        }

        let mut executed_orders = Vec::new();
        let mut sub_lot_skipped = Vec::new();
        let mut spread_skipped = Vec::new();
        let mut verified_stop_symbols = Vec::new();

        // Execute risk-reducing symbols before risk-increasing symbols so freed margin is confirmed
        // before checking projected leverage on new openings.
        let mut ordered_targets: Vec<(String, NettedSymbolTarget)> = netted.into_iter().collect();
        ordered_targets.sort_by_key(|(sym, t)| {
            let cur = snapshot.positions.get(sym).map_or(0.0, |p| p.quantity);
            u8::from(t.target_qty.abs() > cur.abs() + QTY_EPS)
        });

        for (symbol, target) in ordered_targets {
            let mark_price = mark_prices.get(&symbol).copied().unwrap_or(0.0);
            if let Some(&spread_bps) = spreads_bps.get(&symbol)
                && spread_bps > target.mapping.max_spread_bps
            {
                spread_skipped.push(symbol);
                continue;
            }

            let cur_qty = snapshot.positions.get(&symbol).map_or(0.0, |p| p.quantity);
            let delta = target.target_qty - cur_qty;

            // Guard 3: Lot size & min notional pre-check (SUB_LOT_SKIPPED).
            let delta_lots = quantize_lots(delta.abs(), target.mapping.lot_size);
            let quantized_delta_abs = (delta_lots as f64) * target.mapping.lot_size;
            let delta_notional = quantized_delta_abs * mark_price * target.mapping.contract_size;

            let mut final_qty = cur_qty;
            let mut deferred_wal_terminals: Vec<(String, IntentStatus, String, f64)> = Vec::new();
            if delta_lots == 0 || delta_notional < target.mapping.min_notional {
                if delta.abs() > QTY_EPS {
                    sub_lot_skipped.push(SubLotSkipped {
                        symbol: symbol.clone(),
                        requested_delta_qty: delta,
                        reason: format!(
                            "SUB_LOT_SKIPPED: lots={delta_lots}, notional={delta_notional:.4} < min_notional={:.4}",
                            target.mapping.min_notional
                        ),
                    });
                }
            } else {
                let order_type = if target.is_taker {
                    OrderType::Market
                } else {
                    OrderType::LimitPostOnly
                };
                let is_flip = (cur_qty > QTY_EPS && target.target_qty < -QTY_EPS)
                    || (cur_qty < -QTY_EPS && target.target_qty > QTY_EPS);
                let increases_risk = is_flip || target.target_qty.abs() > cur_qty.abs() + QTY_EPS;
                if increases_risk && target.stop_loss.is_none() {
                    return Err(ExecError::UnprotectedPosition {
                        symbol: symbol.clone(),
                        reason: "risk-increasing order rejected: missing required StopLossHint"
                            .into(),
                    });
                }
                let mut legs = Vec::new();
                if is_flip {
                    let close_lots = quantize_lots(cur_qty.abs(), target.mapping.lot_size);
                    if close_lots > 0 {
                        let q = (close_lots as f64) * target.mapping.lot_size;
                        legs.push((
                            OrderLegKind::CloseFlip,
                            side_for_delta(-cur_qty),
                            close_lots,
                            q,
                            true,
                        ));
                    }
                    let open_lots = quantize_lots(target.target_qty.abs(), target.mapping.lot_size);
                    let open_qty = (open_lots as f64) * target.mapping.lot_size;
                    if open_lots > 0
                        && open_qty * mark_price * target.mapping.contract_size
                            >= target.mapping.min_notional
                    {
                        legs.push((
                            OrderLegKind::OpenFlip,
                            side_for_delta(target.target_qty),
                            open_lots,
                            open_qty,
                            false,
                        ));
                    }
                } else {
                    let reduce_only = (cur_qty > QTY_EPS
                        && delta < 0.0
                        && quantized_delta_abs <= cur_qty.abs() + QTY_EPS)
                        || (cur_qty < -QTY_EPS
                            && delta > 0.0
                            && quantized_delta_abs <= cur_qty.abs() + QTY_EPS);
                    let side = side_for_delta(delta);
                    let replay_open_flip = !reduce_only
                        && self.wal.pending_intents().into_iter().any(|i| {
                            i.rebalance_id == rebalance_id
                                && i.symbol == symbol
                                && i.leg_kind == OrderLegKind::OpenFlip
                                && i.side == side
                                && (i.quantity - quantized_delta_abs).abs() <= QTY_EPS
                        });
                    legs.push((
                        if replay_open_flip {
                            OrderLegKind::OpenFlip
                        } else {
                            OrderLegKind::Direct
                        },
                        side,
                        delta_lots,
                        quantized_delta_abs,
                        reduce_only,
                    ));
                }
                let mut pending_resting_order = false;
                for (leg_kind, side, lots, quantity, reduce_only) in legs {
                    if !reduce_only && snapshot.total_equity > 0.0 {
                        let signed_step = if side == OrderSide::Buy {
                            quantity
                        } else {
                            -quantity
                        };
                        let projected_sym_qty = final_qty + signed_step;
                        let projected_gross: f64 = live_positions
                            .iter()
                            .map(|(s, &(q, mp, cs))| {
                                let eff_q = if s == &symbol { projected_sym_qty } else { q };
                                eff_q.abs() * mp * cs
                            })
                            .sum();
                        let projected_lev = projected_gross / snapshot.total_equity;
                        if projected_lev > max_leverage + 1e-9 {
                            return Err(ExecError::TradingHalted {
                                reason: format!(
                                    "projected gross leverage {projected_lev:.3}x (with retained positions) exceeds signed max_leverage {max_leverage:.3}x"
                                ),
                            });
                        }
                    }
                    if let Some(ack) = self
                        .submit_leg_with_wal(LegSpec {
                            rebalance_id,
                            symbol: &symbol,
                            leg_kind,
                            side,
                            lots,
                            quantity,
                            pre_order_qty: Some(final_qty),
                            order_type,
                            reduce_only,
                            stop_loss: target.stop_loss,
                            limit_price: Some(mark_price),
                            now_secs,
                        })
                        .await?
                    {
                        let status = ack.status;
                        let filled = ack.filled_qty;
                        let cid = ack.client_order_id.clone();
                        let vid = ack.venue_order_id.clone();
                        executed_orders.push(ack);
                        let filled_signed = if side == OrderSide::Buy {
                            filled
                        } else {
                            -filled
                        };
                        let prev_abs = final_qty.abs();
                        if filled > QTY_EPS {
                            final_qty += filled_signed;
                        }
                        let delta_reduced = prev_abs - final_qty.abs();
                        let st = match (status, filled > QTY_EPS) {
                            (OrderStatus::Filled, _) => Some(IntentStatus::Filled),
                            (OrderStatus::Cancelled, true) => Some(IntentStatus::Cancelled),
                            _ => None,
                        };
                        if !reduce_only
                            && target.stop_loss.is_some()
                            && let Some(st) = st
                        {
                            deferred_wal_terminals.push((cid, st, vid, delta_reduced));
                        }
                        if let Some(entry) = live_positions.get_mut(&symbol) {
                            if !reduce_only {
                                // Reserve full submitted opening quantity in live_positions so
                                // subsequent symbols in this cycle cannot overcommit leverage.
                                let reserved_step = if side == OrderSide::Buy {
                                    quantity
                                } else {
                                    -quantity
                                };
                                entry.0 += reserved_step;
                            } else if filled > QTY_EPS {
                                entry.0 += filled_signed;
                            }
                        }
                        if status != OrderStatus::Filled {
                            // Do not advance flip legs or cancel resting maker orders until filled.
                            pending_resting_order = true;
                            break;
                        }
                    }
                }
                if pending_resting_order {
                    // Only apply the new target's stop hint when `final_qty` is already in the
                    // target direction; while a flip-close leg is pending, keep the old-direction stop.
                    let same_direction = (final_qty > QTY_EPS && target.target_qty > QTY_EPS)
                        || (final_qty < -QTY_EPS && target.target_qty < -QTY_EPS);
                    if same_direction && let Some(sl_hint) = target.stop_loss {
                        self.place_and_verify_stop_loss(
                            rebalance_id,
                            &symbol,
                            final_qty,
                            sl_hint,
                            false,
                            now_secs,
                        )
                        .await?;
                        for (cid, st, vid, dr) in deferred_wal_terminals.drain(..) {
                            self.record_half_delta(&cid, &symbol, dr)?;
                            self.wal.mark_terminal(&cid, st, Some(vid), now_secs)?;
                        }
                        verified_stop_symbols.push(symbol);
                    }
                    continue;
                }
            }

            // Guard 5 (part B): Always ensure server-side MarkPrice protective stop-loss is mounted
            // and readback-verified whenever a non-zero position exists (including after WAL
            // timeout/crash recovery where delta == 0).
            if final_qty.abs() > QTY_EPS
                && let Some(sl_hint) = target.stop_loss
                && ((final_qty > QTY_EPS && sl_hint.is_long_stop_below)
                    || (final_qty < -QTY_EPS && !sl_hint.is_long_stop_below))
            {
                self.place_and_verify_stop_loss(
                    rebalance_id,
                    &symbol,
                    final_qty,
                    sl_hint,
                    true,
                    now_secs,
                )
                .await?;
                verified_stop_symbols.push(symbol.clone());
            }
            for (cid, st, vid, dr) in deferred_wal_terminals {
                self.record_half_delta(&cid, &symbol, dr)?;
                self.wal.mark_terminal(&cid, st, Some(vid), now_secs)?;
            }
        }

        // If operating in HALF mode, verify against ALL actual account positions using the SAME
        // current mark-price basis for both baseline and post-rebalance positions, and require
        // genuine exposure-reducing fills (pure additions or price drops never confirm HALF).
        if matches!(self.nav_breaker.state(), CircuitBreakerState::Half { .. })
            && self.wal.pending_intents().is_empty()
            && spread_skipped.is_empty()
            && sub_lot_skipped.is_empty()
        {
            let post_snap = self.venue.fetch_account_snapshot().await?;
            let post_gross = self.account_gross_notional(&post_snap, Some(mark_prices));
            let baseline_positions = self.nav_breaker.half_baseline_positions();
            let baseline_at_current_px = baseline_positions
                .map(|bp| self.positions_gross_notional(bp, &post_snap, Some(mark_prices)))
                .unwrap_or(0.0);
            let price_of = |s: &str| {
                mark_prices
                    .get(s)
                    .copied()
                    .or_else(|| post_snap.positions.get(s).map(|p| p.mark_price))
                    .filter(|p| p.is_finite() && *p > 0.0)
            };
            let baseline_prices_ok = baseline_positions.is_none_or(|bp| {
                bp.iter()
                    .all(|(s, &q)| q <= QTY_EPS || price_of(s).is_some())
            });
            let reduced_at_current_px: Option<f64> =
                self.nav_breaker.half_fill_deltas().map_or(Some(0.0), |d| {
                    d.values().try_fold(0.0, |acc, (s, q)| {
                        let px = price_of(s)?;
                        let cs = self
                            .config
                            .instrument_mappings
                            .values()
                            .find(|m| m.venue_symbol == *s)
                            .map_or(1.0, |m| m.contract_size);
                        Some(acc + q * px * cs)
                    })
                });
            let confirmed_halved = baseline_prices_ok
                && baseline_at_current_px > 1e-6
                && post_gross <= baseline_at_current_px * 0.5 + 1e-6
                && reduced_at_current_px.is_some_and(|r| r + 1e-6 >= baseline_at_current_px * 0.5);
            if confirmed_halved {
                self.nav_breaker.confirm_half_exposure_applied();
                self.nav_breaker
                    .persist(&self.config.state_dir.join("nav_state.json"))?;
            }
        }

        // Guard 7: Idle margin yield conversion gate (blocked in any restricted state).
        let idle_margin_action = self.evaluate_idle_margin_gate().await?;

        // Guard 8: Post-execution non-blocking 3s-timeout zero-retry bypass alert.
        self.emit_alert(
            AlertSeverity::Info,
            "REBALANCE_COMPLETED",
            format!(
                "rebalance {rebalance_id}: executed={} recovered={} sub_lot_skipped={}",
                executed_orders.len(),
                recovered_orders.len(),
                sub_lot_skipped.len()
            ),
            now_secs,
        );

        Ok(RebalanceReport {
            rebalance_id: rebalance_id.to_string(),
            executed_orders,
            recovered_orders,
            sub_lot_skipped,
            spread_skipped,
            verified_stop_symbols,
            unit_nav: nav_update.unit_nav,
            drawdown: nav_update.drawdown,
            position_scale,
            hard_kill_triggered: false,
            idle_margin_action,
        })
    }

    /// Evaluates the idle margin high/low watermark conversion gate.
    /// Strictly blocked whenever the engine is not both `Active` and in `CircuitBreakerState::Normal`.
    pub async fn evaluate_idle_margin_gate(&self) -> Result<IdleMarginAction, ExecError> {
        if !matches!(self.runtime_state, ExecRuntimeState::Active { .. }) {
            return Ok(IdleMarginAction::BlockedRestricted {
                reason: format!(
                    "engine state {:?} blocks yield conversion",
                    self.runtime_state
                ),
            });
        }
        if !matches!(self.nav_breaker.state(), CircuitBreakerState::Normal) {
            return Ok(IdleMarginAction::BlockedRestricted {
                reason: format!(
                    "circuit breaker {:?} blocks yield conversion",
                    self.nav_breaker.state()
                ),
            });
        }
        if !self.wal.pending_intents().is_empty() {
            return Ok(IdleMarginAction::BlockedRestricted {
                reason: "unreconciled pending WAL intents block yield conversion".into(),
            });
        }

        let snap = self.venue.fetch_account_snapshot().await?;
        if snap.total_equity <= 0.0 {
            return Ok(IdleMarginAction::Noop);
        }
        let avail_ratio = snap.available_margin / snap.total_equity;
        let policy = self.config.idle_margin;

        if avail_ratio > policy.high_watermark_ratio {
            let excess = snap.available_margin - snap.total_equity * policy.target_buffer_ratio;
            if excess >= policy.min_conversion_amount {
                let receipt = self
                    .venue
                    .convert_idle_margin(&IdleMarginConversion {
                        direction: IdleMarginDirection::ConvertToYield,
                        amount: excess,
                    })
                    .await?;
                return Ok(IdleMarginAction::ConvertedToYield {
                    amount: receipt.converted_amount,
                });
            }
        } else if avail_ratio < policy.low_watermark_ratio && snap.yield_bearing_balance > 0.0 {
            let needed = (snap.total_equity * policy.target_buffer_ratio - snap.available_margin)
                .min(snap.yield_bearing_balance);
            if needed >= policy.min_conversion_amount {
                let receipt = self
                    .venue
                    .convert_idle_margin(&IdleMarginConversion {
                        direction: IdleMarginDirection::RedeemToCash,
                        amount: needed,
                    })
                    .await?;
                return Ok(IdleMarginAction::RedeemedToCash {
                    amount: receipt.converted_amount,
                });
            }
        }

        Ok(IdleMarginAction::Noop)
    }

    fn record_half_fill(
        &mut self,
        cid: &str,
        sym: &str,
        reduce_only: bool,
        pre: Option<f64>,
        side: OrderSide,
        filled: f64,
    ) -> Result<(), ExecError> {
        if filled <= QTY_EPS {
            return Ok(());
        }
        let dr = if reduce_only {
            filled
        } else if let Some(p) = pre {
            let s = if side == OrderSide::Buy {
                filled
            } else {
                -filled
            };
            p.abs() - (p + s).abs()
        } else {
            0.0
        };
        self.record_half_delta(cid, sym, dr)
    }

    fn record_half_delta(&mut self, cid: &str, sym: &str, dr: f64) -> Result<(), ExecError> {
        if dr.abs() > QTY_EPS
            && matches!(self.nav_breaker.state(), CircuitBreakerState::Half { .. })
        {
            self.nav_breaker.record_half_exposure_delta(cid, sym, dr);
            self.nav_breaker
                .persist(&self.config.state_dir.join("nav_state.json"))?;
        }
        Ok(())
    }

    async fn submit_leg_with_wal(
        &mut self,
        leg: LegSpec<'_>,
    ) -> Result<Option<OrderAck>, ExecError> {
        let client_order_id = deterministic_client_order_id(
            leg.rebalance_id,
            leg.symbol,
            leg.leg_kind,
            leg.side,
            leg.lots,
        );
        if !leg.reduce_only
            && let Some(other) = self
                .wal
                .pending_intents()
                .into_iter()
                .find(|i| i.client_order_id != client_order_id)
        {
            return Err(ExecError::TradingHalted {
                reason: format!(
                    "cannot submit opening `{client_order_id}` while `{}` is pending",
                    other.client_order_id
                ),
            });
        }
        let mut was_existing_pending = false;
        if let Some(existing) = self.wal.get(&client_order_id).cloned() {
            match existing.status {
                IntentStatus::Filled => return Ok(None),
                IntentStatus::Pending => {
                    was_existing_pending = true;
                    if let Some(ack) = self
                        .venue
                        .query_order_by_client_id(&client_order_id)
                        .await?
                    {
                        return self.finalize_queried_ack(&leg, &client_order_id, ack);
                    }
                }
                IntentStatus::Rejected | IntentStatus::Cancelled => {
                    self.wal.rearm_pending(&client_order_id, leg.now_secs)?;
                }
            }
        } else {
            self.wal.record_pending(OrderIntentRecord {
                client_order_id: client_order_id.clone(),
                rebalance_id: leg.rebalance_id.to_string(),
                symbol: leg.symbol.to_string(),
                leg_kind: leg.leg_kind,
                side: leg.side,
                quantity: leg.quantity,
                filled_qty: None,
                pre_order_qty: leg.pre_order_qty,
                reduce_only: leg.reduce_only,
                stop_loss: leg.stop_loss,
                status: IntentStatus::Pending,
                venue_order_id: None,
                updated_at_secs: leg.now_secs,
            })?;
        }
        let req = OrderRequest {
            client_order_id: client_order_id.clone(),
            symbol: leg.symbol.to_string(),
            side: leg.side,
            quantity: leg.quantity,
            order_type: leg.order_type,
            reduce_only: leg.reduce_only,
            limit_price: leg.limit_price,
        };
        match self.venue.submit_order(&req).await {
            Ok(ack) => {
                let status = match ack.status {
                    OrderStatus::Filled => IntentStatus::Filled,
                    OrderStatus::Cancelled => IntentStatus::Cancelled,
                    OrderStatus::Rejected => IntentStatus::Rejected,
                    OrderStatus::Accepted => IntentStatus::Pending,
                };
                let defer_until_stop_verified = !leg.reduce_only
                    && leg.stop_loss.is_some()
                    && (status == IntentStatus::Filled
                        || (status == IntentStatus::Cancelled && ack.filled_qty > QTY_EPS));
                if status.is_terminal() && !defer_until_stop_verified {
                    self.record_half_fill(
                        &client_order_id,
                        leg.symbol,
                        leg.reduce_only,
                        leg.pre_order_qty,
                        leg.side,
                        ack.filled_qty,
                    )?;
                    self.wal.mark_terminal_with_filled(
                        &client_order_id,
                        status,
                        Some(ack.venue_order_id.clone()),
                        (ack.filled_qty > QTY_EPS).then_some(ack.filled_qty),
                        leg.now_secs,
                    )?;
                }
                Ok(Some(ack))
            }
            Err(VenueError::Rejected(msg)) => {
                // Distinguish duplicate-ID rejection from genuine rejection before retiring WAL.
                // On retry of an existing Pending intent, Ok(None) cannot prove the original
                // order was rejected (visibility lag), so fail-closed and retain Pending.
                match self.venue.query_order_by_client_id(&client_order_id).await {
                    Ok(Some(existing_ack))
                        if matches!(
                            existing_ack.status,
                            OrderStatus::Accepted | OrderStatus::Filled
                        ) || (existing_ack.status == OrderStatus::Cancelled
                            && existing_ack.filled_qty > QTY_EPS) =>
                    {
                        return self.finalize_queried_ack(&leg, &client_order_id, existing_ack);
                    }
                    Ok(Some(terminal_ack)) => {
                        let _ = self.finalize_queried_ack(&leg, &client_order_id, terminal_ack)?;
                    }
                    Ok(None) if !was_existing_pending => {
                        self.wal.mark_terminal(
                            &client_order_id,
                            IntentStatus::Rejected,
                            None,
                            leg.now_secs,
                        )?;
                    }
                    Ok(None) | Err(_) => {}
                }
                Err(ExecError::Venue(VenueError::Rejected(msg)))
            }
            Err(err @ (VenueError::Timeout(_) | VenueError::Transport(_))) => {
                Err(ExecError::Venue(err))
            }
        }
    }

    fn finalize_queried_ack(
        &mut self,
        leg: &LegSpec<'_>,
        client_order_id: &str,
        ack: OrderAck,
    ) -> Result<Option<OrderAck>, ExecError> {
        let status = match ack.status {
            OrderStatus::Accepted => return Ok(Some(ack)),
            OrderStatus::Filled => IntentStatus::Filled,
            OrderStatus::Cancelled => IntentStatus::Cancelled,
            OrderStatus::Rejected => IntentStatus::Rejected,
        };
        let defer = !leg.reduce_only
            && leg.stop_loss.is_some()
            && (status == IntentStatus::Filled
                || (status == IntentStatus::Cancelled && ack.filled_qty > QTY_EPS));
        if !defer {
            self.record_half_fill(
                client_order_id,
                leg.symbol,
                leg.reduce_only,
                leg.pre_order_qty,
                leg.side,
                ack.filled_qty,
            )?;
            self.wal.mark_terminal_with_filled(
                client_order_id,
                status,
                Some(ack.venue_order_id.clone()),
                (ack.filled_qty > QTY_EPS).then_some(ack.filled_qty),
                leg.now_secs,
            )?;
        }
        Ok(Some(ack))
    }

    async fn place_and_verify_stop_loss(
        &mut self,
        rebalance_id: &str,
        symbol: &str,
        signed_position_qty: f64,
        hint: StopLossHint,
        cancel_existing_orders: bool,
        now_secs: i64,
    ) -> Result<(), ExecError> {
        let stop_side = side_for_delta(-signed_position_qty);
        let qty = signed_position_qty.abs();
        let stop_matches = |sl: &crate::venue::StopLossOrderAck| {
            let price_diff_bps = ((sl.trigger_price - hint.trigger_mark_price).abs()
                / hint.trigger_mark_price)
                * 10_000.0;
            sl.symbol == symbol
                && sl.trigger_type == StopTriggerType::MarkPrice
                && sl.reduce_only
                && sl.side == stop_side
                && sl.quantity + 1e-9 >= qty
                && price_diff_bps <= self.config.stop_price_tolerance_bps
        };

        // Reuse an already-verified adequate MarkPrice stop instead of cancelling & recreating
        // the same client_order_id on idempotent retries, while retiring any superseded stops.
        if let Ok(existing_stops) = self.venue.fetch_open_stop_losses(symbol).await
            && let Some(active) = existing_stops.iter().find(|sl| stop_matches(sl))
        {
            self.retire_superseded_stops(symbol, &existing_stops, &active.venue_order_id)
                .await?;
            return Ok(());
        }

        let sl_req = StopLossOrderRequest {
            client_order_id: format!(
                "sl-{rebalance_id}-{symbol}-{}-{}",
                (qty * 1_000_000.0).round() as u64,
                (hint.trigger_mark_price * 1_000_000.0).round() as u64
            ),
            symbol: symbol.to_string(),
            side: stop_side,
            quantity: qty,
            trigger_price: hint.trigger_mark_price,
            trigger_type: StopTriggerType::MarkPrice,
            reduce_only: true,
        };

        // Place and readback-verify the new versioned MarkPrice stop BEFORE selectively retiring
        // obsolete stops, eliminating any crash window where the position would be unprotected.
        let _ = cancel_existing_orders;
        if let Err(e) = self.venue.place_stop_loss(&sl_req).await {
            return Err(self.mark_unprotected(symbol, format!("place stop: {e}"), now_secs));
        }
        let open_stops = match self.venue.fetch_open_stop_losses(symbol).await {
            Err(e) => {
                return Err(self.mark_unprotected(symbol, format!("readback: {e}"), now_secs));
            }
            Ok(stops) => stops,
        };

        let Some(verified) = open_stops.iter().find(|sl| stop_matches(sl)) else {
            let reason = format!(
                "MarkPrice stop-loss readback missing or mismatched (expected trigger={}, qty={}, found {} stops)",
                hint.trigger_mark_price,
                qty,
                open_stops.len()
            );
            return Err(self.mark_unprotected(symbol, reason, now_secs));
        };
        self.retire_superseded_stops(symbol, &open_stops, &verified.venue_order_id)
            .await?;
        Ok(())
    }

    async fn retire_superseded_stops(
        &self,
        symbol: &str,
        open_stops: &[crate::venue::StopLossOrderAck],
        active_venue_order_id: &str,
    ) -> Result<(), ExecError> {
        let path = self.config.state_dir.join("pending_stop_cancels.json");
        let mut queue = load_pending_stop_cancels(&path)?;
        let before = queue.len();
        queue.retain(|(s, vid)| !(s == symbol && vid == active_venue_order_id));
        if queue.len() != before {
            // Persist active-stop removal BEFORE issuing any superseded-stop cancellations.
            atomic_write_json(&path, &queue, "stopcancels.tmp")?;
        }
        let mut changed = false;
        for old in open_stops {
            if old.venue_order_id == active_venue_order_id {
                continue;
            }
            if self
                .venue
                .cancel_stop_loss(symbol, &old.venue_order_id)
                .await
                .is_err()
            {
                let item = (symbol.to_string(), old.venue_order_id.clone());
                if !queue.contains(&item) {
                    queue.push(item);
                    changed = true;
                }
            }
        }
        if changed {
            atomic_write_json(&path, &queue, "stopcancels.tmp")?;
        }
        Ok(())
    }

    async fn flush_pending_stop_cancels(&self) -> Result<(), ExecError> {
        let path = self.config.state_dir.join("pending_stop_cancels.json");
        let queue = load_pending_stop_cancels(&path)?;
        if queue.is_empty() {
            return Ok(());
        }
        let mut remaining = Vec::new();
        for (sym, vid) in queue {
            if self.venue.cancel_stop_loss(&sym, &vid).await.is_err() {
                remaining.push((sym, vid));
            }
        }
        atomic_write_json(&path, &remaining, "stopcancels.tmp")
    }

    async fn check_local_hard_kill_only(&mut self, now_secs: i64) -> Result<bool, ExecError> {
        let snap = self.venue.fetch_account_snapshot().await?;
        let nav_update = self
            .nav_breaker
            .update_equity(snap.total_equity, now_secs)?;
        if matches!(nav_update.state, CircuitBreakerState::Half { .. }) {
            let baseline = self.account_gross_notional(&snap, None);
            let base_pos = account_abs_positions(&snap);
            self.nav_breaker.record_half_baseline(baseline, base_pos);
        }
        self.nav_breaker
            .persist(&self.config.state_dir.join("nav_state.json"))?;
        if nav_update.transitioned_to_hard_kill
            || matches!(nav_update.state, CircuitBreakerState::HardKill { .. })
        {
            self.set_and_persist_runtime_state(ExecRuntimeState::HardKilled {
                drawdown: nav_update.drawdown,
            })?;
            let _ = self
                .flatten_all_positions(
                    &format!("hard-kill-halted-{now_secs}"),
                    OrderLegKind::HardKillFlatten,
                    now_secs,
                )
                .await?;
            self.emit_alert(
                AlertSeverity::Critical,
                "UNIT_NAV_HARD_KILL",
                format!(
                    "Unit NAV drawdown {:.2}% triggered local HARD_KILL while HALT_NEW",
                    nav_update.drawdown * 100.0
                ),
                now_secs,
            );
            return Ok(true);
        }
        Ok(false)
    }

    fn mark_unprotected(&mut self, symbol: &str, reason: String, now_secs: i64) -> ExecError {
        if !matches!(
            self.runtime_state,
            ExecRuntimeState::HaltedNew { .. }
                | ExecRuntimeState::Flattening { .. }
                | ExecRuntimeState::Flattened { .. }
                | ExecRuntimeState::HardKilled { .. }
        ) {
            let _ = self.set_and_persist_runtime_state(ExecRuntimeState::Unprotected {
                symbol: symbol.to_string(),
                reason: reason.clone(),
            });
        }
        self.emit_alert(
            AlertSeverity::Critical,
            "UNPROTECTED_POSITION",
            format!("{symbol}: {reason}"),
            now_secs,
        );
        ExecError::UnprotectedPosition {
            symbol: symbol.to_string(),
            reason,
        }
    }

    fn set_and_persist_runtime_state(&mut self, state: ExecRuntimeState) -> Result<(), ExecError> {
        self.runtime_state = state;
        save_runtime_state(
            &self.config.state_dir.join("runtime_state.json"),
            &self.runtime_state,
        )
    }

    fn account_gross_notional(
        &self,
        snap: &AccountSnapshot,
        mark_prices: Option<&BTreeMap<String, f64>>,
    ) -> f64 {
        let abs_pos = account_abs_positions(snap);
        self.positions_gross_notional(&abs_pos, snap, mark_prices)
    }

    fn positions_gross_notional(
        &self,
        abs_positions: &BTreeMap<String, f64>,
        snap: &AccountSnapshot,
        mark_prices: Option<&BTreeMap<String, f64>>,
    ) -> f64 {
        abs_positions
            .iter()
            .map(|(sym, &abs_qty)| {
                let cs = self
                    .config
                    .instrument_mappings
                    .values()
                    .find(|m| m.venue_symbol == *sym)
                    .map_or(1.0, |m| m.contract_size);
                let mp = mark_prices
                    .and_then(|m| m.get(sym).copied())
                    .or_else(|| snap.positions.get(sym).map(|p| p.mark_price))
                    .unwrap_or(0.0);
                abs_qty * mp * cs
            })
            .sum()
    }

    fn pending_flattens_path(&self) -> PathBuf {
        self.config.state_dir.join("pending_flattens.json")
    }

    fn enqueue_pending_flatten(&self, op: PendingFlattenOp) -> Result<(), ExecError> {
        let path = self.pending_flattens_path();
        let mut list = load_pending_flattens(&path)?;
        if !list.iter().any(|x| x.nonce == op.nonce) {
            list.push(op);
            atomic_write_json(&path, &list, "flattens.tmp")?;
        }
        Ok(())
    }

    async fn complete_pending_flattens(
        &mut self,
        now_secs: i64,
    ) -> Result<Vec<KillOrderAck>, ExecError> {
        let path = self.pending_flattens_path();
        let mut ops = load_pending_flattens(&path)?;
        if ops.is_empty()
            && let ExecRuntimeState::Flattening { nonce, reason } = self.runtime_state.clone()
        {
            ops.push(PendingFlattenOp { nonce, reason });
        }
        if ops.is_empty() {
            return Ok(Vec::new());
        }
        let latest = ops[ops.len() - 1].clone();
        if let Some(max_nonce) = ops.iter().map(|o| o.nonce).max()
            && max_nonce > self.nonce_store.last_executed_nonce()
        {
            self.nonce_store.advance(max_nonce)?;
        }
        let (syms, cancelled) = self
            .flatten_all_positions(
                &format!("kill-order-{}-{now_secs}", latest.nonce),
                OrderLegKind::Flatten,
                now_secs,
            )
            .await?;
        let mut acks = Vec::with_capacity(ops.len());
        for op in &ops {
            let ack = KillOrderAck {
                status: KillOrderAck::STATUS_ACKED_BY_EXEC.to_string(),
                nonce: op.nonce,
                action: KillAction::Flatten,
                acked_at_secs: now_secs,
                flattened_symbols: syms.clone(),
                cancelled_orders: cancelled,
            };
            self.enqueue_pending_ack(&ack)?;
            acks.push(ack);
        }
        atomic_write_json(&path, &Vec::<PendingFlattenOp>::new(), "flattens.tmp")?;
        if !matches!(self.runtime_state, ExecRuntimeState::HardKilled { .. }) {
            self.set_and_persist_runtime_state(ExecRuntimeState::Flattened {
                nonce: latest.nonce,
                reason: latest.reason,
            })?;
        }
        let _ = self.flush_pending_acks().await;
        Ok(acks)
    }

    fn enqueue_deferred_halt_ack(&self, ack: &KillOrderAck) -> Result<(), ExecError> {
        let path = self.config.state_dir.join("deferred_halt_acks.json");
        let mut list = load_pending_acks(&path)?;
        if !list.iter().any(|a| a.nonce == ack.nonce) {
            list.push(ack.clone());
            save_pending_acks(&path, &list)?;
        }
        Ok(())
    }

    fn pending_acks_path(&self) -> PathBuf {
        self.config.state_dir.join("pending_acks.json")
    }

    fn enqueue_pending_ack(&self, ack: &KillOrderAck) -> Result<(), ExecError> {
        let path = self.pending_acks_path();
        let mut list = load_pending_acks(&path)?;
        if !list.iter().any(|a| a.nonce == ack.nonce) {
            list.push(ack.clone());
            save_pending_acks(&path, &list)?;
        }
        Ok(())
    }

    /// Retries publishing any durable pending `ACKED_BY_EXEC` receipts to object storage.
    pub async fn flush_pending_acks(&self) -> Result<usize, ExecError> {
        let path = self.pending_acks_path();
        let list = load_pending_acks(&path)?;
        if list.is_empty() {
            return Ok(0);
        }
        let (mut remaining, mut published, mut first_err) = (Vec::new(), 0usize, None);
        for ack in list {
            let key = format!(
                "{}kill-ack-{}.json",
                self.config.mailbox_prefixes.telemetry_prefix, ack.nonce
            );
            match self
                .mailbox
                .put_bytes(&key, serde_json::to_vec(&ack)?)
                .await
            {
                Ok(()) => published += 1,
                Err(e) => {
                    first_err.get_or_insert(e);
                    remaining.push(ack);
                }
            }
        }
        save_pending_acks(&path, &remaining)?;
        if let Some(err) = first_err {
            return Err(err);
        }
        Ok(published)
    }

    async fn flatten_all_positions(
        &mut self,
        rebalance_id: &str,
        leg_kind: OrderLegKind,
        now_secs: i64,
    ) -> Result<(Vec<String>, usize), ExecError> {
        let cancelled = self.venue.cancel_all_open_orders(None).await?;
        let snap = self.venue.fetch_account_snapshot().await?;
        let mut flattened = Vec::new();

        for (symbol, pos) in snap.positions {
            if pos.quantity.abs() <= QTY_EPS {
                continue;
            }
            let side = side_for_delta(-pos.quantity);
            let lots = ((pos.quantity.abs() * 1_000_000.0).round() as u64).max(1);
            if let Some(ack) = self
                .submit_leg_with_wal(LegSpec {
                    rebalance_id,
                    symbol: &symbol,
                    leg_kind,
                    side,
                    lots,
                    quantity: pos.quantity.abs(),
                    pre_order_qty: Some(pos.quantity),
                    order_type: OrderType::Market,
                    reduce_only: true,
                    stop_loss: None,
                    limit_price: Some(pos.mark_price),
                    now_secs,
                })
                .await?
                && ack.status != OrderStatus::Filled
            {
                return Err(ExecError::Venue(VenueError::Transport(format!(
                    "flatten order for {symbol} not confirmed filled: {:?}",
                    ack.status
                ))));
            }
            flattened.push(symbol);
        }
        // Reconcile any unsettled opening WAL intents after cancelling & flattening so a
        // visibility-lagged remote opening fill cannot be silently dropped as "flat".
        let _ = self.reconcile_pending_wal_detailed(now_secs).await?;
        let unsettled_openings: Vec<String> = self
            .wal
            .pending_intents()
            .into_iter()
            .filter(|i| !i.reduce_only)
            .map(|i| i.client_order_id)
            .collect();
        if !unsettled_openings.is_empty() {
            return Err(ExecError::Venue(VenueError::Transport(format!(
                "flatten deferred; unsettled opening WAL intents remain: {unsettled_openings:?}"
            ))));
        }
        let post = self.venue.fetch_account_snapshot().await?;
        let residual: Vec<String> = post
            .positions
            .into_iter()
            .filter(|(_, p)| p.quantity.abs() > QTY_EPS)
            .map(|(s, _)| s)
            .collect();
        if !residual.is_empty() {
            return Err(ExecError::Venue(VenueError::Transport(format!(
                "flatten incomplete; residual open positions: {residual:?}"
            ))));
        }
        Ok((flattened, cancelled))
    }
}

fn account_abs_positions(snap: &AccountSnapshot) -> BTreeMap<String, f64> {
    snap.positions
        .iter()
        .filter(|(_, p)| p.quantity.abs() > QTY_EPS)
        .map(|(s, p)| (s.clone(), p.quantity.abs()))
        .collect()
}

fn load_runtime_state(path: &Path) -> Result<Option<ExecRuntimeState>, ExecError> {
    if !path.exists() {
        return Ok(None);
    }
    Ok(Some(serde_json::from_str(&fs::read_to_string(path)?)?))
}

fn save_runtime_state(path: &Path, state: &ExecRuntimeState) -> Result<(), ExecError> {
    atomic_write_json(path, state, "state.tmp")
}

fn load_pending_stop_cancels(path: &Path) -> Result<Vec<(String, String)>, ExecError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
}

fn load_pending_flattens(path: &Path) -> Result<Vec<PendingFlattenOp>, ExecError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
}

fn load_pending_acks(path: &Path) -> Result<Vec<KillOrderAck>, ExecError> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    Ok(serde_json::from_str(&fs::read_to_string(path)?)?)
}

fn save_pending_acks(path: &Path, acks: &[KillOrderAck]) -> Result<(), ExecError> {
    atomic_write_json(path, &acks, "acks.tmp")
}

fn side_for_delta(delta: f64) -> OrderSide {
    if delta > 0.0 {
        OrderSide::Buy
    } else {
        OrderSide::Sell
    }
}

fn quantize_lots(abs_qty: f64, lot_size: f64) -> u64 {
    if !abs_qty.is_finite() || !lot_size.is_finite() || abs_qty <= 0.0 || lot_size <= 0.0 {
        return 0;
    }
    ((abs_qty + 1e-12) / lot_size).floor().max(0.0) as u64
}
