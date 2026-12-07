//! Zero-trust air-gapped live execution kernel (`apps/qdp-exec`):
//! - Zero inbound TCP/UDP network ports; unidirectional object-storage mailbox polling.
//! - Offline Ed25519 `PromotionPackage` verification + Gate 2 local dual lock (`LIVE_BUILD` &
//!   maintenance-window dual-lock file).
//! - WebAuthn hardware passkey 5-step `KillOrder` verification (P-256 ES256 & Ed25519) with
//!   `fsync` monotonic anti-replay nonce and `ACKED_BY_EXEC` telemetry receipt.
//! - Eight runtime execution guards including `fsync` Intent WAL, two-step flips, `MarkPrice`
//!   stop-loss readback verification, cash-flow-immune Unit NAV (`-25% HALF` / `-35% HARD_KILL`),
//!   idle margin yield conversion gate, and 3s zero-retry non-blocking bypass alerts.

pub mod alert;
pub mod crypto;
pub mod engine;
pub mod error;
pub mod mailbox;
pub mod nav;
pub mod venue;
pub mod wal;

pub use alert::{
    AlertDispatchStats, AlertEvent, AlertSeverity, BypassAlertDispatcher, BypassAlertSink,
    DEFAULT_BYPASS_ALERT_TIMEOUT, NoopAlertSink,
};
pub use crypto::{
    DualLockFile, DualLockPayload, Gate2DualLockConfig, HardwareCredentialPublicKey, KillAction,
    KillOrderEnvelope, KillOrderPayload, LIVE_BUILD_COMPILED, MAX_KILL_ORDER_TTL_SECS, NonceStore,
    PromotionPackage, PromotionPayload, WEBAUTHN_FLAG_UP, WEBAUTHN_FLAG_UV, WebAuthnAssertion,
    WebAuthnVerifierConfig, canonical_dual_lock_bytes, canonical_kill_order_bytes,
    canonical_promotion_bytes, kill_order_challenge_b64url, sign_dual_lock_file,
    sign_kill_order_ed25519, sign_kill_order_p256, sign_promotion_package, verify_gate2_dual_lock,
    verify_kill_order, verify_promotion_package,
};
pub use engine::{
    ExecConfig, ExecRuntimeState, ExecutionEngine, IdleMarginAction, IdleMarginPolicy,
    MailboxPollReport, RebalanceReport, SubLotSkipped,
};
pub use error::{ExecError, VenueError};
pub use mailbox::{
    FsMailboxStore, InMemoryMailboxStore, KillOrderAck, MailboxPrefixes, MailboxStore,
};
pub use nav::{CircuitBreakerState, UnitNavCircuitBreaker, UnitNavConfig, UnitNavUpdate};
pub use venue::{
    AccountSnapshot, IdleMarginConversion, IdleMarginDirection, IdleMarginReceipt,
    InstrumentMapping, OrderAck, OrderRequest, OrderSide, OrderStatus, OrderType, StopLossOrderAck,
    StopLossOrderRequest, StopTriggerType, VenueAdapter, VenuePosition,
};
pub use wal::{
    IntentStatus, IntentWal, OrderIntentRecord, OrderLegKind, deterministic_client_order_id,
};
