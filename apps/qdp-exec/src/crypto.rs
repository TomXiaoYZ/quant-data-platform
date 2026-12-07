//! Zero-trust cryptographic verifiers for `qdp-exec`:
//! 1. Risk-increasing [`PromotionPackage`] verified with offline Ed25519 (`ed25519-dalek`) plus
//!    local Gate 2 dual lock (`LIVE_BUILD=true` and maintenance-window dual-lock file).
//! 2. Risk-reducing [`KillOrderEnvelope`] verified with WebAuthn hardware passkey 5-step checks
//!    (monotonic `fsync` nonce, `<= 600s` TTL & expiry, `{HALT_NEW, FLATTEN}` only, real P-256
//!    ES256 or Ed25519 hardware signature with `UV == 1` & `rpIdHash` & `challenge` binding).

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use ed25519_dalek::{
    Signature as EdSignature, Signer as _, SigningKey as EdSigningKey,
    VerifyingKey as EdVerifyingKey,
};
use p256::ecdsa::signature::Verifier as _;
use p256::ecdsa::{
    DerSignature as P256DerSignature, Signature as P256Signature, SigningKey as P256SigningKey,
    VerifyingKey as P256VerifyingKey,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::error::ExecError;
use crate::wal::atomic_write_json;

/// Compile-time `LIVE_BUILD` feature flag (`--features live-build`).
pub const LIVE_BUILD_COMPILED: bool = cfg!(feature = "live-build");

/// Maximum allowed lifetime (`expires_at_secs - issued_at_secs`) of a [`KillOrderPayload`].
pub const MAX_KILL_ORDER_TTL_SECS: i64 = 600;

/// WebAuthn authenticatorData flag bit for User Verified (`UV == 1`).
pub const WEBAUTHN_FLAG_UV: u8 = 0x04;
/// WebAuthn authenticatorData flag bit for User Present (`UP == 1`).
pub const WEBAUTHN_FLAG_UP: u8 = 0x01;

fn is_sha256_hex(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

fn canonicalize_json_value(v: &serde_json::Value) -> serde_json::Value {
    match v {
        serde_json::Value::Object(map) => {
            let mut sorted: Vec<(&String, &serde_json::Value)> = map.iter().collect();
            sorted.sort_by(|a, b| a.0.cmp(b.0));
            let mut out = serde_json::Map::with_capacity(map.len());
            for (k, val) in sorted {
                out.insert(k.clone(), canonicalize_json_value(val));
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(arr) => {
            serde_json::Value::Array(arr.iter().map(canonicalize_json_value).collect())
        }
        other => other.clone(),
    }
}

fn canonical_json_string(v: &serde_json::Value) -> Result<String, ExecError> {
    Ok(serde_json::to_string(&canonicalize_json_value(v))?)
}

/// Canonical risk-increasing promotion payload signed offline by the owner's Ed25519 root key.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionPayload {
    pub package_id: String,
    pub strategy_id: String,
    pub strategy_code_sha256: String,
    pub image_digest: String,
    pub indicator_hashes: Vec<String>,
    pub survivor_verdict_hash: String,
    pub holdout_zero_read_proof_hash: String,
    pub max_leverage: f64,
    pub max_drawdown_limit: f64,
    pub issued_at_secs: i64,
    pub expires_at_secs: i64,
}

/// Signed promotion package delivered via the unidirectional object-storage mailbox.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PromotionPackage {
    pub payload: PromotionPayload,
    pub signature_hex: String,
}

/// Canonical payload inside a local maintenance-window dual-lock file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DualLockPayload {
    pub package_id: String,
    pub approved_by: String,
    pub window_start_secs: i64,
    pub window_end_secs: i64,
}

/// Cryptographically signed local maintenance-window dual-lock file manually placed on the
/// air-gapped execution host. Any tampering with approver, package_id, or window is rejected.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DualLockFile {
    pub payload: DualLockPayload,
    pub signature_hex: String,
}

/// Gate 2 local activation guard configuration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Gate2DualLockConfig {
    /// Local `LIVE_BUILD=true` build/runtime flag (defaults to [`LIVE_BUILD_COMPILED`]).
    pub live_build_enabled: bool,
    /// Path to the manually placed maintenance-window dual-lock JSON file.
    pub lock_file_path: PathBuf,
    /// Trusted offline Ed25519 public key that must sign the [`DualLockFile`] payload.
    pub approver_verifying_key: EdVerifyingKey,
}

/// Domain-separated canonical byte serialization of a [`DualLockPayload`].
pub fn canonical_dual_lock_bytes(payload: &DualLockPayload) -> Result<Vec<u8>, ExecError> {
    let val = serde_json::to_value(payload)?;
    let canon = canonical_json_string(&val)?;
    let mut out = Vec::with_capacity(28 + canon.len());
    out.extend_from_slice(b"qdp-gate2-dual-lock/v1\0");
    out.extend_from_slice(canon.as_bytes());
    Ok(out)
}

/// Signs a [`DualLockPayload`] offline with the trusted approver Ed25519 signing key.
pub fn sign_dual_lock_file(
    payload: DualLockPayload,
    approver_key: &EdSigningKey,
) -> Result<DualLockFile, ExecError> {
    let msg = canonical_dual_lock_bytes(&payload)?;
    let sig = approver_key.sign(&msg);
    Ok(DualLockFile {
        payload,
        signature_hex: hex::encode(sig.to_bytes()),
    })
}

/// Domain-separated canonical byte serialization of a [`PromotionPayload`].
pub fn canonical_promotion_bytes(payload: &PromotionPayload) -> Result<Vec<u8>, ExecError> {
    let val = serde_json::to_value(payload)?;
    let canon = canonical_json_string(&val)?;
    let mut out = Vec::with_capacity(32 + canon.len());
    out.extend_from_slice(b"qdp-promotion-package/v1\0");
    out.extend_from_slice(canon.as_bytes());
    Ok(out)
}

/// Signs a [`PromotionPayload`] offline with an Ed25519 root [`EdSigningKey`].
pub fn sign_promotion_package(
    payload: PromotionPayload,
    signing_key: &EdSigningKey,
) -> Result<PromotionPackage, ExecError> {
    let msg = canonical_promotion_bytes(&payload)?;
    let sig = signing_key.sign(&msg);
    Ok(PromotionPackage {
        payload,
        signature_hex: hex::encode(sig.to_bytes()),
    })
}

fn parse_sha256(s: &str, name: &str) -> Result<(), ExecError> {
    if is_sha256_hex(s) {
        Ok(())
    } else {
        Err(ExecError::InvalidInput(format!(
            "{name} must be 64-char hex SHA-256"
        )))
    }
}

/// Verifies a [`PromotionPackage`] against the offline Ed25519 root public key and validates all
/// mandatory promotion invariants.
pub fn verify_promotion_package(
    pkg: &PromotionPackage,
    root_verifying_key: &EdVerifyingKey,
    now_secs: i64,
) -> Result<(), ExecError> {
    let p = &pkg.payload;
    if p.package_id.trim().is_empty()
        || p.strategy_id.trim().is_empty()
        || p.image_digest.trim().is_empty()
    {
        return Err(ExecError::InvalidInput(
            "package_id/strategy_id/image_digest empty".into(),
        ));
    }
    parse_sha256(&p.strategy_code_sha256, "strategy_code_sha256")?;
    parse_sha256(&p.survivor_verdict_hash, "survivor_verdict_hash")?;
    parse_sha256(
        &p.holdout_zero_read_proof_hash,
        "holdout_zero_read_proof_hash",
    )?;
    if p.indicator_hashes.is_empty() || !p.indicator_hashes.iter().all(|h| is_sha256_hex(h)) {
        return Err(ExecError::InvalidInput("indicator_hashes invalid".into()));
    }
    if !p.max_leverage.is_finite() || p.max_leverage <= 0.0 {
        return Err(ExecError::InvalidInput(
            "max_leverage must be finite and > 0".into(),
        ));
    }
    if !p.max_drawdown_limit.is_finite()
        || p.max_drawdown_limit <= 0.0
        || p.max_drawdown_limit >= 1.0
    {
        return Err(ExecError::InvalidInput(
            "max_drawdown_limit must be in (0, 1)".into(),
        ));
    }
    if p.expires_at_secs < p.issued_at_secs
        || now_secs < p.issued_at_secs
        || now_secs > p.expires_at_secs
    {
        return Err(ExecError::SignatureInvalid(
            "promotion package outside [issued_at_secs..=expires_at_secs] validity window".into(),
        ));
    }
    let sig_bytes: [u8; 64] = hex::decode(pkg.signature_hex.trim())
        .map_err(|_| ExecError::SignatureInvalid("invalid promotion signature hex".into()))?
        .try_into()
        .map_err(|_| ExecError::SignatureInvalid("promotion signature must be 64 bytes".into()))?;
    let sig = EdSignature::from_bytes(&sig_bytes);
    let msg = canonical_promotion_bytes(p)?;
    root_verifying_key
        .verify_strict(&msg, &sig)
        .map_err(|e| ExecError::SignatureInvalid(format!("ed25519 verify_strict failed: {e}")))
}

/// Verifies local Gate 2 dual lock (`LIVE_BUILD=true` + cryptographically signed
/// maintenance-window dual-lock file).
pub fn verify_gate2_dual_lock(
    cfg: &Gate2DualLockConfig,
    package_id: &str,
    now_secs: i64,
) -> Result<DualLockFile, ExecError> {
    if !LIVE_BUILD_COMPILED {
        return Err(ExecError::Gate2Locked(
            "binary compiled without `live-build` Cargo feature".into(),
        ));
    }
    if !cfg.live_build_enabled {
        return Err(ExecError::Gate2Locked(
            "LIVE_BUILD flag is not enabled".into(),
        ));
    }
    if !cfg.lock_file_path.exists() {
        return Err(ExecError::Gate2Locked(format!(
            "dual-lock file missing at {}",
            cfg.lock_file_path.display()
        )));
    }
    let raw = fs::read_to_string(&cfg.lock_file_path)
        .map_err(|e| ExecError::Gate2Locked(format!("cannot read dual-lock file: {e}")))?;
    let lock: DualLockFile = serde_json::from_str(&raw)
        .map_err(|e| ExecError::Gate2Locked(format!("corrupt dual-lock file: {e}")))?;
    let p = &lock.payload;
    if p.approved_by.trim().is_empty() {
        return Err(ExecError::Gate2Locked("dual-lock approved_by empty".into()));
    }
    if p.package_id != package_id {
        return Err(ExecError::Gate2Locked(format!(
            "dual-lock package_id `{}` does not match `{package_id}`",
            p.package_id
        )));
    }
    if p.window_end_secs < p.window_start_secs
        || now_secs < p.window_start_secs
        || now_secs > p.window_end_secs
    {
        return Err(ExecError::Gate2Locked(format!(
            "now {now_secs} outside maintenance window [{}..={}]",
            p.window_start_secs, p.window_end_secs
        )));
    }
    let sig_bytes: [u8; 64] = hex::decode(lock.signature_hex.trim())
        .map_err(|_| ExecError::Gate2Locked("invalid dual-lock signature hex".into()))?
        .try_into()
        .map_err(|_| ExecError::Gate2Locked("dual-lock signature must be 64 bytes".into()))?;
    let sig = EdSignature::from_bytes(&sig_bytes);
    let msg = canonical_dual_lock_bytes(p)?;
    cfg.approver_verifying_key
        .verify_strict(&msg, &sig)
        .map_err(|e| ExecError::Gate2Locked(format!("dual-lock signature invalid: {e}")))?;
    Ok(lock)
}

/// Strictly risk-reducing kill actions. No risk-increasing or resume variant exists in the protocol.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum KillAction {
    HaltNew,
    Flatten,
}

/// Canonical kill order payload bound into `clientDataJSON.challenge`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KillOrderPayload {
    pub nonce: u64,
    pub issued_at_secs: i64,
    pub expires_at_secs: i64,
    pub action: KillAction,
    pub reason: String,
}

/// WebAuthn hardware passkey assertion carried alongside a [`KillOrderPayload`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebAuthnAssertion {
    pub credential_id: String,
    pub authenticator_data_b64url: String,
    pub client_data_json_b64url: String,
    pub signature_b64url: String,
}

/// Complete kill order message polled from the unidirectional mailbox.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KillOrderEnvelope {
    pub payload: KillOrderPayload,
    pub assertion: WebAuthnAssertion,
}

/// Pre-provisioned hardware passkey public key trusted locally by `qdp-exec`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "alg", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HardwareCredentialPublicKey {
    /// NIST P-256 (WebAuthn COSE alg `-7` / ES256), SEC1 encoded public key hex.
    Es256P256 { sec1_hex: String },
    /// Ed25519 (WebAuthn COSE alg `-8` / EdDSA), 32-byte public key hex.
    Ed25519 { verifying_key_hex: String },
}

/// Local WebAuthn verifier configuration (relying party ID, optional origin, trusted passkeys).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebAuthnVerifierConfig {
    pub rp_id: String,
    pub expected_origin: Option<String>,
    pub trusted_credentials: BTreeMap<String, HardwareCredentialPublicKey>,
}

#[derive(Debug, Deserialize)]
struct ClientDataJson {
    #[serde(rename = "type")]
    kind: String,
    challenge: String,
    origin: String,
}

/// Domain-separated canonical byte serialization of a [`KillOrderPayload`].
pub fn canonical_kill_order_bytes(payload: &KillOrderPayload) -> Result<Vec<u8>, ExecError> {
    let val = serde_json::to_value(payload)?;
    let canon = canonical_json_string(&val)?;
    let mut out = Vec::with_capacity(28 + canon.len());
    out.extend_from_slice(b"qdp-kill-order/v1\0");
    out.extend_from_slice(canon.as_bytes());
    Ok(out)
}

/// Computes the expected base64url (no padding) WebAuthn `challenge` for a [`KillOrderPayload`].
pub fn kill_order_challenge_b64url(payload: &KillOrderPayload) -> Result<String, ExecError> {
    let digest = Sha256::digest(canonical_kill_order_bytes(payload)?);
    Ok(URL_SAFE_NO_PAD.encode(digest))
}

/// Runs steps 1–4 of the 5-step WebAuthn `KillOrder` verification protocol (fail-closed).
/// Step 5 (execute `HALT_NEW`/`FLATTEN`, persist monotonic nonce, emit `ACKED_BY_EXEC`) is
/// performed atomically by the execution engine upon `Ok(())`.
pub fn verify_kill_order(
    envelope: &KillOrderEnvelope,
    last_executed_nonce: u64,
    now_secs: i64,
    verifier_cfg: &WebAuthnVerifierConfig,
) -> Result<(), ExecError> {
    let p = &envelope.payload;

    // Step 1: Strictly monotonic anti-replay nonce.
    if p.nonce <= last_executed_nonce {
        return Err(ExecError::ReplayDetected {
            nonce: p.nonce,
            last_executed_nonce,
        });
    }

    // Step 2: Enforce issued_at <= now <= expires_at and <= 600s TTL bound.
    let ttl_secs = p.expires_at_secs.saturating_sub(p.issued_at_secs);
    if p.expires_at_secs < p.issued_at_secs || ttl_secs > MAX_KILL_ORDER_TTL_SECS {
        return Err(ExecError::KillOrderTtlExceeded {
            ttl_secs,
            max_ttl_secs: MAX_KILL_ORDER_TTL_SECS,
        });
    }
    if now_secs < p.issued_at_secs {
        return Err(ExecError::InvalidInput(format!(
            "kill order not yet valid: now {now_secs} < issued_at {}",
            p.issued_at_secs
        )));
    }
    if now_secs > p.expires_at_secs {
        return Err(ExecError::KillOrderExpired {
            now_secs,
            expires_at_secs: p.expires_at_secs,
        });
    }

    // Step 3: Action restricted to {HALT_NEW, FLATTEN} (enforced statically & at deserialization).
    match p.action {
        KillAction::HaltNew | KillAction::Flatten => {}
    }

    // Step 4: Cryptographic WebAuthn assertion verification (UV==1, rpIdHash, challenge, signature).
    let a = &envelope.assertion;
    let cred = verifier_cfg
        .trusted_credentials
        .get(&a.credential_id)
        .ok_or_else(|| {
            ExecError::WebAuthnInvalid(format!("untrusted credential_id `{}`", a.credential_id))
        })?;

    let auth_data = URL_SAFE_NO_PAD
        .decode(a.authenticator_data_b64url.trim())
        .map_err(|e| ExecError::WebAuthnInvalid(format!("bad authenticatorData b64url: {e}")))?;
    if auth_data.len() < 37 {
        return Err(ExecError::WebAuthnInvalid(
            "authenticatorData shorter than 37 bytes".into(),
        ));
    }

    let expected_rp_hash = Sha256::digest(verifier_cfg.rp_id.as_bytes());
    if auth_data[..32] != expected_rp_hash[..] {
        return Err(ExecError::WebAuthnInvalid(
            "authenticatorData rpIdHash mismatch".into(),
        ));
    }

    let flags = auth_data[32];
    if (flags & WEBAUTHN_FLAG_UV) == 0 {
        return Err(ExecError::WebAuthnInvalid(
            "authenticatorData UserVerified (UV) flag is not set".into(),
        ));
    }

    let client_data_raw = URL_SAFE_NO_PAD
        .decode(a.client_data_json_b64url.trim())
        .map_err(|e| ExecError::WebAuthnInvalid(format!("bad clientDataJSON b64url: {e}")))?;
    let client_data: ClientDataJson = serde_json::from_slice(&client_data_raw)
        .map_err(|e| ExecError::WebAuthnInvalid(format!("invalid clientDataJSON: {e}")))?;

    if client_data.kind != "webauthn.get" {
        return Err(ExecError::WebAuthnInvalid(format!(
            "unexpected clientDataJSON.type `{}`",
            client_data.kind
        )));
    }
    if let Some(expected_origin) = &verifier_cfg.expected_origin
        && client_data.origin != *expected_origin
    {
        return Err(ExecError::WebAuthnInvalid(format!(
            "clientDataJSON.origin `{}` != expected `{expected_origin}`",
            client_data.origin
        )));
    }

    let expected_challenge = kill_order_challenge_b64url(p)?;
    if client_data.challenge != expected_challenge {
        return Err(ExecError::WebAuthnInvalid(
            "clientDataJSON.challenge does not match SHA256(canonical_kill_payload)".into(),
        ));
    }

    let sig_bytes = URL_SAFE_NO_PAD
        .decode(a.signature_b64url.trim())
        .map_err(|e| ExecError::WebAuthnInvalid(format!("bad signature b64url: {e}")))?;

    let client_data_hash = Sha256::digest(&client_data_raw);
    let mut signed_data = Vec::with_capacity(auth_data.len() + 32);
    signed_data.extend_from_slice(&auth_data);
    signed_data.extend_from_slice(&client_data_hash);

    match cred {
        HardwareCredentialPublicKey::Es256P256 { sec1_hex } => {
            let pk_bytes = hex::decode(sec1_hex.trim())
                .map_err(|e| ExecError::WebAuthnInvalid(format!("bad P-256 pubkey hex: {e}")))?;
            let vk = P256VerifyingKey::from_sec1_bytes(&pk_bytes)
                .map_err(|e| ExecError::WebAuthnInvalid(format!("invalid P-256 pubkey: {e}")))?;
            if let Ok(der_sig) = P256DerSignature::from_bytes(&sig_bytes) {
                vk.verify(&signed_data, &der_sig).map_err(|e| {
                    ExecError::SignatureInvalid(format!("P-256 ES256 DER verify failed: {e}"))
                })?;
            } else {
                let raw_sig = P256Signature::from_slice(&sig_bytes).map_err(|e| {
                    ExecError::SignatureInvalid(format!("invalid P-256 signature bytes: {e}"))
                })?;
                vk.verify(&signed_data, &raw_sig).map_err(|e| {
                    ExecError::SignatureInvalid(format!("P-256 ES256 verify failed: {e}"))
                })?;
            }
        }
        HardwareCredentialPublicKey::Ed25519 { verifying_key_hex } => {
            let pk_bytes: [u8; 32] = hex::decode(verifying_key_hex.trim())
                .map_err(|e| ExecError::WebAuthnInvalid(format!("bad Ed25519 pubkey hex: {e}")))?
                .try_into()
                .map_err(|_| {
                    ExecError::WebAuthnInvalid("Ed25519 pubkey must be 32 bytes".into())
                })?;
            let vk = EdVerifyingKey::from_bytes(&pk_bytes)
                .map_err(|e| ExecError::WebAuthnInvalid(format!("invalid Ed25519 pubkey: {e}")))?;
            let sig_arr: [u8; 64] = sig_bytes.try_into().map_err(|_| {
                ExecError::SignatureInvalid("Ed25519 signature must be 64 bytes".into())
            })?;
            let sig = EdSignature::from_bytes(&sig_arr);
            vk.verify_strict(&signed_data, &sig).map_err(|e| {
                ExecError::SignatureInvalid(format!("Ed25519 WebAuthn verify_strict failed: {e}"))
            })?;
        }
    }

    Ok(())
}

struct WebAuthnSignedBytes {
    auth_data: Vec<u8>,
    client_data_raw: Vec<u8>,
    signed_data: Vec<u8>,
}

fn envelope_from_sig(
    payload: KillOrderPayload,
    credential_id: impl Into<String>,
    parts: WebAuthnSignedBytes,
    sig_bytes: &[u8],
) -> KillOrderEnvelope {
    KillOrderEnvelope {
        payload,
        assertion: WebAuthnAssertion {
            credential_id: credential_id.into(),
            authenticator_data_b64url: URL_SAFE_NO_PAD.encode(parts.auth_data),
            client_data_json_b64url: URL_SAFE_NO_PAD.encode(parts.client_data_raw),
            signature_b64url: URL_SAFE_NO_PAD.encode(sig_bytes),
        },
    }
}

/// Builds a real WebAuthn P-256 (ES256) signed [`KillOrderEnvelope`].
pub fn sign_kill_order_p256(
    payload: KillOrderPayload,
    credential_id: impl Into<String>,
    rp_id: &str,
    origin: &str,
    flags: u8,
    sign_count: u32,
    signing_key: &P256SigningKey,
) -> Result<KillOrderEnvelope, ExecError> {
    let parts = build_webauthn_signed_data(&payload, rp_id, origin, flags, sign_count)?;
    let sig: P256DerSignature = signing_key.sign(&parts.signed_data);
    Ok(envelope_from_sig(
        payload,
        credential_id,
        parts,
        sig.as_bytes(),
    ))
}

/// Builds a real WebAuthn Ed25519 signed [`KillOrderEnvelope`].
pub fn sign_kill_order_ed25519(
    payload: KillOrderPayload,
    credential_id: impl Into<String>,
    rp_id: &str,
    origin: &str,
    flags: u8,
    sign_count: u32,
    signing_key: &EdSigningKey,
) -> Result<KillOrderEnvelope, ExecError> {
    let parts = build_webauthn_signed_data(&payload, rp_id, origin, flags, sign_count)?;
    let sig = signing_key.sign(&parts.signed_data);
    Ok(envelope_from_sig(
        payload,
        credential_id,
        parts,
        &sig.to_bytes(),
    ))
}

fn build_webauthn_signed_data(
    payload: &KillOrderPayload,
    rp_id: &str,
    origin: &str,
    flags: u8,
    sign_count: u32,
) -> Result<WebAuthnSignedBytes, ExecError> {
    let mut auth_data = Vec::with_capacity(37);
    auth_data.extend_from_slice(&Sha256::digest(rp_id.as_bytes()));
    auth_data.push(flags);
    auth_data.extend_from_slice(&sign_count.to_be_bytes());

    let challenge = kill_order_challenge_b64url(payload)?;
    let client_data_raw = serde_json::to_vec(&serde_json::json!({
        "type": "webauthn.get",
        "challenge": challenge,
        "origin": origin,
    }))?;
    let client_data_hash = Sha256::digest(&client_data_raw);

    let mut signed_data = Vec::with_capacity(auth_data.len() + 32);
    signed_data.extend_from_slice(&auth_data);
    signed_data.extend_from_slice(&client_data_hash);
    Ok(WebAuthnSignedBytes {
        auth_data,
        client_data_raw,
        signed_data,
    })
}

#[derive(Debug, Serialize, Deserialize)]
struct PersistedNonceState {
    last_executed_nonce: u64,
}

/// Durable `fsync`-backed monotonic anti-replay nonce store (retains only the latest value).
#[derive(Debug)]
pub struct NonceStore {
    path: PathBuf,
    last_executed_nonce: u64,
}

impl NonceStore {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ExecError> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let last_executed_nonce = if path.exists() {
            let raw = fs::read_to_string(&path)?;
            let parsed: PersistedNonceState = serde_json::from_str(&raw)?;
            parsed.last_executed_nonce
        } else {
            0
        };
        Ok(Self {
            path,
            last_executed_nonce,
        })
    }

    pub fn last_executed_nonce(&self) -> u64 {
        self.last_executed_nonce
    }

    /// Atomically persists a strictly higher `nonce` with `fsync` + rename + parent-dir `fsync`.
    pub fn advance(&mut self, nonce: u64) -> Result<(), ExecError> {
        if nonce <= self.last_executed_nonce {
            return Err(ExecError::ReplayDetected {
                nonce,
                last_executed_nonce: self.last_executed_nonce,
            });
        }
        atomic_write_json(
            &self.path,
            &PersistedNonceState {
                last_executed_nonce: nonce,
            },
            "nonce.tmp",
        )?;
        self.last_executed_nonce = nonce;
        Ok(())
    }
}
