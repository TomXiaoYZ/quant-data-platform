//! Authoritative SQL-ledger trial judge, zero-leakage signed `ProofBundle`, and offline verifier.

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use qdp_access::{LedgerEntry, ReadReceiptV2, TrialLedger, canonical_json_string, sha256_hex};
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    DsrMetrics, JudgeError as JE, LordPlusPlus, LordSummary, OrthogonalGateConfig,
    OrthogonalGateResult, compute_psr_dsr, evaluate_orthogonal_gate, validate_finite_series,
};

pub const PROOF_BUNDLE_SCHEMA: &str = "qdp-proof-bundle-v1";
const PROOF_BUNDLE_DOMAIN: &[u8] = b"qdp.proof_bundle.v1:";
const FORBIDDEN_LEAK_KEYS: &[&str] = &[
    "strategy_source",
    "source_code",
    "signals",
    "signal_series",
    "positions",
    "pnl_usd",
    "equity_usd",
    "capital_usd",
    "cash_usd",
    "returns_raw",
    "raw_returns",
];

/// Three-state statistical trial verdict aligned with `access_trial_ledger.verdict`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TrialVerdict {
    Survivor,
    RedundantWithIncumbent,
    Rejected,
}

impl TrialVerdict {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Survivor => "SURVIVOR",
            Self::RedundantWithIncumbent => "REDUNDANT_WITH_INCUMBENT",
            Self::Rejected => "REJECTED",
        }
    }
}

/// Signed `ReadReceiptV2` paired with its scan holdout exposure count.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReceiptAttestation {
    pub receipt: ReadReceiptV2,
    pub holdout_rows_exposed: u64,
}

/// Configuration for `TrialJudge`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JudgeConfig {
    pub dsr_threshold: f64,
    pub orthogonal: OrthogonalGateConfig,
}

impl Default for JudgeConfig {
    fn default() -> Self {
        Self {
            dsr_threshold: 0.95,
            orthogonal: OrthogonalGateConfig::default(),
        }
    }
}

/// Input to judge a candidate trial against its hypothesis family and incumbent portfolio.
#[derive(Debug, Clone)]
pub struct CandidateEvaluationInput {
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    pub candidate_returns: Vec<f64>,
    pub family_returns: Vec<Vec<f64>>,
    pub incumbent_returns: Vec<Vec<f64>>,
    pub crisis_mask: Option<Vec<bool>>,
    pub receipts: Vec<ReceiptAttestation>,
    pub allow_holdout_ceremony: bool,
    pub recorded_at: Option<TimestampUs>,
}

/// Zero-leakage, offline-verifiable proof bundle exported after statistical adjudication.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProofBundle {
    pub schema: String,
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    pub allow_holdout_ceremony: bool,
    pub ledger_head_sha256: String,
    pub ledger_tail_sha256: String,
    pub ledger_chain: Vec<LedgerEntry>,
    pub receipts: Vec<ReceiptAttestation>,
    pub gate_verifying_key_hex: String,
    pub judge_verifying_key_hex: String,
    pub stats_summary: DsrMetrics,
    pub lord_summary: LordSummary,
    pub orthogonal_summary: Option<OrthogonalGateResult>,
    pub verdict: TrialVerdict,
    pub judge_signature_hex: String,
}

/// Complete adjudication outcome returned by `TrialJudge::judge_candidate`.
#[derive(Debug, Clone)]
pub struct JudgeOutcome {
    pub verdict: TrialVerdict,
    pub verdict_entry: LedgerEntry,
    pub stats: DsrMetrics,
    pub lord: LordSummary,
    pub orthogonal: Option<OrthogonalGateResult>,
    pub proof_bundle: ProofBundle,
}

/// Statistical overfitting judge bound to the shared `access_trial_ledger` and Ed25519 keys.
pub struct TrialJudge {
    ledger: TrialLedger,
    gate_vk: VerifyingKey,
    judge_signing_key: SigningKey,
    config: JudgeConfig,
    lord: LordPlusPlus,
}

impl TrialJudge {
    pub fn new(
        ledger: TrialLedger,
        gate_vk: VerifyingKey,
        judge_signing_key: SigningKey,
        config: JudgeConfig,
        lord: LordPlusPlus,
    ) -> Self {
        Self {
            ledger,
            gate_vk,
            judge_signing_key,
            config,
            lord,
        }
    }

    pub fn judge_verifying_key(&self) -> VerifyingKey {
        self.judge_signing_key.verifying_key()
    }

    pub fn lord_state(&self) -> &LordPlusPlus {
        &self.lord
    }

    /// Record an external (e.g. Python/Flight SQL) evaluation summary into the shared SQL ledger.
    pub async fn record_external_evaluation(
        &self,
        scope: (Uuid, &str, &str),
        returns: &[f64],
        attestation: &ReceiptAttestation,
        allow_holdout_ceremony: bool,
        recorded_at: Option<TimestampUs>,
    ) -> Result<LedgerEntry, JE> {
        let (workspace_id, family_id, candidate_id) = scope;
        validate_finite_series(returns, "external_returns")?;
        validate_receipt_attestation(
            attestation,
            &self.gate_vk,
            workspace_id,
            family_id,
            allow_holdout_ceremony,
        )?;
        let mut digests = vec![receipt_canonical_sha256(&attestation.receipt)?];
        if let Some(sha) = &attestation.receipt.ledger_entry_sha256 {
            digests.push(sha.clone());
        }
        let mean = returns.iter().sum::<f64>() / (returns.len() as f64);
        let payload = json!({
            "source": "external-flight-eval",
            "candidate_id": candidate_id,
            "observations": returns.len(),
            "mean_return": mean,
            "returns_sha256": series_sha256(returns),
            "holdout_rows_exposed": attestation.holdout_rows_exposed,
        });
        Ok(self
            .ledger
            .append(
                (workspace_id, family_id, "evaluation"),
                payload,
                digests,
                recorded_at,
            )
            .await?)
    }

    /// Execute the 3-gate statistical adjudication over the shared SQL hash-chain ledger,
    /// append the authoritative `verdict` entry, and sign a zero-leakage `ProofBundle`.
    pub async fn judge_candidate(
        &mut self,
        input: CandidateEvaluationInput,
    ) -> Result<JudgeOutcome, JE> {
        if input.receipts.is_empty() {
            return Err(JE::ReceiptRejected(
                "at least one ReadReceiptV2 required".into(),
            ));
        }
        validate_finite_series(&input.candidate_returns, "candidate_returns")?;

        let mut receipt_digests = Vec::with_capacity(input.receipts.len() * 2);
        for att in &input.receipts {
            validate_receipt_attestation(
                att,
                &self.gate_vk,
                input.workspace_id,
                &input.family_id,
                input.allow_holdout_ceremony,
            )?;
            receipt_digests.push(receipt_canonical_sha256(&att.receipt)?);
            if let Some(sha) = &att.receipt.ledger_entry_sha256 {
                receipt_digests.push(sha.clone());
            }
        }

        let existing = self
            .ledger
            .verify_ledger_chain(input.workspace_id, &input.family_id)
            .await?;
        for att in &input.receipts {
            if let Some(sha) = &att.receipt.ledger_entry_sha256
                && !existing.iter().any(|e| e.entry_sha256 == *sha)
            {
                return Err(JE::ReceiptRejected(format!(
                    "receipt ledger_entry_sha256 `{sha}` missing from family hash chain"
                )));
            }
        }

        let evals: Vec<&LedgerEntry> = existing.iter().filter(|e| e.kind == "evaluation").collect();
        if count_valid_verdicts(&existing, &input.candidate_id) > 0 {
            return Err(JE::InvalidInput(format!(
                "candidate `{}` already adjudicated in family `{}`",
                input.candidate_id, input.family_id
            )));
        }
        let cand_evals: Vec<&LedgerEntry> = evals
            .iter()
            .copied()
            .filter(|e| {
                e.payload.get("candidate_id").and_then(Value::as_str)
                    == Some(input.candidate_id.as_str())
            })
            .collect();
        if cand_evals.is_empty() {
            return Err(JE::ReceiptRejected(format!(
                "missing recorded evaluation entry for candidate `{}`",
                input.candidate_id
            )));
        }
        let cand_fp = series_sha256(&input.candidate_returns);
        let cand_fps: Vec<&str> = cand_evals
            .iter()
            .filter_map(|e| e.payload.get("returns_sha256").and_then(Value::as_str))
            .collect();
        if !cand_fps.is_empty() && !cand_fps.contains(&cand_fp.as_str()) {
            return Err(JE::InvalidInput(
                "candidate_returns does not match recorded candidate returns_sha256".into(),
            ));
        }
        // Enforce 1:1 family pool parity with recorded ledger evaluations (blocks both omission and padding).
        if input.family_returns.len() != evals.len() {
            return Err(JE::InvalidInput(format!(
                "family_returns count ({}) must equal recorded family evaluations ({})",
                input.family_returns.len(),
                evals.len()
            )));
        }
        let mut supplied_counts: std::collections::BTreeMap<String, usize> =
            std::collections::BTreeMap::new();
        for s in &input.family_returns {
            *supplied_counts.entry(series_sha256(s)).or_insert(0) += 1;
        }
        if !supplied_counts.contains_key(&cand_fp) {
            return Err(JE::InvalidInput(
                "candidate_returns must be included in family_returns".into(),
            ));
        }
        let mut recorded_counts: std::collections::BTreeMap<&str, usize> =
            std::collections::BTreeMap::new();
        for e in &evals {
            if let Some(fp) = e.payload.get("returns_sha256").and_then(Value::as_str) {
                *recorded_counts.entry(fp).or_insert(0) += 1;
            }
        }
        for (fp, need) in recorded_counts {
            if supplied_counts.get(fp).copied().unwrap_or(0) < need {
                return Err(JE::InvalidInput(format!(
                    "family_returns missing recorded evaluation multiplicity for `{fp}`"
                )));
            }
        }

        let stats = compute_psr_dsr(
            &input.candidate_returns,
            &input.family_returns,
            self.config.dsr_threshold,
        )?;
        // Evaluate LORD++ on a staged clone and commit only after adjudication & ledger append succeed.
        let mut staged_lord = self.lord.clone();
        let lord = staged_lord.test(stats.p_value)?;
        let orthogonal = (!input.incumbent_returns.is_empty())
            .then(|| {
                evaluate_orthogonal_gate(
                    &input.candidate_returns,
                    &input.incumbent_returns,
                    input.crisis_mask.as_deref(),
                    &self.config.orthogonal,
                )
            })
            .transpose()?;

        let is_redundant = orthogonal.as_ref().is_some_and(|o| o.redundant);
        let verdict = decide_verdict(stats.dsr_passed, lord.discovery, is_redundant);

        let verdict_payload = json!({
            "candidate_id": input.candidate_id,
            "verdict": verdict.as_str(),
            "trials_in_family": stats.trials_in_family,
            "n_eff": stats.n_eff,
            "psr": stats.psr,
            "dsr": stats.dsr,
            "lord_step": lord.step,
            "lord_alpha": lord.alpha_t,
            "lord_wealth": lord.wealth_after,
            "lord_discovery": lord.discovery,
            "orthogonal_redundant": is_redundant,
            "allow_holdout_ceremony": input.allow_holdout_ceremony,
        });
        let verdict_entry = self
            .ledger
            .append(
                (input.workspace_id, &input.family_id, "verdict"),
                verdict_payload,
                receipt_digests,
                input.recorded_at,
            )
            .await?;

        // Bound the exported prefix at `verdict_entry.seq` so concurrent appends never invalidate the tail anchor.
        let full_chain: Vec<LedgerEntry> = self
            .ledger
            .verify_ledger_chain(input.workspace_id, &input.family_id)
            .await?
            .into_iter()
            .take_while(|e| e.seq <= verdict_entry.seq)
            .collect();
        let head_sha = full_chain
            .first()
            .map(|e| e.entry_sha256.clone())
            .ok_or_else(|| JE::BundleVerification("empty ledger chain".into()))?;
        let tail_sha = verdict_entry.entry_sha256.clone();
        if full_chain.last().map(|e| e.entry_sha256.as_str()) != Some(tail_sha.as_str())
            || full_chain.iter().filter(|e| e.kind == "evaluation").count() != evals.len()
        {
            return Err(JE::BundleVerification(
                "concurrent evaluation modified family ledger before verdict; re-adjudicate".into(),
            ));
        }

        let mut proof_bundle = ProofBundle {
            schema: PROOF_BUNDLE_SCHEMA.into(),
            workspace_id: input.workspace_id,
            family_id: input.family_id,
            candidate_id: input.candidate_id,
            allow_holdout_ceremony: input.allow_holdout_ceremony,
            ledger_head_sha256: head_sha,
            ledger_tail_sha256: tail_sha,
            ledger_chain: full_chain,
            receipts: input.receipts,
            gate_verifying_key_hex: hex::encode(self.gate_vk.to_bytes()),
            judge_verifying_key_hex: hex::encode(self.judge_signing_key.verifying_key().to_bytes()),
            stats_summary: stats.clone(),
            lord_summary: lord.clone(),
            orthogonal_summary: orthogonal.clone(),
            verdict,
            judge_signature_hex: String::new(),
        };
        let sign_bytes = proof_bundle_signing_bytes(&proof_bundle)?;
        proof_bundle.judge_signature_hex =
            hex::encode(self.judge_signing_key.sign(&sign_bytes).to_bytes());
        self.lord = staged_lord;

        Ok(JudgeOutcome {
            verdict,
            verdict_entry,
            stats,
            lord,
            orthogonal,
            proof_bundle,
        })
    }
}

fn count_valid_verdicts(chain: &[LedgerEntry], candidate_id: &str) -> usize {
    let (mut eval_seen, mut valid) = (0usize, 0usize);
    for e in chain {
        if e.kind == "evaluation" {
            eval_seen += 1;
        } else if e.kind == "verdict"
            && e.payload.get("candidate_id").and_then(Value::as_str) == Some(candidate_id)
            && e.payload.get("trials_in_family").and_then(Value::as_u64) == Some(eval_seen as u64)
        {
            valid += 1;
        }
    }
    valid
}

fn series_sha256(series: &[f64]) -> String {
    let mut bytes = Vec::with_capacity(series.len() * 8);
    for &v in series {
        let norm = if v == 0.0 { 0.0_f64 } else { v };
        bytes.extend_from_slice(&norm.to_bits().to_le_bytes());
    }
    sha256_hex(&bytes)
}

fn decide_verdict(dsr_passed: bool, lord_discovery: bool, redundant: bool) -> TrialVerdict {
    if redundant {
        TrialVerdict::RedundantWithIncumbent
    } else if dsr_passed && lord_discovery {
        TrialVerdict::Survivor
    } else {
        TrialVerdict::Rejected
    }
}

fn receipt_canonical_sha256(receipt: &ReadReceiptV2) -> Result<String, JE> {
    let c = receipt
        .to_canonical_json()
        .map_err(|e| JE::ReceiptRejected(format!("canonical encode: {e}")))?;
    Ok(sha256_hex(c.as_bytes()))
}

fn validate_receipt_attestation(
    att: &ReceiptAttestation,
    gate_vk: &VerifyingKey,
    workspace_id: Uuid,
    family_id: &str,
    allow_holdout_ceremony: bool,
) -> Result<(), JE> {
    att.receipt
        .verify_offline(gate_vk)
        .map_err(|e| JE::ReceiptRejected(format!("Ed25519 verify failed: {e}")))?;
    if att.receipt.claim.workspace_id != workspace_id || att.receipt.claim.family_id != family_id {
        return Err(JE::ReceiptRejected(
            "receipt workspace_id or family_id mismatch".into(),
        ));
    }
    if allow_holdout_ceremony {
        if !att.receipt.claim.holdout_unlocked {
            return Err(JE::ReceiptRejected(
                "ceremony mode requires gateway-signed holdout_unlocked=true receipt".into(),
            ));
        }
    } else {
        if att.holdout_rows_exposed != 0 {
            return Err(JE::ReceiptRejected(format!(
                "holdout_rows_exposed must be 0 outside ceremony (got {})",
                att.holdout_rows_exposed
            )));
        }
        if att.receipt.claim.holdout_unlocked {
            return Err(JE::ReceiptRejected(
                "holdout_unlocked receipt rejected outside ceremony".into(),
            ));
        }
    }
    Ok(())
}

fn proof_bundle_signing_bytes(bundle: &ProofBundle) -> Result<Vec<u8>, JE> {
    let mut val = serde_json::to_value(bundle)?;
    if let Some(obj) = val.as_object_mut() {
        obj.remove("judge_signature_hex");
    }
    Ok([PROOF_BUNDLE_DOMAIN, canonical_json_string(&val)?.as_bytes()].concat())
}

fn parse_vk_hex(hex_str: &str, label: &str) -> Result<VerifyingKey, JE> {
    let bad = |m: &str| JE::BundleVerification(format!("{m} in `{label}`"));
    let raw = hex::decode(hex_str.trim()).map_err(|_| bad("invalid hex"))?;
    let bytes: [u8; 32] = raw.try_into().map_err(|_| bad("invalid key length"))?;
    VerifyingKey::from_bytes(&bytes).map_err(|_| bad("invalid Ed25519 key"))
}

fn scan_for_forbidden_keys(val: &Value, path: &str) -> Result<(), JE> {
    match val {
        Value::Object(map) => {
            for (k, v) in map {
                if FORBIDDEN_LEAK_KEYS.contains(&k.to_ascii_lowercase().as_str()) {
                    return Err(JE::BundleVerification(format!(
                        "sensitive leakage key `{k}` forbidden at `{path}`"
                    )));
                }
                scan_for_forbidden_keys(v, &format!("{path}.{k}"))?;
            }
        }
        Value::Array(items) => {
            for (i, item) in items.iter().enumerate() {
                scan_for_forbidden_keys(item, &format!("{path}[{i}]"))?;
            }
        }
        _ => {}
    }
    Ok(())
}

/// Offline verification of a `ProofBundle` (zero database access required).
pub fn verify_proof_bundle(
    bundle: &ProofBundle,
    trusted_gate_vk: Option<&VerifyingKey>,
    trusted_judge_vk: Option<&VerifyingKey>,
) -> Result<(), JE> {
    let err = |m: &str| JE::BundleVerification(m.into());
    if bundle.schema != PROOF_BUNDLE_SCHEMA {
        return Err(JE::BundleVerification(format!(
            "unsupported schema `{}`",
            bundle.schema
        )));
    }
    scan_for_forbidden_keys(&serde_json::to_value(bundle)?, "$")?;

    // Verify judge Ed25519 signature.
    let judge_vk = parse_vk_hex(&bundle.judge_verifying_key_hex, "judge_verifying_key_hex")?;
    if trusted_judge_vk.is_some_and(|exp| exp.to_bytes() != judge_vk.to_bytes()) {
        return Err(err("judge verifying key mismatch"));
    }
    let sig_raw =
        hex::decode(bundle.judge_signature_hex.trim()).map_err(|_| err("invalid sig hex"))?;
    let sig_arr: [u8; 64] = sig_raw.try_into().map_err(|_| err("invalid sig length"))?;
    judge_vk
        .verify_strict(
            &proof_bundle_signing_bytes(bundle)?,
            &Signature::from_bytes(&sig_arr),
        )
        .map_err(|_| err("judge Ed25519 signature mismatch"))?;

    // Verify SQL hash-chain continuity, entry hashes, head/tail anchors, and final verdict.
    let (Some(head), Some(tail)) = (bundle.ledger_chain.first(), bundle.ledger_chain.last()) else {
        return Err(err("ledger_chain must not be empty"));
    };
    let (mut prev_sha, mut prev_seq): (Option<String>, Option<i64>) = (None, None);
    for e in &bundle.ledger_chain {
        if e.workspace_id != bundle.workspace_id || e.family_id != bundle.family_id {
            return Err(err("ledger entry scope mismatch"));
        }
        match prev_seq {
            None if e.seq == 1 && e.prev_sha256.is_some() => {
                return Err(err("seq 1 entry must not have prev_sha256"));
            }
            Some(ps) if e.seq != ps + 1 || e.prev_sha256 != prev_sha => {
                return Err(JE::BundleVerification(format!(
                    "hash chain break at seq {}",
                    e.seq
                )));
            }
            _ => {}
        }
        if e.compute_entry_sha256()? != e.entry_sha256 {
            return Err(JE::BundleVerification(format!(
                "entry_sha256 mismatch at seq {}",
                e.seq
            )));
        }
        prev_seq = Some(e.seq);
        prev_sha = Some(e.entry_sha256.clone());
    }
    if head.entry_sha256 != bundle.ledger_head_sha256
        || tail.entry_sha256 != bundle.ledger_tail_sha256
    {
        return Err(err("ledger head/tail digest mismatch"));
    }
    let eval_count = bundle
        .ledger_chain
        .iter()
        .filter(|e| e.kind == "evaluation")
        .count();
    let cand_verdicts = count_valid_verdicts(&bundle.ledger_chain, &bundle.candidate_id);
    if tail.kind != "verdict"
        || tail.payload.get("verdict").and_then(Value::as_str) != Some(bundle.verdict.as_str())
        || tail.payload.get("candidate_id").and_then(Value::as_str)
            != Some(bundle.candidate_id.as_str())
        || bundle.stats_summary.trials_in_family != eval_count
        || cand_verdicts != 1
        || !bundle.ledger_chain.iter().any(|e| {
            e.kind == "evaluation"
                && e.payload.get("candidate_id").and_then(Value::as_str)
                    == Some(bundle.candidate_id.as_str())
        })
    {
        return Err(err(
            "ledger chain missing candidate evaluation, exact trial pool parity, or unique verdict",
        ));
    }

    // Verify ReadReceiptV2 signatures, holdout boundary, and chain linkage.
    if bundle.receipts.is_empty() {
        return Err(err("proof bundle must include at least one ReadReceiptV2"));
    }
    let gate_vk = parse_vk_hex(&bundle.gate_verifying_key_hex, "gate_verifying_key_hex")?;
    if trusted_gate_vk.is_some_and(|exp| exp.to_bytes() != gate_vk.to_bytes()) {
        return Err(err("gate verifying key mismatch"));
    }
    for att in &bundle.receipts {
        validate_receipt_attestation(
            att,
            &gate_vk,
            bundle.workspace_id,
            &bundle.family_id,
            bundle.allow_holdout_ceremony,
        )
        .map_err(|e| JE::BundleVerification(e.to_string()))?;
        if let Some(sha) = &att.receipt.ledger_entry_sha256
            && !bundle
                .ledger_chain
                .iter()
                .any(|e| e.entry_sha256 == *sha && e.seq == att.receipt.seq)
        {
            return Err(JE::BundleVerification(format!(
                "receipt ledger_entry_sha256 `{sha}` not linked in ledger_chain"
            )));
        }
    }

    // Verify statistical summary invariants and verdict consistency.
    let (s, l) = (&bundle.stats_summary, &bundle.lord_summary);
    if ![
        s.n_eff,
        s.sharpe,
        s.psr,
        s.dsr,
        l.alpha_t,
        l.p_value,
        l.wealth_after,
    ]
    .into_iter()
    .all(f64::is_finite)
        || s.n_eff < 1.0
        || l.wealth_after < 0.0
    {
        return Err(err("statistical invariant violated in bundle"));
    }
    let redundant = bundle
        .orthogonal_summary
        .as_ref()
        .is_some_and(|o| o.redundant);
    if bundle.verdict != decide_verdict(s.dsr_passed, l.discovery, redundant) {
        return Err(err("verdict inconsistent with statistical gates"));
    }
    Ok(())
}

/// Parse raw JSON bytes and run offline verification.
pub fn verify_proof_bundle_json(
    raw_json: &[u8],
    trusted_gate_vk: Option<&VerifyingKey>,
    trusted_judge_vk: Option<&VerifyingKey>,
) -> Result<ProofBundle, JE> {
    let raw_val: Value = serde_json::from_slice(raw_json)
        .map_err(|e| JE::BundleVerification(format!("malformed JSON: {e}")))?;
    scan_for_forbidden_keys(&raw_val, "$")?;
    let bundle: ProofBundle = serde_json::from_value(raw_val)
        .map_err(|e| JE::BundleVerification(format!("invalid ProofBundle schema: {e}")))?;
    verify_proof_bundle(&bundle, trusted_gate_vk, trusted_judge_vk)?;
    Ok(bundle)
}
