//! Authoritative SQL-ledger trial judge, zero-leakage signed `ProofBundle`, and offline verifier.

use crate::{
    DsrMetrics, JudgeError as JE, LordPlusPlus, LordSummary, OrthogonalGateConfig,
    OrthogonalGateResult, compute_psr_dsr_with_penalty, evaluate_orthogonal_gate,
    validate_finite_series,
};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use qdp_access::{
    LedgerEntry, LedgerHashScheme, PendingLedgerWrite, PublicLedgerProofEntry, PublicReadReceipt,
    ReadReceiptV2, TrialLedger, canonical_json_string, is_sha256_hex, returns_series_sha256,
    sha256_hex, trial_commitment_sha256,
};
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;
pub const PROOF_BUNDLE_SCHEMA: &str = "qdp-proof-bundle-v1";
pub const LORD_CONTROLLER_FAMILY_ID: &str = qdp_access::RESERVED_LORD_CONTROLLER_FAMILY_ID;
const PROOF_BUNDLE_DOMAIN: &[u8] = b"qdp.proof_bundle.v1:";
fn bad(ok: bool, m: &str) -> Result<(), JE> {
    ok.then_some(()).ok_or_else(|| JE::InvalidInput(m.into()))
}
fn rej(ok: bool, m: &str) -> Result<(), JE> {
    ok.then_some(())
        .ok_or_else(|| JE::ReceiptRejected(m.into()))
}
fn bver(ok: bool, m: &str) -> Result<(), JE> {
    ok.then_some(())
        .ok_or_else(|| JE::BundleVerification(m.into()))
}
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
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ReceiptAttestation {
    pub receipt: ReadReceiptV2,
}
impl From<ReadReceiptV2> for ReceiptAttestation {
    fn from(receipt: ReadReceiptV2) -> Self {
        Self { receipt }
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TrustAnchors {
    pub gate_verifying_key_hex: String,
    pub judge_verifying_key_hex: String,
}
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
#[derive(Debug, Clone)]
pub struct CandidateEvaluationInput {
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    pub trial_id: Option<String>,
    pub candidate_returns: Vec<f64>,
    pub family_returns: Vec<Vec<f64>>,
    pub incumbent_returns: Vec<Vec<f64>>,
    pub crisis_mask: Option<Vec<bool>>,
    pub receipts: Vec<ReceiptAttestation>,
    pub allow_holdout_ceremony: bool,
    pub recorded_at: Option<TimestampUs>,
}
/// Closed-schema, zero-leakage, offline-verifiable proof bundle exported after adjudication.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProofBundle {
    pub schema: String,
    pub workspace_id: Uuid,
    pub family_id: String,
    pub candidate_id: String,
    pub candidate_trial_id: String,
    pub candidate_returns_len: usize,
    pub candidate_returns_sha256: String,
    pub allow_holdout_ceremony: bool,
    pub ledger_head_sha256: String,
    pub ledger_tail_sha256: String,
    pub ledger_chain: Vec<PublicLedgerProofEntry>,
    pub receipts: Vec<PublicReadReceipt>,
    pub gate_verifying_key_hex: String,
    pub judge_verifying_key_hex: String,
    pub stats_summary: DsrMetrics,
    pub lord_summary: LordSummary,
    pub orthogonal_summary: Option<OrthogonalGateResult>,
    pub verdict: TrialVerdict,
    pub judge_signature_hex: String,
}
#[derive(Debug, Clone)]
pub struct JudgeOutcome {
    pub verdict: TrialVerdict,
    pub verdict_entry: LedgerEntry,
    pub stats: DsrMetrics,
    pub lord: LordSummary,
    pub orthogonal: Option<OrthogonalGateResult>,
    pub proof_bundle: ProofBundle,
}
fn verdict_payload_val(
    (cid, tid, rlen, rsha): (&str, &str, usize, &str),
    v: TrialVerdict,
    s: &DsrMetrics,
    l: &LordSummary,
    (red, cer): (bool, bool),
) -> Value {
    json!({
        "candidate_id": cid, "candidate_trial_id": tid, "candidate_returns_len": rlen,
        "candidate_returns_sha256": rsha, "verdict": v.as_str(), "stats": s, "lord": l,
        "orthogonal_redundant": red, "allow_holdout_ceremony": cer,
    })
}
struct CommittedTrial {
    entry_sha: String,
    phase: String,
    trial_id: String,
    candidate_id: String,
    receipt_sha: String,
    returns_len: usize,
    returns_sha: String,
    timeline_sha: Option<String>,
    holdout_rows_exposed: u64,
}
type Core = (
    String,
    DsrMetrics,
    LordSummary,
    LordPlusPlus,
    Option<OrthogonalGateResult>,
    TrialVerdict,
);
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
    pub async fn load_lord_state(&self, workspace_id: Uuid) -> Result<LordPlusPlus, JE> {
        let ctrl = self
            .ledger
            .verify_ledger_chain(workspace_id, LORD_CONTROLLER_FAMILY_ID)
            .await?;
        reconstruct_lord(&ctrl, self.lord.w0(), self.lord.alpha_target())
    }
    pub async fn record_external_evaluation(
        &self,
        (ws, fam, cid): (Uuid, &str, &str),
        returns: &[f64],
        att: &ReceiptAttestation,
        cer: bool,
        at: Option<TimestampUs>,
    ) -> Result<LedgerEntry, JE> {
        bad(fam != LORD_CONTROLLER_FAMILY_ID, "reserved family_id")?;
        validate_finite_series(returns, "external_returns")?;
        bad(returns.len() >= 3, "external_returns needs >= 3")?;
        let re = |e: qdp_access::AccessError| JE::ReceiptRejected(e.to_string());
        let pr = att.receipt.to_public_receipt().map_err(re)?;
        validate_public_receipt(&pr, &self.gate_vk, (ws, fam, cer))?;
        let (r_sha, pub_sha, claim_sha) = (
            pr.ledger_entry_sha256
                .clone()
                .ok_or_else(|| JE::ReceiptRejected("missing sha".into()))?,
            pr.canonical_sha256().map_err(re)?,
            pr.public_claim_sha256().map_err(re)?,
        );
        let (ret_sha, tid) = (returns_series_sha256(returns), format!("ext:{r_sha}:{cid}"));
        let commit = trial_commitment_sha256(&tid, cid, returns.len(), &ret_sha);
        let tl = att
            .receipt
            .claim
            .coverage
            .as_ref()
            .filter(|c| c.rows_scanned as usize == returns.len())
            .and_then(|c| c.timeline_sha256.clone());
        let payload = json!({
            "source": "external-flight-eval", "phase": "external_eval", "trial_id": tid,
            "candidate_id": cid, "receipt_entry_sha256": r_sha, "receipt_public_sha256": pub_sha,
            "returns_len": returns.len(), "returns_sha256": ret_sha, "timeline_sha256": tl,
            "holdout_rows_exposed": pr.holdout_rows_exposed,
        });
        let digests = vec![pub_sha, r_sha.clone(), commit];
        let (ins, prev) = self
            .ledger
            .append_checked::<_, Option<LedgerEntry>, JE>(ws, fam, at, |ch| {
                rej(has_read(ch, pr.seq, &r_sha, &claim_sha), "receipt missing")?;
                if let Some(ex) = ch.iter().find(|e| {
                    e.kind == "evaluation"
                        && req_str(&e.payload, "phase").ok() == Some("external_eval")
                        && req_str(&e.payload, "trial_id").ok() == Some(tid.as_str())
                }) {
                    let same = req_usize(&ex.payload, "returns_len").ok() == Some(returns.len())
                        && req_str(&ex.payload, "returns_sha256").ok() == Some(ret_sha.as_str());
                    bad(same, "conflicting external evaluation")?;
                    return Ok((None, Some(ex.clone())));
                }
                Ok((
                    Some(PendingLedgerWrite {
                        kind: "evaluation".into(),
                        candidate_id: Some(cid.into()),
                        verdict: None,
                        payload,
                        receipt_digests: digests,
                    }),
                    None,
                ))
            })
            .await?;
        ins.or(prev)
            .ok_or_else(|| JE::InvalidInput("missing external eval entry".into()))
    }
    pub async fn judge_candidate(
        &mut self,
        input: CandidateEvaluationInput,
    ) -> Result<JudgeOutcome, JE> {
        bad(
            input.family_id != LORD_CONTROLLER_FAMILY_ID,
            "reserved family_id",
        )?;
        rej(
            !input.receipts.is_empty(),
            "at least one ReadReceiptV2 required",
        )?;
        validate_finite_series(&input.candidate_returns, "candidate_returns")?;
        let re = |e: qdp_access::AccessError| JE::ReceiptRejected(e.to_string());
        let (mut pub_receipts, mut base_digests) =
            (Vec::with_capacity(input.receipts.len()), Vec::new());
        for att in &input.receipts {
            let pr = att.receipt.to_public_receipt().map_err(re)?;
            validate_public_receipt(
                &pr,
                &self.gate_vk,
                (
                    input.workspace_id,
                    &input.family_id,
                    input.allow_holdout_ceremony,
                ),
            )?;
            base_digests.push(pr.canonical_sha256().map_err(re)?);
            if let Some(sha) = &pr.ledger_entry_sha256 {
                base_digests.push(sha.clone());
            }
            pub_receipts.push(pr);
        }
        let has_u = pub_receipts.iter().any(|r| r.holdout_unlocked);
        rej(!input.allow_holdout_ceremony || has_u, "holdout policy")?;
        let (clen, csha) = (
            input.candidate_returns.len(),
            returns_series_sha256(&input.candidate_returns),
        );
        let (cfg, init_lord) = (&self.config, (self.lord.w0(), self.lord.alpha_target()));
        let (verdict_entry, _, (core, bundle)) = self
            .ledger
            .commit_with_controller::<_, _, Core, _, JE>(
                input.workspace_id,
                &input.family_id,
                LORD_CONTROLLER_FAMILY_ID,
                input.recorded_at,
                |fch, cch| {
                    adjudicate_tx(
                        (fch, cch),
                        &input,
                        (&pub_receipts, &base_digests),
                        ((clen, &csha), cfg, init_lord),
                    )
                },
                |fch, ve, core| {
                    let b = self.build_signed_bundle(
                        fch,
                        ve,
                        (&input, &pub_receipts, clen, &csha),
                        &core,
                    )?;
                    Ok((core, b))
                },
            )
            .await?;
        let (_, stats, lord_sum, next_lord, ortho, verdict) = core;
        self.lord = next_lord;
        Ok(JudgeOutcome {
            verdict,
            verdict_entry,
            stats,
            lord: lord_sum,
            orthogonal: ortho,
            proof_bundle: bundle,
        })
    }
    fn build_signed_bundle(
        &self,
        fam_chain: &[LedgerEntry],
        ve: &LedgerEntry,
        (inp, pub_receipts, clen, csha): (
            &CandidateEvaluationInput,
            &[PublicReadReceipt],
            usize,
            &str,
        ),
        (tid, stats, lord_sum, _, ortho, verdict): &Core,
    ) -> Result<ProofBundle, JE> {
        let pub_chain: Vec<_> = fam_chain
            .iter()
            .map(LedgerEntry::to_public_proof)
            .collect::<Result<_, _>>()?;
        let head = pub_chain
            .first()
            .map(|e| e.entry_sha256.clone())
            .ok_or_else(|| JE::BundleVerification("empty".into()))?;
        let mut bundle = ProofBundle {
            schema: PROOF_BUNDLE_SCHEMA.into(),
            workspace_id: inp.workspace_id,
            family_id: inp.family_id.clone(),
            candidate_id: inp.candidate_id.clone(),
            candidate_trial_id: tid.clone(),
            candidate_returns_len: clen,
            candidate_returns_sha256: csha.into(),
            allow_holdout_ceremony: inp.allow_holdout_ceremony,
            ledger_head_sha256: head,
            ledger_tail_sha256: ve.entry_sha256.clone(),
            ledger_chain: pub_chain,
            receipts: pub_receipts.to_vec(),
            gate_verifying_key_hex: hex::encode(self.gate_vk.to_bytes()),
            judge_verifying_key_hex: hex::encode(self.judge_verifying_key().to_bytes()),
            stats_summary: stats.clone(),
            lord_summary: lord_sum.clone(),
            orthogonal_summary: ortho.clone(),
            verdict: *verdict,
            judge_signature_hex: String::new(),
        };
        bundle.judge_signature_hex = hex::encode(
            self.judge_signing_key
                .sign(&proof_bundle_signing_bytes(&bundle)?)
                .to_bytes(),
        );
        verify_proof_bundle(&bundle, &self.gate_vk, &self.judge_verifying_key())?;
        Ok(bundle)
    }
}
fn adjudicate_tx(
    (fch, cch): (&[LedgerEntry], &[LedgerEntry]),
    inp: &CandidateEvaluationInput,
    (prs, base_dg): (&[PublicReadReceipt], &[String]),
    ((clen, csha), cfg, (w0, alpha)): ((usize, &str), &JudgeConfig, (f64, f64)),
) -> Result<(PendingLedgerWrite, PendingLedgerWrite, Core), JE> {
    let re = |e: qdp_access::AccessError| JE::ReceiptRejected(e.to_string());
    let cid = inp.candidate_id.as_str();
    let dup = fch
        .iter()
        .any(|e| e.kind == "verdict" && e.candidate_id.as_deref() == Some(cid))
        || cch.iter().any(|e| {
            e.kind == "verdict"
                && e.candidate_id.as_deref() == Some(cid)
                && req_str(&e.payload, "family_id").ok() == Some(inp.family_id.as_str())
        });
    bad(!dup, "candidate already adjudicated")?;
    for pr in prs {
        let sha = pr
            .ledger_entry_sha256
            .as_deref()
            .ok_or_else(|| JE::ReceiptRejected("missing sha".into()))?;
        rej(
            has_read(fch, pr.seq, sha, &pr.public_claim_sha256().map_err(re)?),
            "receipt missing from chain",
        )?;
    }
    let (done, uncom) = parse_family_trials(fch)?;
    let m = match_candidate_trial(&done, cid, inp.trial_id.as_deref(), clen, csha, prs)?;
    let own = prs
        .iter()
        .any(|r| r.ledger_entry_sha256.as_deref() == Some(m.receipt_sha.as_str()));
    rej(own, "candidate must supply its own committed read_receipt")?;
    let ho_ok = inp.allow_holdout_ceremony || m.holdout_rows_exposed == 0;
    rej(ho_ok, "holdout policy")?;
    let (fam_aligned, other_pen) = partition_family_pool(&inp.family_returns, &done, m)?;
    let stats = compute_psr_dsr_with_penalty(
        &inp.candidate_returns,
        &fam_aligned,
        uncom + other_pen,
        cfg.dsr_threshold,
    )?;
    let mut lord = reconstruct_lord(cch, w0, alpha)?;
    let lsum = lord.test(stats.p_value)?;
    let ortho = (!inp.incumbent_returns.is_empty())
        .then(|| {
            evaluate_orthogonal_gate(
                &inp.candidate_returns,
                &inp.incumbent_returns,
                inp.crisis_mask.as_deref(),
                &cfg.orthogonal,
            )
        })
        .transpose()?;
    let red = ortho.as_ref().is_some_and(|o| o.redundant);
    let verdict = decide_verdict(stats.dsr_passed, lsum.discovery, red);
    let mut v_dg = base_dg.to_vec();
    v_dg.push(trial_commitment_sha256(&m.trial_id, cid, clen, csha));
    let vp = verdict_payload_val(
        (cid, &m.trial_id, clen, csha),
        verdict,
        &stats,
        &lsum,
        (red, inp.allow_holdout_ceremony),
    );
    let cp = json!({
        "family_id": inp.family_id, "candidate_id": cid, "trial_id": m.trial_id,
        "w0": lord.w0(), "alpha_target": lord.alpha_target(), "step": lsum.step,
        "p_value": lsum.p_value, "alpha_t": lsum.alpha_t, "wealth_after": lsum.wealth_after,
        "discovery": lsum.discovery,
    });
    let mk = |payload, receipt_digests| PendingLedgerWrite {
        kind: "verdict".into(),
        candidate_id: Some(cid.into()),
        verdict: Some(verdict.as_str().into()),
        payload,
        receipt_digests,
    };
    Ok((
        mk(vp, v_dg),
        mk(cp, Vec::new()),
        (m.trial_id.clone(), stats, lsum, lord, ortho, verdict),
    ))
}
fn has_read(ch: &[LedgerEntry], seq: i64, sha: &str, csha: &str) -> bool {
    ch.iter().any(|e| {
        e.kind == "read_receipt"
            && e.seq == seq
            && e.entry_sha256 == sha
            && e.receipt_digests.iter().any(|d| d == csha)
    })
}
fn req_v<'a, T>(v: &'a Value, k: &str, f: fn(&'a Value) -> Option<T>) -> Result<T, JE> {
    v.get(k)
        .and_then(f)
        .ok_or_else(|| JE::InvalidInput(format!("missing `{k}`")))
}
fn req_str<'a>(v: &'a Value, k: &str) -> Result<&'a str, JE> {
    req_v(v, k, Value::as_str)
}
fn req_usize(v: &Value, k: &str) -> Result<usize, JE> {
    req_v(v, k, Value::as_u64)
        .and_then(|n| usize::try_from(n).map_err(|_| JE::InvalidInput(format!("bad `{k}`"))))
}
fn reconstruct_lord(ctrl: &[LedgerEntry], w0_def: f64, alpha_def: f64) -> Result<LordPlusPlus, JE> {
    if ctrl.is_empty() {
        return LordPlusPlus::new(w0_def, alpha_def);
    }
    let mut lord = LordPlusPlus::new(
        req_v(&ctrl[0].payload, "w0", Value::as_f64)?,
        req_v(&ctrl[0].payload, "alpha_target", Value::as_f64)?,
    )?;
    for e in ctrl {
        let r = lord.test(req_v(&e.payload, "p_value", Value::as_f64)?)?;
        let disc = e.payload.get("discovery").and_then(Value::as_bool);
        bad(
            r.step == req_usize(&e.payload, "step")? && disc == Some(r.discovery),
            "LORD++ replay diverged",
        )?;
    }
    Ok(lord)
}
fn parse_family_trials(ch: &[LedgerEntry]) -> Result<(Vec<CommittedTrial>, usize), JE> {
    let (mut reads, mut ref_r, mut done_bt) = (BTreeSet::new(), BTreeSet::new(), BTreeSet::new());
    let (mut legacy_reads, mut legacy_evals) = (BTreeSet::new(), 0usize);
    let mut bt_att: BTreeMap<String, (String, String, u64)> = BTreeMap::new();
    let mut done = Vec::new();
    for e in ch {
        if e.kind == "read_receipt" {
            reads.insert(e.entry_sha256.clone());
            if e.hash_scheme()? == LedgerHashScheme::V1LegacyAttested {
                legacy_reads.insert(e.entry_sha256.clone());
            }
        } else if e.kind == "evaluation" && e.hash_scheme()? == LedgerHashScheme::V1LegacyAttested {
            legacy_evals += 1;
            if let Some(r) = e
                .receipt_digests
                .iter()
                .find(|d| legacy_reads.contains(*d) && !ref_r.contains(*d))
            {
                ref_r.insert(r.clone());
            }
        } else if e.kind == "evaluation" {
            let (phase, tid, cid, r_sha) = (
                req_str(&e.payload, "phase")?,
                req_str(&e.payload, "trial_id")?.to_owned(),
                req_str(&e.payload, "candidate_id")?.to_owned(),
                req_str(&e.payload, "receipt_entry_sha256")?.to_owned(),
            );
            rej(reads.contains(&r_sha), "unknown read_receipt")?;
            ref_r.insert(r_sha.clone());
            let p = &e.payload;
            let ho_p = p
                .get("holdout_rows_exposed")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            match phase {
                "bt_attempt" => {
                    let xs = p
                        .get("input_receipt_entry_sha256s")
                        .and_then(Value::as_array);
                    for v in xs.into_iter().flatten() {
                        if let Some(s) = v.as_str().filter(|s| !s.is_empty()) {
                            rej(is_sha256_hex(s) && reads.contains(s), "bad input receipt")?;
                            ref_r.insert(s.to_owned());
                        }
                    }
                    bt_att.insert(tid, (cid, r_sha, ho_p));
                }
                "bt_result" | "external_eval" => {
                    let mut ho = ho_p;
                    if phase == "bt_result" {
                        let (ac, ar, aho) = bt_att
                            .get(&tid)
                            .ok_or_else(|| JE::InvalidInput("bt_result lacks bt_attempt".into()))?;
                        bad(ac == &cid && ar == &r_sha, "bt_result mismatch")?;
                        done_bt.insert(tid.clone());
                        ho = *aho;
                    }
                    done.push(CommittedTrial {
                        entry_sha: e.entry_sha256.clone(),
                        phase: phase.to_owned(),
                        trial_id: tid,
                        candidate_id: cid,
                        receipt_sha: r_sha,
                        returns_len: req_usize(&e.payload, "returns_len")?,
                        returns_sha: req_str(&e.payload, "returns_sha256")?.to_owned(),
                        timeline_sha: e
                            .payload
                            .get("timeline_sha256")
                            .and_then(Value::as_str)
                            .map(str::to_owned),
                        holdout_rows_exposed: ho,
                    });
                }
                _ => return Err(JE::InvalidInput("unsupported evaluation phase".into())),
            }
        }
    }
    let ab = bt_att.keys().filter(|id| !done_bt.contains(*id)).count();
    let ur = reads.iter().filter(|sha| !ref_r.contains(*sha)).count();
    Ok((done, ab + ur + legacy_evals))
}
fn match_candidate_trial<'a>(
    done: &'a [CommittedTrial],
    cid: &str,
    tid: Option<&str>,
    len: usize,
    sha: &str,
    prs: &[PublicReadReceipt],
) -> Result<&'a CommittedTrial, JE> {
    let ms: Vec<_> = done
        .iter()
        .filter(|t| t.candidate_id == cid && tid.is_none_or(|x| t.trial_id == x))
        .collect();
    rej(!ms.is_empty(), "missing committed trial for candidate")?;
    let matched: Vec<_> = ms
        .into_iter()
        .filter(|t| t.returns_len == len && t.returns_sha == sha)
        .collect();
    matched
        .iter()
        .copied()
        .find(|t| {
            prs.iter()
                .any(|r| r.ledger_entry_sha256.as_deref() == Some(t.receipt_sha.as_str()))
        })
        .or_else(|| matched.first().copied())
        .ok_or_else(|| JE::InvalidInput("candidate returns mismatch committed ledger".into()))
}
fn partition_family_pool(
    fam: &[Vec<f64>],
    done: &[CommittedTrial],
    cand: &CommittedTrial,
) -> Result<(Vec<Vec<f64>>, usize), JE> {
    bad(fam.len() == done.len(), "family_returns count != committed")?;
    let mut sup: BTreeMap<(usize, String), Vec<&[f64]>> = BTreeMap::new();
    for s in fam {
        validate_finite_series(s, "family_returns")?;
        sup.entry((s.len(), returns_series_sha256(s)))
            .or_default()
            .push(s);
    }
    bad(
        sup.contains_key(&(cand.returns_len, cand.returns_sha.clone())),
        "candidate missing",
    )?;
    let (mut aligned, mut other_pen) = (Vec::with_capacity(done.len()), 0usize);
    for t in done {
        let s = sup
            .get_mut(&(t.returns_len, t.returns_sha.clone()))
            .and_then(Vec::pop)
            .ok_or_else(|| JE::InvalidInput("family_returns multiset mismatch".into()))?;
        let is_self = t.entry_sha == cand.entry_sha
            && t.phase == cand.phase
            && t.trial_id == cand.trial_id
            && t.candidate_id == cand.candidate_id
            && t.receipt_sha == cand.receipt_sha;
        let same_tl = is_self || (t.timeline_sha.is_some() && t.timeline_sha == cand.timeline_sha);
        if t.returns_len == cand.returns_len && same_tl {
            aligned.push(s.to_vec());
        } else {
            other_pen += 1;
        }
    }
    Ok((aligned, other_pen))
}
fn decide_verdict(dsr: bool, lord: bool, red: bool) -> TrialVerdict {
    if red {
        TrialVerdict::RedundantWithIncumbent
    } else if dsr && lord {
        TrialVerdict::Survivor
    } else {
        TrialVerdict::Rejected
    }
}
fn validate_public_receipt(
    pr: &PublicReadReceipt,
    vk: &VerifyingKey,
    (ws, fam, cer): (Uuid, &str, bool),
) -> Result<(), JE> {
    pr.verify_offline(vk)
        .map_err(|e| JE::ReceiptRejected(format!("Ed25519 failed: {e}")))?;
    rej(
        pr.seq >= 1 && pr.ledger_entry_sha256.is_some(),
        "unmetered receipt",
    )?;
    rej(
        pr.workspace_id == ws && pr.family_id == fam,
        "scope mismatch",
    )?;
    rej(
        if cer {
            pr.holdout_unlocked || pr.holdout_rows_exposed == 0
        } else {
            pr.holdout_rows_exposed == 0 && !pr.holdout_unlocked
        },
        "holdout policy",
    )
}
fn proof_bundle_signing_bytes(bundle: &ProofBundle) -> Result<Vec<u8>, JE> {
    let mut val = serde_json::to_value(bundle)?;
    if let Some(o) = val.as_object_mut() {
        o.remove("judge_signature_hex");
    }
    Ok([PROOF_BUNDLE_DOMAIN, canonical_json_string(&val)?.as_bytes()].concat())
}
pub fn parse_verifying_key_hex(hex_str: &str, label: &str) -> Result<VerifyingKey, JE> {
    let bad_k = |m: &str| JE::BundleVerification(format!("{m} in `{label}`"));
    let raw = hex::decode(hex_str.trim()).map_err(|_| bad_k("invalid hex"))?;
    let bytes: [u8; 32] = raw.try_into().map_err(|_| bad_k("invalid len"))?;
    VerifyingKey::from_bytes(&bytes).map_err(|_| bad_k("invalid Ed25519 key"))
}
/// Offline verification of a closed-schema `ProofBundle` requiring BOTH independent external anchors.
pub fn verify_proof_bundle(
    b: &ProofBundle,
    gate_vk: &VerifyingKey,
    judge_vk: &VerifyingKey,
) -> Result<(), JE> {
    let bv = |m: &str| JE::BundleVerification(m.into());
    bver(b.schema == PROOF_BUNDLE_SCHEMA, "unsupported schema")?;
    let jk = parse_verifying_key_hex(&b.judge_verifying_key_hex, "judge_verifying_key_hex")?;
    let gk = parse_verifying_key_hex(&b.gate_verifying_key_hex, "gate_verifying_key_hex")?;
    bver(
        jk.to_bytes() == judge_vk.to_bytes() && gk.to_bytes() == gate_vk.to_bytes(),
        "anchor mismatch",
    )?;
    let raw = hex::decode(&b.judge_signature_hex).map_err(|_| bv("bad sig"))?;
    bver(
        hex::encode(&raw) == b.judge_signature_hex,
        "non-canonical sig hex",
    )?;
    let sig: [u8; 64] = raw.try_into().map_err(|_| bv("bad sig len"))?;
    judge_vk
        .verify_strict(
            &proof_bundle_signing_bytes(b)?,
            &Signature::from_bytes(&sig),
        )
        .map_err(|_| bv("bad sig"))?;
    let (Some(head), Some(tail)) = (b.ledger_chain.first(), b.ledger_chain.last()) else {
        return Err(bv("empty ledger_chain"));
    };
    bver(
        head.seq == 1 && head.prev_sha256.is_none(),
        "chain must start at seq 1",
    )?;
    let mut prev: Option<String> = None;
    let mut seen_v2 = false;
    for (idx, e) in b.ledger_chain.iter().enumerate() {
        let exp = i64::try_from(idx + 1).map_err(|_| bv("seq overflow"))?;
        let scheme_ok = match e.hash_scheme {
            LedgerHashScheme::V1LegacyAttested => {
                !seen_v2
                    && matches!(e.kind.as_str(), "read_receipt" | "evaluation")
                    && e.candidate_id.is_none()
                    && e.verdict.is_none()
            }
            LedgerHashScheme::V2PayloadCommit => {
                seen_v2 = true;
                e.compute_entry_sha256()? == e.entry_sha256
            }
        };
        let ok = e.workspace_id == b.workspace_id
            && e.family_id == b.family_id
            && e.seq == exp
            && e.prev_sha256 == prev
            && is_sha256_hex(&e.entry_sha256)
            && e.receipt_digests.iter().all(|d| is_sha256_hex(d))
            && scheme_ok;
        bver(ok, "hash chain integrity break")?;
        prev = Some(e.entry_sha256.clone());
    }
    bver(
        head.entry_sha256 == b.ledger_head_sha256 && tail.entry_sha256 == b.ledger_tail_sha256,
        "head/tail mismatch",
    )?;
    let (red, cid, tid) = (
        b.orthogonal_summary.as_ref().is_some_and(|o| o.redundant),
        b.candidate_id.as_str(),
        b.candidate_trial_id.as_str(),
    );
    let (clen, csha) = (b.candidate_returns_len, b.candidate_returns_sha256.as_str());
    let vp = verdict_payload_val(
        (cid, tid, clen, csha),
        b.verdict,
        &b.stats_summary,
        &b.lord_summary,
        (red, b.allow_holdout_ceremony),
    );
    let exp_v_sha = sha256_hex(canonical_json_string(&vp)?.as_bytes());
    let commit = trial_commitment_sha256(tid, cid, clen, csha);
    let has_c = |e: &&PublicLedgerProofEntry, k: &str| {
        e.kind == k && e.candidate_id.as_deref() == Some(cid)
    };
    let tail_ok = tail.kind == "verdict"
        && tail.candidate_id.as_deref() == Some(cid)
        && tail.verdict.as_deref() == Some(b.verdict.as_str())
        && tail.payload_sha256 == exp_v_sha
        && tail.receipt_digests.contains(&commit)
        && b.ledger_chain
            .iter()
            .filter(|e| has_c(e, "verdict"))
            .count()
            == 1;
    bver(tail_ok, "tail verdict mismatch")?;
    let evs: Vec<_> = b
        .ledger_chain
        .iter()
        .filter(|e| has_c(e, "evaluation") && e.receipt_digests.contains(&commit))
        .collect();
    bver(!evs.is_empty(), "missing committed evaluation")?;
    bver(!b.receipts.is_empty(), "missing PublicReadReceipt")?;
    let mut linked = false;
    let be = |e: qdp_access::AccessError| JE::BundleVerification(e.to_string());
    for pr in &b.receipts {
        validate_public_receipt(
            pr,
            gate_vk,
            (b.workspace_id, &b.family_id, b.allow_holdout_ceremony),
        )
        .map_err(|e| JE::BundleVerification(e.to_string()))?;
        let r_sha = pr
            .ledger_entry_sha256
            .as_deref()
            .ok_or_else(|| bv("missing sha"))?;
        let (c_sha, p_sha) = (
            pr.public_claim_sha256().map_err(be)?,
            pr.canonical_sha256().map_err(be)?,
        );
        let anc = b.ledger_chain.iter().any(|e| {
            e.kind == "read_receipt"
                && e.seq == pr.seq
                && e.entry_sha256 == r_sha
                && e.receipt_digests.contains(&c_sha)
        });
        let in_t = tail.receipt_digests.contains(&p_sha)
            && tail.receipt_digests.iter().any(|d| d == r_sha);
        bver(anc && in_t, "receipt unbound")?;
        linked |= evs.iter().any(|ev| {
            ev.receipt_digests.contains(&p_sha) && ev.receipt_digests.iter().any(|d| d == r_sha)
        });
    }
    bver(linked, "evaluation unlinked to verified receipt")?;
    let has_u = b.receipts.iter().any(|r| r.holdout_unlocked);
    bver(!b.allow_holdout_ceremony || has_u, "holdout policy")?;
    let (s, l) = (&b.stats_summary, &b.lord_summary);
    let fin = [
        s.n_eff,
        s.sharpe,
        s.skewness,
        s.kurtosis,
        s.expected_max_sharpe,
        s.psr,
        s.dsr,
        s.p_value,
        s.dsr_threshold,
        l.alpha_t,
        l.p_value,
        l.wealth_after,
    ]
    .into_iter()
    .all(f64::is_finite);
    let ok = fin
        && s.trials_in_family > 0
        && s.n_eff >= 1.0
        && s.n_eff <= s.trials_in_family as f64 + 1e-9
        && l.step > 0
        && l.wealth_after >= 0.0
        && s.dsr_passed == (s.dsr >= s.dsr_threshold)
        && b.verdict == decide_verdict(s.dsr_passed, l.discovery, red);
    bver(ok, "statistical invariant or verdict consistency violated")
}
/// The single canonical `ProofBundle` file encoding: compact JSON, sorted keys, lowercase hex.
pub fn proof_bundle_canonical_bytes(b: &ProofBundle) -> Result<Vec<u8>, JE> {
    Ok(canonical_json_string(&serde_json::to_value(b)?)?.into_bytes())
}
/// Strictly deserialize a closed-schema `ProofBundle` and require `raw` to be byte-identical to its
/// canonical encoding (one optional trailing `\n` is tolerated for POSIX text files).
pub fn verify_proof_bundle_bytes(
    raw: &[u8],
    gate_vk: &VerifyingKey,
    judge_vk: &VerifyingKey,
) -> Result<ProofBundle, JE> {
    let bundle: ProofBundle = serde_json::from_slice(raw)
        .map_err(|e| JE::BundleVerification(format!("invalid ProofBundle JSON: {e}")))?;
    let body = raw.strip_suffix(b"\n").unwrap_or(raw);
    bver(
        body == proof_bundle_canonical_bytes(&bundle)?.as_slice(),
        "non-canonical ProofBundle bytes",
    )?;
    verify_proof_bundle(&bundle, gate_vk, judge_vk)?;
    Ok(bundle)
}
