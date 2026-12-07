//! Hard, non-relaxable `Gate 1` promotion evaluator bound to a ledger-committed
//! [`FrozenBacktestBaseline`] and sealed [`PaperVenueRunArtifact`], plus a strictly separate
//! non-promotion diagnostic evaluator.

use chrono::Utc;
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use qdp_access::{TrialLedger, canonical_json_string, sha256_hex};
use qdp_bt::{FrozenBacktestBaseline, strategy_runner::target_trace_sha256};
use qdp_catalog::{CatalogStore, ConnectorRegistration, with_backend};
use qdp_core::{LicenseClass, TimestampUs};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::{Row, types::Json};
use uuid::Uuid;

use crate::paper_venue::paper_venue_batch_digest;
use crate::{
    ClockSource, ExecutionMedium, ExecutionMode, PaperVenueAuditRecord, PaperVenueRunArtifact,
    RemoteMediumSeal, SandboxEndpoint, SandboxVenueAdapter, ShadowForwardLedger, ShadowLedgerWrite,
    SimError, compare_target_signals, norm_finite,
};

const OBS_EP: &str = "qdp.gate1.sandbox_observer.v1";
const OBS_KIND: &str = "sandbox_observation";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TrustedSandboxObserver {
    pub workspace_id: Uuid,
    pub venue_name: String,
    pub sandbox_endpoint: String,
    pub observer_id: String,
    pub verifying_key_hex: String,
}

fn obs_cid(ws: Uuid, v: &str, ep: &SandboxEndpoint) -> String {
    format!(
        "gate1-obs:{}",
        sha256_hex(format!("{ws}|{v}|{}", ep.as_str()).as_bytes())
    )
}
fn parse_vk(h: &str) -> Result<VerifyingKey, SimError> {
    let e = || SimError::InvalidInput("bad observer vk".into());
    let b: [u8; 32] = hex::decode(h.trim())
        .map_err(|_| e())?
        .try_into()
        .map_err(|_| e())?;
    VerifyingKey::from_bytes(&b).map_err(|_| e())
}
fn req_remote(ep: &SandboxEndpoint, ok_mc: bool) -> Result<(), SimError> {
    let ok = ep.is_remote_official_sandbox() && ok_mc;
    ok.then_some(())
        .ok_or_else(|| SimError::LiveEndpointRejected("remote sandbox".into()))
}
fn rej_rg(ok: bool, m: &str) -> Result<(), SimError> {
    ok.then_some(())
        .ok_or_else(|| SimError::ReceiptGuard(m.into()))
}
fn is_rem(m: ExecutionMedium, c: ClockSource) -> bool {
    m == ExecutionMedium::RemoteExchangeSandbox && c == ClockSource::SystemWallClock
}

pub async fn register_trusted_sandbox_observer(
    db: &CatalogStore,
    c: &TrustedSandboxObserver,
) -> Result<(), SimError> {
    let ep = SandboxEndpoint::parse(&c.sandbox_endpoint, true)?;
    req_remote(&ep, true)?;
    if c.venue_name.trim().is_empty() || c.observer_id.trim().is_empty() {
        return Err(SimError::InvalidInput("empty observer".into()));
    }
    let _ = parse_vk(&c.verifying_key_hex)?;
    let mut norm = c.clone();
    norm.sandbox_endpoint = ep.as_str().into();
    norm.verifying_key_hex = c.verifying_key_hex.trim().into();
    db.register_connector(&ConnectorRegistration {
        connector_id: obs_cid(c.workspace_id, &c.venue_name, &ep),
        workspace_id: c.workspace_id,
        kind: "stream".into(),
        plugin_entrypoint: OBS_EP.into(),
        license_class: LicenseClass::InternalResearchOnly,
        terms_url: Some(ep.as_str().into()),
        export_allowed: false,
        config_json: serde_json::to_value(&norm)?,
        enabled: true,
    })
    .await?;
    Ok(())
}

pub async fn resolve_trusted_sandbox_observer(
    db: &CatalogStore,
    ws: Uuid,
    v: &str,
    ep: &SandboxEndpoint,
) -> Result<(String, VerifyingKey), SimError> {
    req_remote(ep, true)?;
    let cid = obs_cid(ws, v, ep);
    let q = "SELECT config_json FROM connector_registry WHERE connector_id = $1 AND workspace_id = $2 AND plugin_entrypoint = $3 AND enabled = TRUE";
    let opt: Option<Value> = with_backend!(db, |p, c| {
        let r = sqlx::query(q)
            .bind(&cid)
            .bind(c::uid(ws))
            .bind(OBS_EP)
            .fetch_optional(p)
            .await?;
        r.map(|x| x.try_get::<Json<Value>, _>(0).map(|j| j.0))
            .transpose()?
    });
    let val = opt.ok_or_else(|| SimError::ReceiptGuard("unregistered observer".into()))?;
    let cfg: TrustedSandboxObserver = serde_json::from_value(val)?;
    let ok = cfg.workspace_id == ws && cfg.venue_name == v && cfg.sandbox_endpoint == ep.as_str();
    rej_rg(
        ok && !cfg.observer_id.trim().is_empty(),
        "observer mismatch",
    )?;
    Ok((cfg.observer_id, parse_vk(&cfg.verifying_key_hex)?))
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RemoteAdapterSessionProof {
    pub workspace_id: Uuid,
    pub venue_name: String,
    pub sandbox_endpoint: String,
    pub observer_id: String,
    pub session_id: String,
    pub adapter_kind: String,
    pub issued_at: TimestampUs,
    pub expires_at: TimestampUs,
    pub signature_hex: String,
}
impl RemoteAdapterSessionProof {
    fn bytes(&self) -> Result<Vec<u8>, SimError> {
        let mut v = serde_json::to_value(self)?;
        v.as_object_mut().map(|o| o.remove("signature_hex"));
        let p = canonical_json_string(&v)?;
        Ok([b"qdp.remote_adapter_session.v1:".as_slice(), p.as_bytes()].concat())
    }
    pub fn sign(mut self, sk: &SigningKey) -> Result<Self, SimError> {
        self.signature_hex = hex::encode(sk.sign(&self.bytes()?).to_bytes());
        Ok(self)
    }
    pub fn verify(&self, vk: &VerifyingKey) -> Result<String, SimError> {
        let e = || SimError::ReceiptGuard("bad sig".into());
        let raw = hex::decode(&self.signature_hex).map_err(|_| e())?;
        let (arr, b): ([u8; 64], _) = (raw.try_into().map_err(|_| e())?, self.bytes()?);
        vk.verify_strict(&b, &Signature::from_bytes(&arr))
            .map_err(|_| e())?;
        Ok(sha256_hex(&b))
    }
}
pub async fn issue_remote_medium_seal(
    db: &CatalogStore,
    ad: &dyn SandboxVenueAdapter,
    p: &RemoteAdapterSessionProof,
) -> Result<RemoteMediumSeal, SimError> {
    let k = p.adapter_kind.trim().to_ascii_lowercase();
    let deny = ["in_memory", "in-memory", "local", "mock", "synthetic"];
    let m = ad.is_live_sandbox_adapter()
        && !ad.is_in_memory_fixture()
        && ad.execution_medium() == ExecutionMedium::RemoteExchangeSandbox;
    let id = ad.venue_name() == p.venue_name && ad.endpoint().as_str() == p.sandbox_endpoint;
    let ok = !k.is_empty() && !deny.iter().any(|w| k.contains(w)) && m && id;
    req_remote(ad.endpoint(), ok)?;
    let ep = SandboxEndpoint::parse(&p.sandbox_endpoint, true)?;
    let (oid, vk) =
        resolve_trusted_sandbox_observer(db, p.workspace_id, &p.venue_name, &ep).await?;
    let now = Utc::now().timestamp_micros();
    let t =
        p.issued_at <= p.expires_at && p.issued_at.0 <= now + 300_000_000 && now <= p.expires_at.0;
    rej_rg(
        p.observer_id == oid && !p.session_id.trim().is_empty() && t,
        "bad session",
    )?;
    p.verify(&vk)?;
    let (v, s) = (p.venue_name.clone(), p.session_id.clone());
    Ok(RemoteMediumSeal::mint(v, ep.as_str().into(), oid, s))
}

pub async fn record_sandbox_observation(
    db: &CatalogStore,
    obs: &SignedSandboxObservation,
) -> Result<String, SimError> {
    let ep = SandboxEndpoint::parse(&obs.meta.sandbox_endpoint, true)?;
    req_remote(&ep, is_rem(obs.execution_medium, obs.clock_source))?;
    let m = &obs.meta;
    let (id, vk) = resolve_trusted_sandbox_observer(db, m.workspace_id, &m.venue_name, &ep).await?;
    rej_rg(obs.observer_id == id, "observer_id mismatch")?;
    let sha = obs.verify(&vk)?;
    let day = m
        .ended_at
        .to_datetime_utc()
        .map_or_else(|| "1970-01-01".into(), |d| d.format("%Y-%m-%d").to_string());
    let w = ShadowLedgerWrite {
        workspace_id: m.workspace_id,
        arena_id: format!("gate1-obs:{}", m.venue_name),
        candidate_id: m.candidate_id.clone(),
        event_kind: OBS_KIND.into(),
        idempotency_key: m.run_id.clone(),
        strategy_spec_hash: m.strategy_spec_hash.clone(),
        trading_day: day,
        decision_time: m.ended_at,
        target_sha256: obs.target_trace_sha256.clone(),
        unit_nav: 1.0,
        total_equity: 0.0,
        attribution_status: "unbound".into(),
        l1_drift: None,
        l2_drift: None,
        l3_drift: None,
        l4_drift: None,
        payload: json!({ "observation": obs, "observation_sha256": sha }),
    };
    Ok(ShadowForwardLedger::new(db.clone())
        .append(w, None)
        .await?
        .entry_sha256)
}

pub const GATE1_MIN_ELAPSED_DAYS: f64 = 14.0;
pub const GATE1_MIN_ACTIVE_REBALANCES: usize = 20;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1Input {
    pub execution_mode: ExecutionMode,
    pub elapsed_days: f64,
    pub observation_count: usize,
    pub max_observation_gap_us: i64,
    pub max_allowed_gap_us: i64,
    pub active_rebalance_count: usize,
    pub protective_stop_fills: usize,
    pub liquidation_fills: usize,
    pub l1_bars_compared: usize,
    pub max_abs_l1_drift: f64,
    pub l1_digest_mismatches: usize,
    pub stop_orders_expected: usize,
    pub stop_orders_confirmed: usize,
    pub reconciliation_discrepancies: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "reason", rename_all = "snake_case")]
pub enum Gate1FailureReason {
    ReplayOnlyNotLiveBurnIn,
    BaselineMismatch {
        detail: String,
    },
    InsufficientDuration {
        elapsed_days: f64,
        required_days: f64,
    },
    ObservationGapExceeded {
        max_gap_us: i64,
        max_allowed_gap_us: i64,
    },
    InsufficientRebalances {
        count: usize,
        required: usize,
    },
    MissingL1SignalComparison,
    NonZeroL1SignalDrift {
        max_abs_l1_drift: f64,
        digest_mismatches: usize,
    },
    MissingProtectiveStops {
        rebalance_count: usize,
    },
    IncompleteStopReadback {
        confirmed: usize,
        expected: usize,
        rate: f64,
        required_rate: f64,
    },
    UnreconciledDiscrepancies {
        count: usize,
        max_allowed: usize,
    },
}

/// Sealed official `Gate 1` promotion certificate minted exclusively by
/// [`Gate1Evaluator::evaluate_gate1_promotion`] when all hard invariants hold.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gate1PromotionCertificate {
    workspace_id: Uuid,
    candidate_id: String,
    strategy_spec_hash: String,
    baseline_sha256: String,
    artifact_sha256: String,
    certificate_sha256: String,
}

macro_rules! cert_get {
    ($s:ident; $($n:ident : $t:ty => $e:expr),* $(,)?) => { $( pub fn $n(&$s) -> $t { $e } )* };
}

impl Gate1PromotionCertificate {
    cert_get!(self;
        workspace_id: Uuid => self.workspace_id,
        candidate_id: &str => &self.candidate_id,
        strategy_spec_hash: &str => &self.strategy_spec_hash,
        baseline_sha256: &str => &self.baseline_sha256,
        artifact_sha256: &str => &self.artifact_sha256,
        certificate_sha256: &str => &self.certificate_sha256,
    );
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1Verdict {
    pub passed: bool,
    pub stop_readback_rate: f64,
    pub failure_reasons: Vec<Gate1FailureReason>,
    pub promotion_certificate: Option<Gate1PromotionCertificate>,
    #[serde(flatten)]
    pub input: Gate1Input,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditRunMeta {
    pub run_id: String,
    pub workspace_id: Uuid,
    pub candidate_id: String,
    pub strategy_spec_hash: String,
    pub venue_name: String,
    pub sandbox_endpoint: String,
    pub started_at: TimestampUs,
    pub ended_at: TimestampUs,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SignedSandboxObservation {
    pub observer_id: String,
    pub execution_medium: ExecutionMedium,
    pub clock_source: ClockSource,
    pub meta: AuditRunMeta,
    pub gate1_input: Gate1Input,
    pub target_trace_sha256: String,
    pub artifact_sha256: String,
    pub signature_hex: String,
}
impl SignedSandboxObservation {
    fn bytes(&self) -> Result<Vec<u8>, SimError> {
        let mut v = serde_json::to_value(self)?;
        v.as_object_mut().map(|o| o.remove("signature_hex"));
        let p = canonical_json_string(&v)?;
        Ok([b"qdp.sandbox_observation.v1:".as_slice(), p.as_bytes()].concat())
    }
    pub fn sign(mut self, sk: &SigningKey) -> Result<Self, SimError> {
        self.signature_hex = hex::encode(sk.sign(&self.bytes()?).to_bytes());
        Ok(self)
    }
    pub fn verify(&self, vk: &VerifyingKey) -> Result<String, SimError> {
        let e = || SimError::ReceiptGuard("bad obs sig".into());
        let raw = hex::decode(&self.signature_hex).map_err(|_| e())?;
        let arr: [u8; 64] = raw.try_into().map_err(|_| e())?;
        let b = self.bytes()?;
        vk.verify_strict(&b, &Signature::from_bytes(&arr))
            .map_err(|_| e())?;
        Ok(sha256_hex(&b))
    }
}
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SimulatedGate1Pass {
    pub simulated_passed: bool,
    pub is_promotion_eligible: bool,
    pub stop_readback_rate: f64,
    pub failure_reasons: Vec<Gate1FailureReason>,
    #[serde(flatten)]
    pub input: Gate1Input,
}

/// Hard, non-configurable official `Gate 1` promotion evaluator.
#[derive(Debug, Clone, Copy, Default)]
pub struct Gate1Evaluator;

impl Gate1Evaluator {
    pub fn strict() -> Self {
        Self
    }

    async fn eval_core(
        &self,
        db: &CatalogStore,
        baseline: &FrozenBacktestBaseline,
        artifact: &PaperVenueRunArtifact,
        mut inp: Gate1Input,
    ) -> Result<(Vec<Gate1FailureReason>, Gate1Input, f64), SimError> {
        use Gate1FailureReason as F;
        let tl = TrialLedger::new(db.clone());
        baseline.verify_against_ledger(&tl).await?;
        let ch = tl
            .verify_ledger_chain(baseline.workspace_id(), baseline.family_id())
            .await?;
        let exp_batch = paper_venue_batch_digest(
            artifact.execution_mode(),
            artifact.venue_name(),
            artifact.sandbox_endpoint(),
            baseline.strategy_spec_hash(),
            Some(baseline.baseline_sha256()),
            artifact.attempt_run_input_sha256(),
        )?;
        let id_ok = artifact.workspace_id() == baseline.workspace_id()
            && artifact.family_id() == baseline.family_id()
            && artifact.candidate_id() == baseline.candidate_id()
            && !artifact.trial_id().trim().is_empty();
        let att_ok = id_ok
            && ch.iter().any(|e| {
                let g = |k| e.payload.get(k).and_then(Value::as_str);
                e.kind == "evaluation"
                    && e.entry_sha256 == artifact.attempt_ledger_entry_sha256()
                    && g("source") == Some("qdp-bt-forward")
                    && g("phase") == Some("bt_attempt")
                    && g("candidate_id") == Some(baseline.candidate_id())
                    && g("trial_id") == Some(artifact.trial_id())
                    && g("symbol") == Some(baseline.instrument().symbol.as_str())
                    && g("batch_digest") == Some(exp_batch.as_str())
                    && e.payload.get("steps").and_then(Value::as_u64)
                        == Some(artifact.gate1_input().observation_count as u64)
            });
        rej_rg(att_ok, "paper-venue bt_attempt identity/batch mismatch")?;
        let mut fails = Vec::new();
        if artifact.execution_mode() != ExecutionMode::LiveSandboxBurnIn
            || !artifact.adapter_is_live_sandbox()
        {
            fails.push(F::ReplayOnlyNotLiveBurnIn);
        }
        if baseline.strategy_spec_hash() != artifact.strategy_spec_hash()
            || baseline.instrument_id() != artifact.instrument_id()
            || artifact.baseline_sha256() != Some(baseline.baseline_sha256())
        {
            fails.push(F::BaselineMismatch {
                detail: "artifact strategy/instrument/baseline_sha256 mismatch".into(),
            });
        }
        let days = norm_finite(inp.elapsed_days, "elapsed_days")?;
        if days < GATE1_MIN_ELAPSED_DAYS {
            fails.push(F::InsufficientDuration {
                elapsed_days: days,
                required_days: GATE1_MIN_ELAPSED_DAYS,
            });
        }
        if inp.observation_count < 2 || inp.max_observation_gap_us > inp.max_allowed_gap_us {
            fails.push(F::ObservationGapExceeded {
                max_gap_us: inp.max_observation_gap_us,
                max_allowed_gap_us: inp.max_allowed_gap_us,
            });
        }
        if inp.active_rebalance_count < GATE1_MIN_ACTIVE_REBALANCES {
            fails.push(F::InsufficientRebalances {
                count: inp.active_rebalance_count,
                required: GATE1_MIN_ACTIVE_REBALANCES,
            });
        }
        if baseline.targets().is_empty() || baseline.targets().len() != artifact.targets().len() {
            inp.l1_bars_compared = 0;
            fails.push(F::MissingL1SignalComparison);
        } else {
            let cmp = compare_target_signals(
                baseline.targets(),
                artifact.targets(),
                artifact.instrument_id(),
                artifact.decision_marks(),
                artifact.contract_size(),
                artifact.decision_equities(),
            )?;
            (
                inp.l1_bars_compared,
                inp.max_abs_l1_drift,
                inp.l1_digest_mismatches,
            ) = (
                cmp.bars_compared,
                cmp.max_abs_qty_diff,
                cmp.digest_mismatches,
            );
            if !cmp.l1_zero {
                fails.push(F::NonZeroL1SignalDrift {
                    max_abs_l1_drift: cmp.max_abs_qty_diff,
                    digest_mismatches: cmp.digest_mismatches,
                });
            }
        }
        let rate = match (inp.stop_orders_expected, inp.active_rebalance_count) {
            (0, r) if r > 0 => {
                fails.push(F::MissingProtectiveStops { rebalance_count: r });
                0.0
            }
            (0, _) => 1.0,
            (exp, _) => inp.stop_orders_confirmed as f64 / exp as f64,
        };
        if (inp.stop_orders_expected > 0 && inp.stop_orders_confirmed != inp.stop_orders_expected)
            || !artifact.stop_readback_failures().is_empty()
        {
            fails.push(F::IncompleteStopReadback {
                confirmed: inp.stop_orders_confirmed,
                expected: inp.stop_orders_expected,
                rate,
                required_rate: 1.0,
            });
        }
        let disc = inp
            .reconciliation_discrepancies
            .max(artifact.reconciliation_diffs().len());
        inp.reconciliation_discrepancies = disc;
        if disc > 0 {
            fails.push(F::UnreconciledDiscrepancies {
                count: disc,
                max_allowed: 0,
            });
        }
        Ok((fails, inp, rate))
    }

    pub async fn evaluate_simulated(
        &self,
        db: &CatalogStore,
        bl: &FrozenBacktestBaseline,
        art: &PaperVenueRunArtifact,
    ) -> Result<SimulatedGate1Pass, SimError> {
        let (f, input, r) = self
            .eval_core(db, bl, art, art.gate1_input().clone())
            .await?;
        Ok(SimulatedGate1Pass {
            simulated_passed: f.is_empty(),
            is_promotion_eligible: false,
            stop_readback_rate: r,
            failure_reasons: f,
            input,
        })
    }

    pub async fn evaluate_gate1_promotion(
        &self,
        db: &CatalogStore,
        baseline: &FrozenBacktestBaseline,
        artifact: &PaperVenueRunArtifact,
        run_id: &str,
    ) -> Result<Gate1Verdict, SimError> {
        let (b, a, now) = (
            baseline,
            artifact,
            TimestampUs::from_datetime_utc(Utc::now()),
        );
        let a_ep = SandboxEndpoint::parse(a.sandbox_endpoint(), true)?;
        req_remote(&a_ep, is_rem(a.execution_medium(), a.clock_source()))?;
        let (oid, vk) =
            resolve_trusted_sandbox_observer(db, b.workspace_id(), a.venue_name(), &a_ep).await?;
        let arena = format!("gate1-obs:{}", a.venue_name());
        let es = ShadowForwardLedger::new(db.clone())
            .verify_chain(b.workspace_id(), &arena, b.candidate_id())
            .await?;
        let e = es
            .iter()
            .find(|e| e.data.event_kind == OBS_KIND && e.data.idempotency_key == run_id)
            .ok_or_else(|| SimError::ReceiptGuard("missing observation".into()))?;
        let ov = e.data.payload.get("observation").cloned();
        let obs: SignedSandboxObservation =
            serde_json::from_value(ov.ok_or_else(|| SimError::ReceiptGuard("obs".into()))?)?;
        let (obs_sha, m) = (obs.verify(&vk)?, &obs.meta);
        let ep = SandboxEndpoint::parse(&m.sandbox_endpoint, true)?;
        req_remote(
            &ep,
            ep == a_ep && is_rem(obs.execution_medium, obs.clock_source),
        )?;
        let (sh, at) = (
            &m.strategy_spec_hash,
            target_trace_sha256(a.target_digests())?,
        );
        let mut ok = obs.observer_id == oid && m.run_id == run_id && !m.run_id.trim().is_empty();
        ok &= m.workspace_id == b.workspace_id() && m.candidate_id == b.candidate_id();
        ok &= m.venue_name == a.venue_name()
            && sh == b.strategy_spec_hash()
            && sh == a.strategy_spec_hash();
        ok &= obs.artifact_sha256 == a.artifact_sha256() && obs.target_trace_sha256 == at;
        ok &= obs.gate1_input == *a.gate1_input() && m.started_at == a.started_at();
        ok &= m.ended_at == a.ended_at() && m.started_at <= m.ended_at && m.ended_at <= now;
        rej_rg(ok, "obs/clock mismatch")?;
        let mut inp = a.gate1_input().clone();
        let span = (m.ended_at.as_micros() - m.started_at.as_micros()) as f64 / 86_400_000_000.0;
        inp.elapsed_days = norm_finite(inp.elapsed_days, "elapsed_days")?.min(span);
        let (fails, inp, rate) = self.eval_core(db, b, a, inp).await?;
        let passed = fails.is_empty();
        let promotion_certificate = if passed {
            let pre = json!({
                "domain": "qdp.gate1_promotion_certificate.v2",
                "workspace_id": baseline.workspace_id(),
                "candidate_id": baseline.candidate_id(),
                "strategy_spec_hash": baseline.strategy_spec_hash(),
                "baseline_sha256": baseline.baseline_sha256(),
                "artifact_sha256": artifact.artifact_sha256(),
                "observer_id": oid,
                "observation_sha256": obs_sha,
                "issued_at_us": now.as_micros(),
            });
            Some(Gate1PromotionCertificate {
                workspace_id: baseline.workspace_id(),
                candidate_id: baseline.candidate_id().to_owned(),
                strategy_spec_hash: baseline.strategy_spec_hash().to_owned(),
                baseline_sha256: baseline.baseline_sha256().to_owned(),
                artifact_sha256: artifact.artifact_sha256().to_owned(),
                certificate_sha256: sha256_hex(canonical_json_string(&pre)?.as_bytes()),
            })
        } else {
            None
        };
        Ok(Gate1Verdict {
            passed,
            stop_readback_rate: rate,
            failure_reasons: fails,
            promotion_certificate,
            input: inp,
        })
    }

    pub async fn issue_gate1_promotion_certificate(
        &self,
        db: &CatalogStore,
        bl: &FrozenBacktestBaseline,
        art: &PaperVenueRunArtifact,
        run_id: &str,
    ) -> Result<Gate1PromotionCertificate, SimError> {
        let v = self.evaluate_gate1_promotion(db, bl, art, run_id).await?;
        v.promotion_certificate
            .ok_or_else(|| SimError::ReceiptGuard(format!("{:?}", v.failure_reasons)))
    }

    pub async fn evaluate_and_persist_promotion(
        &self,
        db: &CatalogStore,
        ledger: &ShadowForwardLedger,
        baseline: &FrozenBacktestBaseline,
        artifact: &PaperVenueRunArtifact,
        run_id: &str,
    ) -> Result<Gate1Verdict, SimError> {
        let verdict = self
            .evaluate_gate1_promotion(db, baseline, artifact, run_id)
            .await?;
        let rec = PaperVenueAuditRecord {
            meta: AuditRunMeta {
                run_id: run_id.into(),
                workspace_id: baseline.workspace_id(),
                candidate_id: baseline.candidate_id().to_owned(),
                strategy_spec_hash: artifact.strategy_spec_hash().to_owned(),
                venue_name: artifact.venue_name().to_owned(),
                sandbox_endpoint: artifact.sandbox_endpoint().to_owned(),
                started_at: artifact.started_at(),
                ended_at: artifact.ended_at(),
            },
            verdict: verdict.clone(),
            recorded_at: TimestampUs::from_datetime_utc(Utc::now()),
        };
        ledger.record_audit_run(&rec).await?;
        Ok(verdict)
    }
}

/// Non-promotion diagnostic thresholds; cannot mint [`Gate1PromotionCertificate`] or [`Gate1Verdict`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1DiagnosticConfig {
    pub min_elapsed_days: f64,
    pub min_active_rebalance_count: usize,
    pub check_zero_l1_drift: bool,
    pub target_stop_readback_rate: f64,
    pub max_reconciliation_discrepancies: usize,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Gate1DiagnosticReport {
    pub is_promotion_eligible: bool,
    pub diagnostic_passed: bool,
    pub stop_readback_rate: f64,
    pub notes: Vec<Gate1FailureReason>,
}

pub struct Gate1DiagnosticEvaluator(Gate1DiagnosticConfig);

impl Gate1DiagnosticEvaluator {
    pub fn new(cfg: Gate1DiagnosticConfig) -> Result<Self, SimError> {
        let r = norm_finite(cfg.target_stop_readback_rate, "rate")?;
        if norm_finite(cfg.min_elapsed_days, "days")? < 0.0 || !(0.0..=1.0).contains(&r) {
            return Err(SimError::InvalidInput("invalid diagnostic config".into()));
        }
        Ok(Self(cfg))
    }

    pub fn diagnose(&self, i: &Gate1Input) -> Result<Gate1DiagnosticReport, SimError> {
        use Gate1FailureReason as F;
        let (days, l1) = (
            norm_finite(i.elapsed_days, "elapsed_days")?,
            norm_finite(i.max_abs_l1_drift, "max_abs_l1_drift")?,
        );
        if days < 0.0 || l1 < 0.0 || i.stop_orders_confirmed > i.stop_orders_expected {
            return Err(SimError::InvalidInput("invalid Gate1Input".into()));
        }
        let (c, mut notes) = (&self.0, Vec::new());
        let mut push_if = |cond: bool, f: F| {
            if cond {
                notes.push(f);
            }
        };
        push_if(
            days < c.min_elapsed_days,
            F::InsufficientDuration {
                elapsed_days: days,
                required_days: c.min_elapsed_days,
            },
        );
        push_if(
            i.active_rebalance_count < c.min_active_rebalance_count,
            F::InsufficientRebalances {
                count: i.active_rebalance_count,
                required: c.min_active_rebalance_count,
            },
        );
        push_if(
            c.check_zero_l1_drift
                && (i.l1_bars_compared == 0 || l1 != 0.0 || i.l1_digest_mismatches > 0),
            if i.l1_bars_compared == 0 {
                F::MissingL1SignalComparison
            } else {
                F::NonZeroL1SignalDrift {
                    max_abs_l1_drift: l1,
                    digest_mismatches: i.l1_digest_mismatches,
                }
            },
        );
        let rate = if i.stop_orders_expected == 0 {
            1.0
        } else {
            i.stop_orders_confirmed as f64 / i.stop_orders_expected as f64
        };
        push_if(
            i.stop_orders_expected > 0 && rate < c.target_stop_readback_rate,
            F::IncompleteStopReadback {
                confirmed: i.stop_orders_confirmed,
                expected: i.stop_orders_expected,
                rate,
                required_rate: c.target_stop_readback_rate,
            },
        );
        push_if(
            i.reconciliation_discrepancies > c.max_reconciliation_discrepancies,
            F::UnreconciledDiscrepancies {
                count: i.reconciliation_discrepancies,
                max_allowed: c.max_reconciliation_discrepancies,
            },
        );
        Ok(Gate1DiagnosticReport {
            is_promotion_eligible: false,
            diagnostic_passed: notes.is_empty(),
            stop_readback_rate: rate,
            notes,
        })
    }
}
