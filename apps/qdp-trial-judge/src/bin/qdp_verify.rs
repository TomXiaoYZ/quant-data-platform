//! Offline zero-database verification CLI for `ProofBundle` JSON artifacts.
//! Strictly requires independent external trust anchors (`--gate-pubkey` + `--judge-pubkey` or `--trust-anchors`).

use qdp_trial_judge::judge::parse_verifying_key_hex as parse_vk;
use qdp_trial_judge::{TrustAnchors, verify_proof_bundle_json};
use std::{env, fs, process::ExitCode};
fn run() -> Result<(), String> {
    let mut args = env::args().skip(1);
    let first = args.next().ok_or("usage: qdp-verify [verify] <bundle.json> (--gate-pubkey <hex> --judge-pubkey <hex> | --trust-anchors <file>)")?;
    let path = if first == "verify" {
        args.next().ok_or("missing <bundle.json>")?
    } else {
        first
    };
    let (mut gate_vk, mut judge_vk) = (None, None);
    let pk = |s: &str, l: &str| parse_vk(s, l).map_err(|e| e.to_string());
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--gate-pubkey" => {
                gate_vk = Some(pk(
                    &args.next().ok_or("missing --gate-pubkey")?,
                    "--gate-pubkey",
                )?)
            }
            "--judge-pubkey" => {
                judge_vk = Some(pk(
                    &args.next().ok_or("missing --judge-pubkey")?,
                    "--judge-pubkey",
                )?)
            }
            "--trust-anchors" => {
                let ap = args.next().ok_or("missing --trust-anchors path")?;
                let raw = fs::read(&ap).map_err(|e| format!("read `{ap}`: {e}"))?;
                let a: TrustAnchors =
                    serde_json::from_slice(&raw).map_err(|e| format!("bad anchors `{ap}`: {e}"))?;
                gate_vk = Some(pk(&a.gate_verifying_key_hex, "gate_verifying_key_hex")?);
                judge_vk = Some(pk(&a.judge_verifying_key_hex, "judge_verifying_key_hex")?);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    let (g, j) = (
        gate_vk.ok_or("missing required --gate-pubkey or --trust-anchors")?,
        judge_vk.ok_or("missing required --judge-pubkey or --trust-anchors")?,
    );
    let raw = fs::read(&path).map_err(|e| format!("read `{path}`: {e}"))?;
    let b = verify_proof_bundle_json(&raw, &g, &j).map_err(|e| e.to_string())?;
    let (cid, fam, v, s) = (
        &b.candidate_id,
        &b.family_id,
        b.verdict.as_str(),
        &b.stats_summary,
    );
    println!(
        "OK: candidate={cid} family={fam} verdict={v} n_eff={:.4} dsr={:.4} chain_len={} receipts={}",
        s.n_eff,
        s.dsr,
        b.ledger_chain.len(),
        b.receipts.len(),
    );
    Ok(())
}
fn main() -> ExitCode {
    if let Err(err) = run() {
        eprintln!("VERIFY FAILED: {err}");
        return ExitCode::from(1);
    }
    ExitCode::SUCCESS
}
