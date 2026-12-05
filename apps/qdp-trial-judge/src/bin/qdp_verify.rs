//! Offline zero-database verification CLI for `ProofBundle` JSON artifacts.
//!
//! Usage:
//!   qdp-verify verify <bundle.json> [--gate-pubkey <hex>] [--judge-pubkey <hex>]
//!   qdp-verify <bundle.json> [--gate-pubkey <hex>] [--judge-pubkey <hex>]

use std::{env, fs, process::ExitCode};

use ed25519_dalek::VerifyingKey;
use qdp_trial_judge::verify_proof_bundle_json;

fn parse_key(hex_str: &str, flag: &str) -> Result<VerifyingKey, String> {
    let raw = hex::decode(hex_str.trim()).map_err(|_| format!("invalid hex for {flag}"))?;
    let arr: [u8; 32] = raw
        .try_into()
        .map_err(|_| format!("expected 32-byte Ed25519 public key for {flag}"))?;
    VerifyingKey::from_bytes(&arr).map_err(|_| format!("invalid Ed25519 key for {flag}"))
}

fn run() -> Result<String, String> {
    let mut args = env::args().skip(1).peekable();
    let Some(first) = args.next() else {
        return Err(
            "usage: qdp-verify [verify] <bundle.json> [--gate-pubkey <hex>] [--judge-pubkey <hex>]"
                .into(),
        );
    };
    let path = if first == "verify" {
        args.next()
            .ok_or_else(|| "missing <bundle.json> path after `verify`".to_string())?
    } else {
        first
    };

    let mut gate_vk: Option<VerifyingKey> = None;
    let mut judge_vk: Option<VerifyingKey> = None;
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--gate-pubkey" => {
                let val = args
                    .next()
                    .ok_or_else(|| "missing value for --gate-pubkey".to_string())?;
                gate_vk = Some(parse_key(&val, "--gate-pubkey")?);
            }
            "--judge-pubkey" => {
                let val = args
                    .next()
                    .ok_or_else(|| "missing value for --judge-pubkey".to_string())?;
                judge_vk = Some(parse_key(&val, "--judge-pubkey")?);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }

    let raw = fs::read(&path).map_err(|e| format!("failed to read `{path}`: {e}"))?;
    let bundle = verify_proof_bundle_json(&raw, gate_vk.as_ref(), judge_vk.as_ref())
        .map_err(|e| e.to_string())?;

    Ok(format!(
        "OK: candidate={} family={} verdict={} n_eff={:.4} dsr={:.4} chain_len={} receipts={}",
        bundle.candidate_id,
        bundle.family_id,
        bundle.verdict.as_str(),
        bundle.stats_summary.n_eff,
        bundle.stats_summary.dsr,
        bundle.ledger_chain.len(),
        bundle.receipts.len(),
    ))
}

fn main() -> ExitCode {
    match run() {
        Ok(msg) => {
            println!("{msg}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("VERIFY FAILED: {err}");
            ExitCode::from(1)
        }
    }
}
