//! Quant application MCP tool extension (`qdp_api::McpToolExtension`):
//! `indicator.compile_and_audit`, `backtest.evaluate_trial`, `cleanroom.verify_proof`.

use async_trait::async_trait;
use qdp_api::{McpToolError, McpToolExtension, McpToolSpec};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::quant_lab::{
    BacktestRunReq, LabError, QuantLabState, RegisterIndicatorReq, VerifyProofReq,
    compile_audit_and_maybe_register, evaluate_backtest_trial, verify_proof_payload,
};

pub const QUANT_MCP_EXTENSION_NAME: &str = "qdp-quant-mcp";

const QUANT_TOOLS_JSON: &str = r#"[
  {"name":"indicator.compile_and_audit","description":"Compile Causal-IR v2 expression, infer causal types, run 3-axis invariance audit & checkpoint equivalence check, and optionally register into indicator_specs bound to nl_session_id.","inputSchema":{"type":"object","required":["dsl_source"],"properties":{"indicator_id":{"type":"string"},"dsl_source":{"type":"string"},"nl_session_id":{"type":"string"},"nl_prompt_raw":{"type":"string"},"family_id":{"type":"string"},"workspace_id":{"type":"string"},"audit_mode":{"type":"string","enum":["fast","full"]},"register":{"type":"boolean"}}}},
  {"name":"backtest.evaluate_trial","description":"Run guarded qdp-bt backtest via AccessGateway ReadReceiptV2, commit bt_attempt+bt_result to MeteredTrialLedger, and adjudicate N_eff / DSR / LORD++ / BigRational orthogonal gate.","inputSchema":{"type":"object","required":["candidate_id","table_fqn","symbol"],"properties":{"workspace_id":{"type":"string"},"nl_session_id":{"type":"string"},"family_id":{"type":"string"},"candidate_id":{"type":"string"},"trial_id":{"type":"string"},"table_fqn":{"type":"string"},"symbol":{"type":"string"},"strategy_preset":{"type":"string"},"indicator_spec_hash":{"type":"string"},"dsl_source":{"type":"string"},"signal_threshold":{"type":"number"},"asset_mode":{"type":"string","enum":["linear_perp","spot"]},"initial_cash":{"type":"number"},"periods_per_year":{"type":"number"},"incumbent_returns":{"type":"array","items":{"type":"array","items":{"type":"number"}}}}}},
  {"name":"cleanroom.verify_proof","description":"Verify a closed-schema ProofBundle hash chain, PublicReadReceipt signatures, and TrialJudge Ed25519 signature offline.","inputSchema":{"type":"object","required":["proof_bundle"],"properties":{"proof_bundle":{"type":"object"},"gate_verifying_key_hex":{"type":"string"},"judge_verifying_key_hex":{"type":"string"}}}}
]"#;

pub struct QuantMcpExtension {
    state: QuantLabState,
}

impl QuantMcpExtension {
    pub fn new(state: QuantLabState) -> Self {
        Self { state }
    }
}

#[derive(Deserialize)]
struct CompileAuditArgs {
    indicator_id: Option<String>,
    dsl_source: String,
    nl_session_id: Option<String>,
    nl_prompt_raw: Option<String>,
    family_id: Option<String>,
    workspace_id: Option<String>,
    audit_mode: Option<String>,
    #[serde(default)]
    register: bool,
}

fn map_err(e: LabError) -> McpToolError {
    match e {
        LabError::BadRequest(m) => McpToolError::InvalidParams(m),
        LabError::CausalCompile(err) => McpToolError::ToolError(err.to_string()),
        LabError::CausalAudit(m)
        | LabError::Forbidden(m)
        | LabError::NotFound(m)
        | LabError::Unauthorized(m)
        | LabError::Conflict(m)
        | LabError::InsufficientCoverage { message: m, .. } => McpToolError::ToolError(m),
        LabError::Internal => McpToolError::Internal,
    }
}

#[async_trait]
impl McpToolExtension for QuantMcpExtension {
    fn name(&self) -> &str {
        QUANT_MCP_EXTENSION_NAME
    }
    fn tools(&self) -> Vec<McpToolSpec> {
        serde_json::from_str(QUANT_TOOLS_JSON).unwrap_or_default()
    }
    async fn call_tool(
        &self,
        tool_name: &str,
        principal: Option<&str>,
        arguments: Value,
    ) -> Option<Result<Value, McpToolError>> {
        let bad = |e: serde_json::Error| McpToolError::InvalidParams(format!("invalid args: {e}"));
        match tool_name {
            "indicator.compile_and_audit" => {
                let a: CompileAuditArgs = match serde_json::from_value(arguments) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(bad(e))),
                };
                if a.register {
                    if principal.is_none() {
                        return Some(Err(McpToolError::ToolError(
                            "Authentication required".into(),
                        )));
                    }
                    if a.nl_session_id
                        .as_deref()
                        .map(str::trim)
                        .unwrap_or("")
                        .is_empty()
                    {
                        return Some(Err(McpToolError::InvalidParams(
                            "`nl_session_id` UUID required when `register` is true".into(),
                        )));
                    }
                }
                let req = RegisterIndicatorReq {
                    indicator_id: a.indicator_id.unwrap_or_else(|| "mcp_indicator".into()),
                    dsl_source: a.dsl_source,
                    nl_session_id: a
                        .nl_session_id
                        .unwrap_or_else(|| Uuid::new_v4().to_string()),
                    nl_prompt_raw: a.nl_prompt_raw,
                    family_id: a.family_id,
                    workspace_id: a.workspace_id,
                    audit_mode: a.audit_mode,
                };
                Some(
                    compile_audit_and_maybe_register(&self.state, req, a.register)
                        .await
                        .map_err(map_err),
                )
            }
            "backtest.evaluate_trial" => {
                let Some(who) = principal else {
                    return Some(Err(McpToolError::ToolError(
                        "Authentication required".into(),
                    )));
                };
                let req: BacktestRunReq = match serde_json::from_value(arguments) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(bad(e))),
                };
                Some(
                    evaluate_backtest_trial(&self.state, who, true, req)
                        .await
                        .map_err(map_err),
                )
            }
            "cleanroom.verify_proof" => {
                let req: VerifyProofReq = match serde_json::from_value(arguments) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(bad(e))),
                };
                Some(verify_proof_payload(&self.state, req).map_err(map_err))
            }
            _ => None,
        }
    }
}
