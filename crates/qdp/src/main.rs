//! Single-binary entry point for `qdp --roles ...`.

use qdp::{CliAction, NodeConfig, QdpRuntime};
use std::process::ExitCode;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> ExitCode {
    let cfg = match NodeConfig::from_args_and_env(std::env::args(), |k| std::env::var(k).ok()) {
        Ok(CliAction::PrintAndExit(text)) => {
            println!("{text}");
            return ExitCode::SUCCESS;
        }
        Ok(CliAction::Run(cfg)) => *cfg,
        Err(err) => {
            eprintln!("error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let rt = match QdpRuntime::start(cfg, Vec::new(), CancellationToken::new()).await {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("startup failed: {err}");
            return ExitCode::FAILURE;
        }
    };
    let _ = tokio::signal::ctrl_c().await;
    rt.shutdown().await;
    ExitCode::SUCCESS
}
