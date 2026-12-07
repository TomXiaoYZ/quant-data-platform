//! Single-binary entry point for `qdp --roles ...`, `qdp bench ...`, and `qdp demo ...`.

use qdp::{CliAction, NodeConfig, QdpRuntime};
use std::process::ExitCode;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("bench") {
        return qdp::bench::cli_main(&args[2..]).await;
    }
    if args.get(1).map(String::as_str) == Some("demo") {
        return qdp::demo::cli_main(&args[2..]).await;
    }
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
    match rt.run_until_shutdown(wait_shutdown_signal()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("runtime failed: {err}");
            ExitCode::FAILURE
        }
    }
}

async fn wait_shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                let _ = s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}
