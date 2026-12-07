//! Single-binary entrypoint for `qdp-demo` (full-suite zero-Docker 3-second demo).

use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    qdp_demo::cli_main(std::env::args()).await
}
