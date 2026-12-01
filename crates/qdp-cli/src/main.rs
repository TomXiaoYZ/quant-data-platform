use std::process::ExitCode;

fn main() -> ExitCode {
    match std::env::args().nth(1).as_deref() {
        Some("--version" | "-V") => println!("qdp {}", env!("CARGO_PKG_VERSION")),
        Some("--help" | "-h") => println!(
            "qdp {} — Quant Data Platform CLI",
            env!("CARGO_PKG_VERSION")
        ),
        Some(other) => {
            eprintln!("unknown argument: {other}");
            return ExitCode::FAILURE;
        }
        _ => println!(
            "qdp {} — Quant Data Platform CLI",
            env!("CARGO_PKG_VERSION")
        ),
    }
    ExitCode::SUCCESS
}
