# Quant Data Platform (QDP) — Repository & Agent Guidelines

## Scope & Architecture Invariants

QDP is an Apache-2.0 open-source, **100% Pure-Rust** quantitative data lakehouse and read-metered trading platform. Every contribution must uphold six non-negotiable invariants:

1. **`unsafe_code = "forbid"`**: Workspace crates forbid `unsafe` Rust (`bindings/qdp-py` client FFI is the sole isolated exception). No bundled C++ query engines (`duckdb-rs` is excluded; SQL runs on pure-Rust `Apache DataFusion`).
2. **Single Fold Truth**: All indicators execute through `qdp_indicators::Indicator::update` across historical backfills, backtests, paper trading, and live trading.
3. **Single-Writer Lake Ownership**: Every Apache Iceberg v2 table has exactly one owner registered in `catalog_table_owners`; `qdp-control` is strictly read-only against lake tables.
4. **Epistemic Cleanroom**: Return-bearing evaluations must pass through `GuardedMarketReader` (`ReadReceipt v2`) and record an immutable entry in `MeteredTrialLedger` before execution.
5. **Zero-Trust Air-Gap**: Control planes hold zero exchange write credentials; `qdp-exec` opens zero inbound network ports and verifies offline Ed25519 / hardware WebAuthn signatures locally.
6. **Clean-Room Open Source**: Never commit third-party market data bytes, API credentials, personal filesystem paths, or proprietary strategy parameters into this repository.

## Navigation

- Entry point for all design specifications: [`docs/INDEX.md`](./docs/INDEX.md)
- Foundational architecture decision: [`docs/adr/0001-pure-rust-single-binary-architecture.md`](./docs/adr/0001-pure-rust-single-binary-architecture.md)
