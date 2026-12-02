# Quant Data Platform (QDP)

**English** | **[简体中文](./README.zh-CN.md)** | **[Architecture Index](./docs/INDEX.md)**

> **A 100% Pure-Rust, Single-Binary Open Lakehouse & Read-Metered Trading OS for AI-Native Quantitative Research.**
>
> *Zero JVM · Zero Server-Side Python · Zero Bundled C++ · Apache Iceberg v2 + Apache DataFusion + Built-In Epistemic Cleanroom.*

[![License: Apache-2.0](https://img.shields.io/badge/License-Apache_2.0-2563eb.svg)](./LICENSE)
[![Rust: Edition 2024](https://img.shields.io/badge/Rust-Edition_2024-f59e0b.svg)](#workspace-architecture-two-layers-platform-core--quant-apps)
[![Lakehouse: Iceberg v2](https://img.shields.io/badge/Storage-Apache_Iceberg_v2-38bdf8.svg)](./docs/architecture/lakehouse-and-unity-catalog.md)
[![Safety: unsafe_code=forbid](https://img.shields.io/badge/Safety-unsafe__code%3Dforbid-10b981.svg)](#six-engineering-invariants)

---

## Why QDP?

Modern quantitative teams and solo researchers face a painful structural split:

1. **General Lakehouse Stacks Are Too Heavy & Finance-Blind**: Assembling Spark, Trino, Kafka, Flink, Airflow, and DataHub consumes tens of gigabytes of RAM while still lacking native point-in-time (`event_time` vs. `available_at`) semantics, exchange half-day calendars, corporate action guards, and WebSocket gap recovery.
2. **Backtest Libraries Ignore Data Engineering & Live Parity**: Standalone Python backtesters leave data cleaning, feature pipelines, and live execution disconnected—forcing teams to rewrite indicators and portfolio logic across research, paper trading, and live gateways.
3. **AI Coding Agents Amplify Overfitting**: In the era of LLM agents, running 5,000 backtest permutations overnight is trivial. Existing frameworks rely on **self-reported** trial counts, turning automated research into an industrial p-hacking machine.

**QDP** unifies a **Lakehouse Data Platform** (Medallion storage, Unity-style catalog & lineage, calendar DAG scheduler, interactive SQL + chart IDE, causal NL-to-Indicator compiler) with an **Isomorphic Four-Stage Trading Engine** (`Backtest → Paper-Sim → Paper-Venue → Air-Gapped Live`) inside **a single ~65 MB static Rust binary**—guarded by a cryptographic **Read-Metered Cleanroom** where the data gate counts your trials, not the agent.

![QDP System Architecture](./docs/assets/qdp-system-architecture.svg)

---

## Core Architectural Pillars

### 1. Single-Binary Pure-Rust Lakehouse (`qdp-lake` + `Apache DataFusion`)
- **Open Storage, Zero Middleware Zoo**: Native Apache Iceberg v2 tables over local disk (`file://`), Google Cloud Storage (`gs://`), or AWS S3 (`s3://`) via Rust `object_store`. No Trino, no JVM REST catalog, no Kafka.
- **Bounded-Memory SQL & Analytics**: Embedded pure-Rust **Apache DataFusion** with `FairSpillPool` byte-exact memory caps and SSD spill, snapshot-pinned SQL execution, and zero-copy Arrow integration.
- **Quant Unity Catalog**: Single PostgreSQL 16 (or embedded SQLite in Zero-Docker mode) schema managing Iceberg `SqlCatalog` pointers, SCD2 temporal Instrument Master, symbol conversion mappings, NL indicator provenance, and end-to-end lineage from raw ingestion batches down to live accounts.

![5-Layer Lakehouse & Quant Unity Catalog](./docs/assets/qdp-lakehouse-unity-catalog.svg)

### 2. 7×24 Authoritative Stream Seal & Fail-Closed Ingestion (`qdp-runner`)
- **Authoritative Bar Sealing**: Combines real-time WebSocket feeds (MarkPrice, BBO, kline confirm) with `close + δ` authoritative REST verification to advance a monotonic `sealed_upto` watermark.
- **Zero Dirty Recursive State**: During network disconnects, `sealed_upto` halts in place so stateful recursive indicators never ingest partial or gapped bars. A `DATA_DEGRADED` hard decision gate at rebalance time forces `HOLD` until gaps are backfilled while server-side `MarkPrice` stops remain active.

![7x24 Stream Seal State Machine](./docs/assets/qdp-stream-seal-fsm.svg)

### 3. Dual-Tier Causal Indicator Engine & Read-Metered Cleanroom
- **One Execution Truth**: Both declarative natural-language/DSL indicators (`Causal-IR v2`) and complex multi-field stateful Rust indicators compile down to a **single incremental `Indicator::update(&mut State, &ClosedBar, &dyn AsOfCtx)` fold**. Historical backfills simply replay the exact same state machine in parallel across symbols, proven bit-exact via CI checkpoint-resume equivalence tests.
- **Compile-Time & 3-Axis Perturbation Anti-Lookahead Gates**: Rejects negative lags, unbounded global normalization, survivorship-biased static universes, unclosed higher-timeframe bars, and `period_end` filing leaks before registration.
- **Epistemic Immunity (`ReadReceipt v2` + `MeteredTrialLedger`)**: Every evaluation against returns must pass through `GuardedMarketReader`, issuing an Ed25519-signed `ReadReceipt` and recording an immutable hash-chained trial entry governed by eigenvalue effective trial counts ($N_{\text{eff}}$), Deflated Sharpe, **LORD++ online FDR**, and an exact `BigRational` orthogonal portfolio increment gate.

![Dual-Tier Causal Indicator & Cleanroom](./docs/assets/qdp-causal-cleanroom.svg)

### 4. Isomorphic Trading Lifecycle & Zero-Trust Air-Gapped Execution
- **Zero-Rewrite Promotion**: Implement `Strategy::on_bar() -> TargetPortfolio` once. Runtime engines handle multi-sleeve signed netting, anti-chasing rebalance windows, lot-step protection, durable intent WAL, server-side `MarkPrice` stop readback, cashflow-immune **Unit NAV** circuit breakers (`-25% HALF` / `-35% HARD_KILL`), and daily `L1..L4` causal forward drift attribution.
- **Zero-Trust Execution Isolation**: The Web IDE and MCP Agent control plane hold **zero exchange write keys**, and the live execution host opens **zero inbound ports**. The live binary (`qdp-exec`) only pulls and verifies offline Ed25519-signed `PromotionPackage` bundles (guarded by local Gate 2 dual locks) and browser **WebAuthn hardware passkey** signed risk-reducing `KillOrder` intents.

![Isomorphic Lifecycle & Zero-Trust Boundary](./docs/assets/qdp-isomorphic-lifecycle.svg)

---

## Workspace Architecture (Two Layers: Platform Core + Quant Apps)

Per [ADR-0002](./docs/adr/0002-big-data-lakehouse-first-architecture.md), one Cargo workspace is split into two layers with a one-way dependency: `crates/*` is the open, horizontally scalable lakehouse platform and never depends on `apps/*`; `apps/*` is the optional quant suite built on top. `scripts/check_layer_deps.py` enforces zero `crates/* -> apps/*` edges in tests and CI.

**Platform Core (`crates/*`)**

| Crate | Responsibility |
|---|---|
| `qdp-core` | Bitemporal types, `ClosedBar`/`PartialBar` with explicit `PriceDomain` (`PositiveOnly` / `Signed`), `AsOfCtx`, calendars, telemetry naming contract |
| `qdp-catalog` | Table registry, single-writer ownership, `access_class` (`open` / `metered` / `protected`), read-only Iceberg REST catalog |
| `qdp-lake` | Iceberg v2 commit kernel (`file://` / `gs://` / `s3://`), semantic conflict checks, table maintenance |
| `qdp-access` | Data access gateway: PIT and holdout pruning, `ReadReceipt v2`, signed `ScanTask`, trial ledger |
| `qdp-query` | Resident Apache DataFusion session, statistics pruning, metadata cache, Flight SQL |
| `qdp-ingest` | Batch connectors, stream collection, 1-minute object-store WAL segments with 15-minute lake commits |
| `qdp-etl` / `qdp-quality` / `qdp-scheduler` | Transform, typestate quality gates, partition-lease scheduling |
| `qdp-control` / `qdp-cli` | Control API and the unified `qdp --roles ...` static binary |

Transitional shells `qdp-cleanroom`, `qdp-connectors` and `qdp-runner` still live in `crates/` and fold into `qdp-access`, `apps/qdp-trial-judge`, `qdp-ingest` and `apps/qdp-sim` in later milestones.

**Quant Application Suite (`apps/*`)**

| Crate | Responsibility |
|---|---|
| `qdp-indicators` | Single `Indicator` incremental fold trait, checkpoint serialization |
| `qdp-causal-ir` | `Causal-IR v2` parser, static causal type rules, dynamic perturbation audit |
| `qdp-trial-judge` | Effective trial count, DSR/PSR, `LORD++` online FDR |
| `qdp-strategy` | `Strategy` trait, `DecisionCtx`, `TargetPortfolio` |
| `qdp-bt` | Deterministic backtest kernel and accounting primitives |
| `qdp-sim` | Paper simulation and venue rehearsal |
| `qdp-exec` | Air-gapped live execution with zero inbound ports |

---|---|---|
| `qdp-core` | Domain | `ClosedBar`/`PartialBar` types, `AsOfCtx`, SCD2 Instrument Master, NYSE/Crypto calendars, watermarks |
| `qdp-lake` | Storage | Apache Iceberg v2 reader & single-writer Partition-Atomic Committer (`file://` / `gs://` / `s3://`), `SqlCatalog` CAS |
| `qdp-query` | Compute | Embedded Apache DataFusion engine, `FairSpillPool`, snapshot-pinned views, read-only SQL guard, PIT UDFs |
| `qdp-connectors` | Ingestion | Async batch & stream connectors (equities, regulatory filings zip/gzip, derivatives WS+REST, synthetic generator) |
| `qdp-etl` | Transform | Streaming filing state-transition RLE compressor, XBRL parser, `Decimal128` corporate action adjustment engine |
| `qdp-quality` | Governance | Compile-time typestate quality gate (`Staged → Gate::enforce → Committable`) blocking corrupt partitions |
| `qdp-scheduler` | Orchestration | `sqlx` partition matrix, NYSE half-day & 24×7 crypto calendar triggers, DAG dependencies, retries & SSE progress |
| `qdp-indicators` | Features | Single `Indicator` incremental fold trait (scalar + discrete `Tag` regime bands), checkpoint serialization |
| `qdp-causal-ir` | Compiler | `Causal-IR v2` parser, 7 static causal type rules, 3-axis dynamic perturbation audit, NL-to-DSL workflow |
| `qdp-cleanroom` | Epistemics | `GuardedMarketReader`, Ed25519 `ReadReceipt v2`, `MeteredTrialLedger` (`LORD++` / `BigRational` Gram gate), `forward_watchdog` |
| `qdp-strategy` | Alpha | `Strategy` trait, `DecisionCtx` (truncated at construction), `TargetPortfolio` |
| `qdp-bt` | Backtest | Deterministic event-driven & Rayon batch kernel, linear perpetual & yield-collateral accounting primitives |
| `qdp-runner` | Streaming | 7×24 collector, REST authoritative seal, `DATA_DEGRADED` gate, `Paper-Sim` shadow race & `Paper-Venue` engine |
| `qdp-control` | Control | `axum` REST/SSE API, `rust-embed` React 18 5-workspace UI, native Rust MCP JSON-RPC server, WebAuthn challenge |
| `qdp-exec` | Live | Air-gapped execution skeleton, `VenueAdapter`, durable intent WAL, stop readback, Unit NAV breaker, mailbox verifier |
| `qdp-cli` | Binary | Unified `qdp` static binary (`serve`, `worker`, `runner`, `exec`, `demo`, `migrate`, `verify`, `sign`, `kill`) |

*(Optional `bindings/qdp-py` provides a thin `PyO3` client wheel for external Jupyter/marimo notebooks without introducing any server-side Python runtime.)*

---

## Six Engineering Invariants

1. **Single Fold Semantic Truth**: Every indicator—whether compiled from NL/DSL or written as a stateful Rust plugin—executes the exact same `Indicator::update` fold across batch backfills, backtests, paper trading, and live trading.
2. **Single-Writer Table Ownership**: Each Iceberg table has one registered writer (`qdp-runner` owns `stream_bronze.*`; `qdp-worker` owns `bronze/silver/gold/feature.*`; `qdp-control` never mutates lake tables).
3. **Mandatory Read & Trial Metering**: Any return-bearing evaluation must pass through `GuardedMarketReader` and record an immutable `MeteredTrialLedger` entry before execution.
4. **Authoritative Seal Before State Advance**: Indicator states never ingest unsealed or gapped bars; unsealed rebalance windows fail closed to `HOLD`.
5. **Zero-Trust Execution Air-Gap**: Control planes hold zero trading keys; live hosts accept zero inbound connections and verify hardware/offline cryptographic signatures locally.
6. **Compile-Time Alpha & BYOD Isolation**: Public repositories contain 100% Apache-2.0 infrastructure and synthetic market generators (0 bytes of proprietary alpha or redistributed third-party market data). Users link private strategies via Cargo compile-time dependency inversion.

---

## Deployment Profiles

| Profile | Footprint | Idle RAM | Est. Cloud Cost | Target Use Case |
|---|---|---|---|---|
| **1. Zero-Docker Instant Demo** (`qdp demo`) | **1 static binary** (~65 MB, SQLite + `file://`) | ~80–150 MB | **$0** | 3-second local launch with full 5-workspace Web UI & synthetic multi-asset streams |
| **2. Local / Workstation Stack** (`docker compose up`) | **2–3 containers** (`postgres:16-alpine` + `qdp`) | ~250–400 MB | **$0** | Full multi-market research lakehouse + 7×24 stream recording & Paper race |
| **3. Cloud Production** (`deploy/gcp` or `deploy/aws`) | **4 GB Research VM** + Native **GCS/S3** + **2 GB Isolated Live VM** | < 400 MB / < 50 MB | **~$41–$48 / mo** | Unattended production stack; control/research faults never affect live execution |

---

## Documentation & Specifications

> **Project Status**: Architecture & Engineering Specification Phase (`RFC-0008` finalized; `M0` core workspace implementation starting).

- **[Documentation Map (`docs/INDEX.md`)](./docs/INDEX.md)**
- **[ADR-0001: 100% Pure-Rust Single-Binary Architecture](./docs/adr/0001-pure-rust-single-binary-architecture.md)**
- **[ADR-0002: Big-Data Lakehouse-First Two-Layer Architecture](./docs/adr/0002-big-data-lakehouse-first-architecture.md)**
- **[System Overview & 16-Crate Topology](./docs/architecture/system-overview.md)**
- **[Lakehouse, Partition-Atomic Committer & Unity Catalog DDL](./docs/architecture/lakehouse-and-unity-catalog.md)**
- **[Batch/Stream Ingestion, RLE Compression & Typestate Quality Gates](./docs/architecture/ingestion-etl-and-quality.md)**
- **[Dual-Tier Causal Indicators & Read-Metered Cleanroom](./docs/architecture/causal-indicators-and-cleanroom.md)**
- **[Isomorphic Trading Lifecycle & Zero-Trust Execution Security](./docs/architecture/trading-lifecycle-and-zero-trust.md)**
- **[Cloud-Portable Deployment & M0–M5 Engineering Roadmap](./docs/architecture/deployment-and-roadmap.md)**

### Phased Implementation Specifications (`docs/specs/`)

- **[M0-1: Workspace Baseline, `qdp-core` Types & `qdp-lake` Atomic Committer](./docs/specs/2026-12-01-m0-core-and-iceberg-committer.md)**
- **[M0-2: Quant Unity Catalog 11-Table DDL & `qdp-query` DataFusion Engine](./docs/specs/2026-12-01-m0-unity-catalog-and-datafusion.md)**
- **[M0-3: `qdp-cleanroom` Epistemic Judge & `qdp-bt` Accounting Primitives](./docs/specs/2026-12-01-m0-cleanroom-and-backtest-kernel.md)**
- **[M1: `qdp-runner` 7×24 Authoritative Seal, `DATA_DEGRADED` FSM & Compaction](./docs/specs/2026-12-01-m1-streaming-seal-and-ops.md)**
- **[M2: Single `fold` Indicator Kernel, `Causal-IR v2` Compiler & Paper Engines](./docs/specs/2026-12-01-m2-causal-ir-and-paper-trading.md)**
- **[M3: Calendar DAG Scheduler, Batch ETL Oracles, Typestate Gate & `qdp-exec`](./docs/specs/2026-12-01-m3-batch-etl-and-zero-trust-exec.md)**
- **[M4: Control Plane API, Native MCP Server, 5-Workspace Web & Zero-Docker Demo](./docs/specs/2026-12-01-m4-web-mcp-and-cloud-packaging.md)**

---

## License

Licensed under the **[Apache License, Version 2.0](./LICENSE)**. All market data connectors follow a strict **Bring-Your-Own-Data (BYOD)** model—users supply their own API credentials and comply with their respective exchange and data provider terms.
