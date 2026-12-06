//! `Causal-IR v2` static causal compiler, `qdp-indicators` state-machine backend,
//! and three-axis dynamic causal invariance auditing engine.

pub mod audit;
pub mod catalog;
pub mod compiler;
pub mod error;
pub mod runtime;

pub use audit::{
    AsOfDataset, AsOfRunView, AsOfTarget, AuditMode, AuditReport, CrossSectionTarget,
    FundamentalFact, TemporalTarget, ThreeAxisAuditor, synth_bars_on,
};
pub use catalog::{AsOfTableMeta, CausalCatalog, PitUniverseMeta, ResampleCalendar, ResampleFreq};
pub use compiler::{CausalDomain, CausalType, CompileLimits, CompiledPlan, compile_plan};
pub use error::{AuditAxis, AuditFailure, CompileError, DiagnosticCode, LineCol, Span};
pub use runtime::{
    CompiledIrIndicator, CompiledIrState, CrossSectionPanel, PanelCsCtx, PanelOut, PendingBar,
    PitMemberRecord,
};

pub fn compile(
    name: &str,
    src: &str,
    cat: &CausalCatalog,
) -> Result<CompiledIrIndicator, CompileError> {
    compile_with_limits(name, src, cat, CompileLimits::default())
}

pub fn compile_with_limits(
    name: &str,
    src: &str,
    cat: &CausalCatalog,
    lim: CompileLimits,
) -> Result<CompiledIrIndicator, CompileError> {
    let plan = compile_plan(src, cat, lim)?;
    Ok(CompiledIrIndicator::from_plan(name, plan))
}
