//! Compile-time causal diagnostics and three-axis invariance audit failures.

use std::fmt;

use qdp_indicators::FieldValue;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct LineCol {
    pub line: usize,
    pub col: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Span {
    pub start_byte: usize,
    pub end_byte: usize,
    pub start: LineCol,
    pub end: LineCol,
}

impl Span {
    pub const fn merge(self, o: Self) -> Self {
        let (start_byte, end_byte, start, end) = (self.start_byte, o.end_byte, self.start, o.end);
        Self {
            start_byte,
            end_byte,
            start,
            end,
        }
    }
}

impl fmt::Display for Span {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (a, b) = (self.start, self.end);
        write!(f, "{}:{}-{}:{}", a.line, a.col, b.line, b.col)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DiagnosticCode {
    Lag,
    NoGlobal,
    CrossSection,
    Resample,
    AsOf,
    BarBoundary,
    NoArbitraryCode,
    Syntax,
    UndeclaredIdent,
    ForwardOrCycleRef,
    DuplicateBinding,
    DuplicateEmit,
    TypeMismatch,
    LimitExceeded,
}

impl DiagnosticCode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Lag => "E_T_LAG",
            Self::NoGlobal => "E_T_NO_GLOBAL",
            Self::CrossSection => "E_T_CROSS_SECTION",
            Self::Resample => "E_T_RESAMPLE",
            Self::AsOf => "E_T_ASOF",
            Self::BarBoundary => "E_T_BAR_BOUNDARY",
            Self::NoArbitraryCode => "E_T_NO_ARBITRARY_CODE",
            Self::Syntax => "E_SYNTAX",
            Self::UndeclaredIdent => "E_UNDECLARED_IDENT",
            Self::ForwardOrCycleRef => "E_FORWARD_OR_CYCLE_REF",
            Self::DuplicateBinding => "E_DUPLICATE_BINDING",
            Self::DuplicateEmit => "E_DUPLICATE_EMIT",
            Self::TypeMismatch => "E_TYPE_MISMATCH",
            Self::LimitExceeded => "E_LIMIT_EXCEEDED",
        }
    }
    pub(crate) fn err<T>(self, span: Span, m: &str) -> Result<T, CompileError> {
        Err(CompileError::new(self, span, m))
    }
    pub(crate) fn req(self, ok: bool, span: Span, m: &str) -> Result<(), CompileError> {
        if ok { Ok(()) } else { self.err(span, m) }
    }
}

impl fmt::Display for DiagnosticCode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("[{code}] at {span}: {message}")]
pub struct CompileError {
    pub code: DiagnosticCode,
    pub span: Span,
    pub message: String,
}

impl CompileError {
    pub fn new(code: DiagnosticCode, span: Span, msg: impl Into<String>) -> Self {
        let message = msg.into();
        Self {
            code,
            span,
            message,
        }
    }
    pub const fn code_str(&self) -> &'static str {
        self.code.as_str()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AuditAxis {
    Temporal,
    Survivorship,
    AsOf,
}

impl AuditAxis {
    pub const fn code_str(self) -> &'static str {
        match self {
            Self::Temporal => "E_AUDIT_TEMPORAL_LEAK",
            Self::Survivorship => "E_AUDIT_SURVIVORSHIP_LEAK",
            Self::AsOf => "E_AUDIT_ASOF_LEAK",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("[{code}] {indicator} cut={cutpoint} bar={bar_index} field={field}: {detail}")]
pub struct AuditFailure {
    pub axis: AuditAxis,
    pub code: &'static str,
    pub indicator: Box<str>,
    pub cutpoint: usize,
    pub bar_index: usize,
    pub field: Box<str>,
    pub expected: Box<FieldValue>,
    pub actual: Box<FieldValue>,
    pub detail: Box<str>,
}
