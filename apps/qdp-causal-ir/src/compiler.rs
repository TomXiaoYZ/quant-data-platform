//! Tokenizer, Pratt parser, 7-rule static causal typechecker, and acyclic IR lowering.

use std::collections::{BTreeMap, BTreeSet};

use qdp_indicators::FieldKind::{self as Fk, Bool, F64, I64, Tag};
use qdp_indicators::FieldValue as Fv;

use crate::catalog::{
    CausalCatalog, PitUniverseMeta, ResampleCalendar, ResampleFreq, validate_disclosure_time_col,
};
use crate::error::{CompileError, DiagnosticCode as Dc, LineCol, Span};

const ARBITRARY: &str = "eval exec python py sql import __import__ from def class fn lambda compile script shell system subprocess require include js lua wasm unsafe";
const BAR_FIELDS: &str = "open high low close volume mark_close funding_rate";
const BOUND_PRE: &str = "partial_ unsealed_ next_ future_ live_ intraday_";
const BOUND_EX: &str = "partial unsealed partial_bar partialbar last_price live_price mark_price bid_price ask_price observed_at next_bar future_bar";

fn has(list: &str, s: &str) -> bool {
    list.split(' ').any(|w| w == s)
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompileLimits {
    pub max_source_bytes: usize,
    pub max_ast_nodes: usize,
    pub max_ast_depth: usize,
    pub max_window: usize,
}
impl Default for CompileLimits {
    fn default() -> Self {
        Self {
            max_source_bytes: 65_536,
            max_ast_nodes: 1_024,
            max_ast_depth: 64,
            max_window: 10_000,
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CausalDomain {
    Single,
    CrossSection(String),
}
use CausalDomain::{CrossSection as CsDom, Single};
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CausalType {
    pub value_kind: Fk,
    pub warmup_bars: usize,
    pub domain: CausalDomain,
}
fn cty(value_kind: Fk, warmup_bars: usize, domain: CausalDomain) -> CausalType {
    CausalType {
        value_kind,
        warmup_bars,
        domain,
    }
}
/// Lowered IR opcodes (`Unary.0`: not; `Lag.0`: 0=lag,1=diff,2=pct; `Rolling.0`: 0..5=roll,6=ema,7=rma; `CsStat.0`: zscore).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum IrOp {
    Literal(Fv),
    BarField(u8),
    Unary(bool, usize),
    Binary(BinOp, usize, usize),
    IfElse(usize, usize, usize),
    Lag(u8, usize, usize, usize),
    Rolling(u8, usize, usize, usize),
    Expanding(bool, usize, usize),
    ResampleClosed(usize, ResampleFreq, ResampleCalendar, u8, usize),
    AsOf(String, String, Fk),
    CsStat(bool, usize, String),
    CsNeutralize(usize, usize, Fk, String),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IrNode {
    pub op: IrOp,
    pub ty: CausalType,
}
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CompiledPlan {
    pub nodes: Vec<IrNode>,
    pub emits: BTreeMap<String, (usize, CausalType)>,
    pub warmup_bars: usize,
    pub universes: BTreeSet<String>,
    pub asof_refs: BTreeSet<(String, String)>,
    pub universe_bindings: BTreeMap<String, PitUniverseMeta>,
    pub asof_bindings: BTreeMap<(String, String), (String, Fk)>,
}
fn enc(o: &mut Vec<u8>, hdr: &[u8], ns: &[u64], ss: &[&str]) {
    o.extend_from_slice(hdr);
    for &x in ns {
        o.extend_from_slice(&x.to_be_bytes());
    }
    for &s in ss {
        o.extend_from_slice(&(s.len() as u64).to_be_bytes());
        o.extend_from_slice(s.as_bytes());
    }
}
fn enc_ty(o: &mut Vec<u8>, t: &CausalType) {
    let (k, w) = (t.value_kind as u8, t.warmup_bars as u64);
    match &t.domain {
        Single => enc(o, &[k, 0], &[w], &[]),
        CsDom(u) => enc(o, &[k, 1], &[w], &[u]),
    }
}
fn enc_op(o: &mut Vec<u8>, op: &IrOp) {
    match op {
        IrOp::Literal(Fv::Null) => enc(o, &[1, 0], &[], &[]),
        IrOp::Literal(v @ Fv::F64(_)) => match v.as_f64() {
            Some(c) => enc(o, &[1, 1], &[c.to_bits()], &[]),
            None => enc(o, &[1, 0], &[], &[]),
        },
        IrOp::Literal(Fv::I64(n)) => enc(o, &[1, 2], &[*n as u64], &[]),
        IrOp::Literal(Fv::Bool(b)) => enc(o, &[1, 3, u8::from(*b)], &[], &[]),
        IrOp::Literal(Fv::Tag(s)) => enc(o, &[1, 4], &[], &[s]),
        IrOp::BarField(bf) => enc(o, &[2, *bf], &[], &[]),
        IrOp::Unary(n, a) => enc(o, &[3, u8::from(*n)], &[*a as u64], &[]),
        IrOp::Binary(b, l, r) => enc(o, &[4, *b as u8], &[*l as u64, *r as u64], &[]),
        IrOp::IfElse(c, t, e) => enc(o, &[5], &[*c as u64, *t as u64, *e as u64], &[]),
        IrOp::Lag(m, a, k, s) => enc(o, &[6, *m], &[*a as u64, *k as u64, *s as u64], &[]),
        IrOp::Rolling(k, a, w, s) => enc(o, &[7, *k], &[*a as u64, *w as u64, *s as u64], &[]),
        IrOp::Expanding(sd, a, s) => enc(o, &[8, u8::from(*sd)], &[*a as u64, *s as u64], &[]),
        IrOp::ResampleClosed(a, f, c, g, s) => enc(
            o,
            &[9, *f as u8, *c as u8, *g],
            &[*a as u64, *s as u64],
            &[],
        ),
        IrOp::AsOf(s, f, k) => enc(o, &[10, *k as u8], &[], &[s, f]),
        IrOp::CsStat(z, a, u) => enc(o, &[11, u8::from(*z)], &[*a as u64], &[u]),
        IrOp::CsNeutralize(a, by, bk, u) => {
            enc(o, &[12, *bk as u8], &[*a as u64, *by as u64], &[u])
        }
    }
}
impl CompiledPlan {
    /// Canonical byte encoding of lowered IR + referenced PIT/AsOf catalog bindings.
    pub fn canonical_bytes(&self) -> Vec<u8> {
        let mut o = Vec::with_capacity(256 + self.nodes.len() * 24);
        let h = [self.warmup_bars as u64, self.nodes.len() as u64];
        enc(&mut o, b"QDP_CAUSAL_IR_V2", &h, &[]);
        for n in &self.nodes {
            enc_op(&mut o, &n.op);
            enc_ty(&mut o, &n.ty);
        }
        enc(&mut o, &[], &[self.emits.len() as u64], &[]);
        for (name, (id, ty)) in &self.emits {
            enc(&mut o, &[], &[*id as u64], &[name]);
            enc_ty(&mut o, ty);
        }
        enc(&mut o, &[], &[self.universe_bindings.len() as u64], &[]);
        for (id, m) in &self.universe_bindings {
            enc(
                &mut o,
                &[],
                &[],
                &[
                    id,
                    &m.universe_id,
                    &m.effective_from_col,
                    &m.effective_to_col,
                    &m.available_at_col,
                ],
            );
        }
        enc(&mut o, &[], &[self.asof_bindings.len() as u64], &[]);
        for ((s, f), (col, k)) in &self.asof_bindings {
            enc(&mut o, &[*k as u8], &[], &[s, f, col]);
        }
        o
    }
}
#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Lit(Fv),
    Sym(u8),
    Op(BinOp),
    Eof,
}
#[derive(Debug, Clone)]
struct Token(Tok, Span);
enum VK {
    Node(usize, CausalType, bool),
    Ident(String),
    Member(String, String),
    List,
}
struct Val(VK, Span);
type Res<T> = Result<T, CompileError>;
type Arg = (Option<(String, Span)>, Val);
fn lc(src: &str, byte: usize) -> LineCol {
    let s = &src[..byte.min(src.len())];
    let line = s.bytes().filter(|&c| c == b'\n').count() + 1;
    let col = s.rsplit('\n').next().map_or(0, |r| r.chars().count()) + 1;
    LineCol { line, col }
}
fn span_of(src: &str, start_byte: usize, end_byte: usize) -> Span {
    let (start, end) = (lc(src, start_byte), lc(src, end_byte));
    Span {
        start_byte,
        end_byte,
        start,
        end,
    }
}
fn match_op(b: &[u8]) -> Option<(BinOp, usize)> {
    Some(match b {
        [b'=', b'=', ..] => (BinOp::Eq, 2),
        [b'!', b'=', ..] => (BinOp::Ne, 2),
        [b'<', b'=', ..] => (BinOp::Le, 2),
        [b'>', b'=', ..] => (BinOp::Ge, 2),
        [b'&', b'&', ..] => (BinOp::And, 2),
        [b'|', b'|', ..] => (BinOp::Or, 2),
        [b'+', ..] => (BinOp::Add, 1),
        [b'-', ..] => (BinOp::Sub, 1),
        [b'*', ..] => (BinOp::Mul, 1),
        [b'/', ..] => (BinOp::Div, 1),
        [b'<', ..] => (BinOp::Lt, 1),
        [b'>', ..] => (BinOp::Gt, 1),
        _ => return None,
    })
}
fn tokenize(src: &str) -> Res<Vec<Token>> {
    let (b, mut i, mut out) = (src.as_bytes(), 0usize, Vec::new());
    while i < b.len() {
        if b[i].is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if b.get(i..i + 2) == Some(b"//") {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        let sb = i;
        let tok = if let Some((op, step)) = match_op(&b[i..]) {
            i += step;
            Tok::Op(op)
        } else if b"(){}[],:;=.!".contains(&b[i]) {
            i += 1;
            Tok::Sym(b[sb])
        } else if b[i] == b'"' {
            i += 1;
            let (mut s, mut closed) = (String::new(), false);
            while let Some(ch) = src[i..].chars().next() {
                i += ch.len_utf8();
                match ch {
                    '"' => {
                        closed = true;
                        break;
                    }
                    '\n' => break,
                    '\\' => {
                        let e = match src[i..].chars().next() {
                            Some(e @ ('"' | '\\')) => e,
                            Some('n') => '\n',
                            Some('t') => '\t',
                            _ => return Dc::Syntax.err(span_of(src, sb, i), "bad esc"),
                        };
                        s.push(e);
                        i += 1;
                    }
                    _ => s.push(ch),
                }
            }
            Dc::Syntax.req(closed, span_of(src, sb, i), "unclosed str")?;
            Tok::Lit(Fv::Tag(s))
        } else if b[i].is_ascii_digit() {
            let is_num_ch = |c: &u8| c.is_ascii_digit() || matches!(c, b'.' | b'e' | b'E');
            while b.get(i).is_some_and(is_num_ch) {
                let exp = matches!(b[i], b'e' | b'E') && matches!(b.get(i + 1), Some(b'+' | b'-'));
                i += 1 + usize::from(exp);
            }
            let (sp, s) = (span_of(src, sb, i), &src[sb..i]);
            let syn = |m| CompileError::new(Dc::Syntax, sp, m);
            if !s.contains(['.', 'e', 'E']) {
                Tok::Lit(Fv::I64(s.parse().map_err(|_| syn("i64"))?))
            } else {
                let v: f64 = s.parse().map_err(|_| syn("f64"))?;
                Dc::Syntax.req(v.is_finite(), sp, "non-finite")?;
                Tok::Lit(Fv::f64_or_null(v))
            }
        } else if b[i].is_ascii_alphabetic() || b[i] == b'_' {
            while i < b.len() && (b[i].is_ascii_alphanumeric() || b[i] == b'_') {
                i += 1;
            }
            match &src[sb..i] {
                "true" => Tok::Lit(Fv::Bool(true)),
                "false" => Tok::Lit(Fv::Bool(false)),
                "and" => Tok::Op(BinOp::And),
                "or" => Tok::Op(BinOp::Or),
                w => Tok::Ident(w.to_owned()),
            }
        } else {
            i += src[i..].chars().next().map_or(1, char::len_utf8);
            return Dc::Syntax.err(span_of(src, sb, i), "unexpected char");
        };
        out.push(Token(tok, span_of(src, sb, i)));
    }
    out.push(Token(Tok::Eof, span_of(src, b.len(), b.len())));
    Ok(out)
}
fn is_num(k: Fk) -> bool {
    matches!(k, F64 | I64)
}
fn is_bound(s: &str) -> bool {
    let l = s.to_ascii_lowercase();
    BOUND_PRE.split(' ').any(|p| l.starts_with(p)) || has(BOUND_EX, &l)
}
const BAD_GLOB: &str = "mean std stdev stddev var variance zscore min max median quantile percentile sum rank pca normalize scale demean corr cov global_mean global_std global_zscore";
const BAD_RS: &str = "resample resample_open resample_live htf higher_timeframe timeframe";
const BAD_ASOF: &str = "join left_join merge merge_asof lookup fundamental";

fn forbid_fn(c: &str) -> Option<Dc> {
    if is_bound(c) {
        return Some(Dc::BarBoundary);
    }
    const R: &[(Dc, &str)] = &[
        (Dc::NoArbitraryCode, ARBITRARY),
        (Dc::Lag, "lead shift future forward_return next_bar"),
        (Dc::NoGlobal, BAD_GLOB),
        (Dc::Resample, BAD_RS),
        (Dc::AsOf, BAD_ASOF),
    ];
    R.iter().find_map(|&(d, l)| has(l, c).then_some(d))
}
fn roll_spec(c: &str) -> Option<(u8, i64)> {
    const NAMES: &str = "rolling_mean rolling_std rolling_zscore rolling_min rolling_max rolling_sum rolling_ema rolling_rma";
    let rk = match c {
        "ema" => 6,
        "rma" => 7,
        _ => NAMES.split(' ').position(|w| w == c)? as u8,
    };
    Some((rk, 1 + i64::from(rk == 1 || rk == 2)))
}
fn prec(op: BinOp) -> u8 {
    match op {
        BinOp::Or => 1,
        BinOp::And => 2,
        BinOp::Eq | BinOp::Ne | BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => 3,
        BinOp::Add | BinOp::Sub => 4,
        BinOp::Mul | BinOp::Div => 5,
    }
}
fn bin_kind(op: BinOp, lk: Fk, rk: Fk, sp: Span) -> Res<Fk> {
    let (bn, ii) = (is_num(lk) && is_num(rk), lk == I64 && rk == I64);
    let (ok, out) = match op {
        BinOp::Add | BinOp::Sub | BinOp::Mul => (bn, if ii { I64 } else { F64 }),
        BinOp::Div => (bn, F64),
        BinOp::Lt | BinOp::Le | BinOp::Gt | BinOp::Ge => (bn, Bool),
        BinOp::Eq | BinOp::Ne => (lk == rk || bn, Bool),
        BinOp::And | BinOp::Or => (lk == Bool && rk == Bool, Bool),
    };
    Dc::TypeMismatch.req(ok, sp, "type mismatch")?;
    Ok(out)
}
fn merge_dom(a: &CausalDomain, b: &CausalDomain, sp: Span) -> Res<CausalDomain> {
    match (a, b) {
        (Single, o) | (o, Single) => Ok(o.clone()),
        (CsDom(x), CsDom(y)) if x == y => Ok(a.clone()),
        _ => Dc::CrossSection.err(sp, "cannot mix PitUniverses"),
    }
}
fn take<const N: usize>(args: Vec<Arg>, c: Dc, sp: Span) -> Res<[Val; N]> {
    let ok = args.len() == N && args.iter().all(|a| a.0.is_none());
    c.req(ok, sp, "arity")?;
    let vs: Vec<Val> = args.into_iter().map(|a| a.1).collect();
    vs.try_into().map_err(|_| CompileError::new(c, sp, "arity"))
}
struct Comp<'a> {
    toks: Vec<Token>,
    i: usize,
    cat: &'a CausalCatalog,
    lim: CompileLimits,
    ast_n: usize,
    slots: usize,
    node_depths: Vec<usize>,
    lets: BTreeSet<String>,
    env: BTreeMap<String, (usize, CausalType)>,
    plan: CompiledPlan,
}
impl<'a> Comp<'a> {
    fn cur(&self) -> &Token {
        &self.toks[self.i.min(self.toks.len() - 1)]
    }
    fn bump(&mut self) -> Token {
        let t = self.cur().clone();
        self.i = (self.i + 1).min(self.toks.len() - 1);
        t
    }
    fn eat(&mut self, c: u8) -> bool {
        (self.cur().0 == Tok::Sym(c)).then(|| self.bump()).is_some()
    }
    fn sym(&mut self, c: u8) -> Res<Span> {
        if self.cur().0 == Tok::Sym(c) {
            Ok(self.bump().1)
        } else {
            Dc::Syntax.err(self.cur().1, "tok")
        }
    }
    fn ident(&mut self) -> Res<(String, Span)> {
        match self.cur().clone() {
            Token(Tok::Ident(s), sp) => {
                self.bump();
                Ok((s, sp))
            }
            Token(_, sp) => Dc::Syntax.err(sp, "ident"),
        }
    }
    fn tick(&mut self, sp: Span) -> Res<()> {
        self.ast_n += 1;
        Dc::LimitExceeded.req(self.ast_n <= self.lim.max_ast_nodes, sp, "AST limit")
    }
    fn slot(&mut self) -> usize {
        self.slots += 1;
        self.slots - 1
    }
    fn push(&mut self, op: IrOp, ty: CausalType, sp: Span, depth: usize) -> Res<Val> {
        Dc::LimitExceeded.req(depth <= self.lim.max_ast_depth, sp, "AST depth")?;
        let (lit, id) = (matches!(op, IrOp::Literal(_)), self.plan.nodes.len());
        self.plan.nodes.push(IrNode { op, ty: ty.clone() });
        self.node_depths.push(depth);
        Ok(Val(VK::Node(id, ty, lit), sp))
    }
    fn dep(&self, a: usize, b: Option<usize>) -> usize {
        b.map_or(self.node_depths[a], |x| {
            self.node_depths[a].max(self.node_depths[x])
        }) + 1
    }
    fn mat(&self, v: Val) -> Res<(usize, CausalType, Span)> {
        match v.0 {
            VK::Node(id, ty, _) => Ok((id, ty, v.1)),
            VK::Ident(n) if self.lets.contains(&n) => Dc::ForwardOrCycleRef.err(v.1, "cycle"),
            VK::Ident(n) if has(ARBITRARY, &n) => Dc::NoArbitraryCode.err(v.1, "code"),
            VK::Ident(n) if is_bound(&n) => Dc::BarBoundary.err(v.1, "unsealed bar"),
            VK::Ident(_) => Dc::UndeclaredIdent.err(v.1, "undeclared"),
            VK::Member(o, f) if has(ARBITRARY, &o) || has(ARBITRARY, &f) => {
                Dc::NoArbitraryCode.err(v.1, "code")
            }
            VK::Member(o, f) if is_bound(&o) || is_bound(&f) => {
                Dc::BarBoundary.err(v.1, "unsealed")
            }
            VK::Member(..) => Dc::AsOf.err(v.1, "use asof(...)"),
            VK::List => Dc::CrossSection.err(v.1, "static list"),
        }
    }
    fn num(&self, v: Val) -> Res<(usize, CausalType)> {
        let (id, ty, sp) = self.mat(v)?;
        Dc::TypeMismatch.req(is_num(ty.value_kind), sp, "num")?;
        Ok((id, ty))
    }
    fn int(&self, v: Val, c: Dc, min: i64) -> Res<usize> {
        let lit = matches!(v.0, VK::Node(_, _, true));
        let (id, _, sp) = self.mat(v)?;
        let IrOp::Literal(Fv::I64(k)) = self.plan.nodes[id].op else {
            return c.err(sp, "const int");
        };
        let ok = lit && k >= min && k as usize <= self.lim.max_window;
        c.req(ok, sp, "bad const")?;
        Ok(k as usize)
    }
    fn name(&self, v: &Val, c: Dc) -> Res<String> {
        match &v.0 {
            VK::Ident(s) => Ok(s.clone()),
            VK::Node(id, _, true) => match &self.plan.nodes[*id].op {
                IrOp::Literal(Fv::Tag(s)) => Ok(s.clone()),
                _ => c.err(v.1, "name"),
            },
            _ => c.err(v.1, "name"),
        }
    }
    fn run(mut self) -> Res<CompiledPlan> {
        while matches!(&self.cur().0, Tok::Ident(w) if w == "let") {
            self.bump();
            let (n, nsp) = self.ident()?;
            Dc::NoArbitraryCode.req(!has(ARBITRARY, &n), nsp, "code")?;
            Dc::DuplicateBinding.req(
                !has(BAR_FIELDS, &n) && !self.env.contains_key(&n),
                nsp,
                "dup",
            )?;
            self.sym(b'=')?;
            let expr = self.bp(1, 1)?;
            let (id, ty, _) = self.mat(expr)?;
            self.sym(b';')?;
            self.env.insert(n, (id, ty));
        }
        if let Tok::Ident(w) = &self.cur().0
            && has(ARBITRARY, w)
        {
            return Dc::NoArbitraryCode.err(self.cur().1, "code");
        }
        Dc::Syntax.req(
            matches!(&self.cur().0, Tok::Ident(w) if w == "emit"),
            self.cur().1,
            "emit",
        )?;
        let es = self.bump().1;
        self.sym(b'{')?;
        while !matches!(self.cur().0, Tok::Sym(b'}') | Tok::Eof) {
            let (n, nsp) = self.ident()?;
            Dc::DuplicateEmit.req(!self.plan.emits.contains_key(&n), nsp, "dup")?;
            self.sym(b':')?;
            let expr = self.bp(1, 1)?;
            let (id, ty, _) = self.mat(expr)?;
            self.plan.warmup_bars = self.plan.warmup_bars.max(ty.warmup_bars);
            self.plan.emits.insert(n, (id, ty));
            if !self.eat(b',') {
                break;
            }
        }
        Dc::Syntax.req(!self.plan.emits.is_empty(), es, "empty emit")?;
        Dc::CrossSection.req(self.plan.universes.len() <= 1, es, "single PitUniverse")?;
        self.sym(b'}')?;
        self.sym(b';')?;
        Dc::Syntax.req(self.cur().0 == Tok::Eof, self.cur().1, "trailing")?;
        Ok(self.plan)
    }
    fn bp(&mut self, min: u8, d: usize) -> Res<Val> {
        Dc::LimitExceeded.req(d <= self.lim.max_ast_depth, self.cur().1, "AST depth")?;
        let mut lhs = self.unary(d)?;
        while let Tok::Op(op) = self.cur().0 {
            let p = prec(op);
            if p < min {
                break;
            }
            self.bump();
            let rhs = self.bp(p + 1, d + 1)?;
            let ((li, lt, lsp), (ri, rt, rsp)) = (self.mat(lhs)?, self.mat(rhs)?);
            let sp = lsp.merge(rsp);
            self.tick(sp)?;
            let dom = merge_dom(&lt.domain, &rt.domain, sp)?;
            let k = bin_kind(op, lt.value_kind, rt.value_kind, sp)?;
            let ty = cty(k, lt.warmup_bars.max(rt.warmup_bars), dom);
            lhs = self.push(IrOp::Binary(op, li, ri), ty, sp, self.dep(li, Some(ri)))?;
        }
        Ok(lhs)
    }
    fn unary(&mut self, d: usize) -> Res<Val> {
        Dc::LimitExceeded.req(d <= self.lim.max_ast_depth, self.cur().1, "AST depth")?;
        let is_not = match &self.cur().0 {
            Tok::Op(BinOp::Sub) => false,
            Tok::Sym(b'!') => true,
            Tok::Ident(w) if w == "not" => true,
            _ => return self.primary(d),
        };
        let (s, v) = (self.bump().1, self.unary(d + 1)?);
        let lit = matches!(v.0, VK::Node(_, _, true));
        let (a, t, esp) = self.mat(v)?;
        let sp = s.merge(esp);
        self.tick(sp)?;
        if !is_not {
            Dc::TypeMismatch.req(is_num(t.value_kind), esp, "num")?;
            if lit
                && let IrOp::Literal(Fv::I64(n)) = self.plan.nodes[a].op
                && let Some(neg) = n.checked_neg()
            {
                return self.push(IrOp::Literal(Fv::I64(neg)), cty(I64, 0, Single), sp, 1);
            }
            return self.push(IrOp::Unary(false, a), t, sp, self.dep(a, None));
        }
        Dc::TypeMismatch.req(t.value_kind == Bool, esp, "bool")?;
        let (ty, nd) = (cty(Bool, t.warmup_bars, t.domain), self.dep(a, None));
        self.push(IrOp::Unary(true, a), ty, sp, nd)
    }
    fn primary(&mut self, d: usize) -> Res<Val> {
        let Token(tok, sp) = self.cur().clone();
        match tok {
            Tok::Lit(fv) => {
                self.bump();
                self.tick(sp)?;
                let k = match &fv {
                    Fv::I64(_) => I64,
                    Fv::Bool(_) => Bool,
                    Fv::Tag(_) => Tag,
                    _ => F64,
                };
                self.push(IrOp::Literal(fv), cty(k, 0, Single), sp, 1)
            }
            Tok::Sym(b'(') => {
                let (o, mut inner) = (self.bump().1, self.bp(1, d + 1)?);
                inner.1 = o.merge(self.sym(b')')?);
                Ok(inner)
            }
            Tok::Sym(b'[') => {
                let o = self.bump().1;
                while !matches!(self.cur().0, Tok::Sym(b']') | Tok::Eof) {
                    let _ = self.bp(1, d + 1)?;
                    if !self.eat(b',') {
                        break;
                    }
                }
                let sp = o.merge(self.sym(b']')?);
                self.tick(sp)?;
                Ok(Val(VK::List, sp))
            }
            Tok::Ident(name) => {
                let ns = self.bump().1;
                if self.cur().0 == Tok::Sym(b'(') {
                    return self.call(name, ns, d);
                }
                if self.cur().0 == Tok::Sym(b'.') {
                    let (mut parts, mut end) = (vec![name], ns);
                    while self.eat(b'.') {
                        let (s, ss) = self.ident()?;
                        parts.push(s);
                        end = ss;
                    }
                    let (fld, sp) = (parts.pop().unwrap_or_default(), ns.merge(end));
                    self.tick(sp)?;
                    return Ok(Val(VK::Member(parts.join("."), fld), sp));
                }
                self.tick(ns)?;
                if let Some(bf) = BAR_FIELDS.split(' ').position(|f| f == name) {
                    self.push(IrOp::BarField(bf as u8), cty(F64, 1, Single), ns, 1)
                } else if let Some((id, ty)) = self.env.get(&name).cloned() {
                    Ok(Val(VK::Node(id, ty, false), ns))
                } else {
                    Ok(Val(VK::Ident(name), ns))
                }
            }
            _ => Dc::Syntax.err(sp, "expected expr"),
        }
    }
    fn call(&mut self, c: String, cs: Span, d: usize) -> Res<Val> {
        self.sym(b'(')?;
        let (mut args, mut seen_named) = (Vec::new(), BTreeSet::new());
        while !matches!(self.cur().0, Tok::Sym(b')') | Tok::Eof) {
            let nxt = self.toks.get(self.i + 1);
            let nm = match (&self.cur().0, nxt) {
                (Tok::Ident(k), Some(Token(Tok::Sym(b'='), _))) => {
                    let (k, ks) = (k.clone(), self.bump().1);
                    self.bump();
                    Dc::Syntax.req(seen_named.insert(k.clone()), ks, "duplicate named arg")?;
                    Some((k, ks))
                }
                _ => None,
            };
            args.push((nm, self.bp(1, d + 1)?));
            if !self.eat(b',') {
                break;
            }
        }
        let sp = cs.merge(self.sym(b')')?);
        self.tick(sp)?;
        if let Some(code) = forbid_fn(&c) {
            return code.err(cs, "forbidden op");
        }
        if let Some((rk, min)) = roll_spec(&c) {
            let [av, wv] = take(args, Dc::NoGlobal, sp)?;
            let ((a, ty), w) = (self.num(av)?, self.int(wv, Dc::NoGlobal, min)?);
            let (op, nd) = (IrOp::Rolling(rk, a, w, self.slot()), self.dep(a, None));
            let t = cty(F64, ty.warmup_bars.max(1) + w - 1, ty.domain);
            return self.push(op, t, sp, nd);
        }
        match c.as_str() {
            "asof" => self.check_asof(args, sp),
            "resample_closed" => self.check_resample(args, sp),
            "lag" | "diff" | "pct_change" => {
                let [av, kv] = take(args, Dc::Lag, sp)?;
                let m = u8::from(c != "lag") + u8::from(c == "pct_change");
                let ((a, ty), k) = (self.num(av)?, self.int(kv, Dc::Lag, i64::from(m > 0))?);
                let (op, nd) = (IrOp::Lag(m, a, k, self.slot()), self.dep(a, None));
                self.push(op, cty(F64, ty.warmup_bars.max(1) + k, ty.domain), sp, nd)
            }
            "expanding_mean" | "expanding_std" => {
                let [av] = take(args, Dc::NoGlobal, sp)?;
                let ((a, ty), std) = (self.num(av)?, c == "expanding_std");
                let (op, nd) = (IrOp::Expanding(std, a, self.slot()), self.dep(a, None));
                self.push(
                    op,
                    cty(F64, ty.warmup_bars.max(1) + usize::from(std), ty.domain),
                    sp,
                    nd,
                )
            }
            "cs_rank" | "cs_zscore" | "cs_neutralize" => {
                let n = 2 + usize::from(c == "cs_neutralize");
                let ok = args.len() == n && args.iter().all(|a| a.0.is_none());
                Dc::CrossSection.req(ok, sp, "arity")?;
                let mut vs: Vec<Val> = args.into_iter().map(|a| a.1).collect();
                let uv = vs.pop().expect("u");
                let u = self.name(&uv, Dc::CrossSection)?;
                let err = || CompileError::new(Dc::CrossSection, uv.1, "bad univ");
                let umeta = self.cat.pit_universe(&u).cloned().ok_or_else(err)?;
                let (a, ty) = self.num(vs.remove(0))?;
                let dom = merge_dom(&ty.domain, &CsDom(u.clone()), sp)?;
                self.plan.universes.insert(u.clone());
                self.plan.universe_bindings.insert(u.clone(), umeta);
                let (op, w, nd) = if c == "cs_neutralize" {
                    let (by, bt, _) = self.mat(vs.remove(0))?;
                    let _ = merge_dom(&dom, &bt.domain, sp)?;
                    let op = IrOp::CsNeutralize(a, by, bt.value_kind, u);
                    (
                        op,
                        ty.warmup_bars.max(bt.warmup_bars),
                        self.dep(a, Some(by)),
                    )
                } else {
                    (
                        IrOp::CsStat(c == "cs_zscore", a, u),
                        ty.warmup_bars,
                        self.dep(a, None),
                    )
                };
                self.push(op, cty(F64, w, dom), sp, nd)
            }
            "if_else" => {
                let [cv, tv, ev] = take(args, Dc::TypeMismatch, sp)?;
                let ((ci, ct, csp), (ti, tt, _), (ei, et, _)) =
                    (self.mat(cv)?, self.mat(tv)?, self.mat(ev)?);
                Dc::TypeMismatch.req(ct.value_kind == Bool, csp, "cond bool")?;
                let k = if tt.value_kind == et.value_kind {
                    tt.value_kind
                } else {
                    Dc::TypeMismatch.req(
                        is_num(tt.value_kind) && is_num(et.value_kind),
                        sp,
                        "branch",
                    )?;
                    F64
                };
                let d = merge_dom(&merge_dom(&ct.domain, &tt.domain, sp)?, &et.domain, sp)?;
                let w = ct.warmup_bars.max(tt.warmup_bars).max(et.warmup_bars);
                let nd = self.dep(ci, Some(ti)).max(self.dep(ei, None));
                self.push(IrOp::IfElse(ci, ti, ei), cty(k, w, d), sp, nd)
            }
            _ => Dc::UndeclaredIdent.err(cs, "unknown op"),
        }
    }
    fn check_resample(&mut self, args: Vec<Arg>, sp: Span) -> Res<Val> {
        let ok = (3..=4).contains(&args.len()) && args.iter().all(|a| a.0.is_none());
        Dc::Resample.req(ok, sp, "arity")?;
        let mut vs: Vec<Val> = args.into_iter().map(|a| a.1).collect();
        let err = |s, m| CompileError::new(Dc::Resample, s, m);
        let agg = if vs.len() == 4 {
            let av = vs.pop().expect("agg");
            let nm = self.name(&av, Dc::Resample)?.to_ascii_lowercase();
            let pos = "last mean min max sum".split(' ').position(|s| s == nm);
            pos.ok_or_else(|| err(av.1, "bad agg"))? as u8
        } else {
            0
        };
        let [av, fv, cv]: [Val; 3] = vs.try_into().map_err(|_| err(sp, "arity"))?;
        let (a, ty) = self.num(av)?;
        let freq =
            ResampleFreq::parse(&self.name(&fv, Dc::Resample)?).ok_or_else(|| err(fv.1, "freq"))?;
        let cal = ResampleCalendar::parse(&self.name(&cv, Dc::Resample)?)
            .ok_or_else(|| err(cv.1, "cal"))?;
        let (op, nd) = (
            IrOp::ResampleClosed(a, freq, cal, agg, self.slot()),
            self.dep(a, None),
        );
        self.push(op, cty(F64, ty.warmup_bars.max(1) + 1, ty.domain), sp, nd)
    }
    fn check_asof(&mut self, args: Vec<Arg>, sp: Span) -> Res<Val> {
        let (mut pos, mut join_on) = (Vec::new(), None);
        for (nm, val) in args {
            match nm {
                None => pos.push(val),
                Some((k, _)) if k == "join_on" => {
                    join_on = Some((self.name(&val, Dc::AsOf)?, val.1))
                }
                Some((_, ks)) => return Dc::AsOf.err(ks, "bad named arg"),
            }
        }
        let (src, fld) = match pos.as_slice() {
            [Val(VK::Member(o, f), _)] => (o.clone(), f.clone()),
            [s, f] => (self.name(s, Dc::AsOf)?, self.name(f, Dc::AsOf)?),
            [s, f, c] if join_on.is_none() => {
                join_on = Some((self.name(c, Dc::AsOf)?, c.1));
                (self.name(s, Dc::AsOf)?, self.name(f, Dc::AsOf)?)
            }
            _ => return Dc::AsOf.err(sp, "invalid asof"),
        };
        let err = |m| CompileError::new(Dc::AsOf, sp, m);
        let tbl = self
            .cat
            .asof_table(&src)
            .ok_or_else(|| err("unknown src"))?;
        validate_disclosure_time_col(&tbl.pit_time_col, sp)?;
        if let Some((col, cs)) = &join_on {
            validate_disclosure_time_col(col, *cs)?;
            Dc::AsOf.req(col == &tbl.pit_time_col, *cs, "join_on")?;
        }
        Dc::AsOf.req(!tbl.fields.is_empty(), sp, "empty asof fields")?;
        let kind = *tbl.fields.get(&fld).ok_or_else(|| err("field"))?;
        Dc::AsOf.req(matches!(kind, F64 | Tag), sp, "unsupported asof kind")?;
        let (key, col) = ((src.clone(), fld.clone()), tbl.pit_time_col.clone());
        self.plan.asof_refs.insert(key.clone());
        self.plan.asof_bindings.insert(key, (col, kind));
        self.push(IrOp::AsOf(src, fld, kind), cty(kind, 1, Single), sp, 1)
    }
}
pub fn compile_plan(src: &str, cat: &CausalCatalog, lim: CompileLimits) -> Res<CompiledPlan> {
    Dc::LimitExceeded.req(
        src.len() <= lim.max_source_bytes,
        span_of(src, 0, 0),
        "too large",
    )?;
    let toks = tokenize(src)?;
    let lets = toks
        .windows(2)
        .filter_map(|w| match (&w[0].0, &w[1].0) {
            (Tok::Ident(k), Tok::Ident(n)) if k == "let" => Some(n.clone()),
            _ => None,
        })
        .collect();
    let (node_depths, env, plan) = (Vec::new(), BTreeMap::new(), CompiledPlan::default());
    Comp {
        toks,
        i: 0,
        cat,
        lim,
        ast_n: 0,
        slots: 0,
        node_depths,
        lets,
        env,
        plan,
    }
    .run()
}
