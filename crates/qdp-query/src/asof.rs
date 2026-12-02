//! Bounded-memory streaming [`AsofSortMergeExec`] DataFusion physical operator.

use arrow::array::{Array, AsArray, RecordBatch, new_null_array};
use arrow::compute::{SortOptions, cast, interleave};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::{Result as DfResult, exec_err};
use datafusion::execution::{SendableRecordBatchStream as BatchStream, TaskContext};
use datafusion::logical_expr::Operator;
use datafusion::physical_expr::expressions::{BinaryExpr, CaseExpr, CastExpr, col};
use datafusion::physical_expr::{
    EquivalenceProperties, LexRequirement, OrderingRequirements, PhysicalSortRequirement,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties,
};
use futures::TryStreamExt;
use std::cmp::Ordering;
use std::{fmt, sync::Arc};
use tokio::sync::mpsc;
type Plan = Arc<dyn ExecutionPlan>;
type TsVec = Vec<Option<i128>>;
type ORows = Option<Rows>;
type RCur = (RecordBatch, ORows, TsVec, Option<TsVec>, ORows, usize);
type BestRow = (Vec<u8>, i128, Vec<u8>, u64, RecordBatch);
struct AbortOnDrop(tokio::task::JoinHandle<()>);
impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}
#[derive(Debug, Clone, Default)]
pub struct AsofJoinConfig {
    pub partition_keys: Vec<String>,
    pub left_ts_col: String,
    pub right_ts_col: String,
    pub right_tie_breakers: Vec<String>,
    pub right_available_at_col: Option<String>,
    pub as_of_cutoff_us: Option<i64>,
    pub max_lookback_us: Option<i64>,
}
impl AsofJoinConfig {
    pub fn new(keys: Vec<String>, lts: impl Into<String>, rts: impl Into<String>) -> Self {
        let (left_ts_col, right_ts_col) = (lts.into(), rts.into());
        Self {
            partition_keys: keys,
            left_ts_col,
            right_ts_col,
            ..Self::default()
        }
    }
}
/// Streaming bounded-memory backward ASOF sort-merge left join (`right_ts <= left_ts`).
#[derive(Debug)]
pub struct AsofSortMergeExec(Plan, Plan, AsofJoinConfig, Arc<PlanProperties>);
impl AsofSortMergeExec {
    pub fn try_new(left: Plan, right: Plan, cfg: AsofJoinConfig) -> DfResult<Self> {
        let (ls, rs) = (left.schema(), right.schema());
        for k in &cfg.partition_keys {
            let lt = ls.field_with_name(k)?.data_type();
            let rt = rs.field_with_name(k)?.data_type();
            if lt != rt {
                return exec_err!("mismatched ASOF partition key `{k}` type: {lt} vs {rt}");
            }
        }
        for k in &cfg.right_tie_breakers {
            rs.index_of(k)?;
        }
        let ok_ts = |dt: &DataType| matches!(dt, DataType::Timestamp(_, _) | DataType::Int64);
        let same_fam = |a: &DataType, b: &DataType| {
            ok_ts(a)
                && ok_ts(b)
                && matches!(a, DataType::Timestamp(_, _)) == matches!(b, DataType::Timestamp(_, _))
        };
        let ldt = ls.field_with_name(&cfg.left_ts_col)?.data_type();
        let rdt = rs.field_with_name(&cfg.right_ts_col)?.data_type();
        if !same_fam(ldt, rdt) {
            return exec_err!("mismatched ASOF timestamp families: {ldt} vs {rdt}");
        }
        if let Some(av) = &cfg.right_available_at_col {
            let adt = rs.field_with_name(av)?.data_type();
            if !same_fam(rdt, adt) {
                return exec_err!("incompatible ASOF available_at `{av}` type: {adt} vs {rdt}");
            }
        }
        let mut fs: Vec<Field> = ls.fields().iter().map(|f| f.as_ref().clone()).collect();
        for f in rs.fields() {
            let n = format!("right_{}", f.name());
            fs.push(Field::new(n, f.data_type().clone(), true));
        }
        let eq = EquivalenceProperties::new(Arc::new(Schema::new(fs)));
        let part = left.output_partitioning().clone();
        let p = PlanProperties::new(eq, part, EmissionType::Incremental, Boundedness::Bounded);
        Ok(Self(left, right, cfg, Arc::new(p)))
    }
    fn req(&self, s: &SchemaRef, ts: &str, right: bool) -> Option<OrderingRequirements> {
        let req = |e| PhysicalSortRequirement::new(e, Some(SortOptions::new(false, false)));
        let mut r = Vec::new();
        for c in &self.2.partition_keys {
            r.push(req(col(c, s).ok()?));
        }
        let tse = col(ts, s).ok()?;
        if right
            && self.2.as_of_cutoff_us.is_none()
            && let Some(av) = &self.2.right_available_at_col
        {
            let (mut ave, mut rse) = (col(av, s).ok()?, Arc::clone(&tse));
            if s.field_with_name(av).ok()?.data_type() != s.field_with_name(ts).ok()?.data_type() {
                let ns = DataType::Timestamp(TimeUnit::Nanosecond, None);
                ave = Arc::new(CastExpr::new(ave, ns.clone(), None));
                rse = Arc::new(CastExpr::new(rse, ns, None));
            }
            let (a, b) = (Arc::clone(&ave), Arc::clone(&rse));
            let cmp = Arc::new(BinaryExpr::new(a, Operator::Gt, b));
            let eff = CaseExpr::try_new(None, vec![(cmp, ave)], Some(rse)).ok()?;
            r.push(req(Arc::new(eff)));
        }
        r.push(req(tse));
        if right {
            for c in &self.2.right_tie_breakers {
                r.push(req(col(c, s).ok()?));
            }
        }
        LexRequirement::new(r).map(OrderingRequirements::from)
    }
}
impl DisplayAs for AsofSortMergeExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "AsofSortMergeExec({})", self.2.partition_keys.join(","))
    }
}
impl ExecutionPlan for AsofSortMergeExec {
    fn name(&self) -> &str {
        "AsofSortMergeExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.3
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true, false]
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.0, &self.1]
    }
    fn required_input_distribution(&self) -> Vec<Distribution> {
        use Distribution::{HashPartitioned as Hp, SinglePartition as Sp};
        let ks = &self.2.partition_keys;
        let lk: DfResult<Vec<_>> = ks.iter().map(|k| col(k, &self.0.schema())).collect();
        let rk: DfResult<Vec<_>> = ks.iter().map(|k| col(k, &self.1.schema())).collect();
        match (ks.is_empty(), lk, rk) {
            (false, Ok(l), Ok(r)) => vec![Hp(l), Hp(r)],
            _ => vec![Sp; 2],
        }
    }
    fn required_input_ordering(&self) -> Vec<Option<OrderingRequirements>> {
        vec![
            self.req(&self.0.schema(), &self.2.left_ts_col, false),
            self.req(&self.1.schema(), &self.2.right_ts_col, true),
        ]
    }
    fn with_new_children(self: Arc<Self>, ch: Vec<Plan>) -> DfResult<Plan> {
        if ch.len() != 2 {
            return exec_err!("AsofSortMergeExec requires 2 children");
        }
        let p = Self::try_new(Arc::clone(&ch[0]), Arc::clone(&ch[1]), self.2.clone())?;
        Ok(Arc::new(p))
    }
    fn execute(&self, part: usize, ctx: Arc<TaskContext>) -> DfResult<BatchStream> {
        let ls = self.0.execute(part, Arc::clone(&ctx))?;
        let rs = self.1.execute(part, ctx)?;
        let (out, cfg) = (self.schema(), self.2.clone());
        let (tx, rx) = mpsc::channel::<DfResult<RecordBatch>>(2);
        let out_t = Arc::clone(&out);
        let guard = AbortOnDrop(tokio::spawn(async move {
            if let Err(e) = run_merge((ls, rs), cfg, out_t, &tx).await {
                let _ = tx.send(Err(e)).await;
            }
        }));
        let st = futures::stream::unfold((rx, guard), |(mut r, g)| async move {
            r.recv().await.map(|x| (x, (r, g)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out, st)))
    }
}
type Tx = mpsc::Sender<DfResult<RecordBatch>>;
type Pair = (BatchStream, BatchStream);
type Cfg = AsofJoinConfig;
async fn run_merge((mut ls, mut rs): Pair, cfg: Cfg, out: SchemaRef, tx: &Tx) -> DfResult<()> {
    let (lsc, rsc) = (ls.schema(), rs.schema());
    let (lk, sf) = idx_cols(&lsc, &cfg.partition_keys)?;
    let (rk, _) = idx_cols(&rsc, &cfg.partition_keys)?;
    let (tk, tsf) = idx_cols(&rsc, &cfg.right_tie_breakers)?;
    let lts_c = lsc.index_of(&cfg.left_ts_col)?;
    let rts_c = rsc.index_of(&cfg.right_ts_col)?;
    let mut rav_c = None;
    if let Some(c) = &cfg.right_available_at_col {
        rav_c = Some(rsc.index_of(c)?);
    }
    let sc: i128 = [1_000, 1][usize::from(*lsc.field(lts_c).data_type() == DataType::Int64)];
    let (mut conv, mut tconv) = (RowConverter::new(sf)?, RowConverter::new(tsf)?);
    let (mut nulls, mut nf) = (Vec::new(), Vec::new());
    for f in rsc.fields() {
        nulls.push(new_null_array(f.data_type(), 1));
        nf.push(f.as_ref().clone().with_nullable(true));
    }
    let null_r = RecordBatch::try_new(Arc::new(Schema::new(nf)), nulls)?;
    let (mut rcur, mut rdone, mut ord, mut best) = (None::<RCur>, false, 0u64, None::<BestRow>);
    let cut = cfg.as_of_cutoff_us.map(|c| i128::from(c) * sc);
    let win = cfg.max_lookback_us.map(|w| i128::from(w) * sc);
    let nul = |b: &RecordBatch, ks: &[usize], r| ks.iter().any(|&c| b.column(c).is_null(r));
    while let Some(lb) = ls.try_next().await? {
        if lb.num_rows() == 0 {
            continue;
        }
        let lkeys = conv_keys(&mut conv, &lb, &lk)?;
        let lts = extract_ts(lb.column(lts_c))?;
        let (mut refs, mut picks) = (vec![(0, null_r.clone())], Vec::with_capacity(lb.num_rows()));
        for (li, &lt_opt) in lts.iter().enumerate() {
            if nul(&lb, &lk, li) {
                picks.push((0, 0));
                continue;
            }
            let lkey = lkeys
                .as_ref()
                .map_or_else(Vec::new, |r| r.row(li).as_ref().to_vec());
            let mut cand: Option<(i128, Vec<u8>, u64, RecordBatch, usize)> = None;
            loop {
                while !rdone && rcur.as_ref().is_none_or(|c| c.5 >= c.0.num_rows()) {
                    rcur = None;
                    let Some(rb) = rs.try_next().await? else {
                        rdone = true;
                        break;
                    };
                    if rb.num_rows() > 0 {
                        let k = conv_keys(&mut conv, &rb, &rk)?;
                        let t = extract_ts(rb.column(rts_c))?;
                        let av = rav_c.map(|i| extract_ts(rb.column(i))).transpose()?;
                        let tie = conv_keys(&mut tconv, &rb, &tk)?;
                        rcur = Some((rb, k, t, av, tie, 0));
                    }
                }
                let Some(rc) = rcur.as_mut() else { break };
                if nul(&rc.0, &rk, rc.5) {
                    rc.5 += 1;
                    continue;
                }
                let cmp = rc.1.as_ref().map_or([].as_slice().cmp(&lkey), |r| {
                    r.row(rc.5).as_ref().cmp(&lkey)
                });
                if cmp == Ordering::Greater {
                    break;
                }
                if cmp == Ordering::Less
                    || rc.2[rc.5].is_none()
                    || rc.3.as_ref().is_some_and(|v| v[rc.5].is_none())
                {
                    rc.5 += 1;
                    continue;
                }
                let (Some(rts), Some(lt)) = (rc.2[rc.5], lt_opt) else {
                    break;
                };
                let av = rc.3.as_ref().and_then(|v| v[rc.5]);
                if cut.map_or(rts.max(av.unwrap_or(rts)), |_| rts) > lt {
                    break;
                }
                ord += 1;
                if av.is_none_or(|v| v <= cut.unwrap_or(lt)) {
                    let tie =
                        rc.4.as_ref()
                            .map_or_else(Vec::new, |r| r.row(rc.5).as_ref().to_vec());
                    let k = (rts, &tie, ord);
                    let ok_c = cand.as_ref().is_none_or(|(t, ti, o, ..)| k > (*t, ti, *o));
                    let ok_b = best
                        .as_ref()
                        .is_none_or(|(bk, t, ti, o, _)| *bk != lkey || k > (*t, ti, *o));
                    if ok_c && ok_b {
                        cand = Some((rts, tie, ord, rc.0.clone(), rc.5));
                    }
                }
                rc.5 += 1;
            }
            if let Some((rts, tie, co, rb, row)) = cand {
                let cs: Result<Vec<_>, _> = rb
                    .columns()
                    .iter()
                    .map(|c| interleave(&[c.as_ref()], &[(0, row)]))
                    .collect();
                let one = RecordBatch::try_new(rb.schema(), cs?)?;
                best = Some((lkey.clone(), rts, tie, co, one));
            }
            let pick = match (&best, lt_opt) {
                (Some((bk, bts, _, bo, rb)), Some(lt))
                    if *bk == lkey
                        && *bts <= lt
                        && win.is_none_or(|w| lt.saturating_sub(*bts) <= w) =>
                {
                    if refs.last().is_none_or(|(id, _)| id != bo) {
                        refs.push((*bo, rb.clone()));
                    }
                    (refs.len() - 1, 0)
                }
                _ => (0, 0),
            };
            picks.push(pick);
        }
        let mut cols = lb.columns().to_vec();
        for c in 0..null_r.num_columns() {
            let arrs: Vec<&dyn Array> = refs.iter().map(|(_, b)| b.column(c).as_ref()).collect();
            cols.push(interleave(&arrs, &picks)?);
        }
        let batch = RecordBatch::try_new(Arc::clone(&out), cols)?;
        if tx.send(Ok(batch)).await.is_err() {
            return Ok(());
        }
    }
    Ok(())
}
fn idx_cols(s: &SchemaRef, names: &[String]) -> DfResult<(Vec<usize>, Vec<SortField>)> {
    let (mut idx, mut sf) = (
        Vec::with_capacity(names.len()),
        Vec::with_capacity(names.len()),
    );
    for c in names {
        let i = s.index_of(c)?;
        idx.push(i);
        sf.push(SortField::new_with_options(
            s.field(i).data_type().clone(),
            SortOptions::new(false, false),
        ));
    }
    Ok((idx, sf))
}
fn conv_keys(conv: &mut RowConverter, b: &RecordBatch, cols: &[usize]) -> DfResult<Option<Rows>> {
    if cols.is_empty() {
        return Ok(None);
    }
    let a: Vec<_> = cols.iter().map(|&i| Arc::clone(b.column(i))).collect();
    Ok(Some(conv.convert_columns(&a)?))
}
fn extract_ts(array: &Arc<dyn Array>) -> DfResult<TsVec> {
    let mul: i128 = match array.data_type() {
        DataType::Timestamp(TimeUnit::Second, _) => 1_000_000_000,
        DataType::Timestamp(TimeUnit::Millisecond, _) => 1_000_000,
        DataType::Timestamp(TimeUnit::Microsecond, _) => 1_000,
        DataType::Timestamp(TimeUnit::Nanosecond, _) | DataType::Int64 => 1,
        other => return exec_err!("unsupported timestamp type: {other}"),
    };
    let i = cast(array, &DataType::Int64)?;
    let it = i.as_primitive::<Int64Type>().iter();
    Ok(it.map(|v| v.map(|x| i128::from(x) * mul)).collect())
}
