//! Bounded-memory streaming [`AsofSortMergeExec`] DataFusion physical operator.

use std::cmp::Ordering;
use std::{fmt, sync::Arc};

use arrow::array::{Array, AsArray, RecordBatch, new_null_array};
use arrow::compute::{SortOptions, cast, interleave};
use arrow::datatypes::{DataType, Field, Int64Type, Schema, SchemaRef, TimeUnit};
use arrow::row::{RowConverter, Rows, SortField};
use datafusion::common::{Result as DfResult, exec_err};
use datafusion::execution::{SendableRecordBatchStream as BatchStream, TaskContext};
use datafusion::physical_expr::{
    EquivalenceProperties, LexRequirement, OrderingRequirements, PhysicalSortRequirement,
    expressions::col,
};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, Distribution, ExecutionPlan, ExecutionPlanProperties,
    PlanProperties,
};
use futures::TryStreamExt;
use tokio::sync::mpsc;

type Plan = Arc<dyn ExecutionPlan>;
type TsVec = Vec<Option<i64>>;
type RCur = (u64, RecordBatch, Option<Rows>, TsVec, Option<TsVec>, usize);
type BestRow = (Vec<u8>, i64, u64, u64, RecordBatch, usize);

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
        for k in cfg.partition_keys.iter().chain([&cfg.left_ts_col]) {
            ls.index_of(k)?;
        }
        let rcols = cfg.partition_keys.iter().chain([&cfg.right_ts_col]);
        for k in rcols.chain(&cfg.right_available_at_col) {
            rs.index_of(k)?;
        }
        let mut fields: Vec<Field> = ls.fields().iter().map(|f| f.as_ref().clone()).collect();
        for rf in rs.fields() {
            let n = format!("right_{}", rf.name());
            fields.push(Field::new(n, rf.data_type().clone(), true));
        }
        let eq = EquivalenceProperties::new(Arc::new(Schema::new(fields)));
        let props = Arc::new(PlanProperties::new(
            eq,
            left.output_partitioning().clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self(left, right, cfg, props))
    }
    fn req(&self, s: &SchemaRef, ts: &str, extra: &[String]) -> Option<OrderingRequirements> {
        let asc = Some(SortOptions::new(false, false));
        let ks = self.2.partition_keys.iter().map(String::as_str);
        let cols = ks.chain([ts]).chain(extra.iter().map(String::as_str));
        let r: Vec<_> = cols
            .map(|c| Ok(PhysicalSortRequirement::new(col(c, s)?, asc)))
            .collect::<DfResult<_>>()
            .ok()?;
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
        let (ls, rs) = (self.0.schema(), self.1.schema());
        vec![
            self.req(&ls, &self.2.left_ts_col, &[]),
            self.req(&rs, &self.2.right_ts_col, &self.2.right_tie_breakers),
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
            if let Err(e) = run_merge(ls, rs, cfg, out_t, &tx).await {
                let _ = tx.send(Err(e)).await;
            }
        }));
        let st = futures::stream::unfold((rx, guard), |(mut r, g)| async move {
            r.recv().await.map(|x| (x, (r, g)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out, st)))
    }
}

fn update_best(best: &mut Option<BestRow>, cand: BestRow) {
    let take = match best {
        Some((bk, bts, bord, ..)) if *bk == cand.0 => (cand.1, cand.2) > (*bts, *bord),
        _ => true,
    };
    if take {
        *best = Some(cand);
    }
}

async fn run_merge(
    mut lstream: BatchStream,
    mut rstream: BatchStream,
    cfg: AsofJoinConfig,
    out: SchemaRef,
    tx: &mpsc::Sender<DfResult<RecordBatch>>,
) -> DfResult<()> {
    let (ls, rs) = (lstream.schema(), rstream.schema());
    let (mut lk, mut rk, mut sf) = (Vec::new(), Vec::new(), Vec::new());
    for k in &cfg.partition_keys {
        let li = ls.index_of(k)?;
        lk.push(li);
        rk.push(rs.index_of(k)?);
        sf.push(SortField::new(ls.field(li).data_type().clone()));
    }
    let (lts_c, rts_c) = (
        ls.index_of(&cfg.left_ts_col)?,
        rs.index_of(&cfg.right_ts_col)?,
    );
    let rav_c = cfg
        .right_available_at_col
        .as_deref()
        .map(|c| rs.index_of(c))
        .transpose()?;
    let mut conv = RowConverter::new(sf)?;
    let (mut nulls, mut nf) = (Vec::new(), Vec::new());
    for f in rs.fields() {
        nulls.push(new_null_array(f.data_type(), 1));
        nf.push(f.as_ref().clone().with_nullable(true));
    }
    let null_r = RecordBatch::try_new(Arc::new(Schema::new(nf)), nulls)?;
    let (mut rcur, mut rdone, mut nid, mut ord) = (None::<RCur>, false, 1u64, 0u64);
    let (mut best, mut pend): (Option<BestRow>, Vec<(i64, BestRow)>) = (None, Vec::new());

    while let Some(lb) = lstream.try_next().await? {
        if lb.num_rows() == 0 {
            continue;
        }
        let (lkeys, lts) = (
            conv_keys(&mut conv, &lb, &lk)?,
            extract_ts(lb.column(lts_c))?,
        );
        let mut refs: Vec<(u64, RecordBatch)> = vec![(0, null_r.clone())];
        let mut picks = Vec::with_capacity(lb.num_rows());
        for (li, &lt_opt) in lts.iter().enumerate() {
            let lkey = lkeys
                .as_ref()
                .map_or_else(Vec::new, |r| r.row(li).as_ref().to_vec());
            if pend.first().is_some_and(|(_, b)| b.0 != lkey) {
                pend.clear();
            }
            if let (Some(lt), None) = (lt_opt, cfg.as_of_cutoff_us) {
                pend.retain(|(av, row)| {
                    *av > lt || {
                        update_best(&mut best, row.clone());
                        false
                    }
                });
            }
            loop {
                while !rdone && rcur.as_ref().is_none_or(|c| c.5 >= c.1.num_rows()) {
                    rcur = None;
                    let Some(rb) = rstream.try_next().await? else {
                        rdone = true;
                        break;
                    };
                    if rb.num_rows() > 0 {
                        let av = rav_c.map(|i| extract_ts(rb.column(i))).transpose()?;
                        let k = conv_keys(&mut conv, &rb, &rk)?;
                        let t = extract_ts(rb.column(rts_c))?;
                        rcur = Some((nid, rb, k, t, av, 0));
                        nid += 1;
                    }
                }
                let Some(rc) = rcur.as_mut() else { break };
                let cmp = rc.2.as_ref().map_or([].as_slice().cmp(&lkey), |r| {
                    r.row(rc.5).as_ref().cmp(&lkey)
                });
                if cmp == Ordering::Greater {
                    break;
                }
                if cmp == Ordering::Less || rc.3[rc.5].is_none() {
                    rc.5 += 1;
                    continue;
                }
                let (Some(rts), Some(lt)) = (rc.3[rc.5], lt_opt) else {
                    break;
                };
                if rts > lt {
                    break;
                }
                ord += 1;
                let av = rc.4.as_ref().and_then(|v| v[rc.5]);
                let row = (lkey.clone(), rts, ord, rc.0, rc.1.clone(), rc.5);
                if av.is_none_or(|v| v <= cfg.as_of_cutoff_us.unwrap_or(lt)) {
                    update_best(&mut best, row);
                } else if let (Some(v), None) = (av, cfg.as_of_cutoff_us) {
                    pend.push((v, row));
                }
                rc.5 += 1;
            }
            let win = cfg.max_lookback_us;
            let pick = match (&best, lt_opt) {
                (Some((bk, bts, _, bid, rb, br)), Some(lt))
                    if *bk == lkey
                        && *bts <= lt
                        && win.is_none_or(|w| lt.saturating_sub(*bts) <= w) =>
                {
                    let s = refs
                        .iter()
                        .position(|(id, _)| id == bid)
                        .unwrap_or_else(|| {
                            refs.push((*bid, rb.clone()));
                            refs.len() - 1
                        });
                    (s, *br)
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

fn conv_keys(conv: &mut RowConverter, b: &RecordBatch, cols: &[usize]) -> DfResult<Option<Rows>> {
    if cols.is_empty() {
        return Ok(None);
    }
    let a: Vec<_> = cols.iter().map(|&i| Arc::clone(b.column(i))).collect();
    Ok(Some(conv.convert_columns(&a)?))
}

fn extract_ts(array: &Arc<dyn Array>) -> DfResult<TsVec> {
    let a = match array.data_type() {
        DataType::Timestamp(_, _) => {
            cast(array, &DataType::Timestamp(TimeUnit::Microsecond, None))?
        }
        DataType::Int64 => Arc::clone(array),
        other => return exec_err!("unsupported timestamp type: {other}"),
    };
    let i = cast(&a, &DataType::Int64)?;
    Ok(i.as_primitive::<Int64Type>().iter().collect())
}
