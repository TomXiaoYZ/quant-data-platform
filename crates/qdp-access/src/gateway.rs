//! [`AccessGateway`] and unbypassable DataFusion catalog/table policy wrapper.

use crate::crypto::*;
use crate::{AccessError as AE, TrialLedger};
use arrow::array::RecordBatch;
use arrow::datatypes::{DataType as DT, Schema, SchemaRef, TimeUnit as TU};
use arrow_flight::sql::metadata::{GetCatalogsBuilder, GetDbSchemasBuilder, GetTablesBuilder};
use async_trait::async_trait;
use chrono::Utc;
use datafusion::catalog::*;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{
    DFSchema, DataFusionError as DfErr, Result as DfResult, ScalarValue as SV,
};
use datafusion::datasource::TableType;
use datafusion::execution::{SendableRecordBatchStream as BatchStream, TaskContext};
use datafusion::logical_expr::{
    Expr, LogicalPlan, Operator as Op, TableProviderFilterPushDown, Volatility, col, lit,
};
use datafusion::physical_expr::expressions::{BinaryExpr, Column, IsNotNullExpr, Literal};
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PhysicalExpr, PlanProperties,
    empty::EmptyExec,
    filter::FilterExecBuilder,
    stream::RecordBatchStreamAdapter,
    streaming::{PartitionStream, StreamingTableExec},
};
use datafusion::prelude::SessionContext;
use ed25519_dalek::{SigningKey, VerifyingKey};
use qdp_catalog::{AccessClass, CatalogStore, StreamTableSpec, TableOwner, with_backend};
use qdp_core::{LicenseClass, TimestampUs};
use qdp_query::{
    ExecutionBackend, IcebergTableProvider, QueryEngine, SnapshotSelector,
    provider::StreamTailProvider,
};
use sha2::Digest as _;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::Duration;
use subtle::ConstantTimeEq;
use tracing::instrument;
use uuid::Uuid;
type Res<T> = Result<T, AE>;
type Plan = Arc<dyn ExecutionPlan>;
type PExpr = Arc<dyn PhysicalExpr>;
type TProv = Arc<dyn TableProvider>;
type CatProv = Arc<dyn CatalogProvider>;
type ExtraMap = Arc<RwLock<HashMap<String, (u64, TProv)>>>;
static EXTRA_GEN: AtomicU64 = AtomicU64::new(1);
type AuditRef = Arc<Mutex<AuditLog>>;
type SeenMap = BTreeMap<String, AccessClass>;
type PvAcc = (Vec<String>, bool, Option<String>);
type Pv<'a> = Option<&'a AuditRef>;
type QueryStream = (ReadReceiptV2, BatchStream);
type PinMap = BTreeMap<String, (Option<String>, Option<i64>)>;
type Req = AccessRequestContext;
/// Pin suffix binding a stream table's replay to the exact WAL tail (`seq <= N`) it was planned on.
const WAL_PIN: &str = "#qdp-wal-upto=";
#[derive(Clone)]
pub struct GatewayConfig {
    pub catalog_name: String,
    pub policy_version: String,
    pub holdout_cutoff_us: Option<i64>,
    pub ticket_ttl: Duration,
    pub query_timeout: Duration,
    pub default_allowed_licenses: Vec<LicenseClass>,
    pub signing_key: SigningKey,
    pub unlock_verifying_key: VerifyingKey,
    pub ticket_mac_key: [u8; 32],
    pub bearer_tokens: HashMap<String, String>,
    pub basic_credentials: HashMap<String, (String, String, String)>,
    /// `grpc://` replica locations that `GetFlightInfo` shards scans across (empty = single node).
    pub replicas: Vec<String>,
    /// principal -> `ns.table` set the principal may append to through Flight `DoPut`.
    pub writers: HashMap<String, BTreeSet<String>>,
    pub put_target_file_bytes: usize,
}
impl std::fmt::Debug for GatewayConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("GatewayConfig([REDACTED])")
    }
}
impl GatewayConfig {
    pub fn new(cat: impl Into<String>, signing_key: SigningKey, ticket_mac_key: [u8; 32]) -> Self {
        use LicenseClass as L;
        let lics = vec![
            L::SyntheticPublic,
            L::PublicRedistributable,
            L::InternalResearchOnly,
            L::PersonalNonRedistributable,
        ];
        Self {
            catalog_name: cat.into(),
            policy_version: "qdp-access-policy-v1".into(),
            holdout_cutoff_us: None,
            ticket_ttl: Duration::from_secs(300),
            query_timeout: Duration::from_secs(60),
            default_allowed_licenses: lics,
            unlock_verifying_key: signing_key.verifying_key(),
            signing_key,
            ticket_mac_key,
            bearer_tokens: HashMap::new(),
            basic_credentials: HashMap::new(),
            replicas: Vec::new(),
            writers: HashMap::new(),
            put_target_file_bytes: 64 << 20,
        }
    }
    pub fn with_replicas(mut self, locs: impl IntoIterator<Item = String>) -> Self {
        self.replicas = locs.into_iter().collect();
        self
    }
    pub fn with_writer(mut self, who: &str, table: &str) -> Self {
        self.writers
            .entry(who.into())
            .or_default()
            .insert(table.into());
        self
    }
    pub fn with_basic_credential(mut self, u: &str, p: &str, who: &str, tok: &str) -> Self {
        self.bearer_tokens.insert(tok.into(), who.into());
        self.basic_credentials
            .insert(u.into(), (p.into(), who.into(), tok.into()));
        self
    }
    fn check_lic(&self, req_lics: Option<&[LicenseClass]>, own: &TableOwner, fqn: &str) -> Res<()> {
        let ok = self.default_allowed_licenses.contains(&own.license_class)
            && req_lics.is_none_or(|r| r.contains(&own.license_class));
        if ok {
            return Ok(());
        }
        Err(AE::LicenseDenied {
            table_fqn: fqn.into(),
            license: own.license_class.as_str().into(),
        })
    }
    fn eval_policy(
        &self,
        req: &Req,
        own: &TableOwner,
        fqn: &str,
        sc: &SchemaRef,
        now: i64,
    ) -> Res<(Option<i64>, bool)> {
        self.check_lic(req.allowed_licenses.as_deref(), own, fqn)?;
        let (mut cut, mut unl) = (req.as_of_cutoff_us, false);
        if own.access_class == AccessClass::Protected {
            if let Some(tok) = &req.unlock_token {
                let a = (&*req.principal, req.workspace_id, fqn, now);
                tok.verify_for_table(&self.unlock_verifying_key, a)?;
                unl = true;
            } else {
                let h = self
                    .holdout_cutoff_us
                    .ok_or_else(|| AE::PermissionDenied("holdout cutoff required".into()))?;
                cut = Some(cut.map_or(h, |a| a.min(h)));
            }
        }
        if cut.is_some() {
            pit_col_idx(sc, fqn, &own.pit_time_col)?;
        }
        Ok((cut, unl))
    }
}
#[derive(Debug, Clone, Default)]
pub struct AccessRequestContext {
    pub principal: String,
    pub workspace_id: Uuid,
    pub family_id: String,
    pub as_of_cutoff_us: Option<i64>,
    pub unlock_token: Option<HoldoutUnlockToken>,
    pub allowed_licenses: Option<Vec<LicenseClass>>,
}
/// Trusted wall clock: receipt `issued_at`/`expires_at` are stamped only from the gateway-owned clock.
pub trait Clock: Send + Sync + std::fmt::Debug {
    fn now_us(&self) -> i64;
}
#[derive(Debug, Clone, Copy, Default)]
pub struct SystemClock;
impl Clock for SystemClock {
    fn now_us(&self) -> i64 {
        now_us()
    }
}
#[derive(Debug, Clone, Copy)]
pub struct FixedClock(pub i64);
impl Clock for FixedClock {
    fn now_us(&self) -> i64 {
        self.0
    }
}
impl AccessRequestContext {
    pub fn new(who: impl Into<String>, workspace_id: Uuid, fam: impl Into<String>) -> Self {
        Self {
            principal: who.into(),
            workspace_id,
            family_id: fam.into(),
            ..Self::default()
        }
    }
}
#[derive(Debug, Clone)]
pub struct PlannedAccessQuery {
    pub schema: SchemaRef,
    pub receipt: ReadReceiptV2,
    pub signed_ticket: Vec<u8>,
}
#[derive(Debug, Clone)]
pub struct PlannedScanTasks {
    pub schema: SchemaRef,
    pub receipt: ReadReceiptV2,
    pub signed_tickets: Vec<Vec<u8>>,
    /// Replica location per ticket (`None` = any node / the coordinator itself).
    pub locations: Vec<Option<String>>,
}
/// JSON `GetFlightInfo` command for a sharded table scan, e.g.
/// `{"scan":"ns.t","columns":["ts","close"],"predicates":["close > 10"]}`.
#[derive(Debug, Clone, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScanCommand {
    pub scan: String,
    #[serde(default)]
    pub columns: Option<Vec<String>>,
    #[serde(default)]
    pub predicates: Vec<String>,
}
/// Fixed-seed Rendezvous (HRW) hash: the replica with the highest `sha256(seed|replica|key)` owns `key`.
/// Adding or removing a replica only moves the keys won or lost by that replica.
pub fn rendezvous_owner(key: &str, replicas: &[String]) -> usize {
    let w = |r: &str| {
        let d = sha2::Sha256::digest([b"qdp-hrw-v1|", r.as_bytes(), b"|", key.as_bytes()].concat());
        u64::from_be_bytes(d[..8].try_into().unwrap_or_default())
    };
    (0..replicas.len())
        .max_by_key(|&i| (w(&replicas[i]), std::cmp::Reverse(i)))
        .unwrap_or(0)
}
pub type OhlcvExport = (ReadReceiptV2, Vec<AttestedOhlcvBar>);
pub type BarFields = [Option<f64>; 7];
#[derive(Debug, Clone, PartialEq)]
pub struct AttestedOhlcvBar(pub AttestedBar, pub i64, pub Option<i64>, pub BarFields);
struct ScanPlan(SchemaRef, ReadReceiptV2, ShardScan);
#[derive(Debug, Clone, Default)]
struct AuditLog {
    snaps: BTreeMap<String, Option<i64>>,
    pins: PinMap,
    cols: BTreeMap<String, BTreeSet<String>>,
    files: BTreeSet<String>,
    cut: Option<i64>,
    unl: bool,
    met: bool,
    pit_cols: BTreeSet<String>,
    req_cols: BTreeSet<String>,
    non_null: Option<Vec<String>>,
    preview: Option<BTreeMap<String, AccessClass>>,
}
const BAR_COLS: &str = "timestamp_us close_time_us trade_price trade_high trade_low high low mark_price mark_close mark_high mark_low funding_rate";
#[derive(Debug, Clone)]
pub struct AccessGateway(
    pub(crate) CatalogStore,
    QueryEngine,
    pub(crate) GatewayConfig,
    TicketSigner,
    ExtraMap,
    Arc<dyn Clock>,
);
impl AccessGateway {
    pub fn new(store: CatalogStore, eng: QueryEngine, cfg: GatewayConfig) -> Self {
        let s = TicketSigner::new(cfg.ticket_mac_key);
        let x = Arc::new(RwLock::new(HashMap::new()));
        Self(store, eng, cfg, s, x, Arc::new(SystemClock))
    }
    pub fn with_clock(mut self, clock: Arc<dyn Clock>) -> Self {
        self.5 = clock;
        self
    }
    pub fn verifying_key(&self) -> VerifyingKey {
        self.2.signing_key.verifying_key()
    }
    pub fn default_allowed_licenses(&self) -> &[LicenseClass] {
        &self.2.default_allowed_licenses
    }
    pub fn ledger(&self) -> TrialLedger {
        TrialLedger::new(self.0.clone())
    }
    pub fn query_engine(&self) -> &QueryEngine {
        &self.1
    }
    pub fn register_extra_table(&self, fqn: impl Into<String>, p: TProv) {
        let ver = EXTRA_GEN.fetch_add(1, Ordering::Relaxed);
        self.4
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(fqn.into(), (ver, p));
    }
    async fn export_slice<T>(
        &self,
        req: &Req,
        sql: &str,
        need_cat: bool,
        ext: impl FnOnce(
            &[RecordBatch],
            &str,
            Option<i64>,
            (bool, &BTreeMap<i64, qdp_core::PriceDomain>),
        ) -> Res<(T, MarketSliceCoverage, u64)>,
    ) -> Res<(ReadReceiptV2, T)> {
        use arrow::array::StringArray;
        use datafusion::logical_expr::LogicalPlan::TableScan;
        use futures::TryStreamExt as _;
        use qdp_core::{InstrumentId, PriceDomain};
        validate_sql(sql)?;
        validate_attested_bar_sql(sql)?;
        let now = self.5.now_us();
        let audit = Arc::new(Mutex::new(AuditLog {
            cut: req.as_of_cutoff_us,
            ..Default::default()
        }));
        let ctx = self.guarded(req, now, BTreeMap::new(), Arc::clone(&audit));
        let (lp, p) = self
            .timed(async {
                let mut st = ctx.state();
                st.execution_props_mut().query_execution_start_time =
                    TimestampUs::from_micros(now).to_datetime_utc();
                let lp = st.create_logical_plan(sql).await.map_err(AE::from_df)?;
                let p = st.create_physical_plan(&lp).await.map_err(AE::from_df)?;
                Ok((lp, p))
            })
            .await?;
        let mut src_pd = false;
        let _ = lp.apply(|n| {
            src_pd |=
                matches!(n, TableScan(t) if t.source.schema().index_of("price_domain").is_ok());
            Ok(TreeNodeRecursion::Continue)
        });
        let st = self.1.execute_plan(&ctx, p, None)?;
        let bs: Vec<RecordBatch> = self
            .timed(async { st.try_collect().await.map_err(AE::from_df) })
            .await?;
        let (mut cds, mut ids) = (BTreeMap::new(), Vec::new());
        if need_cat {
            for b in bs
                .iter()
                .filter(|b| b.column_by_name("spec_hash").is_none())
            {
                ids.extend(
                    crate::bbo::instrument_ids_col(b)?
                        .into_iter()
                        .map(InstrumentId),
                );
            }
        }
        if !ids.is_empty() {
            let as_of = TimestampUs(req.as_of_cutoff_us.unwrap_or(now));
            let f = self
                .0
                .get_instruments_as_of_batch(req.workspace_id, &ids, as_of);
            let ib = self.timed(async { f.await.map_err(AE::from) }).await?;
            let aa = ib
                .column_by_name("asset_class")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>());
            if let Some(aa) = aa {
                for (r, id) in crate::bbo::instrument_ids_col(&ib)?.into_iter().enumerate() {
                    if aa.value(r) == "macro_rate" {
                        cds.insert(id, PriceDomain::Signed);
                    }
                }
            }
        }
        let mut log = audit.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let pit = (log.pit_cols.len() == 1)
            .then(|| log.pit_cols.iter().next().cloned())
            .flatten();
        let pit = pit.ok_or_else(|| AE::InvalidArgument("single PIT col required".into()))?;
        log.met = true;
        let (rows, cov, exp) = ext(&bs, &pit, self.2.holdout_cutoff_us, (src_pd, &cds))?;
        let pred = normalize_predicate_sha256(sql);
        let r = self.record(req, log, pred, now, exp, Some(cov)).await?;
        Ok((r, rows))
    }
    pub async fn export_market_bbo_quotes(
        &self,
        req: &Req,
        sql: &str,
        sym: &str,
        r: Option<(i64, i64)>,
    ) -> Res<(ReadReceiptV2, Vec<crate::AttestedBboQuote>)> {
        let f = |b: &[RecordBatch], p: &str, h, _: (bool, &BTreeMap<_, _>)| {
            crate::bbo::extract_attested_bbo_quotes(b, sym, r, p, h)
        };
        self.export_slice(req, sql, false, f).await
    }
    pub async fn export_attested_input_rows(
        &self,
        req: &Req,
        sql: &str,
        r: Option<(i64, i64)>,
    ) -> Res<(ReadReceiptV2, Vec<crate::AttestedInputRow>)> {
        let f = |b: &[_], p: &str, h, (sp, cd): (bool, &BTreeMap<_, _>)| {
            crate::bbo::extract_attested_input_rows(b, r, p, h, (None, sp, cd))
        };
        self.export_slice(req, sql, true, f).await
    }
    pub async fn export_attested_input_rows_with_domain(
        &self,
        req: &Req,
        sql: &str,
        r: Option<(i64, i64)>,
        d: qdp_core::PriceDomain,
    ) -> Res<(ReadReceiptV2, Vec<crate::AttestedInputRow>)> {
        let f = |b: &[_], p: &str, h, (sp, cd): (bool, &BTreeMap<_, _>)| {
            crate::bbo::extract_attested_input_rows(b, r, p, h, (Some(d), sp, cd))
        };
        self.export_slice(req, sql, true, f).await
    }
    pub fn authenticate_bearer(&self, tok: &str) -> Res<String> {
        no_ctrl(tok, false)?;
        let err = || AE::Unauthenticated("tok".into());
        self.2.bearer_tokens.get(tok).cloned().ok_or_else(err)
    }
    pub fn authenticate_basic(&self, u: &str, p: &str) -> Res<(String, String)> {
        no_ctrl(u, false)?;
        no_ctrl(p, false)?;
        let err = || AE::Unauthenticated("creds".into());
        let (exp, who, tok) = self.2.basic_credentials.get(u).ok_or_else(err)?;
        let eq = exp.len() == p.len() && bool::from(exp.as_bytes().ct_eq(p.as_bytes()));
        eq.then(|| (who.clone(), tok.clone())).ok_or_else(err)
    }
    async fn timed<T>(&self, fut: impl std::future::Future<Output = Res<T>>) -> Res<T> {
        tokio::time::timeout(self.2.query_timeout, fut)
            .await
            .map_err(|_| AE::Query(qdp_query::QueryError::Timeout))?
    }
    async fn plan_sql(&self, c: &SessionContext, sql: &str, t: i64, pv: Pv<'_>) -> Res<Plan> {
        self.timed(async {
            let mut st = c.state();
            let dt = TimestampUs::from_micros(t).to_datetime_utc();
            st.execution_props_mut().query_execution_start_time = dt;
            let lp = match st.create_logical_plan(sql).await.map_err(AE::from_df) {
                Ok(p) => p,
                Err(AE::DataFusion(e)) if pv.is_some() => {
                    let m = e.to_string();
                    let g = pv.map(|x| x.lock().unwrap_or_else(PoisonError::into_inner));
                    let s = g.as_ref().and_then(|x| x.preview.as_ref());
                    let h = s.is_some_and(|x| x.values().any(|k| *k != AccessClass::Open));
                    if h && m.contains("Invalid function") {
                        return Err(AE::PermissionDenied(format!("Preview SQL: {m}")));
                    }
                    return Err(AE::InvalidArgument(m));
                }
                Err(e) => return Err(e),
            };
            if let Some(a) = pv
                && let Some(seen) = &a.lock().unwrap_or_else(PoisonError::into_inner).preview
            {
                let mut acc = (Vec::new(), false, None);
                walk_preview_plan(&lp, (&self.2.catalog_name, seen), &mut acc)?;
                if acc.1 && (acc.0.len() > 1 || acc.2.is_some()) {
                    let w = acc.2.as_deref().unwrap_or("multi-table");
                    return Err(AE::PermissionDenied(format!("Preview SQL blocked: {w}")));
                }
            }
            st.create_physical_plan(&lp).await.map_err(AE::from_df)
        })
        .await
    }
    #[instrument(name = "qdp.access.scan", skip(self, req, sql))]
    pub async fn plan_query(&self, req: &Req, sql: &str) -> Res<PlannedAccessQuery> {
        validate_sql(sql)?;
        let now = self.5.now_us();
        let mut log = AuditLog {
            cut: req.as_of_cutoff_us,
            ..Default::default()
        };
        let audit = Arc::new(Mutex::new(log));
        let ctx = self.guarded(req, now, BTreeMap::new(), Arc::clone(&audit));
        let schema = self.plan_sql(&ctx, sql, now, None).await?.schema();
        log = audit.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let (mut pins, met) = (log.pins.clone(), log.met);
        let receipt = self
            .record(req, log, normalize_predicate_sha256(sql), now, 0, None)
            .await?;
        let rdig = Some(receipt.claim.files_digest.clone());
        pins.insert("$qdp_replay".into(), (rdig, Some(now)));
        let ub64 = req
            .unlock_token
            .as_ref()
            .map(HoldoutUnlockToken::to_b64)
            .transpose()?;
        let k = TicketKind::Query(sql.into(), pins, req.as_of_cutoff_us, ub64, met);
        let signed_ticket = self.sign_tkt(req, now, Some(&receipt), k)?;
        Ok(PlannedAccessQuery {
            schema,
            receipt,
            signed_ticket,
        })
    }
    pub async fn plan_scan_tasks(
        &self,
        req: &Req,
        fqn: &str,
        p: Option<&[usize]>,
    ) -> Res<PlannedScanTasks> {
        let now = self.5.now_us();
        let ScanPlan(schema, receipt, base) = self.plan_scan(req, fqn, p, None, &[], now).await?;
        let mut signed_tickets = Vec::with_capacity(base.tasks.len());
        for t in &base.tasks {
            let k = TicketKind::ScanTask(ShardScan {
                tasks: vec![t.clone()],
                ..base.clone()
            });
            signed_tickets.push(self.sign_tkt(req, now, Some(&receipt), k)?);
        }
        let locations = vec![None; signed_tickets.len()];
        Ok(PlannedScanTasks {
            schema,
            receipt,
            signed_tickets,
            locations,
        })
    }
    /// Shards a pruned table scan across `replicas` by file-level Rendezvous hash: one signed ticket
    /// (exact file set + clip + safe predicates) per replica, one `ReadReceiptV2` for the union.
    pub async fn plan_shards(&self, req: &Req, cmd: &ScanCommand) -> Res<PlannedScanTasks> {
        let now = self.5.now_us();
        let (cols, preds) = (cmd.columns.as_deref(), &cmd.predicates);
        let ScanPlan(schema, receipt, base) = self
            .plan_scan(req, &cmd.scan, None, cols, preds, now)
            .await?;
        let reps = &self.2.replicas;
        let mut groups: BTreeMap<usize, Vec<_>> = BTreeMap::new();
        for t in &base.tasks {
            let i = rendezvous_owner(&t.file_path, reps);
            groups.entry(i).or_default().push(t.clone());
        }
        let (mut signed_tickets, mut locations) = (Vec::new(), Vec::new());
        for (i, tasks) in groups {
            let k = TicketKind::ScanTask(ShardScan {
                tasks,
                ..base.clone()
            });
            signed_tickets.push(self.sign_tkt(req, now, Some(&receipt), k)?);
            locations.push(reps.get(i).cloned());
        }
        Ok(PlannedScanTasks {
            schema,
            receipt,
            signed_tickets,
            locations,
        })
    }
    async fn plan_scan(
        &self,
        req: &Req,
        fqn: &str,
        p: Option<&[usize]>,
        names: Option<&[String]>,
        preds: &[String],
        now: i64,
    ) -> Res<ScanPlan> {
        let cat = &self.2.catalog_name;
        let (ns, name) = parse_table(cat, fqn)?;
        let fqn = format!("{cat}.{ns}.{name}");
        let found = self
            .timed(self.load_iceberg((cat, &ns, &name), None))
            .await?;
        let (prov, own, _) = found.ok_or_else(|| AE::TableNotFound(fqn.clone()))?;
        if StreamTableSpec::from_properties(prov.metadata().properties()).is_some() {
            let msg = format!("`{fqn}` is a stream table; scan tasks would skip its WAL tail");
            return Err(AE::InvalidArgument(msg));
        }
        let sc = prov.schema();
        let (cut, unl) = self.2.eval_policy(req, &own, &fqn, &sc, now)?;
        let out_p: Vec<usize> = match (p, names) {
            (Some(p), _) => p.to_vec(),
            (None, Some(ns)) => {
                let idx = |n: &String| sc.index_of(n).map_err(|_| bad_col(n));
                ns.iter().map(idx).collect::<Res<_>>()?
            }
            (None, None) => (0..sc.fields().len()).collect(),
        };
        let (mut scan_p, mut fs, mut pit_col) = (out_p.clone(), Vec::new(), None);
        if let Some(c) = cut {
            let (idx, expr) = build_clip(&sc, &fqn, &own.pit_time_col, c)?;
            fs.push(expr);
            pit_col = Some(own.pit_time_col.clone());
            if !scan_p.contains(&idx) {
                scan_p.push(idx);
            }
        }
        let dfs = DFSchema::try_from(sc.as_ref().clone())?;
        let (sess, mut rec_p) = (self.1.new_session(), out_p.clone());
        for pr in preds {
            no_ctrl(pr, false)?;
            let e = safe_pred(&sess, pr, &dfs)?;
            for c in e.column_refs() {
                let i = sc.index_of(&c.name).map_err(|_| bad_col(&c.name))?;
                for v in [&mut scan_p, &mut rec_p] {
                    if !v.contains(&i) {
                        v.push(i);
                    }
                }
            }
        }
        let tasks: Vec<_> = self
            .timed(async {
                let kept = prov.prune_data_files(&fs).await?;
                let ks: BTreeSet<_> = kept.into_iter().map(|f| f.file_path().to_owned()).collect();
                let raw = prov.plan_scan_tasks(Some(&scan_p), &[]).await?;
                Ok(raw
                    .into_iter()
                    .filter(|t| ks.contains(&t.file_path))
                    .collect())
            })
            .await?;
        let files = tasks
            .iter()
            .map(|t| format!("{fqn}|{}|{}", t.file_path, t.file_size_bytes))
            .collect();
        let met = !matches!(own.access_class, AccessClass::Open);
        let log = AuditLog {
            snaps: BTreeMap::from([(fqn.clone(), prov.snapshot_id())]),
            cols: BTreeMap::from([(fqn.clone(), col_names(&sc, Some(&rec_p)))]),
            files,
            cut,
            unl,
            met,
            ..AuditLog::default()
        };
        // JSON array keeps predicate boundaries unambiguous (raw text may contain `|` or comments).
        let pk = serde_json::to_string(&(fqn.as_str(), preds))?;
        let pred = sha256_hex(format!("scan_task:{pk}").as_bytes());
        let receipt = self.record(req, log, pred, now, 0, None).await?;
        let protected = own.access_class == AccessClass::Protected && !unl;
        let shard = ShardScan {
            table_fqn: fqn,
            snapshot_id: prov.snapshot_id(),
            tasks,
            pit_col,
            holdout_cutoff_us: self.2.holdout_cutoff_us.filter(|_| protected),
            out_proj: (0..out_p.len()).collect(),
            safe_predicates: preds.to_vec(),
            metered: met,
        };
        Ok(ScanPlan(Arc::new(sc.project(&out_p)?), receipt, shard))
    }
    pub fn issue_metadata_ticket(&self, who: &str, ws: Uuid, kind: MetaKind) -> Res<Vec<u8>> {
        self.sign_tkt(
            &Req::new(who, ws, "metadata"),
            self.5.now_us(),
            None,
            TicketKind::Metadata(kind),
        )
    }
    pub async fn execute_signed_ticket(
        &self,
        who: &str,
        raw: &[u8],
        now_in: Option<i64>,
    ) -> Res<BatchStream> {
        let now = now_in.unwrap_or_else(|| self.5.now_us());
        let p = self.3.verify(raw, who, now)?;
        match p.kind {
            TicketKind::Query(sql, mut pins, as_of, ub64, was_metered) => {
                validate_sql(&sql)?;
                let replay = pins.remove("$qdp_replay");
                let q_now = replay.as_ref().and_then(|(_, t)| *t).unwrap_or(now);
                let mut req = Req::new(p.principal, p.workspace_id, p.family_id);
                req.as_of_cutoff_us = as_of;
                req.unlock_token = ub64
                    .as_deref()
                    .map(HoldoutUnlockToken::from_b64)
                    .transpose()?;
                req.allowed_licenses = p.allowed_licenses;
                let audit = Arc::new(Mutex::new(AuditLog {
                    cut: as_of,
                    ..AuditLog::default()
                }));
                let ctx = self.guarded(&req, now, pins.clone(), Arc::clone(&audit));
                let plan = self.plan_sql(&ctx, &sql, q_now, None).await?;
                let log = audit.lock().unwrap_or_else(PoisonError::into_inner).clone();
                let fdig = files_digest(&log.files)?;
                let exp_f = replay.as_ref().and_then(|(d, _)| d.as_deref());
                if log.pins != pins
                    || exp_f != Some(fdig.as_str())
                    || log.cut != p.effective_cutoff_us
                    || log.unl != p.holdout_unlocked
                    || (log.met && !was_metered)
                {
                    return Err(AE::PermissionDenied(
                        "policy changed; re-plan required".into(),
                    ));
                }
                Ok(self.1.execute_plan(&ctx, plan, None)?)
            }
            TicketKind::ScanTask(s) => {
                let (cat, fqn) = (self.2.catalog_name.as_str(), &s.table_fqn);
                let (ns, name) = parse_table(cat, fqn)?;
                let own = self
                    .timed(self.resolve_owner((cat, &ns, &name)))
                    .await?
                    .ok_or_else(|| AE::UnownedTable(fqn.clone()))?;
                self.2.check_lic(p.allowed_licenses.as_deref(), &own, fqn)?;
                let cur_met = !matches!(own.access_class, AccessClass::Open);
                let h_ok = matches!((p.effective_cutoff_us, self.2.holdout_cutoff_us), (Some(c), Some(h)) if c <= h);
                let p_bad = own.access_class == AccessClass::Protected
                    && !p.holdout_unlocked
                    && (!h_ok || s.pit_col.as_deref() != Some(&own.pit_time_col));
                let h_bad = s
                    .holdout_cutoff_us
                    .is_some_and(|h| Some(h) != self.2.holdout_cutoff_us);
                if (cur_met && !s.metered) || p_bad || h_bad {
                    return Err(AE::PermissionDenied(
                        "policy changed; re-plan required".into(),
                    ));
                }
                let st = self
                    .timed(async { Ok(self.1.embedded_backend().execute_tasks(s.tasks).await?) })
                    .await?;
                let (sc, sess) = (st.schema(), self.1.new_session());
                let ps: Arc<dyn PartitionStream> =
                    Arc::new(OneShot(sc.clone(), Mutex::new(Some(st))));
                let mut plan: Plan = Arc::new(StreamingTableExec::try_new(
                    sc.clone(),
                    vec![ps],
                    None,
                    vec![],
                    false,
                    None,
                )?);
                if let (Some(c), Some(cn)) = (p.effective_cutoff_us, &s.pit_col) {
                    let idx = pit_col_idx(&sc, "scan_task", cn)?;
                    let clip = clip_phys_expr(&sc, (idx, cn), c)?;
                    plan = Arc::new(FilterExecBuilder::new(clip, plan).build()?);
                }
                // Safe predicates only ever see rows that already passed the PIT/holdout clip.
                plan = Arc::new(ClipBarrierExec(plan));
                let dfs = DFSchema::try_from(sc.as_ref().clone())?;
                let mut pe = lit(true);
                for pr in &s.safe_predicates {
                    pe = pe.and(safe_pred(&sess, pr, &dfs)?);
                }
                let pe = sess.create_physical_expr(pe, &dfs)?;
                plan = Arc::new(
                    FilterExecBuilder::new(pe, plan)
                        .apply_projection(Some(s.out_proj))?
                        .build()?,
                );
                Ok(self.1.execute_plan(&sess, plan, None)?)
            }
            TicketKind::Metadata(meta) => {
                let b = self.build_meta_batch(&meta).await?;
                let (s, st) = (b.schema(), futures::stream::iter([Ok(b)]));
                Ok(Box::pin(RecordBatchStreamAdapter::new(s, st)))
            }
        }
    }
    pub async fn query_stream(&self, req: &Req, sql: &str) -> Res<(ReadReceiptV2, BatchStream)> {
        let p = self.plan_query(req, sql).await?;
        let t = &p.signed_ticket;
        let st = self.execute_signed_ticket(&req.principal, t, None).await?;
        Ok((p.receipt, st))
    }
    /// Execute a guarded read-only SQL query and return the materialized [`AttestedBar`] slice
    /// paired with a gateway-signed [`ReadReceiptV2`] whose `claim.coverage` commits to the exact
    /// symbols, event/available time bounds, holdout exposure count, and `bars_sha256`.
    pub async fn export_attested_bars(
        &self,
        req: &Req,
        sql: &str,
    ) -> Res<(ReadReceiptV2, Vec<AttestedBar>)> {
        let (r, rows) = self.export_market_ohlcv_bars(req, sql).await?;
        Ok((r, rows.into_iter().map(|x| x.0).collect()))
    }
    /// Single guarded scan exporting [`AttestedBar`], OHLCV fields, and ledger `non_null_bar_fields`.
    pub async fn export_market_ohlcv_bars(&self, req: &Req, sql: &str) -> Res<OhlcvExport> {
        use futures::TryStreamExt as _;
        validate_sql(sql)?;
        validate_attested_bar_sql(sql)?;
        let now = self.5.now_us();
        let audit = Arc::new(Mutex::new(AuditLog {
            cut: req.as_of_cutoff_us,
            ..Default::default()
        }));
        let ctx = self.guarded(req, now, BTreeMap::new(), Arc::clone(&audit));
        let plan = self.plan_sql(&ctx, sql, now, None).await?;
        let st = self.1.execute_plan(&ctx, plan, None)?;
        let batches: Vec<RecordBatch> = self
            .timed(async { st.try_collect().await.map_err(AE::from_df) })
            .await?;
        let mut log = audit.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let pit_col = (log.pit_cols.len() == 1)
            .then(|| log.pit_cols.iter().next().cloned())
            .flatten()
            .filter(|_| {
                !log.cols.is_empty()
                    && log
                        .cols
                        .values()
                        .all(|cs| log.req_cols.iter().all(|r| cs.contains(r)))
            })
            .ok_or_else(|| {
                AE::InvalidArgument("export must project all authoritative bar/PIT columns".into())
            })?;
        log.met = true;
        let (bars, cov, exposed, nn) =
            extract_attested_bars(&batches, &pit_col, &log.req_cols, self.2.holdout_cutoff_us)?;
        log.non_null = Some(nn);
        let pred = normalize_predicate_sha256(sql);
        let receipt = self.record(req, log, pred, now, exposed, Some(cov)).await?;
        Ok((receipt, bars))
    }
    /// Atomic guarded preview: audits the live `LogicalPlan` + `access_class` before physical execution.
    pub async fn query_preview_stream(&self, req: &Req, sql: &str) -> Res<QueryStream> {
        validate_sql(sql)?;
        let (now, mut a) = (self.5.now_us(), AuditLog::default());
        (a.cut, a.preview) = (req.as_of_cutoff_us, Some(BTreeMap::new()));
        let aud = Arc::new(Mutex::new(a));
        let ctx = self.guarded(req, now, BTreeMap::new(), Arc::clone(&aud));
        let plan = self.plan_sql(&ctx, sql, now, Some(&aud)).await?;
        let log = aud.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let pred = normalize_predicate_sha256(sql);
        let rcpt = self.record(req, log, pred, now, 0, None).await?;
        Ok((rcpt, self.1.execute_plan(&ctx, plan, None)?))
    }
    pub(crate) async fn build_meta_batch(&self, kind: &MetaKind) -> Res<RecordBatch> {
        let cat = &self.2.catalog_name;
        Ok(match kind {
            MetaKind::Catalogs => {
                let mut b = GetCatalogsBuilder::new();
                b.append(cat);
                b.build()?
            }
            MetaKind::DbSchemas(c, sp) => {
                let mut b = GetDbSchemasBuilder::new(c.clone(), sp.clone());
                let vis = self.visible_tables().await?;
                for ns in vis.into_iter().map(|(ns, _)| ns).collect::<BTreeSet<_>>() {
                    b.append(cat, &ns);
                }
                b.build()?
            }
            MetaKind::Tables((c, sp, tp), tt, inc) => {
                let mut b =
                    GetTablesBuilder::new(c.clone(), sp.clone(), tp.clone(), tt.clone(), *inc);
                let empty = Schema::empty();
                for (ns, n) in self.visible_tables().await? {
                    let s = if *inc {
                        self.load_iceberg((cat, &ns, &n), None)
                            .await?
                            .map(|(p, _, _)| p.schema())
                    } else {
                        None
                    };
                    b.append(cat, &ns, &n, "TABLE", s.as_deref().unwrap_or(&empty))?;
                }
                b.build()?
            }
        })
    }
    async fn record(
        &self,
        req: &Req,
        log: AuditLog,
        pred: String,
        now: i64,
        holdout_rows_exposed: u64,
        coverage: Option<MarketSliceCoverage>,
    ) -> Res<ReadReceiptV2> {
        if req.family_id == crate::RESERVED_LORD_CONTROLLER_FAMILY_ID {
            return Err(AE::InvalidArgument("reserved family_id".into()));
        }
        let fdig = files_digest(&log.files)?;
        let cols = log
            .cols
            .into_iter()
            .map(|(k, v)| (k, v.into_iter().collect()))
            .collect();
        let ttl = i64::try_from(self.2.ticket_ttl.as_micros()).unwrap_or(300_000_000);
        let base_exp = now.saturating_add(ttl);
        let expires_at_us = req
            .unlock_token
            .as_ref()
            .map_or(base_exp, |u| base_exp.min(u.expires_at_us));
        let claim = ReadReceiptClaim {
            principal: req.principal.clone(),
            workspace_id: req.workspace_id,
            family_id: req.family_id.clone(),
            table_fqns: log.snaps.keys().cloned().collect(),
            snapshot_ids: log.snaps,
            files_digest: fdig,
            projected_columns: cols,
            normalized_predicate_sha256: pred,
            effective_cutoff_us: log.cut,
            holdout_unlocked: log.unl,
            policy_version: self.2.policy_version.clone(),
            issued_at_us: now,
            expires_at_us,
            holdout_rows_exposed,
            coverage,
        };
        let (seq, sha) = if log.met {
            let mut v = serde_json::to_value(&claim)?;
            if let Some(nn) = log.non_null {
                v["non_null_bar_fields"] = serde_json::json!(nn);
            }
            let dg = vec![
                sha256_hex(canonical_json_string(&v)?.as_bytes()),
                claim.public_claim_sha256()?,
            ];
            let sc = (claim.workspace_id, claim.family_id.as_str(), "read_receipt");
            let e = self
                .ledger()
                .append(sc, v, dg, Some(TimestampUs::from_micros(now)))
                .await?;
            (e.seq, Some(e.entry_sha256))
        } else {
            (0, None)
        };
        ReadReceiptV2::sign(claim, seq, sha, &self.2.signing_key)
    }
    fn sign_tkt(
        &self,
        req: &Req,
        now: i64,
        r: Option<&ReadReceiptV2>,
        kind: TicketKind,
    ) -> Res<Vec<u8>> {
        let ttl = i64::try_from(self.2.ticket_ttl.as_micros()).unwrap_or(300_000_000);
        let base = now.saturating_add(ttl);
        let max_exp = req.unlock_token.as_ref().map(|u| u.expires_at_us);
        let (cut, unl) = r.map_or((None, false), |r| {
            (r.claim.effective_cutoff_us, r.claim.holdout_unlocked)
        });
        let receipt_sha256 = match r {
            Some(r) => sha256_hex(r.to_canonical_json()?.as_bytes()),
            None => sha256_hex(b"metadata"),
        };
        self.3.sign(&TicketPayload {
            version: 1,
            principal: req.principal.clone(),
            workspace_id: req.workspace_id,
            family_id: req.family_id.clone(),
            expires_at_us: max_exp.map_or(base, |u| base.min(u)),
            effective_cutoff_us: cut,
            holdout_unlocked: unl,
            allowed_licenses: req.allowed_licenses.clone(),
            policy_version: self.2.policy_version.clone(),
            receipt_sha256,
            kind,
        })
    }
    fn guarded(&self, req: &Req, now: i64, pins: PinMap, audit: AuditRef) -> SessionContext {
        let ctx = self.1.new_session();
        {
            let sr = ctx.state_ref();
            let mut st = sr.write();
            let c = &mut st.config_mut().options_mut().catalog;
            (c.default_catalog, c.information_schema) = (self.2.catalog_name.clone(), false);
        }
        let pc = PolicyCtx(self.clone(), req.clone(), now, pins, audit);
        ctx.register_catalog_list(Arc::new(GuardedCat(Arc::new(pc))));
        ctx
    }
    pub(crate) async fn resolve_owner(
        &self,
        (c, n, t): (&str, &str, &str),
    ) -> Res<Option<TableOwner>> {
        if c.contains('.') || t.contains('.') {
            return Ok(None);
        }
        if let Some(o) = self.0.get_table_owner(&format!("{c}.{n}.{t}")).await? {
            return Ok(Some(o));
        }
        if n.contains('.') {
            return Ok(None);
        }
        let sql = "SELECT 1 FROM iceberg_tables WHERE catalog_name <> $1 \
            AND table_namespace = $2 AND table_name = $3 LIMIT 1";
        let dup: Option<(i64,)> = with_backend!(&self.0, |p| {
            sqlx::query_as(sql)
                .bind(c)
                .bind(n)
                .bind(t)
                .fetch_optional(p)
                .await?
        });
        if dup.is_some() {
            return Ok(None);
        }
        Ok(self.0.get_table_owner(&format!("{n}.{t}")).await?)
    }
    async fn load_iceberg(
        &self,
        (c, n, t): (&str, &str, &str),
        pin: Option<&str>,
    ) -> Res<Option<(Arc<IcebergTableProvider>, TableOwner, String)>> {
        let loc = match pin {
            Some(l) => l.to_owned(),
            None => {
                let sql = "SELECT metadata_location FROM iceberg_tables WHERE catalog_name = $1 \
                    AND table_namespace = $2 AND table_name = $3 AND (iceberg_type IS NULL OR UPPER(iceberg_type) = 'TABLE')";
                let r: Option<(Option<String>,)> = with_backend!(&self.0, |p| {
                    sqlx::query_as(sql)
                        .bind(c)
                        .bind(n)
                        .bind(t)
                        .fetch_optional(p)
                        .await?
                });
                match r.and_then(|(x,)| x).filter(|s| !s.trim().is_empty()) {
                    Some(l) => l,
                    None => return Ok(None),
                }
            }
        };
        let fqn = format!("{c}.{n}.{t}");
        let mo = self.resolve_owner((c, n, t)).await?;
        let own = mo.ok_or_else(|| AE::UnownedTable(fqn.clone()))?;
        let prov = self
            .1
            .iceberg_table_provider(&fqn, &loc, &SnapshotSelector::Main)
            .await?;
        Ok(Some((prov, own, loc)))
    }
    async fn visible_tables(&self) -> Res<Vec<(String, String)>> {
        let cat = &self.2.catalog_name;
        let sql = "SELECT table_namespace, table_name FROM iceberg_tables WHERE catalog_name = $1 \
            AND metadata_location IS NOT NULL AND TRIM(metadata_location) <> '' \
            AND (iceberg_type IS NULL OR UPPER(iceberg_type) = 'TABLE') ORDER BY 1 ASC, 2 ASC";
        let rows: Vec<(String, String)> = with_backend!(&self.0, |p| {
            sqlx::query_as(sql).bind(cat).fetch_all(p).await?
        });
        let mut out = Vec::new();
        for (ns, n) in rows {
            if let Some(o) = self.resolve_owner((cat, &ns, &n)).await?
                && matches!(o.access_class, AccessClass::Open | AccessClass::Metered)
            {
                out.push((ns, n));
            }
        }
        Ok(out)
    }
}
struct OneShot(SchemaRef, Mutex<Option<BatchStream>>);
impl std::fmt::Debug for OneShot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("QdpScanTaskStream")
    }
}
impl PartitionStream for OneShot {
    fn schema(&self) -> &SchemaRef {
        &self.0
    }
    fn execute(&self, _: Arc<TaskContext>) -> BatchStream {
        if let Some(st) = self.1.lock().unwrap_or_else(PoisonError::into_inner).take() {
            return st;
        }
        Box::pin(RecordBatchStreamAdapter::new(
            self.0.clone(),
            futures::stream::empty(),
        ))
    }
}
fn col_names(sc: &SchemaRef, proj: Option<&[usize]>) -> BTreeSet<String> {
    let fs = sc.fields();
    match proj {
        Some(ids) => ids
            .iter()
            .filter_map(|&i| fs.get(i).map(|f| f.name().clone()))
            .collect(),
        None => fs.iter().map(|f| f.name().clone()).collect(),
    }
}
#[derive(Debug)]
struct PolicyCtx(AccessGateway, AccessRequestContext, i64, PinMap, AuditRef);
#[derive(Debug)]
struct GuardedCat(Arc<PolicyCtx>);
impl CatalogProviderList for GuardedCat {
    fn register_catalog(&self, _: String, _: CatProv) -> Option<CatProv> {
        None
    }
    fn catalog_names(&self) -> Vec<String> {
        vec![self.0.0.2.catalog_name.clone()]
    }
    fn catalog(&self, name: &str) -> Option<CatProv> {
        (name == self.0.0.2.catalog_name).then(|| Arc::new(Self(Arc::clone(&self.0))) as _)
    }
}
impl CatalogProvider for GuardedCat {
    fn schema_names(&self) -> Vec<String> {
        Vec::new()
    }
    fn schema(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        (!name.trim().is_empty())
            .then(|| Arc::new(GuardedSchema(name.into(), Arc::clone(&self.0))) as _)
    }
}
#[derive(Debug)]
struct GuardedSchema(String, Arc<PolicyCtx>);
#[async_trait]
impl SchemaProvider for GuardedSchema {
    fn table_names(&self) -> Vec<String> {
        Vec::new()
    }
    fn table_exist(&self, _: &str) -> bool {
        true
    }
    async fn table(&self, name: &str) -> DfResult<Option<TProv>> {
        let ext = |e: AE| DfErr::External(Box::new(e));
        let (ctx, gw, ns) = (&self.1, &self.1.0, &self.0);
        let cat = gw.2.catalog_name.as_str();
        let (short, fqn) = (format!("{ns}.{name}"), format!("{cat}.{ns}.{name}"));
        let pin_raw = ctx.3.get(&fqn).and_then(|(l, _)| l.as_deref());
        let (pin_raw, wal_pin) = match pin_raw.and_then(|l| l.split_once(WAL_PIN)) {
            Some((l, n)) => {
                let bad = || ext(AE::InvalidTicket("bad WAL pin".into()));
                (Some(l), Some(n.parse::<i64>().map_err(|_| bad())?))
            }
            None => (pin_raw, None),
        };
        let loaded = if pin_raw.is_some_and(|l| l.starts_with("registered://")) {
            None
        } else {
            gw.load_iceberg((cat, ns, name), pin_raw)
                .await
                .map_err(ext)?
        };
        let (iceberg, loc, inner, own) = if let Some((p, own, loc)) = loaded {
            if StreamTableSpec::from_properties(p.metadata().properties()).is_some() {
                let o = StreamTailProvider::open(&gw.1, &gw.0, &own.table_fqn, &loc, wal_pin);
                let stp = o.await.map_err(|e| ext(e.into()))?;
                let loc = format!("{loc}{WAL_PIN}{}", stp.wal_upto());
                (None, Some(loc), Arc::new(stp) as TProv, own)
            } else {
                let dp: TProv = p.clone();
                (Some(p), Some(loc), dp, own)
            }
        } else {
            let extra = {
                let g = gw.4.read().unwrap_or_else(PoisonError::into_inner);
                g.get(&fqn).or_else(|| g.get(&short)).cloned()
            };
            let Some((ver, p)) = extra else {
                let g = ctx.4.lock().unwrap_or_else(PoisonError::into_inner);
                let deny = || ext(AE::PermissionDenied(format!("Table `{fqn}` denied")));
                return if g.preview.is_some() {
                    Err(deny())
                } else {
                    Ok(None)
                };
            };
            let mo = gw.resolve_owner((cat, ns, name)).await.map_err(ext)?;
            let own = mo.ok_or_else(|| ext(AE::UnownedTable(fqn.clone())))?;
            (None, Some(format!("registered://{fqn}@{ver}")), p, own)
        };
        if let Some(seen) = &mut ctx.4.lock().unwrap_or_else(PoisonError::into_inner).preview {
            seen.insert(fqn.clone(), own.access_class);
        }
        let sc = inner.schema();
        let pol =
            gw.2.eval_policy(&ctx.1, &own, &fqn, &sc, ctx.2)
                .map_err(ext)?;
        let gt = GuardedTable((fqn, own, loc), (iceberg, inner), pol, Arc::clone(&ctx.4));
        Ok(Some(Arc::new(gt)))
    }
}
type TMeta = (String, TableOwner, Option<String>);
type TInner = (Option<Arc<IcebergTableProvider>>, TProv);
#[derive(Debug)]
struct GuardedTable(TMeta, TInner, (Option<i64>, bool), AuditRef);
#[async_trait]
impl TableProvider for GuardedTable {
    fn schema(&self) -> SchemaRef {
        self.1.1.schema()
    }
    fn table_type(&self) -> TableType {
        self.1.1.table_type()
    }
    fn supports_filters_pushdown(&self, f: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        if self.2.0.is_some() {
            return Ok(vec![TableProviderFilterPushDown::Inexact; f.len()]);
        }
        self.1.1.supports_filters_pushdown(f)
    }
    async fn scan(
        &self,
        st: &dyn Session,
        proj: Option<&Vec<usize>>,
        fs: &[Expr],
        lim: Option<usize>,
    ) -> DfResult<Plan> {
        let ext = |e: AE| DfErr::External(Box::new(e));
        let (fqn, own, loc) = &self.0;
        let (sc, pit_col) = (self.1.1.schema(), own.pit_time_col.as_str());
        let mut eff = fs.to_vec();
        let clip = match self.2.0 {
            Some(c) => {
                let (i, e) = build_clip(&sc, fqn, pit_col, c).map_err(ext)?;
                eff.push(e.clone());
                Some((i, c, e))
            }
            None => None,
        };
        let cols = col_names(&sc, proj.map(Vec::as_slice));
        // Stream tails get only availability upper bounds and the clip below the barrier (so the
        // as-of dedup sees them); every other user predicate stays above `ClipBarrierExec`.
        let stp = (&*self.1.1 as &dyn std::any::Any).downcast_ref::<StreamTailProvider>();
        let stream_fs = stp.map(|p| {
            let mut v = p.pit_filters(fs);
            v.extend(clip.as_ref().map(|c| c.2.clone()));
            v
        });
        let (snap, kept_keys, mut files) = match &self.1.0 {
            Some(ice) => {
                let kept = ice
                    .prune_data_files(&eff)
                    .await
                    .map_err(|e| ext(e.into()))?;
                let keys: BTreeSet<(String, String)> =
                    kept.iter().filter_map(|d| uri_key(d.file_path())).collect();
                let fs = kept
                    .into_iter()
                    .map(|d| format!("{fqn}|{}|{}", d.file_path(), d.file_size_in_bytes()))
                    .collect();
                (ice.snapshot_id(), Some(keys), fs)
            }
            // Stream tables: the receipt binds exactly the cold Parquet and hot WAL segments that
            // the inner scan below reads with the same filters.
            None => match (stp, &stream_fs) {
                (Some(stp), Some(sf)) => {
                    let fs = stp.scan_files(sf).await.map_err(|e| ext(e.into()))?;
                    let fs = fs.into_iter().map(|(u, n)| format!("{fqn}|{u}|{n}"));
                    (stp.snapshot_id(), None, fs.collect())
                }
                _ => {
                    let tag = loc.as_deref().unwrap_or("registered://unknown");
                    (None, None, vec![format!("{fqn}|{tag}|0")])
                }
            },
        };
        if files.is_empty() {
            files.push(format!("{fqn}|empty"));
        }
        {
            let mut g = self.3.lock().unwrap_or_else(PoisonError::into_inner);
            g.snaps.entry(fqn.clone()).or_insert(snap);
            g.pins
                .entry(fqn.clone())
                .or_insert_with(|| (loc.clone(), self.2.0));
            g.cols.entry(fqn.clone()).or_default().extend(cols);
            g.files.extend(files);
            g.unl |= self.2.1;
            g.met |= !matches!(own.access_class, AccessClass::Open);
            g.pit_cols.insert(own.pit_time_col.clone());
            g.req_cols.insert(own.pit_time_col.clone());
            g.req_cols.extend(
                BAR_COLS
                    .split(' ')
                    .filter(|c| sc.index_of(c).is_ok())
                    .map(str::to_owned),
            );
            if let Some(c) = self.2.0 {
                g.cut = Some(g.cut.map_or(c, |x| x.min(c)));
            }
        }
        let out_sc = || -> DfResult<SchemaRef> {
            proj.map_or_else(|| Ok(sc.clone()), |o| Ok(Arc::new(sc.project(o)?)))
        };
        if kept_keys.as_ref().is_some_and(BTreeSet::is_empty) {
            return Ok(Arc::new(EmptyExec::new(out_sc()?)));
        }
        let Some((pit_idx, cutoff, clip_expr)) = clip else {
            let inner = stream_fs.as_deref().unwrap_or(&eff);
            return self.1.1.scan(st, proj, inner, lim).await;
        };
        let (scan_p, pit_pos, post_p) = match proj {
            None => (None, pit_idx, None),
            Some(o) => match o.iter().position(|&i| i == pit_idx) {
                Some(pos) => (Some(o.clone()), pos, None),
                None => (
                    Some([&o[..], &[pit_idx]].concat()),
                    o.len(),
                    Some((0..o.len()).collect()),
                ),
            },
        };
        let inner_fs = (stream_fs.as_deref()).unwrap_or(std::slice::from_ref(&clip_expr));
        let mut plan = self.1.1.scan(st, scan_p.as_ref(), inner_fs, None).await?;
        if let Some(keys) = &kept_keys {
            plan = prune_plan_files(plan, keys)?;
            if (&*plan as &dyn std::any::Any).is::<EmptyExec>() {
                return Ok(Arc::new(EmptyExec::new(out_sc()?)));
            }
        }
        let pred = clip_phys_expr(&plan.schema(), (pit_pos, pit_col), cutoff)?;
        let mut b = FilterExecBuilder::new(pred, plan).with_fetch(lim);
        if let Some(p) = post_p {
            b = b.apply_projection(Some(p))?;
        }
        Ok(Arc::new(ClipBarrierExec(Arc::new(b.build()?))))
    }
}
fn uri_key(u: &str) -> Option<(String, String)> {
    let (sc, rest) = u.split_once("://")?;
    let (auth, path) = rest.split_once('/')?;
    let (sl, al) = (sc.to_ascii_lowercase(), auth.to_ascii_lowercase());
    let base = if sl == "file" {
        "file:".into()
    } else {
        format!("{sl}://{al}")
    };
    let raw = path.split(['?', '#']).next()?;
    let mut segs = Vec::new();
    for seg in raw.split('/').filter(|s| !s.is_empty()) {
        let (b, mut out, mut i) = (seg.as_bytes(), Vec::with_capacity(seg.len()), 0);
        while i < b.len() {
            let dec = b.get(i + 1..i + 3).filter(|_| b[i] == b'%');
            match dec.and_then(|h| hex::decode(h).ok()) {
                Some(v) => (out.push(v[0]), i += 3).0,
                None => (out.push(b[i]), i += 1).0,
            }
        }
        segs.push(String::from_utf8(out).ok()?);
    }
    Some((base, segs.join("/")))
}
fn prune_plan_files(plan: Plan, kept: &BTreeSet<(String, String)>) -> DfResult<Plan> {
    use datafusion::datasource::physical_plan::{
        FileGroup as FG, FileScanConfig as FSC, FileScanConfigBuilder as FSCB,
    };
    use datafusion::datasource::source::DataSourceExec;
    use datafusion::physical_plan::union::UnionExec;
    let (sc, any) = (plan.schema(), &*plan as &dyn std::any::Any);
    if let Some(ds) = any.downcast_ref::<DataSourceExec>()
        && let Some(cfg) = (&**ds.data_source() as &dyn std::any::Any).downcast_ref::<FSC>()
    {
        let base = cfg.object_store_url.as_str().trim_end_matches('/');
        let hit = |p: &str| kept.iter().any(|(b, x)| b == base && x == p);
        let mut gs = Vec::new();
        for g in &cfg.file_groups {
            let mut fs = g.files().to_vec();
            fs.retain(|f| hit(f.object_meta.location.as_ref()));
            if !fs.is_empty() {
                gs.push(FG::new(fs));
            }
        }
        if gs.is_empty() {
            return Ok(Arc::new(EmptyExec::new(sc)));
        }
        let next = FSCB::from(cfg.clone()).with_file_groups(gs).build();
        return Ok(DataSourceExec::from_data_source(next) as Plan);
    }
    if any.is::<UnionExec>() {
        let mut chs = Vec::new();
        for c in plan.children() {
            let p = prune_plan_files(Arc::clone(c), kept)?;
            if !(&*p as &dyn std::any::Any).is::<EmptyExec>() {
                chs.push(p);
            }
        }
        return match chs.len() {
            0 => Ok(Arc::new(EmptyExec::new(sc))),
            1 => Ok(chs.swap_remove(0)),
            _ => UnionExec::try_new(chs),
        };
    }
    Ok(plan)
}
#[derive(Debug)]
struct ClipBarrierExec(Plan);
impl DisplayAs for ClipBarrierExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClipBarrierExec")
    }
}
impl ExecutionPlan for ClipBarrierExec {
    fn name(&self) -> &str {
        "ClipBarrierExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.0.properties()
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.0]
    }
    fn with_new_children(self: Arc<Self>, mut ch: Vec<Plan>) -> DfResult<Plan> {
        let c = ch.pop().ok_or_else(|| DfErr::Internal("child".into()))?;
        Ok(Arc::new(Self(c)))
    }
    fn execute(&self, part: usize, ctx: Arc<TaskContext>) -> DfResult<BatchStream> {
        self.0.execute(part, ctx)
    }
}
fn pit_col_idx(sc: &SchemaRef, fqn: &str, col_name: &str) -> Res<usize> {
    let miss = || AE::MissingPitColumn {
        table_fqn: fqn.into(),
        pit_time_col: col_name.into(),
    };
    let idx = sc.index_of(col_name).map_err(|_| miss())?;
    cutoff_sv(sc.field(idx).data_type(), 0).map_err(|_| miss())?;
    Ok(idx)
}
fn cutoff_sv(dt: &DT, us: i64) -> Res<SV> {
    use {DT::Timestamp as Ts, SV::*};
    Ok(match dt {
        Ts(TU::Microsecond, z) => TimestampMicrosecond(Some(us), z.clone()),
        Ts(TU::Nanosecond, z) => TimestampNanosecond(Some(us.saturating_mul(1_000)), z.clone()),
        Ts(TU::Millisecond, z) => TimestampMillisecond(Some(us.div_euclid(1_000)), z.clone()),
        Ts(TU::Second, z) => TimestampSecond(Some(us.div_euclid(1_000_000)), z.clone()),
        DT::Int64 => Int64(Some(us)),
        _ => return Err(AE::InvalidArgument(format!("bad PIT: {dt:?}"))),
    })
}
fn build_clip(sc: &SchemaRef, fqn: &str, pit_col: &str, us: i64) -> Res<(usize, Expr)> {
    let idx = pit_col_idx(sc, fqn, pit_col)?;
    let sv = cutoff_sv(sc.field(idx).data_type(), us)?;
    Ok((
        idx,
        col(pit_col).is_not_null().and(col(pit_col).lt_eq(lit(sv))),
    ))
}
fn clip_phys_expr(sc: &SchemaRef, pit: (usize, &str), us: i64) -> DfResult<PExpr> {
    let sv =
        cutoff_sv(sc.field(pit.0).data_type(), us).map_err(|e| DfErr::External(Box::new(e)))?;
    let c: PExpr = Arc::new(Column::new(pit.1, pit.0));
    let nn: PExpr = Arc::new(IsNotNullExpr::new(Arc::clone(&c)));
    let le: PExpr = Arc::new(BinaryExpr::new(c, Op::LtEq, Arc::new(Literal::new(sv))));
    Ok(Arc::new(BinaryExpr::new(nn, Op::And, le)))
}
fn bad_col(n: &str) -> AE {
    AE::InvalidArgument(format!("unknown column `{n}`"))
}
/// Parses one externally supplied predicate as a pure row expression over the table schema.
fn safe_pred(sess: &SessionContext, sql: &str, dfs: &DFSchema) -> Res<Expr> {
    let bad = |m: String| AE::InvalidArgument(format!("bad predicate: {m}"));
    let e = sess
        .parse_sql_expr(sql, dfs)
        .map_err(|e| bad(e.to_string()))?;
    // Shards run at different times: only immutable functions (no `now()`, `random()`) may appear.
    let mut pure = true;
    e.apply(|n| {
        if let Expr::ScalarFunction(f) = n {
            pure &= f.func.signature().volatility == Volatility::Immutable;
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .map_err(|e| bad(e.to_string()))?;
    if !pure {
        return Err(bad("time-dependent or volatile function".into()));
    }
    let pe = sess
        .create_physical_expr(e.clone(), dfs)
        .map_err(|e| bad(e.to_string()))?;
    match pe.data_type(dfs.as_arrow()) {
        Ok(DT::Boolean) => Ok(e),
        _ => Err(bad("not boolean".into())),
    }
}
fn now_us() -> i64 {
    TimestampUs::from_datetime_utc(Utc::now()).0
}
fn no_ctrl(s: &str, ws: bool) -> Res<()> {
    if s.chars()
        .any(|c| c.is_control() && !(ws && matches!(c, '\n' | '\r' | '\t')))
    {
        return Err(AE::InvalidArgument("ctrl".into()));
    }
    Ok(())
}
fn validate_sql(sql: &str) -> Res<()> {
    use datafusion::sql::parser::{DFParser, Statement as DFStmt};
    use datafusion::sql::sqlparser::ast::Statement as SqlStmt;
    no_ctrl(sql, true)?;
    qdp_query::validate_read_only_sql(sql)?;
    let stmts = DFParser::parse_sql(sql.trim())
        .map_err(|e| AE::Query(qdp_query::QueryError::InvalidSql(e.to_string())))?;
    let is_explain = stmts.iter().any(|s| match s {
        DFStmt::Explain(_) => true,
        DFStmt::Statement(st) => matches!(st.as_ref(), SqlStmt::Explain { .. }),
        _ => false,
    });
    if is_explain {
        return Err(AE::InvalidArgument(
            "EXPLAIN is not allowed on access gateway".into(),
        ));
    }
    Ok(())
}
fn files_digest(files: &BTreeSet<String>) -> Res<String> {
    Ok(sha256_hex(
        canonical_json_string(&serde_json::to_value(files)?)?.as_bytes(),
    ))
}
fn parse_table(cat: &str, fqn: &str) -> Res<(String, String)> {
    let ps: Vec<&str> = fqn.split('.').collect();
    let bad = || AE::InvalidArgument(format!("bad table `{fqn}`"));
    if ps.len() < 2 || ps.iter().any(|s| s.is_empty()) {
        return Err(bad());
    }
    let b = &ps[usize::from(ps.len() >= 3 && ps[0] == cat)..];
    let (n, ns) = b.split_last().ok_or_else(bad)?;
    Ok((ns.join("."), (*n).into()))
}
fn validate_attested_bar_sql(sql: &str) -> Res<()> {
    use datafusion::sql::parser::{DFParser, Statement as DFStmt};
    use datafusion::sql::sqlparser::ast::*;
    let bad = |m: &str| AE::InvalidArgument(m.into());
    fn ident(e: &Expr) -> Option<&str> {
        match e {
            Expr::Identifier(id) => Some(&id.value),
            Expr::CompoundIdentifier(ps) => ps.last().map(|i| i.value.as_str()),
            _ => None,
        }
    }
    let plain_wc = |o: &WildcardAdditionalOptions| {
        o.opt_exclude.is_none()
            && o.opt_except.is_none()
            && o.opt_replace.is_none()
            && o.opt_rename.is_none()
    };
    let mut stmts = DFParser::parse_sql(sql.trim()).map_err(|e| bad(&e.to_string()))?;
    let [DFStmt::Statement(st)] = stmts.make_contiguous() else {
        return Err(bad("attested export requires single SELECT"));
    };
    let Statement::Query(q) = st.as_ref() else {
        return Err(bad("require SELECT"));
    };
    let SetExpr::Select(sel) = q.body.as_ref() else {
        return Err(bad("no set-ops"));
    };
    let plain = q.with.is_none()
        && sel.distinct.is_none()
        && sel.having.is_none()
        && sel.qualify.is_none()
        && sel.lateral_views.is_empty()
        && sel.from.len() == 1
        && sel.from[0].joins.is_empty()
        && matches!(
            &sel.from[0].relation,
            TableFactor::Table { alias, args: None, .. }
                if alias.as_ref().is_none_or(|a| a.columns.is_empty())
        )
        && matches!(&sel.group_by, GroupByExpr::Expressions(v, _) if v.is_empty());
    let ok = plain
        && sel.projection.iter().all(|it| match it {
            SelectItem::Wildcard(o) | SelectItem::QualifiedWildcard(_, o) => plain_wc(o),
            SelectItem::UnnamedExpr(e) => ident(e).is_some(),
            SelectItem::ExprWithAlias { expr, alias } => {
                ident(expr).is_some_and(|c| c.eq_ignore_ascii_case(&alias.value))
            }
            _ => false,
        });
    ok.then_some(())
        .ok_or_else(|| bad("plain single-table column SELECT required"))
}
fn col_arr<'a>(b: &'a RecordBatch, name: &str, r: usize) -> Res<&'a dyn arrow::array::Array> {
    let a = b.column(b.schema().index_of(name).map_err(|_| bad_col(name))?);
    (!a.is_null(r))
        .then_some(a.as_ref())
        .ok_or_else(|| AE::InvalidArgument(format!("null `{name}`")))
}
fn col_str(b: &RecordBatch, name: &str, r: usize) -> Res<String> {
    let c = arrow::compute::cast(col_arr(b, name, r)?, &DT::Utf8)?;
    let s = c
        .as_any()
        .downcast_ref::<arrow::array::StringArray>()
        .ok_or_else(|| bad_col(name))?;
    Ok(s.value(r).into())
}
fn col_ts_us(b: &RecordBatch, name: &str, r: usize) -> Res<i64> {
    use arrow::array::*;
    let a = col_arr(b, name, r)?;
    if let Some(i) = a.as_any().downcast_ref::<Int64Array>() {
        return Ok(i.value(r));
    }
    let dt = DT::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None);
    let c = arrow::compute::cast(a, &dt)?;
    Ok(c.as_any()
        .downcast_ref::<TimestampMicrosecondArray>()
        .ok_or_else(|| bad_col(name))?
        .value(r))
}
fn col_f64(b: &RecordBatch, name: &str, r: usize) -> Res<Option<f64>> {
    let Ok(i) = b.schema().index_of(name) else {
        return Ok(None);
    };
    let a = b.column(i);
    if a.is_null(r) {
        return Ok(None);
    }
    let v = a
        .as_any()
        .downcast_ref::<arrow::array::Float64Array>()
        .ok_or_else(|| bad_col(name))?
        .value(r);
    v.is_finite()
        .then_some(Some(v))
        .ok_or_else(|| AE::InvalidArgument(format!("non-finite `{name}`")))
}
fn extract_attested_bars(
    batches: &[RecordBatch],
    pit_col: &str,
    req_cols: &BTreeSet<String>,
    holdout_cutoff_us: Option<i64>,
) -> Res<(Vec<AttestedOhlcvBar>, MarketSliceCoverage, u64, Vec<String>)> {
    let (mut rows, mut bars, mut syms) = (Vec::new(), Vec::new(), BTreeSet::new());
    let (mut exp, mut delayed, mut min_ev, mut max_ev, mut max_av) =
        (0u64, 0u64, i64::MAX, i64::MIN, i64::MIN);
    let (mut fund_ok, mut mark_ok, mut hl_ok, mut op_ok, mut vol_ok, mut ot_ok) =
        (true, true, true, true, true, true);
    for b in batches {
        let sc = b.schema();
        for rc in req_cols {
            let n = sc
                .fields()
                .iter()
                .filter(|f| f.name().eq_ignore_ascii_case(rc))
                .count();
            if n != 1 {
                return Err(AE::InvalidArgument(format!("unique `{rc}` required")));
            }
        }
        fund_ok &= sc.index_of("funding_rate").is_ok();
        let ev_c = ["timestamp_us", "close_time_us"]
            .into_iter()
            .find(|c| sc.index_of(c).is_ok())
            .unwrap_or(pit_col);
        let ot_c = ["open_time_us", "open_time", "event_time_us"]
            .into_iter()
            .find(|c| sc.index_of(c).is_ok());
        for r in 0..b.num_rows() {
            let (sym, ev, av) = (
                col_str(b, "symbol", r)?,
                col_ts_us(b, ev_c, r)?,
                col_ts_us(b, pit_col, r)?,
            );
            let f2 = |c1, c2| -> Res<Option<f64>> { Ok(col_f64(b, c1, r)?.or(col_f64(b, c2, r)?)) };
            let tp = f2("trade_price", "close")?
                .ok_or_else(|| AE::InvalidArgument("missing trade_price/close".into()))?;
            let op = col_f64(b, "open", r)?;
            let (hi, lo) = (f2("trade_high", "high")?, f2("trade_low", "low")?);
            let vol = col_f64(b, "volume", r)?.filter(|v| *v >= 0.0);
            let get_ot =
                |c| (!b.column(sc.index_of(c).ok()?).is_null(r)).then(|| col_ts_us(b, c, r));
            let ot = ot_c.and_then(get_ot).transpose()?;
            let mc = f2("mark_price", "mark_close")?;
            let (mh, ml) = (col_f64(b, "mark_high", r)?, col_f64(b, "mark_low", r)?);
            // Mark is attested only from independent, non-null, ordered mark columns (never trade close).
            mark_ok &= matches!((mc, mh, ml), (Some(c), Some(h), Some(l)) if l.is_finite() && h.is_finite() && l <= c && c <= h);
            let mp = mc.unwrap_or(tp);
            let fr = col_f64(b, "funding_rate", r)?;
            fund_ok &= fr.is_some();
            hl_ok &= matches!((hi, lo), (Some(h), Some(l)) if l <= tp && tp <= h && op.is_none_or(|o| l <= o && o <= h));
            op_ok &= op.is_some_and(|o| hi.is_none_or(|h| o <= h) && lo.is_none_or(|l| l <= o));
            (vol_ok, ot_ok) = (vol_ok && vol.is_some(), ot_ok && ot.is_some_and(|o| o < ev));
            syms.insert(sym.clone());
            (min_ev, max_ev, max_av) = (min_ev.min(ev), max_ev.max(ev), max_av.max(av));
            exp += u64::from(holdout_cutoff_us.is_some_and(|c| av > c));
            delayed += u64::from(av > ev);
            let bar = AttestedBar {
                symbol: sym,
                timestamp_us: ev,
                trade_price: tp,
                trade_high: hi.unwrap_or(tp),
                trade_low: lo.unwrap_or(tp),
                mark_price: mp,
                mark_high: mh.unwrap_or(mp),
                mark_low: ml.unwrap_or(mp),
                funding_rate: fr.unwrap_or(0.0),
            };
            bars.push(bar.clone());
            let f = [op, hi, lo, Some(tp), vol, mc, fr];
            rows.push(AttestedOhlcvBar(bar, av, ot, f));
        }
    }
    if bars.is_empty() {
        return Err(AE::InvalidArgument("attested bar slice is empty".into()));
    }
    let ts_list: Vec<i64> = bars.iter().map(|b| b.timestamp_us).collect();
    let cov = MarketSliceCoverage {
        symbols: syms.into_iter().collect(),
        min_event_time_us: min_ev,
        max_event_time_us: max_ev,
        max_available_at_us: max_av,
        delayed_availability_rows: delayed,
        funding_attested: fund_ok,
        mark_attested: mark_ok,
        rows_scanned: bars.len() as u64,
        bars_sha256: attested_bars_sha256(&bars),
        timeline_sha256: Some(timeline_sha256(&ts_list)),
    };
    let fs = [true, op_ok, hl_ok, hl_ok, vol_ok, mark_ok, fund_ok, ot_ok];
    let ns = "close open high low volume mark_close funding_rate open_time".split(' ');
    let it = fs.into_iter().zip(ns);
    let nn = it.filter(|&(k, _)| k).map(|(_, n)| n.into()).collect();
    Ok((rows, cov, exp, nn))
}
const SCALARS: &str = "abs round floor ceil ceiling coalesce nullif lower upper trim btrim ltrim rtrim length char_length character_length substr substring date_part extract date_trunc to_timestamp to_timestamp_micros to_timestamp_millis to_timestamp_seconds arrow_cast";
fn walk_preview_plan(plan: &LogicalPlan, ctx: (&str, &SeenMap), acc: &mut PvAcc) -> Res<()> {
    use {Expr as E, LogicalPlan as LP};
    let (cat, seen) = ctx;
    if let LP::TableScan(ts) = plan {
        let r = &ts.table_name;
        let (c, s) = (r.catalog().unwrap_or(cat), r.schema().unwrap_or("public"));
        let fqn = format!("{c}.{s}.{}", r.table());
        let deny = || AE::PermissionDenied(format!("Table `{fqn}` denied"));
        let &ac = seen.get(&fqn).ok_or_else(deny)?;
        acc.1 |= ac != AccessClass::Open;
        acc.0.push(fqn);
    }
    let ok = match plan {
        LP::TableScan(_) | LP::Filter(_) | LP::Projection(_) | LP::Sort(_) | LP::Limit(_) => true,
        LP::SubqueryAlias(sa) => matches!(*sa.input, LP::TableScan(_)),
        _ => false,
    };
    if !ok && acc.2.is_none() {
        acc.2 = Some(format!("node `{}`", plan.display()));
    }
    let ok_fn = |s: &str| SCALARS.split(' ').any(|w| w.eq_ignore_ascii_case(s));
    let mut err: Option<AE> = None;
    for e in plan.expressions() {
        let _ = e.apply(|n| {
            let sub = match n {
                E::ScalarSubquery(s) => Some(&s.subquery),
                E::InSubquery(s) => Some(&s.subquery.subquery),
                E::Exists(s) => Some(&s.subquery.subquery),
                _ => None,
            };
            if let Some(sp) = sub {
                acc.2.get_or_insert_with(|| "subquery".into());
                if let Err(e) = walk_preview_plan(sp, ctx, acc) {
                    err = Some(e);
                    return Ok(TreeNodeRecursion::Stop);
                }
            } else if acc.2.is_none() {
                acc.2 = match n {
                    E::AggregateFunction(f) => Some(format!("agg `{}`", f.func.name())),
                    E::WindowFunction(f) => Some(format!("win `{}`", f.fun.name())),
                    E::OuterReferenceColumn(..) | E::GroupingSet(_) | E::Unnest(_) => {
                        Some("expr".into())
                    }
                    E::ScalarFunction(sf) if !ok_fn(sf.name()) => {
                        Some(format!("fn `{}`", sf.name()))
                    }
                    _ => None,
                };
            }
            Ok(TreeNodeRecursion::Continue)
        });
        if let Some(e) = err.take() {
            return Err(e);
        }
    }
    for ch in plan.inputs() {
        walk_preview_plan(ch, ctx, acc)?;
    }
    Ok(())
}
