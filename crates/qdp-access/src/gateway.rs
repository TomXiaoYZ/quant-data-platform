//! [`AccessGateway`] and unbypassable DataFusion catalog/table policy wrapper.

use crate::crypto::*;
use crate::{AccessError as AE, TrialLedger};
use arrow::{
    array::RecordBatch,
    datatypes::{DataType as DT, Schema, SchemaRef, TimeUnit as TU},
};
use arrow_flight::sql::metadata::{GetCatalogsBuilder, GetDbSchemasBuilder, GetTablesBuilder};
use async_trait::async_trait;
use chrono::Utc;
use datafusion::{
    catalog::*,
    common::{DataFusionError as DfErr, Result as DfResult, ScalarValue as SV},
    datasource::{MemTable, TableType},
    execution::SendableRecordBatchStream as BatchStream,
    logical_expr::{Expr, Operator as Op, TableProviderFilterPushDown, col, lit},
    physical_expr::expressions::{BinaryExpr, Column, IsNotNullExpr, Literal},
    physical_plan::{
        ExecutionPlan, PhysicalExpr, filter::FilterExecBuilder, stream::RecordBatchStreamAdapter,
    },
    prelude::SessionContext,
};
use ed25519_dalek::{SigningKey, VerifyingKey};
use futures::TryStreamExt;
use qdp_catalog::{AccessClass, CatalogStore, TableOwner, with_backend};
use qdp_core::{LicenseClass, TimestampUs};
use qdp_query::{
    ExecutionBackend, IcebergTableProvider, QueryEngine, SnapshotSelector, validate_read_only_sql,
};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::{Arc, Mutex, PoisonError, RwLock},
    time::Duration,
};
use subtle::ConstantTimeEq;
use tracing::instrument;
use uuid::Uuid;

type Res<T> = Result<T, AE>;
type Plan = Arc<dyn ExecutionPlan>;
type PExpr = Arc<dyn PhysicalExpr>;
type TProv = Arc<dyn TableProvider>;
type CatProv = Arc<dyn CatalogProvider>;
type ExtraMap = Arc<RwLock<HashMap<String, TProv>>>;
type AuditRef = Arc<Mutex<AuditLog>>;
type SnapMap = BTreeMap<String, Option<i64>>;

const ALL_LICENSES: &[LicenseClass] = &[
    LicenseClass::SyntheticPublic,
    LicenseClass::PublicRedistributable,
    LicenseClass::InternalResearchOnly,
    LicenseClass::PersonalNonRedistributable,
];

#[derive(Clone)]
pub struct GatewayConfig {
    pub catalog_name: String,
    pub policy_version: String,
    pub holdout_cutoff_us: Option<i64>,
    pub ticket_ttl: Duration,
    pub default_allowed_licenses: Vec<LicenseClass>,
    pub signing_key: SigningKey,
    pub unlock_verifying_key: VerifyingKey,
    pub ticket_mac_key: [u8; 32],
    pub bearer_tokens: HashMap<String, String>,
    pub basic_credentials: HashMap<String, (String, String, String)>,
}
impl std::fmt::Debug for GatewayConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GatewayConfig")
            .field("cat", &self.catalog_name)
            .finish()
    }
}
impl GatewayConfig {
    pub fn new(cat: impl Into<String>, signing_key: SigningKey, ticket_mac_key: [u8; 32]) -> Self {
        Self {
            catalog_name: cat.into(),
            policy_version: "qdp-access-policy-v1".into(),
            holdout_cutoff_us: None,
            ticket_ttl: Duration::from_secs(300),
            default_allowed_licenses: ALL_LICENSES.to_vec(),
            unlock_verifying_key: signing_key.verifying_key(),
            signing_key,
            ticket_mac_key,
            bearer_tokens: HashMap::new(),
            basic_credentials: HashMap::new(),
        }
    }
    pub fn with_basic_credential(mut self, u: &str, p: &str, who: &str, tok: &str) -> Self {
        self.bearer_tokens.insert(tok.into(), who.into());
        self.basic_credentials
            .insert(u.into(), (p.into(), who.into(), tok.into()));
        self
    }
    fn eval_policy(
        &self,
        req: &AccessRequestContext,
        own: &TableOwner,
        fqns: (&str, &str),
        sc: &SchemaRef,
        now: i64,
    ) -> Res<(Option<i64>, bool)> {
        let allowed = req
            .allowed_licenses
            .as_deref()
            .unwrap_or(&self.default_allowed_licenses);
        if !allowed.contains(&own.license_class) {
            let license = own.license_class.as_str().into();
            return Err(AE::LicenseDenied {
                table_fqn: fqns.0.into(),
                license,
            });
        }
        let (mut cut, mut unl) = (req.as_of_cutoff_us, false);
        if own.access_class == AccessClass::Protected {
            if let Some(tok) = &req.unlock_token {
                let vk = &self.unlock_verifying_key;
                tok.verify_for_table(vk, (&req.principal, req.workspace_id), fqns, now)?;
                unl = true;
            } else {
                let err = || AE::PermissionDenied("holdout cutoff required".into());
                let h = self.holdout_cutoff_us.ok_or_else(err)?;
                cut = Some(cut.map_or(h, |a| a.min(h)));
            }
        }
        if cut.is_some() || (own.access_class == AccessClass::Protected && !unl) {
            pit_col_idx(sc, fqns.0, &own.pit_time_col)?;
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
    pub now_us: Option<i64>,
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
}

#[derive(Debug, Clone, Default)]
struct AuditLog {
    snaps: SnapMap,
    cols: BTreeMap<String, BTreeSet<String>>,
    files: BTreeSet<String>,
    cut: Option<i64>,
    unl: bool,
    met: bool,
}

#[derive(Debug, Clone)]
pub struct AccessGateway(
    CatalogStore,
    QueryEngine,
    GatewayConfig,
    TicketSigner,
    ExtraMap,
);
impl AccessGateway {
    pub fn new(store: CatalogStore, eng: QueryEngine, cfg: GatewayConfig) -> Self {
        let s = TicketSigner::new(cfg.ticket_mac_key);
        Self(store, eng, cfg, s, Arc::new(RwLock::new(HashMap::new())))
    }
    pub fn verifying_key(&self) -> VerifyingKey {
        self.2.signing_key.verifying_key()
    }
    pub fn ledger(&self) -> TrialLedger {
        TrialLedger::new(self.0.clone())
    }
    pub fn register_extra_table(&self, fqn: impl Into<String>, p: TProv) {
        self.4
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(fqn.into(), p);
    }
    pub fn authenticate_bearer(&self, tok: &str) -> Res<String> {
        check_ctrl(tok)?;
        self.2
            .bearer_tokens
            .get(tok)
            .cloned()
            .ok_or_else(|| AE::Unauthenticated("tok".into()))
    }
    pub fn authenticate_basic(&self, u: &str, p: &str) -> Res<(String, String)> {
        check_ctrl(u)?;
        check_ctrl(p)?;
        let err = || AE::Unauthenticated("creds".into());
        let (exp, who, tok) = self.2.basic_credentials.get(u).ok_or_else(err)?;
        let eq = exp.len() == p.len() && bool::from(exp.as_bytes().ct_eq(p.as_bytes()));
        eq.then(|| (who.clone(), tok.clone())).ok_or_else(err)
    }

    #[instrument(name = "qdp.access.scan", skip(self, req, sql))]
    pub async fn plan_query(
        &self,
        req: &AccessRequestContext,
        sql: &str,
    ) -> Res<PlannedAccessQuery> {
        validate_sql(sql)?;
        let now = req.now_us.unwrap_or_else(now_us);
        let init = AuditLog {
            cut: req.as_of_cutoff_us,
            ..AuditLog::default()
        };
        let audit = Arc::new(Mutex::new(init));
        let ctx = self.guarded_session(req, now, BTreeMap::new(), Arc::clone(&audit));
        let df = ctx.sql(sql).await.map_err(AE::from_df)?;
        let plan = df.create_physical_plan().await.map_err(AE::from_df)?;
        let log = audit.lock().unwrap_or_else(PoisonError::into_inner).clone();
        let snaps = log.snaps.clone();
        let receipt = self
            .record(req, log, normalize_predicate_sha256(sql), now)
            .await?;
        let ub64 = req
            .unlock_token
            .as_ref()
            .map(HoldoutUnlockToken::to_b64)
            .transpose()?;
        let k = TicketKind::Query(sql.into(), snaps, req.as_of_cutoff_us, ub64);
        let signed_ticket = self.sign_ticket_for(&receipt, now, k)?;
        Ok(PlannedAccessQuery {
            schema: plan.schema(),
            receipt,
            signed_ticket,
        })
    }

    pub async fn plan_scan_tasks(
        &self,
        req: &AccessRequestContext,
        fqn_in: &str,
        proj: Option<&[usize]>,
    ) -> Res<PlannedScanTasks> {
        let (now, cat) = (req.now_us.unwrap_or_else(now_us), &self.2.catalog_name);
        let (ns, name) = parse_table(cat, fqn_in)?;
        let (short, fqn) = (format!("{ns}.{name}"), format!("{cat}.{ns}.{name}"));
        let sel = SnapshotSelector::Main;
        let found = self.load_iceberg((cat, &ns, &name), &sel).await?;
        let (prov, own) = found.ok_or_else(|| AE::TableNotFound(fqn.clone()))?;
        let sc = prov.schema();
        let (cut, unl) = self.2.eval_policy(req, &own, (&fqn, &short), &sc, now)?;
        let out_p: Vec<usize> = proj.map_or_else(|| (0..sc.fields().len()).collect(), |p| p.into());
        let (mut scan_p, mut fs, mut pit_col) = (out_p.clone(), Vec::new(), None);
        if let Some(c) = cut {
            let (idx, expr) = build_clip(&sc, &fqn, &own.pit_time_col, c)?;
            fs.push(expr);
            pit_col = Some(own.pit_time_col.clone());
            if !scan_p.contains(&idx) {
                scan_p.push(idx);
            }
        }
        let kept_v = prov.prune_data_files(&fs).await?;
        let kept: BTreeSet<_> = kept_v
            .into_iter()
            .map(|f| f.file_path().to_owned())
            .collect();
        let raw = prov.plan_scan_tasks(Some(&scan_p), &[]).await?;
        let tasks: Vec<_> = raw
            .into_iter()
            .filter(|t| kept.contains(&t.file_path))
            .collect();
        let files = tasks
            .iter()
            .map(|t| format!("{fqn}|{}|{}", t.file_path, t.file_size_bytes))
            .collect();
        let log = AuditLog {
            snaps: BTreeMap::from([(fqn.clone(), prov.snapshot_id())]),
            cols: BTreeMap::from([(fqn.clone(), col_names(&sc, Some(&out_p)))]),
            files,
            cut,
            unl,
            met: !matches!(own.access_class, AccessClass::Open),
        };
        let pred = sha256_hex(format!("scan_task:{fqn}").as_bytes());
        let receipt = self.record(req, log, pred, now).await?;
        let mut signed_tickets = Vec::with_capacity(tasks.len());
        for task in tasks {
            let k = TicketKind::ScanTask(task, pit_col.clone(), (0..out_p.len()).collect());
            signed_tickets.push(self.sign_ticket_for(&receipt, now, k)?);
        }
        let schema = Arc::new(sc.project(&out_p)?);
        Ok(PlannedScanTasks {
            schema,
            receipt,
            signed_tickets,
        })
    }

    pub fn issue_metadata_ticket(&self, who: &str, ws: Uuid, kind: MetaKind) -> Res<Vec<u8>> {
        let rsha = sha256_hex(b"metadata");
        self.sign_raw(
            (who, ws, "metadata"),
            (now_us(), None, false),
            rsha,
            TicketKind::Metadata(kind),
        )
    }

    pub async fn execute_signed_ticket(
        &self,
        who: &str,
        raw: &[u8],
        now_in: Option<i64>,
    ) -> Res<BatchStream> {
        let now = now_in.unwrap_or_else(now_us);
        let p = self.3.verify(raw, who, now)?;
        match p.kind {
            TicketKind::Query(sql, snaps, as_of, ub64) => {
                validate_sql(&sql)?;
                let mut req = AccessRequestContext::new(p.principal, p.workspace_id, p.family_id);
                req.as_of_cutoff_us = as_of;
                req.unlock_token = ub64
                    .as_deref()
                    .map(HoldoutUnlockToken::from_b64)
                    .transpose()?;
                req.now_us = Some(now);
                let ctx = self.guarded_session(&req, now, snaps, Arc::default());
                let df = ctx.sql(&sql).await.map_err(AE::from_df)?;
                let plan = df.create_physical_plan().await.map_err(AE::from_df)?;
                Ok(self.1.execute_plan(&ctx, plan, None)?)
            }
            TicketKind::ScanTask(task, pit_col, out_proj) => {
                let st = self.1.embedded_backend().execute_tasks(vec![task]).await?;
                let (Some(c), Some(cn)) = (p.effective_cutoff_us, pit_col) else {
                    return Ok(st);
                };
                let (sc, bs) = (st.schema(), st.try_collect::<Vec<RecordBatch>>().await?);
                let idx = pit_col_idx(&sc, "scan_task", &cn)?;
                let sess = self.1.new_session();
                let scan = MemTable::try_new(sc, vec![bs])?
                    .scan(&sess.state(), None, &[], None)
                    .await?;
                let clipped = clip_plan(scan, (idx, &cn), c, Some(out_proj), None)?;
                Ok(self.1.execute_plan(&sess, clipped, None)?)
            }
            TicketKind::Metadata(meta) => {
                let b = self.build_meta_batch(&meta).await?;
                let s = b.schema();
                Ok(Box::pin(RecordBatchStreamAdapter::new(
                    s,
                    futures::stream::iter(vec![Ok(b)]),
                )))
            }
        }
    }

    pub async fn query_stream(
        &self,
        req: &AccessRequestContext,
        sql: &str,
    ) -> Res<(ReadReceiptV2, BatchStream)> {
        let p = self.plan_query(req, sql).await?;
        let st = self
            .execute_signed_ticket(&req.principal, &p.signed_ticket, req.now_us)
            .await?;
        Ok((p.receipt, st))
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
            MetaKind::Tables(c, sp, tp, tt, inc) => {
                let mut b =
                    GetTablesBuilder::new(c.clone(), sp.clone(), tp.clone(), tt.clone(), *inc);
                let empty = Schema::empty();
                for (ns, n) in self.visible_tables().await? {
                    b.append(cat, &ns, &n, "TABLE", &empty)?;
                }
                b.build()?
            }
        })
    }

    async fn record(
        &self,
        req: &AccessRequestContext,
        log: AuditLog,
        pred: String,
        now: i64,
    ) -> Res<ReadReceiptV2> {
        let files: Vec<_> = log.files.into_iter().collect();
        let cols = log
            .cols
            .into_iter()
            .map(|(k, v)| (k, v.into_iter().collect()))
            .collect();
        let claim = ReadReceiptClaim {
            principal: req.principal.clone(),
            workspace_id: req.workspace_id,
            family_id: req.family_id.clone(),
            table_fqns: log.snaps.keys().cloned().collect(),
            snapshot_ids: log.snaps,
            files_digest: sha256_hex(files.join("\n").as_bytes()),
            projected_columns: cols,
            normalized_predicate_sha256: pred,
            effective_cutoff_us: log.cut,
            holdout_unlocked: log.unl,
            policy_version: self.2.policy_version.clone(),
        };
        let (seq, sha) = if log.met {
            let v = serde_json::to_value(&claim)?;
            let dg = vec![claim.canonical_sha256()?];
            let ts = Some(TimestampUs::from_micros(now));
            let sc = (claim.workspace_id, claim.family_id.as_str(), "read_receipt");
            let e = self.ledger().append(sc, v, dg, ts).await?;
            (e.seq, Some(e.entry_sha256))
        } else {
            (0, None)
        };
        ReadReceiptV2::sign(claim, seq, sha, &self.2.signing_key)
    }

    fn sign_ticket_for(&self, r: &ReadReceiptV2, now: i64, kind: TicketKind) -> Res<Vec<u8>> {
        let c = &r.claim;
        let who = (c.principal.as_str(), c.workspace_id, c.family_id.as_str());
        let rsha = sha256_hex(r.to_canonical_json()?.as_bytes());
        self.sign_raw(
            who,
            (now, c.effective_cutoff_us, c.holdout_unlocked),
            rsha,
            kind,
        )
    }

    fn sign_raw(
        &self,
        who: (&str, Uuid, &str),
        t: (i64, Option<i64>, bool),
        rsha: String,
        kind: TicketKind,
    ) -> Res<Vec<u8>> {
        let ttl = i64::try_from(self.2.ticket_ttl.as_micros()).unwrap_or(300_000_000);
        self.3.sign(&TicketPayload {
            version: 1,
            principal: who.0.into(),
            workspace_id: who.1,
            family_id: who.2.into(),
            expires_at_us: t.0.saturating_add(ttl),
            effective_cutoff_us: t.1,
            holdout_unlocked: t.2,
            policy_version: self.2.policy_version.clone(),
            receipt_sha256: rsha,
            kind,
        })
    }

    fn guarded_session(
        &self,
        req: &AccessRequestContext,
        now: i64,
        pins: SnapMap,
        audit: AuditRef,
    ) -> SessionContext {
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

    async fn resolve_owner(&self, id: (&str, &str, &str)) -> Res<Option<TableOwner>> {
        if id.0.contains('.') || id.2.contains('.') {
            return Ok(None);
        }
        let fqn = format!("{}.{}.{}", id.0, id.1, id.2);
        if let Some(o) = self.0.get_table_owner(&fqn).await? {
            return Ok(Some(o));
        }
        if id.1.contains('.') {
            return Ok(None);
        }
        let sql = "SELECT 1 FROM iceberg_tables WHERE catalog_name <> $1 \
            AND table_namespace = $2 AND table_name = $3 LIMIT 1";
        let dup: Option<(i64,)> = with_backend!(&self.0, |p| {
            sqlx::query_as(sql)
                .bind(id.0)
                .bind(id.1)
                .bind(id.2)
                .fetch_optional(p)
                .await?
        });
        if dup.is_some() {
            return Ok(None);
        }
        let short = format!("{}.{}", id.1, id.2);
        Ok(self.0.get_table_owner(&short).await?)
    }

    async fn load_iceberg(
        &self,
        id: (&str, &str, &str),
        sel: &SnapshotSelector,
    ) -> Res<Option<(Arc<IcebergTableProvider>, TableOwner)>> {
        let sql = "SELECT metadata_location FROM iceberg_tables WHERE catalog_name = $1 \
            AND table_namespace = $2 AND table_name = $3 AND (iceberg_type IS NULL OR UPPER(iceberg_type) = 'TABLE')";
        let loc: Option<(Option<String>,)> = with_backend!(&self.0, |p| {
            sqlx::query_as(sql)
                .bind(id.0)
                .bind(id.1)
                .bind(id.2)
                .fetch_optional(p)
                .await?
        });
        let Some((Some(loc),)) = loc.filter(|(l,)| !l.as_deref().unwrap_or("").trim().is_empty())
        else {
            return Ok(None);
        };
        let fqn = format!("{}.{}.{}", id.0, id.1, id.2);
        let mo = self.resolve_owner(id).await?;
        let own = mo.ok_or_else(|| AE::UnownedTable(fqn.clone()))?;
        let prov = self.1.iceberg_table_provider(&fqn, &loc, sel).await?;
        Ok(Some((prov, own)))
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

fn col_names(sc: &SchemaRef, proj: Option<&[usize]>) -> BTreeSet<String> {
    match proj {
        Some(ids) => ids
            .iter()
            .filter_map(|&i| sc.fields().get(i).map(|f| f.name().clone()))
            .collect(),
        None => sc.fields().iter().map(|f| f.name().clone()).collect(),
    }
}

#[derive(Debug)]
struct PolicyCtx(AccessGateway, AccessRequestContext, i64, SnapMap, AuditRef);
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
        let (ctx, ns, cat) = (&self.1, &self.0, &self.1.0.2.catalog_name);
        let (short, fqn) = (format!("{ns}.{name}"), format!("{cat}.{ns}.{name}"));
        let sel = ctx
            .3
            .get(&fqn)
            .copied()
            .flatten()
            .map_or(SnapshotSelector::Main, SnapshotSelector::SnapshotId);
        let (iceberg, inner, own) = if let Some((p, own)) = ctx
            .0
            .load_iceberg((cat, ns, name), &sel)
            .await
            .map_err(ext)?
        {
            let dp: TProv = p.clone();
            (Some(p), dp, own)
        } else {
            let extra = {
                let g = ctx.0.4.read().unwrap_or_else(PoisonError::into_inner);
                g.get(&fqn).or_else(|| g.get(&short)).cloned()
            };
            let Some(p) = extra else { return Ok(None) };
            let own = ctx
                .0
                .resolve_owner((cat, ns, name))
                .await
                .map_err(ext)?
                .ok_or_else(|| ext(AE::UnownedTable(fqn.clone())))?;
            (None, p, own)
        };
        let policy = ctx
            .0
            .2
            .eval_policy(&ctx.1, &own, (&fqn, &short), &inner.schema(), ctx.2)
            .map_err(ext)?;
        Ok(Some(Arc::new(GuardedTable(
            (fqn, own),
            (iceberg, inner),
            policy,
            Arc::clone(&ctx.4),
        ))))
    }
}
#[derive(Debug)]
struct GuardedTable(
    (String, TableOwner),
    (Option<Arc<IcebergTableProvider>>, TProv),
    (Option<i64>, bool),
    AuditRef,
);
#[async_trait]
impl TableProvider for GuardedTable {
    fn schema(&self) -> SchemaRef {
        self.1.1.schema()
    }
    fn table_type(&self) -> TableType {
        self.1.1.table_type()
    }
    fn supports_filters_pushdown(&self, f: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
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
        let (fqn, own) = &self.0;
        let (sc, pit_col) = (self.1.1.schema(), own.pit_time_col.as_str());
        let mut eff = fs.to_vec();
        let clip = match self.2.0 {
            Some(c) => {
                let (i, e) = build_clip(&sc, fqn, pit_col, c).map_err(ext)?;
                eff.push(e);
                Some((i, c))
            }
            None => None,
        };
        let cols = col_names(&sc, proj.map(Vec::as_slice));
        let (snap, files): (Option<i64>, Vec<String>) = if let Some(ice) = &self.1.0 {
            let kept = ice
                .prune_data_files(&eff)
                .await
                .map_err(|e| ext(e.into()))?;
            let f = if kept.is_empty() {
                vec![format!("{fqn}|empty")]
            } else {
                kept.into_iter()
                    .map(|d| format!("{fqn}|{}|{}", d.file_path(), d.file_size_in_bytes()))
                    .collect()
            };
            (ice.snapshot_id(), f)
        } else {
            (None, vec![format!("{fqn}|registered://{fqn}|0")])
        };
        {
            let mut g = self.3.lock().unwrap_or_else(PoisonError::into_inner);
            g.snaps.entry(fqn.clone()).or_insert(snap);
            g.cols.entry(fqn.clone()).or_default().extend(cols);
            g.files.extend(files);
            g.unl |= self.2.1;
            g.met |= !matches!(own.access_class, AccessClass::Open);
            if let Some(c) = self.2.0 {
                g.cut = Some(g.cut.map_or(c, |x| x.min(c)));
            }
        }
        let Some((pit_idx, cutoff)) = clip else {
            return self.1.1.scan(st, proj, &eff, lim).await;
        };
        let (scan_p, pit_pos, post_p) = match proj {
            None => (None, pit_idx, None),
            Some(orig) => match orig.iter().position(|&i| i == pit_idx) {
                Some(pos) => (Some(orig.clone()), pos, None),
                None => {
                    let mut e = orig.clone();
                    e.push(pit_idx);
                    (Some(e), orig.len(), Some((0..orig.len()).collect()))
                }
            },
        };
        let plan = self.1.1.scan(st, scan_p.as_ref(), &eff, None).await?;
        clip_plan(plan, (pit_pos, pit_col), cutoff, post_p, lim)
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
fn clip_plan(
    input: Plan,
    pit: (usize, &str),
    us: i64,
    post: Option<Vec<usize>>,
    fetch: Option<usize>,
) -> DfResult<Plan> {
    let dt = input.schema().field(pit.0).data_type().clone();
    let sc = cutoff_sv(&dt, us).map_err(|e| DfErr::External(Box::new(e)))?;
    let c: PExpr = Arc::new(Column::new(pit.1, pit.0));
    let nn: PExpr = Arc::new(IsNotNullExpr::new(Arc::clone(&c)));
    let le: PExpr = Arc::new(BinaryExpr::new(c, Op::LtEq, Arc::new(Literal::new(sc))));
    let pred: PExpr = Arc::new(BinaryExpr::new(nn, Op::And, le));
    let mut b = FilterExecBuilder::new(pred, input).with_fetch(fetch);
    if let Some(p) = post {
        b = b.apply_projection(Some(p))?;
    }
    Ok(Arc::new(b.build()?))
}
fn now_us() -> i64 {
    TimestampUs::from_datetime_utc(Utc::now()).0
}
fn check_ctrl(s: &str) -> Res<()> {
    if s.chars().any(char::is_control) {
        return Err(AE::InvalidArgument("ctrl".into()));
    }
    Ok(())
}
fn validate_sql(sql: &str) -> Res<()> {
    if sql
        .chars()
        .any(|c| c.is_control() && !matches!(c, '\n' | '\r' | '\t'))
    {
        return Err(AE::InvalidArgument("ctrl".into()));
    }
    Ok(validate_read_only_sql(sql)?)
}
fn parse_table(cat: &str, fqn: &str) -> Res<(String, String)> {
    let ps: Vec<_> = fqn.split('.').collect();
    match ps.as_slice() {
        [ns, n] if !ns.is_empty() && !n.is_empty() => Ok(((*ns).into(), (*n).into())),
        [c, ns, n] if *c == cat && !ns.is_empty() && !n.is_empty() => {
            Ok(((*ns).into(), (*n).into()))
        }
        _ => Err(AE::InvalidArgument(format!("bad table `{fqn}`"))),
    }
}
