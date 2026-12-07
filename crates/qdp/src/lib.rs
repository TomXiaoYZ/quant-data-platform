//! Single-binary multi-role QDP platform runtime (`qdp --roles ...`), zero `apps/*` deps.

pub mod bench;
pub mod demo;

use chrono::Utc;
use ed25519_dalek::SigningKey;
use qdp_access::{AccessGateway, FlightServerHandle, GatewayConfig, spawn_flight_server};
use qdp_api::{
    ApiError, PlatformApiBuilder, PlatformApiConfig, PlatformServerHandle, RouteExtension,
    RuntimeHealth, spawn_platform_server,
};
use qdp_catalog::{CatalogDbConfig, CatalogStore, ObjectStoreResolver, with_backend};
use qdp_core::TimestampUs;
use qdp_lake::{SqlLakeCommitter, StreamWalCompactor, WriterRole};
use qdp_query::{QueryEngine, QueryEngineConfig};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::{Id as TaskId, JoinSet};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Role {
    Serve,
    Query,
    Ingest,
    Etl,
    Maintainer,
}

impl Role {
    pub const ALL: [Self; 5] = [
        Self::Serve,
        Self::Query,
        Self::Ingest,
        Self::Etl,
        Self::Maintainer,
    ];
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Serve => "serve",
            Self::Query => "query",
            Self::Ingest => "ingest",
            Self::Etl => "etl",
            Self::Maintainer => "maintainer",
        }
    }
    /// External boundary ②: validates `--roles` list (or `all`) and rejects empty/unknown roles.
    pub fn parse_list(raw: &str) -> Result<BTreeSet<Self>, RuntimeError> {
        let mut roles = BTreeSet::new();
        for tok in raw.split(',') {
            let t = tok.trim();
            if t.is_empty() {
                return Err(bad("--roles must not be empty"));
            }
            if t.eq_ignore_ascii_case("all") {
                roles.extend(Self::ALL);
            } else {
                roles.insert(t.parse()?);
            }
        }
        Ok(roles)
    }
}

impl FromStr for Role {
    type Err = RuntimeError;
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "serve" => Ok(Self::Serve),
            "query" => Ok(Self::Query),
            "ingest" => Ok(Self::Ingest),
            "etl" => Ok(Self::Etl),
            "maintainer" => Ok(Self::Maintainer),
            other => Err(bad(format!("unknown role `{other}`"))),
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum RuntimeError {
    #[error("invalid CLI: {0}")]
    InvalidCli(String),
    #[error("role `{role}` failed: {detail}")]
    RoleFailed { role: String, detail: String },
    #[error("catalog: {0}")]
    Catalog(#[from] qdp_catalog::CatalogError),
    #[error("query: {0}")]
    Query(#[from] qdp_query::QueryError),
    #[error("access: {0}")]
    Access(#[from] qdp_access::AccessError),
    #[error("api: {0}")]
    Api(#[from] ApiError),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug)]
pub enum CliAction {
    Run(Box<NodeConfig>),
    PrintAndExit(String),
}

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub roles: BTreeSet<Role>,
    pub catalog_url: String,
    pub catalog_name: String,
    pub warehouse: String,
    pub http_bind: SocketAddr,
    pub flight_bind: SocketAddr,
    pub spill_dir: PathBuf,
    pub holdout_cutoff_us: Option<i64>,
    pub default_workspace_id: Uuid,
    pub maintainer_interval: Duration,
    pub signing_key_bytes: Option<[u8; 32]>,
    pub ticket_mac_key: Option<[u8; 32]>,
    pub basic_credentials: Vec<(String, String, String, String)>,
}

fn bad(m: impl Into<String>) -> RuntimeError {
    RuntimeError::InvalidCli(m.into())
}

fn parse_key32(raw: &str, name: &str) -> Result<[u8; 32], RuntimeError> {
    let s = raw.trim();
    if s.len() != 64 || !s.is_ascii() {
        return Err(bad(format!("{name} must be 64 hex chars")));
    }
    let mut out = [0u8; 32];
    for (i, b) in out.iter_mut().enumerate() {
        *b =
            u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).map_err(|_| bad(format!("bad {name}")))?;
    }
    Ok(out)
}

fn parse_creds(raw: &str) -> Result<Vec<(String, String, String, String)>, RuntimeError> {
    let mut out = Vec::new();
    for e in raw.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        let p: Vec<&str> = e.split(':').map(str::trim).collect();
        if p.len() != 4 || p.iter().any(|s| s.is_empty()) {
            return Err(bad("QDP_BASIC_CREDENTIALS: user:pass:principal:token"));
        }
        out.push((p[0].into(), p[1].into(), p[2].into(), p[3].into()));
    }
    Ok(out)
}

impl NodeConfig {
    pub fn for_roles(
        roles: BTreeSet<Role>,
        url: impl Into<String>,
        wh: impl Into<String>,
        spill: impl Into<PathBuf>,
    ) -> Self {
        Self {
            roles,
            catalog_url: url.into(),
            catalog_name: "qdp".into(),
            warehouse: wh.into(),
            http_bind: ([127, 0, 0, 1], 8080).into(),
            flight_bind: ([127, 0, 0, 1], 8815).into(),
            spill_dir: spill.into(),
            holdout_cutoff_us: None,
            default_workspace_id: Uuid::nil(),
            maintainer_interval: Duration::from_secs(900),
            signing_key_bytes: None,
            ticket_mac_key: None,
            basic_credentials: Vec::new(),
        }
    }

    pub fn from_args_and_env<I, S>(
        args: I,
        env: impl Fn(&str) -> Option<String>,
    ) -> Result<CliAction, RuntimeError>
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        let tmp = std::env::temp_dir();
        let wh = format!("file://{}/qdp-warehouse", tmp.display());
        let mut c = Self::for_roles(
            BTreeSet::new(),
            "sqlite://qdp_catalog.db?mode=rwc",
            wh,
            tmp.join("qdp-spill"),
        );
        let mut roles_raw = env("QDP_ROLES");
        for ek in
            "CATALOG_URL CATALOG_NAME WAREHOUSE HTTP_BIND FLIGHT_BIND SPILL_DIR HOLDOUT_CUTOFF_US"
                .split(' ')
        {
            if let Some(v) = env(&format!("QDP_{ek}")) {
                let fl = format!("--{}", ek.to_ascii_lowercase().replace('_', "-"));
                c.apply(&fl, v, &mut roles_raw)?;
            }
        }
        for (ek, dst) in [
            ("QDP_SIGNING_KEY_HEX", &mut c.signing_key_bytes),
            ("QDP_TICKET_MAC_KEY_HEX", &mut c.ticket_mac_key),
        ] {
            if let Some(v) = env(ek) {
                *dst = Some(parse_key32(&v, ek)?);
            }
        }
        if let Some(v) = env("QDP_BASIC_CREDENTIALS") {
            c.basic_credentials.extend(parse_creds(&v)?);
        }
        let mut it = args.into_iter().map(|s| s.as_ref().to_owned()).skip(1);
        while let Some(arg) = it.next() {
            if matches!(arg.as_str(), "--version" | "-V" | "--help" | "-h") {
                let v = env!("CARGO_PKG_VERSION");
                let msg = format!(
                    "qdp {v} --roles <serve,query,ingest,etl,maintainer|all> (etl: standby batch listener)"
                );
                return Ok(CliAction::PrintAndExit(msg));
            }
            let (fl, val) = match arg.split_once('=') {
                Some((k, v)) => (k.to_owned(), v.to_owned()),
                None => {
                    let v = it.next().ok_or_else(|| bad(format!("missing {arg}")))?;
                    (arg, v)
                }
            };
            c.apply(&fl, val, &mut roles_raw)?;
        }
        c.roles = Role::parse_list(roles_raw.as_deref().ok_or_else(|| bad("missing --roles"))?)?;
        Ok(CliAction::Run(Box::new(c)))
    }

    fn apply(
        &mut self,
        fl: &str,
        v: String,
        roles: &mut Option<String>,
    ) -> Result<(), RuntimeError> {
        match fl {
            "--roles" => *roles = Some(v),
            "--catalog-url" => self.catalog_url = v,
            "--catalog-name" => self.catalog_name = v,
            "--warehouse" => self.warehouse = v,
            "--http-bind" => self.http_bind = v.parse().map_err(|_| bad("bad --http-bind"))?,
            "--flight-bind" => {
                self.flight_bind = v.parse().map_err(|_| bad("bad --flight-bind"))?
            }
            "--spill-dir" => self.spill_dir = PathBuf::from(v),
            "--holdout-cutoff-us" => {
                self.holdout_cutoff_us = Some(v.parse().map_err(|_| bad("bad cutoff"))?)
            }
            _ => return Err(bad(format!("unknown `{fl}`"))),
        }
        Ok(())
    }
}

pub struct QdpRuntime {
    pub roles: BTreeSet<Role>,
    pub store: CatalogStore,
    pub gateway: Option<AccessGateway>,
    pub health: RuntimeHealth,
    cancel: CancellationToken,
    http: Option<PlatformServerHandle>,
    flight: Option<FlightServerHandle>,
    bg: JoinSet<(String, Result<(), String>)>,
    bg_roles: HashMap<TaskId, String>,
}

impl QdpRuntime {
    pub async fn start(
        cfg: NodeConfig,
        exts: Vec<Arc<dyn RouteExtension>>,
        cancel: CancellationToken,
    ) -> Result<Self, RuntimeError> {
        if cfg.roles.is_empty() {
            return Err(bad("at least one role is required"));
        }
        let needs_gw = cfg.roles.contains(&Role::Serve) || cfg.roles.contains(&Role::Query);
        let keys = if needs_gw {
            let sk = cfg
                .signing_key_bytes
                .ok_or_else(|| bad("QDP_SIGNING_KEY_HEX is required"))?;
            let mk = cfg
                .ticket_mac_key
                .ok_or_else(|| bad("QDP_TICKET_MAC_KEY_HEX is required"))?;
            Some((sk, mk))
        } else {
            None
        };
        std::fs::create_dir_all(&cfg.spill_dir)?;
        let pool = CatalogDbConfig::new(&cfg.catalog_url).connect().await?;
        let store = CatalogStore::from_pool(pool);
        store.run_migrations().await?;
        let (res, health) = (ObjectStoreResolver::new(), RuntimeHealth::default());
        for r in &cfg.roles {
            let note = (*r == Role::Etl).then(|| "standby: awaiting batch job scheduler".into());
            health.set_role_with_note(r.as_str(), true, true, note);
        }
        let gateway = if let Some((sk, mk)) = keys {
            let eng = QueryEngine::try_new(
                QueryEngineConfig::with_spill_dir(&cfg.spill_dir),
                res.clone(),
            )?;
            let mut gcfg = GatewayConfig::new(&cfg.catalog_name, SigningKey::from_bytes(&sk), mk);
            gcfg.holdout_cutoff_us = cfg.holdout_cutoff_us;
            for (u, p, w, t) in &cfg.basic_credentials {
                gcfg = gcfg.with_basic_credential(u, p, w, t);
            }
            Some(AccessGateway::new(store.clone(), eng, gcfg))
        } else {
            None
        };
        let flight = match (&gateway, cfg.roles.contains(&Role::Query)) {
            (Some(gw), true) => Some(spawn_flight_server(gw.clone(), cfg.flight_bind).await?),
            _ => None,
        };
        let f_ep = flight.as_ref().map_or_else(
            || format!("grpc://{}", cfg.flight_bind),
            FlightServerHandle::flight_uri,
        );
        let mut http = None;
        if let (Some(gw), true) = (&gateway, cfg.roles.contains(&Role::Serve)) {
            let mut acfg = PlatformApiConfig::new(&cfg.catalog_name, &cfg.warehouse, f_ep);
            acfg.default_workspace_id = cfg.default_workspace_id;
            let mut b = PlatformApiBuilder::new(store.clone(), res, gw.clone(), acfg)
                .with_health(health.clone());
            for ext in exts {
                b = b.with_extension(ext);
            }
            let srv =
                async { spawn_platform_server(b.build()?, cfg.http_bind, cancel.clone()).await }
                    .await;
            match srv {
                Ok(h) => http = Some(h),
                Err(e) => {
                    if let Some(f) = flight {
                        f.shutdown().await;
                    }
                    store.close().await;
                    return Err(e.into());
                }
            }
        }
        let mut rt = Self {
            roles: cfg.roles.clone(),
            store,
            gateway,
            health,
            cancel,
            http,
            flight,
            bg: JoinSet::new(),
            bg_roles: HashMap::new(),
        };
        for (role, wr) in [
            (Role::Ingest, WriterRole::Ingest),
            (Role::Maintainer, WriterRole::Maintainer),
        ] {
            if !cfg.roles.contains(&role) {
                continue;
            }
            let (st, cat, wh) = (
                rt.store.clone(),
                cfg.catalog_name.clone(),
                cfg.warehouse.clone(),
            );
            let (iv, hl, cx) = (
                cfg.maintainer_interval,
                rt.health.clone(),
                rt.cancel.clone(),
            );
            rt.spawn_supervised_task(role.as_str(), async move {
                let lake = SqlLakeCommitter::from_pool(st.pool().clone(), &cat, &wh);
                let comp = StreamWalCompactor::new(lake, wr);
                let mut tick = tokio::time::interval(iv);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                let q = "SELECT DISTINCT s.table_fqn FROM stream_wal_segments s JOIN catalog_table_owners o ON (o.table_fqn = s.table_fqn OR o.table_fqn = $1 || '.' || s.table_fqn OR s.table_fqn = $1 || '.' || o.table_fqn) WHERE s.status='ACTIVE' AND o.table_owner=$2";
                loop {
                    tokio::select! {
                        () = cx.cancelled() => return Ok(()),
                        _ = tick.tick() => {
                            let rows: Result<Vec<(String,)>, sqlx::Error> = with_backend!(&st, |p| {
                                sqlx::query_as(q).bind(&cat).bind(wr.as_str()).fetch_all(p).await
                            });
                            let mut ok = rows.is_ok();
                            if let Ok(tbls) = rows {
                                let now = TimestampUs::from_datetime_utc(Utc::now()).0;
                                for (fqn,) in tbls {
                                    ok &= comp.compact_once(&fqn, now).await.is_ok();
                                }
                            }
                            if !cx.is_cancelled() {
                                hl.set_role(role.as_str(), true, ok);
                            }
                        }
                    }
                }
            });
        }
        Ok(rt)
    }

    /// Registers a role-scoped background task under unified runtime supervision.
    pub fn spawn_supervised_task<F>(&mut self, role: impl Into<String>, fut: F)
    where
        F: Future<Output = Result<(), String>> + Send + 'static,
    {
        let name = role.into();
        let name_inner = name.clone();
        let handle = self.bg.spawn(async move { (name_inner, fut.await) });
        self.bg_roles.insert(handle.id(), name);
    }

    pub fn http_addr(&self) -> Option<SocketAddr> {
        self.http.as_ref().map(|h| h.addr)
    }
    pub fn http_base_url(&self) -> Option<String> {
        self.http.as_ref().map(PlatformServerHandle::base_url)
    }
    pub fn flight_addr(&self) -> Option<SocketAddr> {
        self.flight.as_ref().map(|f| f.addr)
    }
    pub fn flight_grpc_uri(&self) -> Option<String> {
        self.flight.as_ref().map(FlightServerHandle::grpc_uri)
    }
    pub fn cancel_token(&self) -> CancellationToken {
        self.cancel.clone()
    }

    /// Supervises HTTP, Flight SQL, and all background role tasks until `shutdown_sig`
    /// completes cleanly or any active role exits unexpectedly/panics (degrading `/readyz`,
    /// cancelling and draining all sibling tasks, and returning `Err(RuntimeError::RoleFailed)`).
    pub async fn run_until_shutdown<F>(mut self, shutdown_sig: F) -> Result<(), RuntimeError>
    where
        F: Future<Output = ()>,
    {
        tokio::pin!(shutdown_sig);
        let failure: Option<(String, String)> = tokio::select! {
            () = &mut shutdown_sig => None,
            res = async {
                match self.http.as_mut() {
                    Some(h) => h.wait().await,
                    None => std::future::pending().await,
                }
            } => {
                self.http = None;
                match res {
                    Ok(()) if self.cancel.is_cancelled() => None,
                    Ok(()) => Some(("serve".into(), "exited unexpectedly".into())),
                    Err(msg) => Some(("serve".into(), msg)),
                }
            }
            res = async {
                match self.flight.as_mut() {
                    Some(f) => f.wait().await,
                    None => std::future::pending().await,
                }
            } => {
                self.flight = None;
                match res {
                    Ok(()) if self.cancel.is_cancelled() => None,
                    Ok(()) => Some(("query".into(), "exited unexpectedly".into())),
                    Err(msg) => Some(("query".into(), msg)),
                }
            }
            Some(res) = self.bg.join_next() => {
                match res {
                    Ok((_, Ok(()))) if self.cancel.is_cancelled() => None,
                    Ok((role, Ok(()))) => Some((role, "exited unexpectedly".into())),
                    Ok((role, Err(detail))) => Some((role, detail)),
                    Err(je) => {
                        let role = self
                            .bg_roles
                            .remove(&je.id())
                            .unwrap_or_else(|| "background".into());
                        Some((role, format!("task panicked or aborted: {je}")))
                    }
                }
            }
        };
        if let Some((ref role, _)) = failure {
            self.health.set_role(role.clone(), true, false);
        }
        self.drain(failure.as_ref().map(|(r, _)| r.as_str())).await;
        match failure {
            Some((role, detail)) => Err(RuntimeError::RoleFailed { role, detail }),
            None => Ok(()),
        }
    }

    pub async fn shutdown(mut self) {
        self.drain(None).await;
    }

    async fn drain(&mut self, failed_role: Option<&str>) {
        self.cancel.cancel();
        if let Some(f) = &mut self.flight {
            f.trigger_shutdown();
        }
        if let Some(h) = self.http.take() {
            h.shutdown().await;
        }
        if let Some(f) = self.flight.take() {
            f.shutdown().await;
        }
        while self.bg.join_next().await.is_some() {}
        for r in &self.roles {
            let healthy = failed_role != Some(r.as_str());
            self.health.set_role(r.as_str(), false, healthy);
        }
        if let Some(fr) = failed_role
            && !self.roles.iter().any(|r| r.as_str() == fr)
        {
            self.health.set_role(fr, false, false);
        }
        self.store.close().await;
    }
}
