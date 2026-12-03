//! Single-binary multi-role QDP platform runtime (`qdp --roles ...`), zero `apps/*` deps.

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
use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;
use tokio::task::JoinHandle;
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
    pub signing_key_bytes: [u8; 32],
    pub ticket_mac_key: [u8; 32],
    pub basic_credentials: Vec<(String, String, String, String)>,
}

fn bad(m: impl Into<String>) -> RuntimeError {
    RuntimeError::InvalidCli(m.into())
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
            signing_key_bytes: [0x11; 32],
            ticket_mac_key: [0x42; 32],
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
        for ek in [
            "CATALOG_URL",
            "CATALOG_NAME",
            "WAREHOUSE",
            "HTTP_BIND",
            "FLIGHT_BIND",
            "SPILL_DIR",
            "HOLDOUT_CUTOFF_US",
        ] {
            if let Some(v) = env(&format!("QDP_{ek}")) {
                let fl = format!("--{}", ek.to_ascii_lowercase().replace('_', "-"));
                c.apply(&fl, v, &mut roles_raw)?;
            }
        }
        let mut it = args.into_iter().map(|s| s.as_ref().to_owned()).skip(1);
        while let Some(arg) = it.next() {
            if matches!(arg.as_str(), "--version" | "-V" | "--help" | "-h") {
                return Ok(CliAction::PrintAndExit(format!(
                    "qdp {} --roles <serve,query,ingest,etl,maintainer|all>",
                    env!("CARGO_PKG_VERSION")
                )));
            }
            let (fl, val) = match arg.split_once('=') {
                Some((k, v)) => (k.to_owned(), v.to_owned()),
                None => (
                    arg.clone(),
                    it.next().ok_or_else(|| bad(format!("missing {arg}")))?,
                ),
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
    pub gateway: AccessGateway,
    pub health: RuntimeHealth,
    cancel: CancellationToken,
    http: Option<PlatformServerHandle>,
    flight: Option<FlightServerHandle>,
    bg: Vec<JoinHandle<()>>,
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
        std::fs::create_dir_all(&cfg.spill_dir)?;
        let pool = CatalogDbConfig::new(&cfg.catalog_url).connect().await?;
        let store = CatalogStore::from_pool(pool);
        store.run_migrations().await?;
        let res = ObjectStoreResolver::new();
        let qcfg = QueryEngineConfig::with_spill_dir(&cfg.spill_dir);
        let eng = QueryEngine::try_new(qcfg, res.clone())?;
        let sk = SigningKey::from_bytes(&cfg.signing_key_bytes);
        let mut gcfg = GatewayConfig::new(&cfg.catalog_name, sk, cfg.ticket_mac_key);
        gcfg.holdout_cutoff_us = cfg.holdout_cutoff_us;
        for (u, p, w, t) in &cfg.basic_credentials {
            gcfg = gcfg.with_basic_credential(u, p, w, t);
        }
        let gateway = AccessGateway::new(store.clone(), eng, gcfg);
        let health = RuntimeHealth::default();
        for r in &cfg.roles {
            health.set_role(r.as_str(), true, true);
        }
        let flight = if cfg.roles.contains(&Role::Query) {
            Some(spawn_flight_server(gateway.clone(), cfg.flight_bind).await?)
        } else {
            None
        };
        let f_ep = flight.as_ref().map_or_else(
            || format!("grpc://{}", cfg.flight_bind),
            FlightServerHandle::flight_uri,
        );
        let mut http = None;
        if cfg.roles.contains(&Role::Serve) {
            let mut acfg = PlatformApiConfig::new(&cfg.catalog_name, &cfg.warehouse, f_ep);
            acfg.default_workspace_id = cfg.default_workspace_id;
            let mut b = PlatformApiBuilder::new(store.clone(), res, gateway.clone(), acfg)
                .with_health(health.clone());
            for ext in exts {
                b = b.with_extension(ext);
            }
            let srv = async {
                let router = b.build()?;
                spawn_platform_server(router, cfg.http_bind, cancel.clone()).await
            }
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
        let mut bg = Vec::new();
        if cfg.roles.contains(&Role::Maintainer) {
            let (st, cat, wh) = (store.clone(), cfg.catalog_name, cfg.warehouse);
            let (iv, hl, cx) = (cfg.maintainer_interval, health.clone(), cancel.clone());
            bg.push(tokio::spawn(async move {
                let lake = SqlLakeCommitter::from_pool(st.pool().clone(), &cat, &wh);
                let comp = StreamWalCompactor::new(lake, WriterRole::Maintainer);
                let mut tick = tokio::time::interval(iv);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                let _ = tick.tick().await;
                loop {
                    tokio::select! {
                        () = cx.cancelled() => break,
                        _ = tick.tick() => {
                            let q = "SELECT DISTINCT table_fqn FROM stream_wal_segments WHERE status='ACTIVE'";
                            let rows: Result<Vec<(String,)>, sqlx::Error> = with_backend!(&st, |p| { sqlx::query_as(q).fetch_all(p).await });
                            if let Ok(tbls) = rows {
                                let now = TimestampUs::from_datetime_utc(Utc::now()).0;
                                for (fqn,) in tbls { let _ = comp.compact_once(&fqn, now).await; }
                                hl.set_role(Role::Maintainer.as_str(), true, true);
                            }
                        }
                    }
                }
            }));
        }
        Ok(Self {
            roles: cfg.roles,
            store,
            gateway,
            health,
            cancel,
            http,
            flight,
            bg,
        })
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

    pub async fn shutdown(self) {
        self.cancel.cancel();
        if let Some(h) = self.http {
            h.shutdown().await;
        }
        if let Some(f) = self.flight {
            f.shutdown().await;
        }
        for h in self.bg {
            let _ = h.await;
        }
        for r in &self.roles {
            self.health.set_role(r.as_str(), false, true);
        }
        self.store.close().await;
    }
}
