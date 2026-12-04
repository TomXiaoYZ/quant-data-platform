//! Pure-Rust Arrow Flight + Arrow Flight SQL gRPC server backed by [`AccessGateway`].

use crate::{
    AccessError as AE, AccessGateway, AccessRequestContext, HoldoutUnlockToken, MetaKind,
    ScanCommand,
};
use arrow::datatypes::SchemaRef;
use arrow_flight::{
    decode::FlightRecordBatchStream,
    encode::FlightDataEncoderBuilder,
    error::FlightError,
    flight_descriptor::DescriptorType as descriptor_type,
    flight_service_server::{FlightService, FlightServiceServer},
    sql::{Any, Command as Cmd, ProstMessageExt, TicketStatementQuery as Tsq},
    *,
};
use base64::{Engine as _, engine::general_purpose::STANDARD as B64};
use futures::{Stream, StreamExt};
use prost::Message;
use qdp_core::LicenseClass;
use std::{net::SocketAddr, pin::Pin, result::Result, str::FromStr};
use tokio::{net::TcpListener, sync::oneshot};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request as Req, Response as Resp, Status, Streaming as St,
    metadata::{MetadataMap, MetadataValue as Mv},
    transport::Server,
};
use uuid::Uuid;
pub const HEADER_WORKSPACE_ID: &str = "x-qdp-workspace-id";
pub const HEADER_FAMILY_ID: &str = "x-qdp-family-id";
pub const HEADER_AS_OF_CUTOFF_US: &str = "x-qdp-as-of-cutoff-us";
pub const HEADER_UNLOCK_TOKEN: &str = "x-qdp-unlock-token";
pub const HEADER_ALLOWED_LICENSES: &str = "x-qdp-allowed-licenses";
pub const HEADER_READ_RECEIPT: &str = "x-qdp-read-receipt";
const INT_ERR: &str = "Access gateway internal error";
type BoxSt<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send + 'static>>;
type SRes<T> = Result<Resp<T>, Status>;
type Desc = FlightDescriptor;
type Ctx = AccessRequestContext;
fn strip<'a>(s: &'a str, a: &str, b: &str) -> Option<&'a str> {
    s.strip_prefix(a)
        .or_else(|| s.strip_prefix(b))
        .map(str::trim)
}
fn hdr<'a>(md: &'a MetadataMap, k: &str) -> Result<Option<&'a str>, Status> {
    let Some(v) = md.get(k) else { return Ok(None) };
    let s = v
        .to_str()
        .map_err(|_| Status::invalid_argument("Non-ASCII"))?;
    (!s.chars().any(char::is_control))
        .then_some(Some(s.trim()))
        .ok_or_else(|| Status::invalid_argument("Ctrl"))
}
fn ep(raw: Vec<u8>, wrap: bool) -> FlightEndpoint {
    let tkt = if wrap {
        Tsq {
            statement_handle: raw.into(),
        }
        .as_any()
        .encode_to_vec()
    } else {
        raw
    };
    FlightEndpoint::new().with_ticket(Ticket::new(tkt))
}
fn mk_info(
    sc: &SchemaRef,
    d: Desc,
    eps: Vec<FlightEndpoint>,
    meta: Option<&str>,
) -> SRes<FlightInfo> {
    let mut info = FlightInfo::new()
        .try_with_schema(sc)
        .map_err(|_| Status::internal(INT_ERR))?
        .with_descriptor(d);
    for e in eps {
        info = info.with_endpoint(e);
    }
    if let Some(rj) = meta {
        info = info.with_app_metadata(rj.as_bytes().to_vec());
    }
    let mut resp = Resp::new(info);
    if let Some(v) = meta.and_then(|rj| Mv::try_from(rj).ok()) {
        resp.metadata_mut().insert(HEADER_READ_RECEIPT, v);
    }
    Ok(resp)
}
#[derive(Debug, Clone)]
pub struct QdpFlightService(AccessGateway);
impl QdpFlightService {
    pub fn new(gw: AccessGateway) -> Self {
        Self(gw)
    }
    fn auth(&self, md: &MetadataMap) -> Result<String, Status> {
        let raw = md.get("authorization").and_then(|v| v.to_str().ok());
        let tok = raw.and_then(|s| strip(s, "Bearer ", "bearer "));
        let tok = tok.ok_or_else(|| Status::unauthenticated("Authentication required"))?;
        Ok(self.0.authenticate_bearer(tok)?)
    }
    fn req_ctx(&self, md: &MetadataMap) -> Result<AccessRequestContext, Status> {
        let inv = Status::invalid_argument;
        let mut ctx = AccessRequestContext::new(self.auth(md)?, Uuid::nil(), "default");
        if let Some(s) = hdr(md, HEADER_WORKSPACE_ID)? {
            ctx.workspace_id = Uuid::parse_str(s).map_err(|_| inv("ws"))?;
        }
        if let Some(s) = hdr(md, HEADER_FAMILY_ID)?.filter(|s| !s.is_empty()) {
            ctx.family_id = s.into();
        }
        if let Some(s) = hdr(md, HEADER_AS_OF_CUTOFF_US)? {
            ctx.as_of_cutoff_us = Some(s.parse().map_err(|_| inv("cutoff"))?);
        }
        if let Some(s) = hdr(md, HEADER_UNLOCK_TOKEN)? {
            ctx.unlock_token = Some(HoldoutUnlockToken::from_b64(s)?);
        }
        if let Some(s) = hdr(md, HEADER_ALLOWED_LICENSES)? {
            let mut lics = Vec::new();
            for p in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
                let lic = LicenseClass::from_str(p).map_err(|_| inv("lic"))?;
                if !self.0.default_allowed_licenses().contains(&lic) {
                    return Err(Status::permission_denied("License class not permitted"));
                }
                lics.push(lic);
            }
            ctx.allowed_licenses = Some(lics);
        }
        Ok(ctx)
    }
    async fn meta(&self, ctx: &Ctx, d: Desc, k: MetaKind) -> SRes<FlightInfo> {
        let sc = self.0.build_meta_batch(&k).await?.schema();
        let t = self
            .0
            .issue_metadata_ticket(&ctx.principal, ctx.workspace_id, k)?;
        mk_info(&sc, d, vec![ep(t, true)], None)
    }
    async fn sql(&self, ctx: &Ctx, sql: &str, d: Desc, wrap: bool) -> SRes<FlightInfo> {
        let p = self.0.plan_query(ctx, sql).await?;
        let rj = p.receipt.to_canonical_json()?;
        mk_info(&p.schema, d, vec![ep(p.signed_ticket, wrap)], Some(&rj))
    }
    /// JSON [`ScanCommand`]: one endpoint per replica shard, each pinned to its `grpc://` location.
    async fn shards(&self, ctx: &Ctx, cmd: &ScanCommand, d: Desc) -> SRes<FlightInfo> {
        let p = self.0.plan_shards(ctx, cmd).await?;
        let rj = p.receipt.to_canonical_json()?;
        let eps = (p.signed_tickets.into_iter().zip(p.locations))
            .map(|(t, loc)| match loc {
                Some(l) => ep(t, false).with_location(l),
                None => ep(t, false),
            })
            .collect();
        mk_info(&p.schema, d, eps, Some(&rj))
    }
}
#[tonic::async_trait]
impl FlightService for QdpFlightService {
    type HandshakeStream = BoxSt<HandshakeResponse>;
    type ListFlightsStream = BoxSt<FlightInfo>;
    type DoGetStream = BoxSt<FlightData>;
    type DoPutStream = BoxSt<PutResult>;
    type DoActionStream = BoxSt<arrow_flight::Result>;
    type ListActionsStream = BoxSt<ActionType>;
    type DoExchangeStream = BoxSt<FlightData>;
    async fn handshake(&self, req: Req<St<HandshakeRequest>>) -> SRes<BoxSt<HandshakeResponse>> {
        let ua = || Status::unauthenticated("Authentication required");
        let auth = req
            .metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .ok_or_else(ua)?;
        let bearer = if let Some(b) = strip(auth, "Basic ", "basic ") {
            let txt = String::from_utf8(B64.decode(b).map_err(|_| ua())?).map_err(|_| ua())?;
            let (u, p) = txt.split_once(':').ok_or_else(ua)?;
            self.0.authenticate_basic(u, p)?.1
        } else if let Some(t) = strip(auth, "Bearer ", "bearer ") {
            self.0.authenticate_bearer(t)?;
            t.into()
        } else {
            return Err(ua());
        };
        let body = HandshakeResponse {
            protocol_version: 0,
            payload: bearer.as_bytes().to_vec().into(),
        };
        let mut resp = Resp::new(Box::pin(futures::stream::iter([Ok(body)])) as _);
        let mv = Mv::try_from(format!("Bearer {bearer}")).map_err(|_| Status::internal(INT_ERR))?;
        resp.metadata_mut().insert("authorization", mv);
        Ok(resp)
    }
    async fn get_flight_info(&self, req: Req<Desc>) -> SRes<FlightInfo> {
        let ctx = self.req_ctx(req.metadata())?;
        let d = req.into_inner();
        if d.cmd.is_empty() {
            return Err(Status::invalid_argument("Empty cmd"));
        }
        if let Ok(any) = Any::decode(&*d.cmd)
            && !any.type_url.is_empty()
            && let Ok(cmd) = Cmd::try_from(any)
        {
            return match cmd {
                Cmd::CommandStatementQuery(q) => self.sql(&ctx, &q.query, d, true).await,
                Cmd::CommandGetCatalogs(_) => self.meta(&ctx, d, MetaKind::Catalogs).await,
                Cmd::CommandGetDbSchemas(q) => {
                    let k = MetaKind::DbSchemas(q.catalog, q.db_schema_filter_pattern);
                    self.meta(&ctx, d, k).await
                }
                Cmd::CommandGetTables(q) => {
                    let f = (
                        q.catalog,
                        q.db_schema_filter_pattern,
                        q.table_name_filter_pattern,
                    );
                    let k = MetaKind::Tables(f, q.table_types, q.include_schema);
                    self.meta(&ctx, d, k).await
                }
                _ => Err(Status::permission_denied("Unsupported command")),
            };
        }
        let sql = std::str::from_utf8(&d.cmd)
            .map_err(|_| Status::invalid_argument("Bad cmd"))?
            .to_owned();
        if sql.trim_start().starts_with('{') {
            let cmd: ScanCommand = serde_json::from_str(&sql)
                .map_err(|_| Status::invalid_argument("Bad scan command"))?;
            return self.shards(&ctx, &cmd, d).await;
        }
        self.sql(&ctx, &sql, d, false).await
    }
    async fn do_get(&self, req: Req<Ticket>) -> SRes<BoxSt<FlightData>> {
        let who = self.auth(req.metadata())?;
        let raw = req.into_inner().ticket;
        let any = Any::decode(&*raw).ok().filter(|a| !a.type_url.is_empty());
        let signed = match any.and_then(|a| Cmd::try_from(a).ok()) {
            Some(Cmd::TicketStatementQuery(t)) => t.statement_handle.to_vec(),
            _ => raw.to_vec(),
        };
        let st = self.0.execute_signed_ticket(&who, &signed, None).await?;
        let (sc, ie) = (st.schema(), || Status::internal(INT_ERR));
        let mapped = st.map(move |r| r.map_err(|_| FlightError::Tonic(Box::new(ie()))));
        let enc = FlightDataEncoderBuilder::new()
            .with_schema(sc)
            .with_max_flight_data_size(3 << 20)
            .build(mapped);
        Ok(Resp::new(Box::pin(enc.map(move |r| r.map_err(|_| ie())))))
    }
    async fn list_flights(&self, _: Req<Criteria>) -> SRes<BoxSt<FlightInfo>> {
        Err(Status::unimplemented("no"))
    }
    async fn poll_flight_info(&self, _: Req<Desc>) -> SRes<PollInfo> {
        Err(Status::unimplemented("no"))
    }
    async fn get_schema(&self, _: Req<Desc>) -> SRes<SchemaResult> {
        Err(Status::unimplemented("no"))
    }
    async fn do_put(&self, req: Req<St<FlightData>>) -> SRes<BoxSt<PutResult>> {
        let who = self.auth(req.metadata())?;
        let mut st = req.into_inner();
        let inv = || Status::invalid_argument("Put requires a path descriptor");
        let first = st.message().await?.ok_or_else(inv)?;
        let path = (first.flight_descriptor.as_ref())
            .filter(|d| d.r#type == descriptor_type::Path as i32)
            .map(|d| d.path.clone())
            .ok_or_else(inv)?;
        let rest = st.map(|r| r.map_err(|e| FlightError::Tonic(Box::new(e))));
        let all = futures::stream::once(async { Ok(first) }).chain(rest);
        let batches = FlightRecordBatchStream::new_from_flight_data(all).map(|r| {
            r.map_err(|_| AE::InvalidArgument("put stream aborted or undecodable".into()))
        });
        let out = self.0.put_stream(&who, &path, batches).await?;
        let body = PutResult {
            app_metadata: serde_json::to_vec(&out).map_err(AE::from)?.into(),
        };
        Ok(Resp::new(Box::pin(futures::stream::iter([Ok(body)]))))
    }
    async fn do_action(&self, _: Req<Action>) -> SRes<BoxSt<arrow_flight::Result>> {
        Err(Status::permission_denied("RO"))
    }
    async fn list_actions(&self, _: Req<Empty>) -> SRes<BoxSt<ActionType>> {
        Ok(Resp::new(Box::pin(futures::stream::empty())))
    }
    async fn do_exchange(&self, _: Req<St<FlightData>>) -> SRes<BoxSt<FlightData>> {
        Err(Status::unimplemented("no"))
    }
}
pub struct FlightServerHandle {
    pub addr: SocketAddr,
    tx: Option<oneshot::Sender<()>>,
    join: tokio::task::JoinHandle<Result<(), tonic::transport::Error>>,
}
impl FlightServerHandle {
    pub fn grpc_uri(&self) -> String {
        format!("http://{}", self.addr)
    }
    pub fn flight_uri(&self) -> String {
        format!("grpc://{}", self.addr)
    }
    pub fn trigger_shutdown(&mut self) {
        if let Some(tx) = self.tx.take() {
            let _ = tx.send(());
        }
    }
    pub async fn wait(&mut self) -> Result<(), String> {
        match (&mut self.join).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(e)) => Err(e.to_string()),
            Err(e) => Err(format!("flight task failed: {e}")),
        }
    }
    pub async fn shutdown(mut self) {
        self.trigger_shutdown();
        let _ = self.join.await;
    }
}
pub async fn spawn_flight_server(
    gw: AccessGateway,
    bind: SocketAddr,
) -> Result<FlightServerHandle, AE> {
    let ie = |e: std::io::Error| AE::Internal(e.to_string());
    let listener = TcpListener::bind(bind).await.map_err(ie)?;
    let addr = listener.local_addr().map_err(ie)?;
    let (tx, rx) = oneshot::channel();
    let svc = FlightServiceServer::new(QdpFlightService::new(gw))
        .max_decoding_message_size(64 << 20)
        .max_encoding_message_size(64 << 20);
    let join = tokio::spawn(async move {
        Server::builder()
            .tcp_nodelay(true)
            .http2_adaptive_window(Some(true))
            .initial_connection_window_size(Some(16 << 20))
            .initial_stream_window_size(Some(16 << 20))
            .max_frame_size(Some(1 << 20))
            .add_service(svc)
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), async {
                let _ = rx.await;
            })
            .await
    });
    Ok(FlightServerHandle {
        addr,
        tx: Some(tx),
        join,
    })
}
