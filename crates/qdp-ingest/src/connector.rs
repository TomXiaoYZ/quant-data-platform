//! Pluggable WS+REST venue connector trait and pure-Rust `rustls` HTTP/WebSocket implementation.

use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt;
use qdp_core::TimestampUs;
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::{Error as WsErr, Message};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::{IngestError, RawBarPayload, StreamKey, VenueCapabilities, WsStreamEvent};

type Res<T> = Result<T, IngestError>;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RestBarsPage {
    pub bars: Vec<RawBarPayload>,
    pub has_more: bool,
    pub next_start_us: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum WsWireFrame {
    Bar(RawBarPayload),
    Heartbeat { at_us: i64 },
}

#[async_trait]
pub trait StreamVenueConnector: Send + Sync {
    fn source_id(&self) -> &str;
    fn capabilities(&self) -> VenueCapabilities;
    async fn subscribe_ws(
        &self,
        k: &StreamKey,
        cancel: CancellationToken,
    ) -> Res<mpsc::Receiver<WsStreamEvent>>;
    async fn fetch_rest_bars_page(
        &self,
        k: &StreamKey,
        s: TimestampUs,
        e: TimestampUs,
        lim: usize,
    ) -> Res<RestBarsPage>;
}

#[derive(Debug, Clone)]
pub struct HttpWsVenueConnector {
    source_id: String,
    ws_base: Url,
    rest_base: Url,
    caps: VenueCapabilities,
    http: reqwest::Client,
}

fn ce(e: impl std::fmt::Display) -> IngestError {
    IngestError::Connector(e.to_string())
}

impl HttpWsVenueConnector {
    pub fn new(src: impl Into<String>, ws: &str, rest: &str, caps: VenueCapabilities) -> Res<Self> {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(ce)?;
        let (ws_base, rest_base) = (Url::parse(ws).map_err(ce)?, Url::parse(rest).map_err(ce)?);
        Ok(Self {
            source_id: src.into(),
            ws_base,
            rest_base,
            caps,
            http,
        })
    }
}

#[async_trait]
impl StreamVenueConnector for HttpWsVenueConnector {
    fn source_id(&self) -> &str {
        &self.source_id
    }
    fn capabilities(&self) -> VenueCapabilities {
        self.caps.clone()
    }

    async fn subscribe_ws(
        &self,
        k: &StreamKey,
        cancel: CancellationToken,
    ) -> Res<mpsc::Receiver<WsStreamEvent>> {
        let url = with_stream_query(self.ws_base.clone(), k);
        let timeout = self.caps.heartbeat_timeout.max(Duration::from_secs(1));
        let connect = tokio::time::timeout(timeout, tokio_tungstenite::connect_async(url.as_str()));
        let (mut ws, _) = tokio::select! {
            biased;
            () = cancel.cancelled() => return Err(ce("ws connect cancelled")),
            res = connect => res.map_err(|_| ce("ws handshake timeout"))?.map_err(ce)?,
        };
        let (tx, rx) = mpsc::channel(1024);
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    () = cancel.cancelled() => break,
                    frame = ws.next() => if let Some(ev) = frame_to_ev(frame) {
                        let done = matches!(ev, WsStreamEvent::Disconnected { .. });
                        if tx.send(ev).await.is_err() || done { break; }
                    }
                }
            }
        });
        Ok(rx)
    }

    async fn fetch_rest_bars_page(
        &self,
        k: &StreamKey,
        s: TimestampUs,
        e: TimestampUs,
        lim: usize,
    ) -> Res<RestBarsPage> {
        let mut url = with_stream_query(self.rest_base.join("bars").map_err(ce)?, k);
        let (ss, es, ls) = (s.0.to_string(), e.0.to_string(), lim.max(1).to_string());
        url.query_pairs_mut()
            .extend_pairs([("start_us", &ss), ("end_us", &es), ("limit", &ls)]);
        let resp = self.http.get(url).send().await.map_err(ce)?;
        if !resp.status().is_success() {
            return Err(ce(format!("rest HTTP {}", resp.status().as_u16())));
        }
        resp.json().await.map_err(ce)
    }
}

fn with_stream_query(mut url: Url, k: &StreamKey) -> Url {
    url.query_pairs_mut().extend_pairs([
        ("venue", &*k.venue),
        ("symbol", &*k.symbol),
        ("interval", k.interval.as_str()),
    ]);
    url
}

fn frame_to_ev(frame: Option<Result<Message, WsErr>>) -> Option<WsStreamEvent> {
    let parse = |b: &[u8]| match serde_json::from_slice::<WsWireFrame>(b) {
        Ok(WsWireFrame::Bar(bar)) => WsStreamEvent::Bar(bar),
        Ok(WsWireFrame::Heartbeat { at_us }) => WsStreamEvent::Heartbeat { at_us },
        Err(e) => WsStreamEvent::Malformed {
            detail: format!("invalid ws json: {e}"),
        },
    };
    let disc = |r: String| Some(WsStreamEvent::Disconnected { reason: r });
    match frame {
        Some(Ok(Message::Text(t))) => Some(parse(t.as_bytes())),
        Some(Ok(Message::Binary(b))) => Some(parse(&b)),
        Some(Ok(Message::Ping(_) | Message::Pong(_))) => Some(WsStreamEvent::Heartbeat {
            at_us: TimestampUs::from_datetime_utc(chrono::Utc::now()).0,
        }),
        Some(Ok(Message::Frame(_))) => None,
        Some(Ok(Message::Close(f))) => disc(
            f.map(|x| x.reason.to_string())
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| "ws closed".into()),
        ),
        Some(Err(e)) => disc(format!("ws: {e}")),
        None => disc("ws ended".into()),
    }
}
