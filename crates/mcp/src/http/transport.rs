//! Request-wise HTTP only. The caller owns every returned future/stream.
//! Status observation is separate from body classification: a session 404 can
//! retire an owner without discarding a matching JSON-RPC receipt in its body.
use crate::http::{
    catalog_diagnosis,
    wire::{self, DecodeKind, Envelope},
};
use futures::{stream, Stream, StreamExt};
use reqwest::{header, Client, Response, StatusCode, Url};
use serde::de::DeserializeOwned;
use std::{
    fmt,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::Duration,
};

pub(crate) const OFFERED_VERSION: &str = "2025-06-18";
pub(crate) fn supported_version(version: &str) -> bool {
    matches!(version, "2025-03-26" | "2025-06-18" | "2025-11-25")
}

/// Diagnostic classes contain no endpoint, credential, response body or serde
/// error text. The owner can report these without leaking downloaded strings.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Failure {
    Configuration,
    NotSubmitted,
    Transport,
    UnsupportedResponse,
    Malformed,
    CatalogEntry(catalog_diagnosis::Fault),
    LockPoisoned,
}

pub(crate) struct Endpoint {
    url: Url,
    headers: header::HeaderMap,
}
impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Endpoint { url: [redacted], headers: [redacted] }")
    }
}
impl Endpoint {
    /// Do not accept URL credentials or conflicting transport-owned headers.
    /// HeaderMap may contain multiple values, including Authorization, so count
    /// them rather than relying on get(), which returns only the first value.
    pub(crate) fn new(url: &str, headers: header::HeaderMap) -> Result<Self, Failure> {
        let url = Url::parse(url).map_err(|_| Failure::Configuration)?;
        if !matches!(url.scheme(), "http" | "https")
            || url.host_str().is_none()
            || !url.username().is_empty()
            || url.password().is_some()
            || url.fragment().is_some()
            || headers.get_all(header::AUTHORIZATION).iter().count() > 1
            || headers.keys().any(|key| {
                matches!(
                    key.as_str(),
                    "mcp-session-id"
                        | "mcp-protocol-version"
                        | "content-type"
                        | "accept"
                        | "host"
                        | "content-length"
                        | "transfer-encoding"
                        | "connection"
                        | "upgrade"
                        | "trailer"
                        | "te"
                        | "expect"
                        | "last-event-id"
                )
            })
        {
            return Err(Failure::Configuration);
        }
        Ok(Self { url, headers })
    }
}

#[derive(Clone)]
pub(crate) struct Session {
    version: header::HeaderValue,
    id: Option<header::HeaderValue>,
}
impl Session {
    pub(crate) fn new(version: &str, id: Option<header::HeaderValue>) -> Result<Self, Failure> {
        if !supported_version(version)
            || id.as_ref().is_some_and(|id| {
                id.as_bytes().is_empty() || !id.as_bytes().iter().all(|b| (0x21..=0x7e).contains(b))
            })
        {
            return Err(Failure::Malformed);
        }
        Ok(Self {
            version: header::HeaderValue::from_str(version).map_err(|_| Failure::Malformed)?,
            id,
        })
    }
    pub(crate) fn stateful(&self) -> bool {
        self.id.is_some()
    }
}

/// Caller-selected HTTP connection and whole-response limits for tools/call.
pub struct CallTimeouts {
    connect: Duration,
    total: Duration,
    transport: OnceLock<Result<Arc<Transport>, Failure>>,
}

impl CallTimeouts {
    pub fn new(connect: Duration, total: Duration) -> Self {
        Self {
            connect,
            total,
            transport: OnceLock::new(),
        }
    }

    pub(crate) fn transport(&self) -> Result<Arc<Transport>, Failure> {
        self.transport
            .get_or_init(|| {
                Transport::build(
                    Transport::builder()
                        .connect_timeout(self.connect)
                        .timeout(self.total),
                )
                .map(Arc::new)
            })
            .clone()
    }
}

pub(crate) struct Transport(Client);
impl Transport {
    /// Built on first Connect by the owner, never at definition/process startup.
    /// No ambient proxy discovery, provider pool, redirect, retry or timeout.
    pub(crate) fn new() -> Result<Self, Failure> {
        Self::build(Self::builder())
    }
    fn builder() -> reqwest::ClientBuilder {
        Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .retry(reqwest::retry::never())
    }
    fn build(builder: reqwest::ClientBuilder) -> Result<Self, Failure> {
        builder
            .build()
            .map(Self)
            .map_err(|_| Failure::Configuration)
    }
    fn request(
        &self,
        method: reqwest::Method,
        endpoint: &Endpoint,
        session: Option<&Session>,
    ) -> reqwest::RequestBuilder {
        let mut request = self
            .0
            .request(method, endpoint.url.clone())
            .headers(endpoint.headers.clone())
            .header(header::ACCEPT, "application/json, text/event-stream");
        if let Some(session) = session {
            request = request.header("MCP-Protocol-Version", session.version.clone());
            if let Some(id) = &session.id {
                request = request.header("Mcp-Session-Id", id.clone());
            }
        }
        request
    }
    pub(crate) async fn post(
        &self,
        endpoint: &Endpoint,
        session: Option<&Session>,
        body: Vec<u8>,
    ) -> Result<Received, Failure> {
        self.request(reqwest::Method::POST, endpoint, session)
            .header(header::CONTENT_TYPE, "application/json")
            .body(body)
            .send()
            .await
            .map(Received)
            .map_err(|_| Failure::Transport)
    }
    pub(crate) async fn delete(
        &self,
        endpoint: &Endpoint,
        session: &Session,
    ) -> Result<StatusCode, Failure> {
        let response = self
            .request(reqwest::Method::DELETE, endpoint, Some(session))
            .send()
            .await
            .map_err(|_| Failure::Transport)?;
        // No response-body download for best-effort cleanup.
        Ok(response.status())
    }
}

pub(crate) type Messages<R> = Pin<Box<dyn Stream<Item = Result<Envelope<R>, Failure>> + Send>>;
fn decode<R: DeserializeOwned>(bytes: &[u8], kind: DecodeKind) -> Result<Envelope<R>, Failure> {
    match wire::decode(bytes) {
        Ok(message) => Ok(message),
        Err(_) => {
            if wire::non_reply(bytes) {
                // Synthetic ignored notification, no original payload retained.
                // No final, progress or server-request action is fabricated.
                return Ok(Envelope::Notification {
                    method: String::new(),
                    params: None,
                });
            }
            if matches!(kind, DecodeKind::Catalog) {
                if let Some(fault) = catalog_diagnosis::diagnose(bytes) {
                    return Err(Failure::CatalogEntry(fault));
                }
            }
            Err(Failure::Malformed)
        }
    }
}
pub(crate) struct Received(Response);
impl Received {
    pub(crate) fn status(&self) -> StatusCode {
        self.0.status()
    }
    pub(crate) fn session_id(&self) -> Result<Option<header::HeaderValue>, Failure> {
        let mut values = self.0.headers().get_all("mcp-session-id").iter();
        let id = values.next().cloned();
        if values.next().is_some() {
            return Err(Failure::Malformed);
        }
        Ok(id)
    }
    pub(crate) fn messages<R: DeserializeOwned + Send + 'static>(
        self,
        kind: DecodeKind,
    ) -> Result<Messages<R>, Failure> {
        // A redirect is never followed, but its body can still contain a real
        // JSON-RPC receipt. Only the subset's explicit 202 case bypasses decode.
        if self.status() == StatusCode::ACCEPTED {
            return Err(Failure::UnsupportedResponse);
        }
        let mut types = self.0.headers().get_all(header::CONTENT_TYPE).iter();
        let media = types
            .next()
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(';').next())
            .map(str::trim)
            .ok_or(Failure::UnsupportedResponse)?;
        if types.next().is_some() {
            return Err(Failure::UnsupportedResponse);
        }
        if media.eq_ignore_ascii_case("application/json") {
            Ok(Box::pin(stream::once(async move {
                let bytes = self.0.bytes().await.map_err(|_| Failure::Transport)?;
                decode(&bytes, kind)
            })))
        } else if media.eq_ignore_ascii_case("text/event-stream") {
            let events = sse_stream::SseStream::from_bytes_stream(self.0.bytes_stream());
            Ok(Box::pin(stream::unfold(
                (Box::pin(events), false),
                move |(mut events, ended)| async move {
                    if ended {
                        return None;
                    }
                    loop {
                        match events.next().await? {
                            Ok(event) => {
                                let Some(data) = event.data.filter(|data| !data.is_empty()) else {
                                    continue;
                                };
                                let decoded = decode(data.as_bytes(), kind);
                                let ended = decoded.is_err();
                                // data is dropped before the decoded value is yielded.
                                return Some((decoded, (events, ended)));
                            }
                            Err(_) => return Some((Err(Failure::Transport), (events, true))),
                        }
                    }
                },
            )))
        } else {
            Err(Failure::UnsupportedResponse)
        }
    }
}

#[cfg(test)]
#[path = "transport_tests.rs"]
mod platform_tests;
