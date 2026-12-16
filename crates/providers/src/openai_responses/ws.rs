//! The Responses WebSocket transport: one connection per session id.
//!
//! Each request is one `response.create` frame. [`Continuation`] selects full
//! input or `previous_response_id` with only the new items.
//!
//! A connection is in the pool only between requests. A request takes it out
//! and puts it back only after `response.completed`. Every other end (error,
//! cancel, timeout, a dropped stream) drops the socket with the request, so
//! no later request can read a frame of an earlier response.

use super::continuation::{frame, Continuation};
use super::mapper::Mapper;
use crate::event::AssistantMessageEvent as E;
use crate::options::AbortSignal;
use crate::stream::AssistantMessageEventStream;
use crate::types::*;
use futures::{SinkExt, StreamExt};
use serde_json::Value;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::{HeaderName, HeaderValue};
use tokio_tungstenite::tungstenite::Message;

#[derive(Clone, Copy, Debug)]
pub(super) struct Limits {
    /// Handshake deadline. Default: 15 seconds.
    pub(super) connect: Duration,
    /// Maximum wait for the next frame of a response. Default: 300 seconds.
    pub(super) idle: Duration,
    /// The whole request, as on HTTP.
    pub(super) total: Duration,
    /// A connection older than this is replaced before the next request.
    /// The server closes a connection at 60 minutes.
    pub(super) max_age: Duration,
    /// A connection with no request for this long is closed.
    pub(super) max_idle: Duration,
    /// How long a session stays on HTTP after the WebSocket failed.
    pub(super) http_cooldown: Duration,
    /// Failed requests in a row that move a session to HTTP.
    pub(super) max_failures: u32,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(15),
            idle: Duration::from_secs(300),
            total: Duration::from_secs(600),
            max_age: Duration::from_secs(55 * 60),
            max_idle: Duration::from_secs(10 * 60),
            http_cooldown: Duration::from_secs(10 * 60),
            max_failures: 3,
        }
    }
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

struct Conn {
    socket: Socket,
    opened: Instant,
    used: Instant,
}

#[derive(Default)]
struct Session {
    conn: Option<Conn>,
    continuation: Continuation,
    /// While set and in the future, the session uses HTTP.
    http_until: Option<Instant>,
    failures: u32,
}

impl Session {
    fn on_http(&self) -> bool {
        self.http_until.is_some_and(|until| Instant::now() < until)
    }
}

#[derive(Default)]
pub(super) struct Pool {
    sessions: std::sync::Mutex<HashMap<String, Arc<tokio::sync::Mutex<Session>>>>,
}

impl Pool {
    fn session(&self, id: &str, limits: &Limits) -> Arc<tokio::sync::Mutex<Session>> {
        let mut sessions = self
            .sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        // Forget the sessions that hold nothing: no live connection and no
        // HTTP hold. This also closes the sockets of finished subagents.
        sessions.retain(|key, slot| {
            if key == id || Arc::strong_count(slot) > 1 {
                return true;
            }
            let Ok(mut session) = slot.try_lock() else {
                return true;
            };
            let live = session.conn.as_ref().is_some_and(|c| {
                c.opened.elapsed() < limits.max_age && c.used.elapsed() < limits.max_idle
            });
            if !live {
                session.conn = None;
                session.continuation.reset();
            }
            live || session.on_http()
        });
        sessions.entry(id.to_owned()).or_default().clone()
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.sessions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }
}

pub(super) struct Request {
    pub(super) options: super::ResponsesOptions,
    /// `ws://host/v1/responses`.
    pub(super) url: String,
    /// The HTTP endpoint. The replay metadata records it for both transports.
    pub(super) endpoint: String,
    pub(super) body: Value,
    pub(super) provider: String,
    pub(super) model: String,
    pub(super) session_id: String,
    pub(super) headers: BTreeMap<String, String>,
    pub(super) signal: Option<AbortSignal>,
    pub(super) timeout_ms: Option<u64>,
    pub(super) connect_timeout_ms: Option<u64>,
}

async fn connect(request: &Request, limits: &Limits) -> Result<Conn, String> {
    let mut upgrade = request
        .url
        .as_str()
        .into_client_request()
        .map_err(|e| e.to_string())?;
    let headers = upgrade.headers_mut();
    let mut set = |name: &str, value: &str| {
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_bytes()),
            HeaderValue::from_str(value),
        ) {
            headers.insert(name, value);
        }
    };
    if let Some(agent) = &request.options.websocket_user_agent {
        set("user-agent", agent);
    }
    for (name, value) in &request.headers {
        set(name, value);
    }
    if let Some(name) = &request.options.session_header {
        set(name, &request.session_id);
    }
    let deadline = request
        .connect_timeout_ms
        .map(Duration::from_millis)
        .unwrap_or(limits.connect);
    let (socket, _) = tokio::time::timeout(deadline, tokio_tungstenite::connect_async(upgrade))
        .await
        .map_err(|_| "websocket connect timed out".to_string())?
        .map_err(|e| e.to_string())?;
    let now = Instant::now();
    Ok(Conn {
        socket,
        opened: now,
        used: now,
    })
}

/// How one attempt on a socket ended before completion.
enum AttemptStop {
    /// The server refused the request before a response started, or a reused
    /// socket died without a frame. Send again on a new connection.
    Again(String),
    /// The attempt reached a final outcome for the request.
    Terminal(TerminalStop),
}

/// Final non-completing outcome for a request.
enum TerminalStop {
    /// The relay does not serve this request over WebSocket. Use HTTP.
    Http,
    /// A failure after the response started, or a failure on a new socket.
    Fail(String, FailureClass),
    /// The mapper produced the terminal error event as the last item.
    Mapped(Vec<E>),
}

fn error_code(event: &Value) -> Option<&str> {
    event
        .pointer("/error/code")
        .or_else(|| event.pointer("/response/error/code"))
        .and_then(Value::as_str)
}

/// Run `request` on its session's connection. `http` makes the HTTP stream
/// of the same request. It runs when the session is on HTTP, when another
/// request of the session is in flight, and when the upgrade fails.
pub(super) fn stream<H>(
    pool: Arc<Pool>,
    limits: Limits,
    request: Request,
    http: H,
) -> AssistantMessageEventStream
where
    H: FnOnce(Request) -> AssistantMessageEventStream + Send + 'static,
{
    let provider = request.provider.clone();
    let model = request.model.clone();
    let signal = request.signal.clone();
    let (abort_provider, abort_model) = (provider.clone(), model.clone());
    let total = request
        .timeout_ms
        .map(Duration::from_millis)
        .unwrap_or(limits.total);
    let exchange = async_stream::stream! {
        let slot = pool.session(&request.session_id, &limits);
        // One response at a time per connection. A second request of the
        // same session does not wait: it uses HTTP.
        let mut session = match slot.try_lock_owned() {
            Ok(session) if !session.on_http() => session,
            _ => {
                let mut http = http(request);
                while let Some(event) = http.next().await { yield event; }
                return;
            }
        };
        let stale = session.conn.as_ref().is_none_or(|c| {
            c.opened.elapsed() >= limits.max_age || c.used.elapsed() >= limits.max_idle
        });
        if stale {
            session.conn = None;
            session.continuation.reset();
        }
        let mut plan = session.continuation.begin(&request.body);
        let mut started = false;
        let stop = loop {
            let reused = session.conn.is_some();
            let mut conn = match session.conn.take() {
                Some(conn) => conn,
                None => match connect(&request, &limits).await {
                    Ok(conn) => conn,
                    // The upgrade failed: this route has no WebSocket now.
                    Err(_) if !started => break TerminalStop::Http,
                    Err(e) => {
                        break TerminalStop::Fail(
                            format!("websocket reconnect failed: {e}"),
                            FailureClass::Transport,
                        );
                    }
                },
            };
            let mut mapper = Mapper::new(
                request.provider.clone(),
                request.model.clone(),
                request.endpoint.clone(),
            );
            if !started {
                started = true;
                yield mapper.start();
            }
            let text = frame(&request.body, &plan).to_string();
            let mut any_frame = false;
            let mut created: Option<String> = None;
            let stop = match tokio::time::timeout(
                limits.idle,
                conn.socket.send(Message::Text(text.into())),
            )
            .await
            {
                Ok(Ok(())) => loop {
                    let message = match tokio::time::timeout(limits.idle, conn.socket.next()).await {
                        Err(_) => {
                            break AttemptStop::Terminal(TerminalStop::Fail(
                                "websocket idle deadline exceeded".into(),
                                FailureClass::Timeout,
                            ));
                        }
                        Ok(None) => {
                            break AttemptStop::Terminal(TerminalStop::Fail(
                                "stream closed before response.completed".into(),
                                FailureClass::Transport,
                            ));
                        }
                        Ok(Some(Err(e))) => {
                            break AttemptStop::Terminal(TerminalStop::Fail(
                                format!("websocket failed before response.completed: {e}"),
                                FailureClass::Transport,
                            ));
                        }
                        Ok(Some(Ok(message))) => message,
                    };
                    let text = match message {
                        Message::Text(text) => text,
                        Message::Close(_) => {
                            break AttemptStop::Terminal(TerminalStop::Fail(
                                "websocket closed by server before response.completed".into(),
                                FailureClass::Transport,
                            ));
                        }
                        Message::Binary(_) => {
                            break AttemptStop::Terminal(TerminalStop::Fail(
                                "unexpected binary websocket frame".into(),
                                FailureClass::Permanent,
                            ));
                        }
                        // tungstenite answers a ping itself.
                        _ => continue,
                    };
                    // Skip text frames that do not parse as JSON.
                    let Ok(event) = serde_json::from_str::<Value>(text.as_str()) else {
                        continue;
                    };
                    any_frame = true;
                    let kind = event["type"].as_str().unwrap_or("").to_owned();
                    if created.is_none() {
                        if kind == "error" {
                            match error_code(&event) {
                                Some(code)
                                    if matches!(
                                        code,
                                        "previous_response_not_found"
                                            | "websocket_connection_limit_reached"
                                    ) || request
                                        .options
                                        .reconnect_codes
                                        .as_ref()
                                        .is_some_and(|codes| codes.contains(code)) =>
                                {
                                    break AttemptStop::Again(format!("error: {code}"));
                                }
                                Some(code)
                                    if request
                                        .options
                                        .http_fallback_codes
                                        .as_ref()
                                        .is_some_and(|codes| codes.contains(code)) =>
                                {
                                    break AttemptStop::Terminal(TerminalStop::Http);
                                }
                                _ => {}
                            }
                        } else if kind == "response.created" {
                            created = Some(event["response"]["id"].as_str().unwrap_or("").to_owned());
                        } else if kind.starts_with("response.") {
                            // A frame from an earlier response. This request did not start one yet.
                            continue;
                        }
                    } else if matches!(
                        kind.as_str(),
                        "response.completed" | "response.failed" | "response.incomplete"
                    ) {
                        // One terminal event per request, and only its own.
                        let id = event["response"]["id"].as_str().unwrap_or("");
                        if created
                            .as_deref()
                            .is_some_and(|c| !c.is_empty() && !id.is_empty() && c != id)
                        {
                            break AttemptStop::Terminal(TerminalStop::Fail(
                                "terminal event names another response".into(),
                                FailureClass::Transport,
                            ));
                        }
                    } else if kind == "error"
                        && matches!(error_code(&event), Some("websocket_connection_limit_reached"))
                    {
                        break AttemptStop::Terminal(TerminalStop::Fail(
                            "error: websocket_connection_limit_reached".into(),
                            FailureClass::Transport,
                        ));
                    }
                    // A consumer can stop polling at the terminal event.
                    // Update session state before yielding that event.
                    let events = mapper.event(event);
                    match events.last() {
                        Some(E::Done { message, .. }) => {
                            // Only a completed response keeps the connection and baseline.
                            let output = message
                                .responses_replay
                                .as_ref()
                                .map(|r| r.items.as_slice())
                                .unwrap_or_default();
                            session
                                .continuation
                                .completed(message.response_id.as_deref().unwrap_or(""), output);
                            conn.used = Instant::now();
                            session.conn = Some(conn);
                            session.failures = 0;
                            drop(session);
                            for event in events {
                                yield event;
                            }
                            return;
                        }
                        Some(E::Error { .. }) => {
                            break AttemptStop::Terminal(TerminalStop::Mapped(events));
                        }
                        _ => {
                            for event in events {
                                yield event;
                            }
                        }
                    }
                },
                Ok(Err(e)) => AttemptStop::Terminal(TerminalStop::Fail(
                    format!("websocket send failed: {e}"),
                    FailureClass::Transport,
                )),
                Err(_) => AttemptStop::Terminal(TerminalStop::Fail(
                    "websocket send timed out".into(),
                    FailureClass::Timeout,
                )),
            };
            // Drop the socket with the failed attempt without a close handshake.
            drop(conn);
            let stop = match stop {
                // A reused socket that died with no frame ran nothing here.
                AttemptStop::Terminal(TerminalStop::Fail(detail, FailureClass::Transport))
                    if reused && !any_frame =>
                {
                    AttemptStop::Again(detail)
                }
                stop => stop,
            };
            match stop {
                AttemptStop::Again(detail) => match session.continuation.refused() {
                    Some(full) => plan = full,
                    None => break TerminalStop::Fail(detail, FailureClass::Transport),
                },
                AttemptStop::Terminal(stop) => break stop,
            }
        };
        session.conn = None;
        session.continuation.reset();
        match stop {
            TerminalStop::Http => {
                session.http_until = Some(Instant::now() + limits.http_cooldown);
                drop(session);
                let mut http = http(request);
                while let Some(event) = http.next().await {
                    // This stream already started.
                    if started && matches!(event, E::Start { .. }) {
                        continue;
                    }
                    yield event;
                }
            }
            TerminalStop::Fail(detail, class) => {
                session.failures += 1;
                if session.failures >= limits.max_failures {
                    session.failures = 0;
                    session.http_until = Some(Instant::now() + limits.http_cooldown);
                }
                drop(session);
                let mut mapper = Mapper::new(
                    request.provider.clone(),
                    request.model.clone(),
                    request.endpoint.clone(),
                );
                yield mapper.error(detail, class);
            }
            TerminalStop::Mapped(events) => {
                session.failures += 1;
                if session.failures >= limits.max_failures {
                    session.failures = 0;
                    session.http_until = Some(Instant::now() + limits.http_cooldown);
                }
                drop(session);
                for event in events {
                    yield event;
                }
            }
        }
    };
    let bounded = async_stream::stream! {
        let deadline = tokio::time::sleep(total);
        futures::pin_mut!(deadline);
        futures::pin_mut!(exchange);
        loop {
            tokio::select! {
                biased;
                _ = &mut deadline => {
                    // Dropping `exchange` drops its socket and its baseline.
                    yield crate::sse::with_failure(
                        crate::sse::error_event(crate::types::api::OPENAI_RESPONSES, &provider, &model, "total request deadline exceeded".to_string()),
                        FailureClass::Timeout,
                    );
                    return;
                }
                event = exchange.next() => match event { Some(event) => yield event, None => return },
            }
        }
    };
    AssistantMessageEventStream::new(crate::sse::drive_with_abort(
        bounded,
        signal,
        abort_provider,
        abort_model,
        crate::types::api::OPENAI_RESPONSES.into(),
    ))
}
