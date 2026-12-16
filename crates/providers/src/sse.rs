//! Shared HTTP and SSE helpers for the providers ([`super::anthropic`],
//! [`super::openai_completions`], and [`super::openai_responses`]).
//! Streaming transport, SSE framing, abort handling, error synthesis,
//! and message hygiene live here so each provider stays independent.

use std::borrow::Cow;
use std::collections::HashSet;

use futures::{Stream, StreamExt};
use serde_json::Value;

use crate::event::AssistantMessageEvent;
use crate::event::AssistantMessageEvent as E;
use crate::options::AbortSignal;
use crate::stream::AssistantMessageEventStream;
use crate::types::{
    AssistantContent, AssistantMessage, InputContent, Message, StopReason, TextContent, ToolCall,
    ToolResultMessage,
};

// Wire-agnostic SSE context shared with the OpenAI-completions provider: just
// the provider/model labels stamped onto each emitted message snapshot.
pub(crate) struct SseContext {
    pub(crate) api: String,
    pub(crate) provider: String,
    pub(crate) requested_model: String,
}

/// Drop errored or aborted assistant turns and synthesize `is_error` tool
/// results for orphaned tool calls so every `tool_use` has a `tool_result`.
pub(crate) fn transform_messages<'a>(
    messages: impl IntoIterator<Item = &'a Message>,
) -> Vec<Cow<'a, Message>> {
    let mut result = Vec::new();
    let mut pending = Vec::new();
    let mut existing = HashSet::new();

    for msg in messages {
        match msg {
            Message::Assistant(a) => {
                flush_synthetic(&mut pending, &mut existing, &mut result);
                // Do not replay incomplete turns because partial content can
                // cause API errors. Drop them and let the model retry.
                if matches!(a.stop_reason, StopReason::Error | StopReason::Aborted) {
                    continue;
                }
                pending.extend(a.content.iter().filter_map(|b| match b {
                    AssistantContent::ToolCall(tc) => Some(tc),
                    _ => None,
                }));
            }
            Message::ToolResult(tr) => {
                if !pending.is_empty() {
                    existing.insert(tr.tool_call_id.as_str());
                }
            }
            Message::User(_) => {
                // A user message interrupts the tool flow — synthesize results
                // for any still-orphaned calls before pushing it.
                flush_synthetic(&mut pending, &mut existing, &mut result);
            }
        }
        result.push(Cow::Borrowed(msg));
    }
    // A conversation ending on unresolved tool calls gets synthetic results too.
    flush_synthetic(&mut pending, &mut existing, &mut result);
    result
}

/// Splits an SSE byte stream into event blocks.
///
/// It keeps bytes, and decodes one whole block at a time. A network chunk can
/// end inside a multi-byte character. Decoding each chunk alone would turn both
/// halves of that character into U+FFFD. The byte `\n` never occurs inside a
/// multi-byte UTF-8 sequence, so a block boundary is always a character
/// boundary.
#[derive(Default)]
pub(crate) struct SseFramer {
    buf: Vec<u8>,
    /// Start of the bytes that no block consumed yet.
    head: usize,
    /// Bytes before this index hold no block end, so a search starts here.
    scanned: usize,
}

impl SseFramer {
    pub(crate) fn push(&mut self, chunk: &[u8]) {
        if self.head > 0 {
            // Once per chunk, not once per block.
            self.buf.drain(..self.head);
            self.scanned -= self.head;
            self.head = 0;
        }
        self.buf.extend_from_slice(chunk);
    }

    /// The next complete block, with its blank-line terminator.
    pub(crate) fn next_block(&mut self) -> Option<String> {
        // Step back one byte: the first `\n` of a terminator can be the last
        // byte that the previous search saw.
        let from = self.scanned.saturating_sub(1).max(self.head);
        let found = self.buf[from..].windows(2).position(|w| w == b"\n\n");
        match found {
            Some(at) => {
                let end = from + at + 2;
                let block = String::from_utf8_lossy(&self.buf[self.head..end]).into_owned();
                self.head = end;
                self.scanned = end;
                Some(block)
            }
            None => {
                self.scanned = self.buf.len();
                None
            }
        }
    }

    /// The bytes after the last complete block. Call it once, at the stream end.
    pub(crate) fn finish(&mut self) -> String {
        let rest = String::from_utf8_lossy(&self.buf[self.head..]).into_owned();
        self.buf.clear();
        self.head = 0;
        self.scanned = 0;
        rest
    }
}

/// Parse an SSE event block, returning the concatenated `data:` payload.
pub(crate) fn parse_sse_data(block: &str) -> Option<String> {
    let mut data_lines: Vec<&str> = Vec::new();
    for line in block.lines() {
        let line = line.trim_end_matches('\r');
        if let Some(rest) = line.strip_prefix("data:") {
            data_lines.push(rest.strip_prefix(' ').unwrap_or(rest));
        }
    }
    if data_lines.is_empty() {
        None
    } else {
        Some(data_lines.join("\n"))
    }
}

// --- error event helpers -----------------------------------------------------
pub(crate) fn error_event(
    api: &str,
    provider: &str,
    model: &str,
    message: String,
) -> AssistantMessageEvent {
    E::Error {
        reason: StopReason::Error,
        error: AssistantMessage {
            api: api.to_string(),
            provider: provider.to_string(),
            model: model.to_string(),
            stop_reason: StopReason::Error,
            error_message: Some(message),
            ..Default::default()
        },
    }
}

pub(crate) fn aborted_event(api: &str, provider: &str, model: &str) -> AssistantMessageEvent {
    E::Error {
        reason: StopReason::Aborted,
        error: AssistantMessage {
            api: api.to_string(),
            provider: provider.to_string(),
            model: model.to_string(),
            stop_reason: StopReason::Aborted,
            error_message: Some("Request was aborted".to_string()),
            ..Default::default()
        },
    }
}

/// Forward `mapped`'s events while racing each one against `signal`. If the
/// abort fires, the pending event future — and the reqwest body read it polls —
/// is dropped at once, cancelling the in-flight stream rather than waiting for
/// the next byte to arrive (the cooperative between-events check alone would
/// stall on a server that goes quiet). When `signal` is `None` the abort branch
/// is `pending` and never fires.
pub(crate) fn drive_with_abort<S>(
    mapped: S,
    signal: Option<AbortSignal>,
    provider: String,
    requested: String,
    api: String,
) -> impl Stream<Item = AssistantMessageEvent> + Send
where
    S: Stream<Item = AssistantMessageEvent> + Send + 'static,
{
    async_stream::stream! {
        let abort_wait = async move {
            match signal {
                Some(s) => s.wait().await,
                None => std::future::pending::<()>().await,
            }
        };
        futures::pin_mut!(abort_wait);
        futures::pin_mut!(mapped);

        loop {
            let next = mapped.next();
            match futures::future::select(abort_wait.as_mut(), next).await {
                futures::future::Either::Right((Some(event), _)) => {
                    let terminal = event.is_terminal();
                    yield event;
                    if terminal {
                        return;
                    }
                }
                futures::future::Either::Right((None, _)) => break,
                futures::future::Either::Left(((), _)) => {
                    yield aborted_event(&api, &provider, &requested);
                    return;
                }
            }
        }
    }
}

// The client owns the connect deadline (10s for identity::client). Header,
// first-byte and idle deadlines are independent of the total exchange budget.
const HEADER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
const FIRST_BYTE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const IDLE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);
const TOTAL_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(600);
const MAX_RETRY_AFTER_MS: u64 = 60_000;

type BodyStream = std::pin::Pin<Box<dyn Stream<Item = Result<Vec<u8>, String>> + Send>>;

pub(crate) fn with_failure(mut event: E, class: crate::types::FailureClass) -> E {
    if let E::Error { error, .. } = &mut event {
        if error.failure.is_some() {
            return event;
        }
        error.failure = Some(Box::new(crate::types::ProviderFailure {
            class,
            status: None,
            retry_after_ms: None,
        }));
    }
    event
}

/// Only explicit provider error codes qualify a wire error for retry.
pub(crate) fn wire_failure(value: &Value) -> crate::types::FailureClass {
    use crate::types::FailureClass as C;
    match value
        .pointer("/error/code")
        .or_else(|| value.pointer("/error/type"))
        .and_then(Value::as_str)
    {
        Some("rate_limit_error" | "rate_limit_exceeded") => C::RateLimit,
        Some("overloaded_error" | "server_error" | "api_error") => C::Service,
        _ => C::Permanent,
    }
}

fn retry_after(headers: &reqwest::header::HeaderMap) -> Option<u64> {
    let value = headers.get(reqwest::header::RETRY_AFTER)?.to_str().ok()?;
    let duration = value
        .parse::<u64>()
        .map(std::time::Duration::from_secs)
        .ok()
        .or_else(|| {
            httpdate::parse_http_date(value).ok().map(|date| {
                date.duration_since(std::time::SystemTime::now())
                    .unwrap_or_default()
            })
        })?;
    Some(duration.as_millis().min(u128::from(MAX_RETRY_AFTER_MS)) as u64)
}

pub(crate) struct HttpRequest {
    pub(crate) client: reqwest::Client,
    pub(crate) url: String,
    pub(crate) body: Value,
    pub(crate) provider: String,
    pub(crate) requested: String,
    pub(crate) api: String,
    pub(crate) signal: Option<AbortSignal>,
    pub(crate) timeout_ms: Option<u64>,
    pub(crate) headers: Option<std::collections::BTreeMap<String, String>>,
}

#[derive(Clone, Copy)]
struct HttpTimeouts {
    header: std::time::Duration,
    first_byte: std::time::Duration,
    idle: std::time::Duration,
}

const DEFAULT_HTTP_TIMEOUTS: HttpTimeouts = HttpTimeouts {
    header: HEADER_TIMEOUT,
    first_byte: FIRST_BYTE_TIMEOUT,
    idle: IDLE_TIMEOUT,
};

pub(crate) fn stream_http<F, S>(request: HttpRequest, map_sse: F) -> AssistantMessageEventStream
where
    F: FnOnce(BodyStream, SseContext) -> S + Send + 'static,
    S: Stream<Item = AssistantMessageEvent> + Send + 'static,
{
    stream_http_with_limits(request, map_sse, DEFAULT_HTTP_TIMEOUTS)
}

fn stream_http_with_limits<F, S>(
    req: HttpRequest,
    map_sse: F,
    timeouts: HttpTimeouts,
) -> AssistantMessageEventStream
where
    F: FnOnce(BodyStream, SseContext) -> S + Send + 'static,
    S: Stream<Item = AssistantMessageEvent> + Send + 'static,
{
    use crate::types::{FailureClass as C, ProviderFailure};
    let HttpRequest {
        client,
        url,
        body,
        provider,
        requested,
        api,
        signal,
        timeout_ms,
        headers,
    } = req;
    // Wrap the full exchange so cancellation and the total deadline also
    // cover non-success response bodies and decoders that emit no events.
    let abort_api = api.clone();
    let abort_provider = provider.clone();
    let abort_model = requested.clone();
    let exchange = async_stream::stream! {
        let deadline = tokio::time::sleep(
            timeout_ms
                .map(std::time::Duration::from_millis)
                .unwrap_or(TOTAL_TIMEOUT),
        );
        futures::pin_mut!(deadline);

        let mut request = client.post(&url).json(&body);
        if let Some(headers) = headers {
            for (k, v) in headers {
                request = request.header(k, v);
            }
        }
        let send = tokio::time::timeout(timeouts.header, request.send());
        let resp = tokio::select! {
            biased;
            _ = &mut deadline => {
                yield with_failure(
                    error_event(&api, &provider, &requested, "total request deadline exceeded".to_string()),
                    C::Timeout,
                );
                return;
            }
            result = send => match result {
                Ok(Ok(resp)) => resp,
                Ok(Err(e)) => {
                    let class = if e.is_builder() {
                        C::Permanent
                    } else if e.is_timeout() {
                        C::Timeout
                    } else if e.is_connect() || e.is_request() {
                        C::Transport
                    } else {
                        C::Permanent
                    };
                    yield with_failure(error_event(&api, &provider, &requested, e.to_string()), class);
                    return;
                }
                Err(_) => {
                    yield with_failure(
                        error_event(&api, &provider, &requested, "response headers timed out".to_string()),
                        C::Timeout,
                    );
                    return;
                }
            },
        };
        let status = resp.status();
        if !status.is_success() {
            let guidance = retry_after(resp.headers());
            let mut failure = ProviderFailure {
                class: if status.as_u16() == 429 {
                    C::RateLimit
                } else if status.is_server_error() {
                    C::Service
                } else {
                    C::Permanent
                },
                status: Some(status.as_u16()),
                retry_after_ms: guidance,
            };
            // Read at most 500 bytes under both the idle and total deadlines.
            // Keep status and retry guidance if the total deadline expires
            // while reading a stalled error body.
            let mut bytes = resp.bytes_stream();
            let mut detail = Vec::new();
            while detail.len() < 500 {
                let next = tokio::time::timeout(timeouts.idle, bytes.next());
                tokio::select! {
                    biased;
                    _ = &mut deadline => {
                        let mut event = error_event(
                            &api,
                            &provider,
                            &requested,
                            "total request deadline exceeded".to_string(),
                        );
                        if let E::Error { error, .. } = &mut event {
                            error.failure = Some(Box::new(failure));
                        }
                        yield event;
                        return;
                    }
                    chunk = next => match chunk {
                        Ok(Some(Ok(chunk))) => {
                            let take = chunk.len().min(500 - detail.len());
                            detail.extend_from_slice(&chunk[..take]);
                        }
                        _ => break,
                    },
                }
            }
            let detail = String::from_utf8_lossy(&detail);
            // A proxy may wrap a permanent provider failure in a service
            // status. Explicit wire error codes take precedence.
            if let Ok(value) = serde_json::from_str::<Value>(&detail) {
                if (value.pointer("/error/code").is_some()
                    || value.pointer("/error/type").is_some())
                    && wire_failure(&value) == C::Permanent
                {
                    failure.class = C::Permanent;
                }
            }
            let mut event = error_event(
                &api,
                &provider,
                &requested,
                format!("daemon returned HTTP {status}: {detail}"),
            );
            if let E::Error { error, .. } = &mut event {
                error.failure = Some(Box::new(failure));
            }
            yield event;
            return;
        }
        let bytes = async_stream::stream! {
            let mut bytes = resp.bytes_stream();
            let mut wait = timeouts.first_byte;
            loop {
                match tokio::time::timeout(wait, bytes.next()).await {
                    Ok(Some(Ok(chunk))) => {
                        if chunk.is_empty() {
                            continue;
                        }
                        wait = timeouts.idle;
                        yield Ok(chunk.to_vec());
                    }
                    Ok(Some(Err(e))) => {
                        yield Err(e.to_string());
                        return;
                    }
                    Ok(None) => return,
                    Err(_) => {
                        yield Err("stream byte deadline exceeded".to_string());
                        return;
                    }
                }
            }
        };
        let ctx = SseContext {
            api: api.clone(),
            provider: provider.clone(),
            requested_model: requested.clone(),
        };
        let mapped = map_sse(Box::pin(bytes), ctx);
        futures::pin_mut!(mapped);
        loop {
            tokio::select! {
                biased;
                _ = &mut deadline => {
                    yield with_failure(
                        error_event(&api, &provider, &requested, "total request deadline exceeded".to_string()),
                        C::Timeout,
                    );
                    return;
                }
                event = mapped.next() => match event {
                    Some(event) => yield event,
                    None => return,
                },
            }
        }
    };
    AssistantMessageEventStream::new(drive_with_abort(
        exchange,
        signal,
        abort_provider,
        abort_model,
        abort_api,
    ))
}

/// Emit a synthetic `is_error` tool result for each pending tool call without
/// a real result, then clear the pending set.
fn flush_synthetic(
    pending: &mut Vec<&ToolCall>,
    existing: &mut HashSet<&str>,
    result: &mut Vec<Cow<'_, Message>>,
) {
    if pending.is_empty() {
        return;
    }
    for tc in pending.drain(..) {
        if !existing.contains(tc.id.as_str()) {
            result.push(Cow::Owned(Message::ToolResult(ToolResultMessage {
                tool_call_id: tc.id.clone(),
                tool_name: tc.name.clone(),
                content: vec![InputContent::Text(TextContent {
                    text: "No result provided".to_string(),
                    text_signature: None,
                })],
                details: None,
                is_error: true,
                timestamp: 0,
            })));
        }
    }
    existing.clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::io::{Read, Write};
    use std::net::TcpListener;

    use std::time::Duration;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    // Keep the socket alive after writing the chosen prefix, until the client
    // drops it. This models a quiet peer without detached sleeping threads.
    async fn server(prefix: &'static [u8]) -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = [0; 4096];
            let _ = socket.read(&mut request).await;
            socket.write_all(prefix).await.unwrap();
            let mut buf = [0; 4096];
            while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
        });
        (format!("http://{addr}"), task)
    }

    fn request(
        url: String,
        signal: Option<AbortSignal>,
        total: Option<u64>,
    ) -> AssistantMessageEventStream {
        stream_http_with_limits(
            HttpRequest {
                client: reqwest::Client::new(),
                url,
                body: serde_json::json!({}),
                provider: "test".into(),
                requested: "model".into(),
                api: "fixture-api".into(),
                signal,
                timeout_ms: total,
                headers: None,
            },
            super::super::anthropic::map_anthropic_sse,
            HttpTimeouts {
                header: Duration::from_secs(30),
                first_byte: Duration::from_secs(30),
                idle: Duration::from_secs(30),
            },
        )
    }

    async fn terminal(mut stream: AssistantMessageEventStream) -> AssistantMessage {
        tokio::time::timeout(Duration::from_secs(60), async move {
            while let Some(event) = stream.next().await {
                if let E::Error { error, .. } = event {
                    return error;
                }
            }
            panic!("stream ended without error")
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn http_errors_preserve_status_and_bounded_retry_guidance() {
        use crate::types::FailureClass as C;
        for (prefix, status, class, guidance) in [
            (
                &b"HTTP/1.1 429 Too Many Requests\r\nRetry-After: 3\r\nContent-Length: 0\r\n\r\n"[..],
                429,
                C::RateLimit,
                Some(3000),
            ),
            (
                &b"HTTP/1.1 503 Unavailable\r\nRetry-After: 999999\r\nContent-Length: 0\r\n\r\n"[..],
                503,
                C::Service,
                Some(60000),
            ),
            (
                &b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n"[..],
                401,
                C::Permanent,
                None,
            ),
            (
                &b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\n\r\n"[..],
                400,
                C::Permanent,
                None,
            ),
        ] {
            let (url, task) = server(prefix).await;
            let failure = terminal(request(url, None, None)).await.failure.unwrap();
            assert_eq!(
                (failure.status, failure.class, failure.retry_after_ms),
                (Some(status), class, guidance)
            );
            task.await.unwrap();
        }
    }

    #[tokio::test]
    async fn disconnect_is_a_structured_transport_failure() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut buf = [0; 4096];
            let n = socket.read(&mut buf).await.unwrap();
            assert!(n > 0);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n8\r\n: ping\n\n\r\n",
                )
                .await
                .unwrap();
        });
        assert_eq!(
            terminal(request(url, None, None))
                .await
                .failure
                .unwrap()
                .class,
            crate::types::FailureClass::Transport
        );
        task.await.unwrap();
    }

    #[test]
    fn wire_errors_require_known_transient_codes() {
        use crate::types::FailureClass as C;
        for code in [
            "authentication_error",
            "insufficient_quota",
            "billing_error",
            "invalid_request_error",
            "context_length_exceeded",
            "refusal",
            "unknown",
        ] {
            assert_eq!(
                wire_failure(&serde_json::json!({"error": {"code": code}})),
                C::Permanent
            );
        }
        assert_eq!(
            wire_failure(&serde_json::json!({"error": {"type": "overloaded_error"}})),
            C::Service
        );
        assert_eq!(
            wire_failure(&serde_json::json!({"error": {"type": "rate_limit_error"}})),
            C::RateLimit
        );
    }

    #[test]
    fn retry_after_accepts_dates_and_rejects_invalid_values() {
        let mut headers = reqwest::header::HeaderMap::new();
        let future = std::time::SystemTime::now() + Duration::from_secs(30);
        headers.insert(
            reqwest::header::RETRY_AFTER,
            httpdate::fmt_http_date(future).parse().unwrap(),
        );
        assert!((28_000..=30_000).contains(&retry_after(&headers).unwrap()));
        headers.insert(reqwest::header::RETRY_AFTER, "invalid".parse().unwrap());
        assert_eq!(retry_after(&headers), None);
    }

    /// `stream_http` must apply every entry of `headers` to the outbound POST.
    /// Regression coverage for the `x-lattis-subagent-id` tag (#240): the
    /// sub-agent telemetry plumbing depends on the header actually reaching the
    /// wire, not just being threaded through `StreamOptions`.
    #[tokio::test]
    async fn stream_http_sends_custom_headers() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = [0u8; 8192];
            let mut request = Vec::new();
            loop {
                let n = stream.read(&mut buf).unwrap();
                if n == 0 {
                    break;
                }
                request.extend_from_slice(&buf[..n]);
                if request.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            let response = b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(response);
            String::from_utf8_lossy(&request).to_string()
        });

        let mut headers = BTreeMap::new();
        headers.insert("x-lattis-subagent-id".to_string(), "sub-42".to_string());

        let client = reqwest::Client::new();
        let url = format!("http://{addr}/v1/messages");
        let stream = stream_http(
            HttpRequest {
                client,
                url,
                body: serde_json::json!({}),
                provider: "lattis".to_string(),
                requested: "model".to_string(),
                api: "fixture-api".into(),
                signal: None,
                timeout_ms: None,
                headers: Some(headers),
            },
            |_resp, _ctx| futures::stream::empty::<AssistantMessageEvent>(),
        );
        futures::pin_mut!(stream);
        while stream.next().await.is_some() {}

        let captured = server.join().unwrap();
        assert!(
            captured
                .to_lowercase()
                .contains("x-lattis-subagent-id: sub-42"),
            "request did not carry the subagent header:\n{captured}"
        );
    }
}
