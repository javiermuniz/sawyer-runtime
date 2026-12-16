//! Native Responses provider with explicit history.
//!
//! The request body is the same full, stateless body on both transports.
//! The WebSocket transport (`ws.rs`) is the default where the daemon names
//! it for the model. It sends only the new input items when the server
//! holds the earlier ones. HTTP is the fallback.

mod continuation;
#[cfg(test)]
mod http_tests;
mod mapper;
#[cfg(test)]
mod quint_trace;
mod request;
#[cfg(test)]
mod tests;
mod wire;
mod ws;
#[cfg(test)]
mod ws_tests;

use crate::options::{SimpleStreamOptions, StreamOptions};
use crate::sse::{stream_http, HttpRequest};
use crate::stream::AssistantMessageEventStream;
use crate::types::{api, Context, Model, ThinkingLevel, Transport};
use sawyer_runtime_interfaces::ApiProvider;
use std::sync::Arc;

/// Values of one server, with no server-specific default.
#[derive(Clone, Debug, Default)]
pub struct ResponsesOptions {
    pub http_only: bool,
    pub websocket_user_agent: Option<String>,
    pub session_header: Option<String>,
    /// Pre-created classification inputs only; never additional retry authority.
    pub reconnect_codes: Option<std::collections::BTreeSet<String>>,
    pub http_fallback_codes: Option<std::collections::BTreeSet<String>>,
}

pub struct OpenAiResponsesProvider {
    base_url: String,
    client: reqwest::Client,
    /// The WebSocket connections, one per session id.
    pool: Arc<ws::Pool>,
    limits: ws::Limits,
    options: ResponsesOptions,
}

impl OpenAiResponsesProvider {
    pub fn new(
        base_url: impl Into<String>,
        client: reqwest::Client,
        options: ResponsesOptions,
    ) -> Self {
        Self {
            base_url: base_url.into().trim_end_matches('/').to_owned(),
            client,
            pool: Arc::default(),
            limits: ws::Limits::default(),
            options,
        }
    }

    #[cfg(test)]
    fn with_limits(base_url: impl Into<String>, limits: ws::Limits) -> Self {
        Self {
            limits,
            ..Self::new(
                base_url,
                reqwest::Client::new(),
                ResponsesOptions {
                    websocket_user_agent: Some("sawyer/fixture".into()),
                    session_header: Some("x-lattis-responses-session".into()),
                    reconnect_codes: Some(["lattis_websocket_reconnect".into()].into()),
                    http_fallback_codes: Some(["lattis_websocket_unavailable".into()].into()),
                    ..Default::default()
                },
            )
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    /// The WebSocket URL of a request, or `None` when the request uses HTTP.
    ///
    /// WebSocket is the default where the daemon's catalog names it for the
    /// model (`meta.responses_websocket`). An older daemon does not, so its
    /// models stay on HTTP. The connection is keyed by the session id, so a
    /// request with none uses HTTP too.
    fn ws_url(&self, model: &Model, options: &StreamOptions) -> Option<String> {
        let supported = model
            .compat
            .as_ref()
            .is_some_and(|c| c.supports_responses_websocket == Some(true));
        let session = options.session_id.as_deref().is_some_and(|s| !s.is_empty());
        if self.options.http_only
            || !supported
            || !session
            || options.transport == Some(Transport::Sse)
        {
            return None;
        }
        // No TLS: the daemon is a loopback endpoint.
        let host = self.base_url.strip_prefix("http://")?;
        Some(format!("ws://{host}/v1/responses"))
    }

    fn do_stream(
        &self,
        model: &Model,
        context: &Context,
        options: StreamOptions,
        reasoning: Option<ThinkingLevel>,
    ) -> AssistantMessageEventStream {
        let endpoint = format!("{}/v1/responses", self.base_url);
        let body = request::build(model, context, &options, reasoning, &endpoint);
        let client = self.client.clone();
        let provider = model.provider.clone();
        let id = model.id.clone();
        match self.ws_url(model, &options) {
            Some(url) => ws::stream(
                self.pool.clone(),
                self.limits,
                ws::Request {
                    options: self.options.clone(),
                    url,
                    endpoint,
                    body,
                    provider,
                    model: id,
                    session_id: options.session_id.unwrap_or_default(),
                    headers: options.headers.unwrap_or_default(),
                    signal: options.signal,
                    timeout_ms: options.timeout_ms,
                    connect_timeout_ms: options.websocket_connect_timeout_ms,
                },
                move |req| {
                    let map_endpoint = req.endpoint.clone();
                    stream_http(
                        HttpRequest {
                            client,
                            url: req.endpoint,
                            body: req.body,
                            provider: req.provider,
                            requested: req.model,
                            api: api::OPENAI_RESPONSES.into(),
                            signal: req.signal,
                            timeout_ms: req.timeout_ms,
                            headers: (!req.headers.is_empty()).then_some(req.headers),
                        },
                        move |bytes, context| wire::map(bytes, context, map_endpoint),
                    )
                },
            ),
            None => {
                let map_endpoint = endpoint.clone();
                stream_http(
                    HttpRequest {
                        client,
                        url: endpoint,
                        body,
                        provider,
                        requested: id,
                        api: api::OPENAI_RESPONSES.into(),
                        signal: options.signal,
                        timeout_ms: options.timeout_ms,
                        headers: options.headers,
                    },
                    move |bytes, context| wire::map(bytes, context, map_endpoint),
                )
            }
        }
    }
}

impl ApiProvider for OpenAiResponsesProvider {
    fn api(&self) -> &str {
        api::OPENAI_RESPONSES
    }
    fn stream(
        &self,
        model: &Model,
        context: &Context,
        options: StreamOptions,
    ) -> AssistantMessageEventStream {
        self.do_stream(model, context, options, None)
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.do_stream(model, context, options.base, options.reasoning)
    }
}
