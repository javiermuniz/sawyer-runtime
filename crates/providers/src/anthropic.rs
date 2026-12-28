//! Anthropic Messages client. Catalog and identity policy belong to the caller.
/// Values of one server, with no server-specific default.
#[derive(Clone, Debug, Default)]
pub struct AnthropicOptions {
    /// Alias used for registration and message API labels.
    pub api_alias: Option<String>,
}

use futures::{Stream, StreamExt};
use serde_json::{json, Value};

use crate::event::AssistantMessageEvent;
use crate::event::AssistantMessageEvent as E;
use crate::json_partial::{parse_json_with_repair, parse_streaming_json};
use crate::options::{SimpleStreamOptions, StreamOptions};
use crate::sse::{
    parse_sse_data, stream_http, transform_messages, HttpRequest, RequestMetadata, SseFramer,
};
use crate::stream::AssistantMessageEventStream;
use crate::types::{
    AssistantContent, AssistantMessage, CacheRetention, Context, InputContent, Model, StopReason,
    TextContent, ThinkingContent, Tool, ToolCall, ToolResultMessage, UserContent,
};
use sawyer_runtime_interfaces::ApiProvider;

/// Fallback output-token cap when neither the caller nor the model specifies one
/// (`/v1/messages` requires `max_tokens`).
const DEFAULT_MAX_TOKENS: u64 = 8192;

/// A client for one Anthropic Messages endpoint.
pub struct AnthropicProvider {
    base_url: String,
    client: reqwest::Client,
    options: AnthropicOptions,
}

impl AnthropicProvider {
    /// Use the explicit endpoint, HTTP client and server values.
    pub fn new(
        base_url: impl Into<String>,
        client: reqwest::Client,
        options: AnthropicOptions,
    ) -> Self {
        let mut base = base_url.into();
        while base.ends_with('/') {
            base.pop();
        }
        Self {
            base_url: base,
            client,
            options,
        }
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    fn do_stream(
        &self,
        model: &Model,
        context: &Context,
        options: StreamOptions,
        reasoning: Option<crate::types::ThinkingLevel>,
    ) -> AssistantMessageEventStream {
        let url = format!("{}/v1/messages", self.base_url);
        let metadata = RequestMetadata::new(url, self.api(), &model.provider, &model.id);
        let body = match build_request_body(model, context, &options, reasoning) {
            Ok(body) => body,
            Err(error) => return metadata.error_stream(error),
        };
        stream_http(
            HttpRequest {
                client: self.client.clone(),
                metadata,
                body,
                signal: options.signal,
                timeout_ms: options.timeout_ms,
                headers: options.headers,
            },
            map_anthropic_sse,
        )
    }
}

impl ApiProvider for AnthropicProvider {
    fn api(&self) -> &str {
        self.options
            .api_alias
            .as_deref()
            .unwrap_or("anthropic-messages")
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
        let reasoning = options.reasoning;
        self.do_stream(model, context, options.base, reasoning)
    }
}

fn build_request_body(
    model: &Model,
    context: &Context,
    options: &StreamOptions,
    reasoning: Option<crate::types::ThinkingLevel>,
) -> Result<Value, String> {
    let mut max_tokens = options
        .max_tokens
        .or(if model.max_tokens > 0 {
            Some(model.max_tokens)
        } else {
            None
        })
        .unwrap_or(DEFAULT_MAX_TOKENS)
        .max(1);

    // Place ephemeral prompt-cache breakpoints on the system block, the last
    // tool, and the last block of the final user or tool_result message.
    // `None` disables caching when retention is `none`.
    let cache_control = cache_control_value(model, options);

    let mut body = json!({
        "model": model.id,
        "max_tokens": max_tokens,
        "stream": true,
        "messages": to_anthropic_messages(context, cache_control.as_ref())?,
    });
    if let Some(system) = &context.system_prompt {
        if !system.is_empty() {
            // Send the system prompt as a one-element text-block array so the
            // cache breakpoint can attach to it.
            let mut block = json!({ "type": "text", "text": system });
            if let (Some(cc), Some(obj)) = (cache_control.as_ref(), block.as_object_mut()) {
                obj.insert("cache_control".to_string(), cc.clone());
            }
            body["system"] = json!([block]);
        }
    }
    if let Some(tools) = &context.tools {
        if !tools.is_empty() {
            body["tools"] = to_anthropic_tools(tools, cache_control.as_ref());
        }
    }
    // Skip temperature when extended thinking is active or when the model
    // declares no temperature support.
    let thinking_enabled = reasoning.is_some();
    let supports_temperature = model
        .compat
        .as_ref()
        .and_then(|c| c.supports_temperature)
        .unwrap_or(true);
    if let Some(temperature) = options.temperature {
        if !thinking_enabled && supports_temperature {
            body["temperature"] = json!(temperature);
        }
    }
    if let Some(level) = reasoning {
        let budget = thinking_budget(level)?;
        // Anthropic requires max_tokens to exceed the thinking budget.
        let needed = budget + 1024;
        if max_tokens < needed {
            max_tokens = needed;
            body["max_tokens"] = json!(max_tokens);
        }
        // Use the budget-based `enabled` shape with explicit `display` so
        // thinking summaries appear. Do not emit adaptive mode without a
        // model capability signal.
        body["thinking"] = json!({
            "type": "enabled",
            "budget_tokens": budget,
            "display": "summarized",
        });
    }
    Ok(body)
}

/// Resolve the prompt-cache retention preference from explicit options.
/// Default to short retention.
/// The caller resolves environment policy before calling the client.
fn resolve_cache_retention(options: &StreamOptions) -> CacheRetention {
    options.cache_retention.unwrap_or(CacheRetention::Short)
}

/// Build the ephemeral `cache_control` object for cache breakpoints, or return
/// `None` when retention is disabled. Request a `1h` TTL only for `long`
/// retention on models that declare support.
fn cache_control_value(model: &Model, options: &StreamOptions) -> Option<Value> {
    let retention = resolve_cache_retention(options);
    if retention == CacheRetention::None {
        return None;
    }
    let long_ttl = retention == CacheRetention::Long
        && model
            .compat
            .as_ref()
            .and_then(|c| c.supports_long_cache_retention)
            .unwrap_or(false);
    Some(if long_ttl {
        json!({ "type": "ephemeral", "ttl": "1h" })
    } else {
        json!({ "type": "ephemeral" })
    })
}

fn thinking_budget(level: crate::types::ThinkingLevel) -> Result<u64, String> {
    use crate::types::ThinkingLevel::*;
    match level {
        Minimal => Ok(1024),
        Low => Ok(2048),
        Medium => Ok(8192),
        High => Ok(16384),
        // Xhigh gets a distinctly larger budget than High so the strongest
        // reasoning level actually thinks harder (it previously collapsed onto
        // High's 16384).
        Xhigh => Ok(32768),
        _ => Err("unsupported thinking level".into()),
    }
}

fn to_anthropic_tools(tools: &[Tool], cache_control: Option<&Value>) -> Value {
    let last = tools.len().saturating_sub(1);
    Value::Array(
        tools
            .iter()
            .enumerate()
            .map(|(i, t)| {
                let mut tool = json!({
                    "name": t.name,
                    "description": t.description,
                    "input_schema": t.parameters,
                });
                // Place the cache breakpoint on the last tool only to cache
                // the full tools array prefix.
                if let (Some(cc), true) = (cache_control, i == last) {
                    if let Some(obj) = tool.as_object_mut() {
                        obj.insert("cache_control".to_string(), cc.clone());
                    }
                }
                tool
            })
            .collect(),
    )
}

fn to_anthropic_messages(
    context: &Context,
    cache_control: Option<&Value>,
) -> Result<Vec<Value>, String> {
    // Drop errored or aborted assistant turns and synthesize tool_result
    // blocks for orphaned tool_use blocks before building Anthropic messages.
    let transformed = transform_messages(&context.messages)?;
    let mut out: Vec<Value> = Vec::new();
    for message in transformed {
        match message.as_ref() {
            crate::types::Message::User(u) => {
                append_role(&mut out, "user", user_blocks(&u.content)?)
            }
            crate::types::Message::ToolResult(tr) => {
                append_role(&mut out, "user", vec![tool_result_block(tr)?])
            }
            crate::types::Message::Assistant(a) => {
                append_role(&mut out, "assistant", assistant_blocks(&a.content)?)
            }
            _ => return Err("unsupported message variant".into()),
        }
    }
    // Place a cache breakpoint on the last block of the final message when it
    // is a user message.
    if let Some(cc) = cache_control {
        if let Some(last) = out.last_mut() {
            if last.get("role").and_then(Value::as_str) == Some("user") {
                if let Some(arr) = last.get_mut("content").and_then(Value::as_array_mut) {
                    if let Some(block) = arr.last_mut() {
                        let kind = block.get("type").and_then(Value::as_str).unwrap_or("");
                        if matches!(kind, "text" | "image" | "tool_result") {
                            if let Some(obj) = block.as_object_mut() {
                                obj.insert("cache_control".to_string(), cc.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    Ok(out)
}

/// Append `blocks` to the last message if it has the same role, else start a new
/// message. Keeps strict user/assistant alternation that the API expects.
fn append_role(out: &mut Vec<Value>, role: &str, mut blocks: Vec<Value>) {
    if blocks.is_empty() {
        return;
    }
    if let Some(last) = out.last_mut() {
        if last.get("role").and_then(Value::as_str) == Some(role) {
            if let Some(arr) = last.get_mut("content").and_then(Value::as_array_mut) {
                arr.append(&mut blocks);
                return;
            }
        }
    }
    out.push(json!({ "role": role, "content": blocks }));
}

fn input_block(block: &InputContent) -> Result<Value, String> {
    match block {
        InputContent::Text(t) => Ok(json!({ "type": "text", "text": t.text })),
        InputContent::Image(i) => Ok(json!({
            "type": "image",
            "source": { "type": "base64", "media_type": i.mime_type, "data": i.data },
        })),
        _ => Err("unsupported input content variant".into()),
    }
}

fn user_blocks(content: &UserContent) -> Result<Vec<Value>, String> {
    match content {
        UserContent::Text(s) => {
            if s.is_empty() {
                Ok(Vec::new())
            } else {
                Ok(vec![json!({ "type": "text", "text": s })])
            }
        }
        UserContent::Blocks(blocks) => blocks.iter().map(input_block).collect(),
    }
}

fn assistant_blocks(content: &[AssistantContent]) -> Result<Vec<Value>, String> {
    let mut out = Vec::new();
    for block in content {
        match block {
            AssistantContent::Text(t) => {
                if !t.text.is_empty() {
                    out.push(json!({ "type": "text", "text": t.text }));
                }
            }
            AssistantContent::Thinking(t) => {
                if t.redacted == Some(true) {
                    out.push(json!({
                        "type": "redacted_thinking",
                        "data": t.thinking_signature.clone().unwrap_or_default(),
                    }));
                } else if let Some(sig) = &t.thinking_signature {
                    // Replaying a thinking block requires its signature; drop
                    // unsigned thinking rather than risk an API rejection.
                    out.push(
                        json!({ "type": "thinking", "thinking": t.thinking, "signature": sig }),
                    );
                }
            }
            AssistantContent::ToolCall(tc) => {
                out.push(json!({
                    "type": "tool_use",
                    "id": tc.id,
                    "name": tc.name,
                    "input": tc.arguments,
                }));
            }
            _ => return Err("unsupported assistant content variant".into()),
        }
    }
    Ok(out)
}

fn tool_result_block(tr: &ToolResultMessage) -> Result<Value, String> {
    let content: Vec<Value> = tr
        .content
        .iter()
        .map(input_block)
        .collect::<Result<_, _>>()?;
    Ok(json!({
        "type": "tool_result",
        "tool_use_id": tr.tool_call_id,
        "content": content,
        "is_error": tr.is_error,
    }))
}

// --- SSE decoding ------------------------------------------------------------

enum ActiveBlock {
    Text(TextContent),
    Thinking(ThinkingContent),
    ToolUse { call: ToolCall, args_buf: String },
}

impl ActiveBlock {
    fn into_content(self) -> AssistantContent {
        match self {
            Self::Text(t) => AssistantContent::Text(t),
            Self::Thinking(t) => AssistantContent::Thinking(t),
            Self::ToolUse { call, .. } => AssistantContent::ToolCall(call),
        }
    }
}

struct SseDecoder {
    partial: AssistantMessage,
    blocks: Vec<ActiveBlock>,
    final_stop: StopReason,
    /// Explanation text for a terminal `refusal` or `sensitive` stop, surfaced
    /// on the `Error` event emitted at `message_stop`.
    final_error: Option<String>,
}

impl SseDecoder {
    fn new(ctx: &RequestMetadata) -> Self {
        Self {
            partial: AssistantMessage {
                api: ctx.api.clone(),
                provider: ctx.provider.clone(),
                model: ctx.model.clone(),
                stop_reason: StopReason::Stop,
                ..Default::default()
            },
            blocks: Vec::new(),
            final_stop: StopReason::Stop,
            final_error: None,
        }
    }

    fn recompute_total(&mut self) {
        let u = &mut self.partial.usage;
        u.total_tokens = u.input + u.output + u.cache_read + u.cache_write;
        // Leave per-message cost at 0 when the endpoint reports no pricing.
    }

    fn set_usage(&mut self, usage: &Value) {
        let u = &mut self.partial.usage;
        if let Some(x) = usage.get("input_tokens").and_then(Value::as_u64) {
            u.input = x;
        }
        if let Some(x) = usage.get("output_tokens").and_then(Value::as_u64) {
            u.output = x;
        }
        if let Some(x) = usage.get("cache_read_input_tokens").and_then(Value::as_u64) {
            u.cache_read = x;
        }
        if let Some(x) = usage
            .get("cache_creation_input_tokens")
            .and_then(Value::as_u64)
        {
            u.cache_write = x;
        }
        if let Some(x) = usage
            .pointer("/cache_creation/ephemeral_1h_input_tokens")
            .and_then(Value::as_u64)
        {
            u.cache_write1h = Some(x);
        }
        self.recompute_total();
    }

    fn finish(mut self) -> AssistantMessageEvent {
        self.partial.content = self
            .blocks
            .into_iter()
            .map(ActiveBlock::into_content)
            .collect();
        self.partial.stop_reason = self.final_stop;
        // Surface a terminal refusal or safety stop as an Error event with the
        // explanation text when the API provides one.
        if self.final_stop == StopReason::Error {
            self.partial.error_message = self
                .final_error
                .or_else(|| Some("The model stopped with an error".to_string()));
            return E::Error {
                reason: StopReason::Error,
                error: self.partial,
            };
        }
        E::Done {
            reason: self.final_stop,
            message: self.partial,
        }
    }

    fn stream_error(mut self, message: String) -> AssistantMessageEvent {
        self.partial.content = self
            .blocks
            .into_iter()
            .map(ActiveBlock::into_content)
            .collect();
        self.partial.stop_reason = StopReason::Error;
        self.partial.error_message = Some(message);
        // A disconnect after an explicit refusal must not turn it transient.
        if self.final_stop == StopReason::Error {
            self.partial.failure = Some(Box::new(crate::types::ProviderFailure {
                class: crate::types::FailureClass::Permanent,
                status: None,
                retry_after_ms: None,
            }));
        }
        E::Error {
            reason: StopReason::Error,
            error: self.partial,
        }
    }

    fn wire_error(self, v: &Value) -> AssistantMessageEvent {
        let message = v
            .pointer("/error/message")
            .and_then(Value::as_str)
            .unwrap_or("daemon error")
            .to_string();
        super::sse::with_failure(self.stream_error(message), super::sse::wire_failure(v))
    }

    fn push_non_terminal(&mut self, v: &Value) -> Option<AssistantMessageEvent> {
        match v.get("type").and_then(Value::as_str).unwrap_or("") {
            "message_start" => {
                if let Some(message) = v.get("message") {
                    if let Some(id) = message.get("id").and_then(Value::as_str) {
                        self.partial.response_id = Some(id.to_string());
                    }
                    if let Some(m) = message.get("model").and_then(Value::as_str) {
                        if m != self.partial.model {
                            self.partial.response_model = Some(m.to_string());
                        }
                    }
                    if let Some(usage) = message.get("usage") {
                        self.set_usage(usage);
                    }
                }
                Some(E::Start {
                    partial: self.partial.clone(),
                })
            }
            "content_block_start" => {
                let index = v.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let cb = v.get("content_block").unwrap_or(&Value::Null);
                match cb.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text" => {
                        self.blocks.push(ActiveBlock::Text(TextContent {
                            text: cb
                                .get("text")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            text_signature: None,
                        }));
                        Some(E::TextStart {
                            content_index: index,
                        })
                    }
                    "thinking" => {
                        self.blocks.push(ActiveBlock::Thinking(ThinkingContent {
                            thinking: cb
                                .get("thinking")
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string(),
                            thinking_signature: cb
                                .get("signature")
                                .and_then(Value::as_str)
                                .map(String::from),
                            redacted: None,
                        }));
                        Some(E::ThinkingStart {
                            content_index: index,
                        })
                    }
                    "redacted_thinking" => {
                        self.blocks.push(ActiveBlock::Thinking(ThinkingContent {
                            thinking: String::new(),
                            thinking_signature: cb
                                .get("data")
                                .and_then(Value::as_str)
                                .map(String::from),
                            redacted: Some(true),
                        }));
                        Some(E::ThinkingStart {
                            content_index: index,
                        })
                    }
                    "tool_use" => {
                        let field = |key: &str| {
                            cb.get(key)
                                .and_then(Value::as_str)
                                .unwrap_or("")
                                .to_string()
                        };
                        let (id, name) = (field("id"), field("name"));
                        self.blocks.push(ActiveBlock::ToolUse {
                            call: ToolCall {
                                id: id.clone(),
                                name: name.clone(),
                                arguments: json!({}),
                                thought_signature: None,
                            },
                            args_buf: String::new(),
                        });
                        Some(E::ToolcallStart {
                            content_index: index,
                            id,
                            name,
                        })
                    }
                    // Unknown block type: keep index alignment and emit nothing.
                    _ => {
                        self.blocks.push(ActiveBlock::Text(TextContent::default()));
                        None
                    }
                }
            }
            "content_block_delta" => {
                let index = v.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                let delta = v.get("delta")?;
                match delta.get("type").and_then(Value::as_str).unwrap_or("") {
                    "text_delta" => {
                        let text = delta.get("text").and_then(Value::as_str).unwrap_or("");
                        if let Some(ActiveBlock::Text(b)) = self.blocks.get_mut(index) {
                            b.text.push_str(text);
                        }
                        Some(E::TextDelta {
                            content_index: index,
                            delta: text.to_string(),
                        })
                    }
                    "thinking_delta" => {
                        let text = delta.get("thinking").and_then(Value::as_str).unwrap_or("");
                        if let Some(ActiveBlock::Thinking(b)) = self.blocks.get_mut(index) {
                            b.thinking.push_str(text);
                        }
                        Some(E::ThinkingDelta {
                            content_index: index,
                            delta: text.to_string(),
                        })
                    }
                    "signature_delta" => {
                        let sig = delta.get("signature").and_then(Value::as_str).unwrap_or("");
                        if let Some(ActiveBlock::Thinking(b)) = self.blocks.get_mut(index) {
                            b.thinking_signature.get_or_insert_default().push_str(sig);
                        }
                        None
                    }
                    "input_json_delta" => {
                        let partial_json = delta
                            .get("partial_json")
                            .and_then(Value::as_str)
                            .unwrap_or("");
                        // Keep the text only. Parse arguments once at
                        // `content_block_stop` to avoid quadratic reparsing.
                        if let Some(ActiveBlock::ToolUse { args_buf, .. }) =
                            self.blocks.get_mut(index)
                        {
                            args_buf.push_str(partial_json);
                        }
                        Some(E::ToolcallDelta {
                            content_index: index,
                            delta: partial_json.to_string(),
                        })
                    }
                    _ => None,
                }
            }
            "content_block_stop" => {
                let index = v.get("index").and_then(Value::as_u64).unwrap_or(0) as usize;
                match self.blocks.get_mut(index) {
                    Some(ActiveBlock::Text(b)) => Some(E::TextEnd {
                        content_index: index,
                        content: b.text.clone(),
                    }),
                    Some(ActiveBlock::Thinking(b)) => Some(E::ThinkingEnd {
                        content_index: index,
                        content: b.thinking.clone(),
                    }),
                    Some(ActiveBlock::ToolUse { call, args_buf }) => {
                        // The call is complete: take its text and free the buffer.
                        let buf = std::mem::take(args_buf);
                        call.arguments = if buf.trim().is_empty() {
                            json!({})
                        } else {
                            parse_json_with_repair::<Value>(&buf)
                                .unwrap_or_else(|_| parse_streaming_json(Some(&buf)))
                        };
                        Some(E::ToolcallEnd {
                            content_index: index,
                            tool_call: call.clone(),
                        })
                    }
                    None => None,
                }
            }
            "message_delta" => {
                if let Some(reason) = v.pointer("/delta/stop_reason").and_then(Value::as_str) {
                    let (stop, err) = map_stop(reason, v.pointer("/delta/stop_details"));
                    self.final_stop = stop;
                    self.final_error = err;
                }
                if let Some(usage) = v.get("usage") {
                    self.set_usage(usage);
                }
                None
            }
            // "ping" and anything unrecognized.
            _ => None,
        }
    }
}

/// Map an Anthropic `stop_reason` to a [`StopReason`] and optional error
/// message. Map `refusal` and `sensitive` to terminal errors with
/// `stop_details.explanation` when present. Map other values to a normal stop.
fn map_stop(reason: &str, stop_details: Option<&Value>) -> (StopReason, Option<String>) {
    let explanation = stop_details
        .and_then(|d| d.get("explanation"))
        .and_then(Value::as_str)
        .map(String::from);
    match reason {
        "max_tokens" => (StopReason::Length, None),
        "tool_use" => (StopReason::ToolUse, None),
        "refusal" => (
            StopReason::Error,
            Some(
                explanation
                    .unwrap_or_else(|| "The model refused to complete the request".to_string()),
            ),
        ),
        // Content flagged by safety filters (not yet in the SDK types).
        "sensitive" => (
            StopReason::Error,
            Some(
                explanation.unwrap_or_else(|| "Content was flagged by safety filters".to_string()),
            ),
        ),
        // end_turn, stop_sequence, pause_turn, and any unknown value -> Stop.
        // pause_turn/stop_sequence are resubmit-friendly; we never send stop
        // sequences, so that case should not arise in practice.
        _ => (StopReason::Stop, None),
    }
}

/// Map a raw byte stream of Anthropic Messages SSE onto [`AssistantMessageEvent`]s.
/// Generic over the byte/error types so it can be driven by `reqwest` in
/// production and by an in-memory stream in tests.
pub(super) fn map_anthropic_sse<S, B, Err>(
    byte_stream: S,
    ctx: std::sync::Arc<RequestMetadata>,
) -> impl Stream<Item = AssistantMessageEvent> + Send
where
    S: Stream<Item = Result<B, Err>> + Send + 'static,
    B: AsRef<[u8]> + Send + 'static,
    Err: std::fmt::Display + Send + 'static,
{
    async_stream::stream! {
        let mut decoder = SseDecoder::new(&ctx);
        let mut framer = SseFramer::default();
        futures::pin_mut!(byte_stream);

        while let Some(item) = byte_stream.next().await {
            let chunk = match item {
                Ok(c) => c,
                Err(e) => {
                    yield super::sse::with_failure(decoder.stream_error(format!("stream error: {e}")), crate::types::FailureClass::Transport);
                    return;
                }
            };
            framer.push(chunk.as_ref());

            while let Some(block) = framer.next_block() {
                let Some(data) = parse_sse_data(&block) else { continue };
                if data == "[DONE]" {
                    continue;
                }
                let Ok(value) = serde_json::from_str::<Value>(&data) else { continue };
                match value.get("type").and_then(Value::as_str) {
                    Some("message_stop") => {
                        yield decoder.finish();
                        return;
                    }
                    Some("error") => {
                        yield decoder.wire_error(&value);
                        return;
                    }
                    _ => {
                        if let Some(event) = decoder.push_non_terminal(&value) {
                            yield event;
                        }
                    }
                }
            }
        }

        // Flush a trailing event with no terminating blank line.
        if let Some(data) = parse_sse_data(&framer.finish()) {
            if let Ok(value) = serde_json::from_str::<Value>(&data) {
                match value.get("type").and_then(Value::as_str) {
                    Some("message_stop") => {
                        yield decoder.finish();
                        return;
                    }
                    Some("error") => {
                        yield decoder.wire_error(&value);
                        return;
                    }
                    _ => {
                        if let Some(event) = decoder.push_non_terminal(&value) {
                            yield event;
                        }
                    }
                }
            }
        }

        yield super::sse::with_failure(
            decoder.stream_error("stream ended before message_stop".to_string()),
            crate::types::FailureClass::Transport,
        );
    }
}

#[cfg(test)]
#[path = "anthropic_tests.rs"]
mod tests;
