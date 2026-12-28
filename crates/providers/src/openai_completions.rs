//! OpenAI Chat Completions client.
/// Values of one server, with no server-specific default.
#[derive(Clone, Debug, Default)]
pub struct CompletionsOptions {
    pub transport_error_api: Option<String>,
    /// Copies matching opaque signatures without decoding; not model state.
    pub encrypted_reasoning_prefix: Option<String>,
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
    AssistantContent, AssistantMessage, Context, InputContent, MaxTokensField, Message, Model,
    StopReason, TextContent, ThinkingContent, ThinkingLevel, Tool, ToolCall, ToolResultMessage,
    UserContent,
};
use sawyer_runtime_interfaces::ApiProvider;

/// Fallback output-token cap when neither the caller nor the model specifies one.
const DEFAULT_MAX_TOKENS: u64 = 8192;

/// A client for one OpenAI chat-completions endpoint.
pub struct OpenAiCompletionsProvider {
    base_url: String,
    client: reqwest::Client,
    options: CompletionsOptions,
}

impl OpenAiCompletionsProvider {
    /// Connect to an endpoint at `base_url` (e.g. `http://127.0.0.1:1234`).
    pub fn new(
        base_url: impl Into<String>,
        client: reqwest::Client,
        options: CompletionsOptions,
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
        reasoning: Option<ThinkingLevel>,
    ) -> AssistantMessageEventStream {
        let url = format!("{}/v1/chat/completions", self.base_url);
        let metadata = RequestMetadata::new(
            url,
            self.options
                .transport_error_api
                .as_deref()
                .unwrap_or_else(|| self.api()),
            &model.provider,
            &model.id,
        );
        let body = match build_openai_request_body_with_options(
            model,
            context,
            &options,
            reasoning,
            self.options.encrypted_reasoning_prefix.as_deref(),
        ) {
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
            map_openai_sse,
        )
    }
}

impl ApiProvider for OpenAiCompletionsProvider {
    fn api(&self) -> &str {
        crate::types::api::OPENAI_COMPLETIONS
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

// --- request building --------------------------------------------------------

/// Build an OpenAI `/v1/chat/completions` request body for `context`.
fn build_openai_request_body_with_options(
    model: &Model,
    context: &Context,
    options: &StreamOptions,
    reasoning: Option<ThinkingLevel>,
    encrypted_reasoning_prefix: Option<&str>,
) -> Result<Value, String> {
    // Resolve the output-token cap: explicit option first, then model cap,
    // then the default.
    let max_tokens = options
        .max_tokens
        .or(if model.max_tokens > 0 {
            Some(model.max_tokens)
        } else {
            None
        })
        .unwrap_or(DEFAULT_MAX_TOKENS)
        .max(1);

    let mut body = json!({
        "model": model.id,
        "messages": to_openai_messages_with_options(model, context, encrypted_reasoning_prefix)?,
        "stream": true,
        // Ask the server to emit a terminal usage chunk (choices: [], usage: {...}).
        "stream_options": { "include_usage": true },
    });

    if let Some(key) = options.session_id.as_deref().filter(|key| !key.is_empty()) {
        body["prompt_cache_key"] = json!(key);
    }

    // The token cap goes in `max_completion_tokens` for models that declare it,
    // else the legacy `max_tokens` field.
    let use_completion_tokens = model.compat.as_ref().and_then(|c| c.max_tokens_field)
        == Some(MaxTokensField::MaxCompletionTokens);
    if use_completion_tokens {
        body["max_completion_tokens"] = json!(max_tokens);
    } else {
        body["max_tokens"] = json!(max_tokens);
    }

    if let Some(tools) = &context.tools {
        if !tools.is_empty() {
            body["tools"] = to_openai_tools(tools);
        }
    }

    // `reasoning_effort` is sent only when the model declares support for it.
    let supports_reasoning_effort = model
        .compat
        .as_ref()
        .and_then(|c| c.supports_reasoning_effort)
        == Some(true);
    if let Some(level) = reasoning {
        if supports_reasoning_effort {
            body["reasoning_effort"] = json!(reasoning_effort(level)?);
        }
    }

    // Skip temperature when reasoning is active or when the model declares
    // no temperature support.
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

    Ok(body)
}

/// Map [`ThinkingLevel`] to an OpenAI `reasoning_effort` value.
/// Map `Xhigh` to `"high"`, the strongest effort on this wire.
fn reasoning_effort(level: ThinkingLevel) -> Result<&'static str, String> {
    match level {
        ThinkingLevel::Minimal => Ok("minimal"),
        ThinkingLevel::Low => Ok("low"),
        ThinkingLevel::Medium => Ok("medium"),
        ThinkingLevel::High | ThinkingLevel::Xhigh => Ok("high"),
        _ => Err("unsupported thinking level".into()),
    }
}

fn to_openai_tools(tools: &[Tool]) -> Value {
    Value::Array(
        tools
            .iter()
            .map(|t| {
                json!({
                    "type": "function",
                    "function": {
                        "name": t.name,
                        "description": t.description,
                        "parameters": t.parameters,
                    },
                })
            })
            .collect(),
    )
}

fn to_openai_messages_with_options(
    model: &Model,
    context: &Context,
    encrypted_reasoning_prefix: Option<&str>,
) -> Result<Vec<Value>, String> {
    // Transform first (drop errored/aborted turns, synthesize tool results for
    // orphaned calls), then convert to OpenAI's role structure. Unlike Anthropic,
    // chat-completions allows consecutive same-role messages and standalone tool
    // messages, so no role-merging is needed.
    let transformed = transform_messages(&context.messages)?;
    let mut out: Vec<Value> = Vec::new();

    // System prompt leads. It rides the `developer` role only when the model
    // declares support for it, otherwise the classic `system` role.
    if let Some(system) = &context.system_prompt {
        if !system.is_empty() {
            let role = if model
                .compat
                .as_ref()
                .and_then(|c| c.supports_developer_role)
                == Some(true)
            {
                "developer"
            } else {
                "system"
            };
            out.push(json!({ "role": role, "content": system }));
        }
    }

    for message in transformed {
        match message.as_ref() {
            Message::User(u) => {
                if let Some(m) = openai_user_message(&u.content)? {
                    out.push(m);
                }
            }
            Message::ToolResult(tr) => out.push(openai_tool_message(tr)),
            Message::Assistant(a) => {
                if let Some(m) =
                    openai_assistant_message_with_options(&a.content, encrypted_reasoning_prefix)?
                {
                    out.push(m);
                }
            }
            _ => return Err("unsupported message variant".into()),
        }
    }
    Ok(out)
}

fn openai_content_part(block: &InputContent) -> Result<Value, String> {
    match block {
        InputContent::Text(t) => Ok(json!({ "type": "text", "text": t.text })),
        InputContent::Image(i) => Ok(json!({
            "type": "image_url",
            "image_url": { "url": format!("data:{};base64,{}", i.mime_type, i.data) },
        })),
        _ => Err("unsupported input content variant".into()),
    }
}

/// Convert a user message. A bare string becomes `content: "<text>"`; blocks
/// become a content-part array. An empty block array yields `None` (skipped).
fn openai_user_message(content: &UserContent) -> Result<Option<Value>, String> {
    match content {
        UserContent::Text(s) => Ok(Some(json!({ "role": "user", "content": s }))),
        UserContent::Blocks(blocks) => {
            if blocks.is_empty() {
                return Ok(None);
            }
            let parts: Vec<Value> = blocks
                .iter()
                .map(openai_content_part)
                .collect::<Result<_, _>>()?;
            Ok(Some(json!({ "role": "user", "content": parts })))
        }
    }
}

/// Convert a tool result into a `role: "tool"` message. Image content has no
/// standard place in a chat-completions tool message, so only the text is
/// carried (with a placeholder when a result is image-only).
fn openai_tool_message(tr: &ToolResultMessage) -> Value {
    let text: String = tr
        .content
        .iter()
        .filter_map(|b| match b {
            InputContent::Text(t) => Some(t.text.as_str()),
            _ => None,
        })
        .collect::<Vec<_>>()
        .join("\n");
    let content = if text.is_empty() {
        "(see attached image)".to_string()
    } else {
        text
    };
    json!({
        "role": "tool",
        "tool_call_id": tr.tool_call_id,
        "content": content,
    })
}

/// Convert an assistant turn, including optional reasoning extensions.
/// Keep reasoning details in block order, including reasoning-only turns.
/// Signed text has no model provenance here. Cross-model signature replay remains unsupported.
fn openai_assistant_message_with_options(
    content: &[AssistantContent],
    encrypted_reasoning_prefix: Option<&str>,
) -> Result<Option<Value>, String> {
    let mut text = String::new();
    let mut tool_calls: Vec<Value> = Vec::new();
    let mut reasoning_details = Vec::new();
    for block in content {
        match block {
            AssistantContent::Text(t) => {
                if !t.text.trim().is_empty() {
                    text.push_str(&t.text);
                }
            }
            AssistantContent::Thinking(t) => {
                if t.redacted == Some(true) {
                    // Match the daemon's Anthropic translator: native redaction is not an OpenAI envelope.
                    if let Some(data) = t.thinking_signature.as_deref().filter(|data| {
                        encrypted_reasoning_prefix.is_some_and(|prefix| data.starts_with(prefix))
                    }) {
                        reasoning_details
                            .push(json!({"type": "reasoning.encrypted", "data": data}));
                    }
                } else if !t.thinking.is_empty() || t.thinking_signature.is_some() {
                    let mut detail = json!({"type": "reasoning.text", "text": t.thinking});
                    if let Some(signature) = &t.thinking_signature {
                        detail["signature"] = json!(signature);
                    }
                    reasoning_details.push(detail);
                }
            }
            AssistantContent::ToolCall(tc) => {
                let arguments =
                    serde_json::to_string(&tc.arguments).unwrap_or_else(|_| "{}".to_string());
                tool_calls.push(json!({
                    "id": tc.id,
                    "type": "function",
                    "function": { "name": tc.name, "arguments": arguments },
                }));
            }
            _ => return Err("unsupported assistant content variant".into()),
        }
    }
    if text.is_empty() && tool_calls.is_empty() && reasoning_details.is_empty() {
        return Ok(None);
    }
    let mut msg = serde_json::Map::new();
    msg.insert("role".to_string(), json!("assistant"));
    // OpenAI accepts null content alongside tool_calls; send the text when present.
    msg.insert(
        "content".to_string(),
        if text.is_empty() {
            Value::Null
        } else {
            Value::String(text)
        },
    );
    if !tool_calls.is_empty() {
        msg.insert("tool_calls".to_string(), Value::Array(tool_calls));
    }
    if !reasoning_details.is_empty() {
        msg.insert(
            "reasoning_details".to_string(),
            Value::Array(reasoning_details),
        );
    }
    Ok(Some(Value::Object(msg)))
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

/// Incremental builder for one chat-completions stream. Chat-completions sends
/// no explicit block start or stop events. Create blocks on demand and emit
/// all `*_end` events when the stream finishes.
struct OpenAiSseDecoder {
    partial: AssistantMessage,
    blocks: Vec<ActiveBlock>,
    started: bool,
    /// Content-array index of the current contiguous text block.
    text_index: Option<usize>,
    thinking_index: Option<usize>,
    /// Maps an OpenAI streaming tool-call `index` to its content-array index.
    tool_by_index: std::collections::BTreeMap<i64, usize>,
    /// Maps a tool-call `id` to its content-array index (fallback keying).
    tool_by_id: std::collections::BTreeMap<String, usize>,
    final_stop: StopReason,
    final_error: Option<String>,
    has_finish_reason: bool,
}

impl OpenAiSseDecoder {
    fn new(ctx: &RequestMetadata) -> Self {
        Self {
            partial: AssistantMessage {
                api: crate::types::api::OPENAI_COMPLETIONS.to_string(),
                provider: ctx.provider.clone(),
                model: ctx.model.clone(),
                stop_reason: StopReason::Stop,
                ..Default::default()
            },
            blocks: Vec::new(),
            started: false,
            text_index: None,
            thinking_index: None,
            tool_by_index: std::collections::BTreeMap::new(),
            tool_by_id: std::collections::BTreeMap::new(),
            final_stop: StopReason::Stop,
            final_error: None,
            has_finish_reason: false,
        }
    }

    fn set_usage(&mut self, usage: &Value) {
        // OpenAI/OpenRouter semantics: prompt_tokens is the full input, of which
        // cached_tokens were cache hits and cache_write_tokens (OpenRouter-only)
        // were freshly written; the billable input is the remainder.
        let prompt = usage
            .get("prompt_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let cache_read = usage
            .pointer("/prompt_tokens_details/cached_tokens")
            .and_then(Value::as_u64)
            .or_else(|| usage.get("prompt_cache_hit_tokens").and_then(Value::as_u64))
            .unwrap_or(0);
        let cache_write = usage
            .pointer("/prompt_tokens_details/cache_write_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let input = prompt
            .saturating_sub(cache_read)
            .saturating_sub(cache_write);
        let output = usage
            .get("completion_tokens")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        let u = &mut self.partial.usage;
        u.input = input;
        u.output = output;
        u.cache_read = cache_read;
        u.cache_write = cache_write;
        // Per-message cost stays 0: the daemon reports no pricing.
        u.total_tokens = input + output + cache_read + cache_write;
    }

    fn push_thinking(&mut self, block: ThinkingContent, events: &mut Vec<E>) -> usize {
        self.text_index = None;
        let index = self.blocks.len();
        self.blocks.push(ActiveBlock::Thinking(block));
        events.push(E::ThinkingStart {
            content_index: index,
        });
        index
    }

    fn reasoning_delta(&mut self, text: &str, signature: Option<&str>, events: &mut Vec<E>) {
        let index = match self.thinking_index {
            Some(index) => index,
            None => {
                let index = self.push_thinking(ThinkingContent::default(), events);
                self.thinking_index = Some(index);
                index
            }
        };
        if let Some(ActiveBlock::Thinking(block)) = self.blocks.get_mut(index) {
            block.thinking.push_str(text);
            if let Some(signature) = signature {
                block
                    .thinking_signature
                    .get_or_insert_default()
                    .push_str(signature);
            }
        }
        if !text.is_empty() {
            events.push(E::ThinkingDelta {
                content_index: index,
                delta: text.to_string(),
            });
        }
    }

    fn read_reasoning(&mut self, delta: &Value, events: &mut Vec<E>) {
        let details = delta.get("reasoning_details").and_then(Value::as_array);
        // Text details take precedence over the duplicate summary field.
        let has_text = details.is_some_and(|details| {
            details.iter().any(|d| {
                d["type"] == "reasoning.text" && d["text"].as_str().is_some_and(|s| !s.is_empty())
            })
        });
        if !has_text {
            if let Some(text) = delta
                .get("reasoning_content")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
            {
                self.reasoning_delta(text, None, events);
            }
        }
        for detail in details.into_iter().flatten() {
            match detail["type"].as_str() {
                Some("reasoning.encrypted") => {
                    if let Some(data) = detail["data"].as_str() {
                        self.thinking_index = None;
                        self.push_thinking(
                            ThinkingContent {
                                thinking: String::new(),
                                thinking_signature: Some(data.to_string()),
                                redacted: Some(true),
                            },
                            events,
                        );
                    }
                }
                Some("reasoning.text") => {
                    let text = detail["text"].as_str().unwrap_or_default();
                    let signature = detail["signature"].as_str();
                    if !text.is_empty() || signature.is_some() {
                        self.reasoning_delta(text, signature, events);
                    }
                }
                _ => {}
            }
        }
    }

    fn ensure_text_block(&mut self, events: &mut Vec<AssistantMessageEvent>) -> usize {
        if let Some(i) = self.text_index {
            return i;
        }
        let index = self.blocks.len();
        self.blocks.push(ActiveBlock::Text(TextContent::default()));
        self.text_index = Some(index);
        events.push(E::TextStart {
            content_index: index,
        });
        index
    }

    fn ensure_tool_block(&mut self, tc: &Value, events: &mut Vec<AssistantMessageEvent>) -> usize {
        let stream_index = tc.get("index").and_then(Value::as_i64);
        let id = tc
            .get("id")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty());

        // Reuse an existing block, keyed first by stream index then by id.
        let existing = stream_index
            .and_then(|si| self.tool_by_index.get(&si).copied())
            .or_else(|| id.and_then(|i| self.tool_by_id.get(i).copied()));
        if let Some(index) = existing {
            if let Some(si) = stream_index {
                self.tool_by_index.entry(si).or_insert(index);
            }
            if let Some(i) = id {
                self.tool_by_id.entry(i.to_string()).or_insert(index);
            }
            return index;
        }

        let index = self.blocks.len();
        let name = tc
            .pointer("/function/name")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        self.blocks.push(ActiveBlock::ToolUse {
            call: ToolCall {
                id: id.unwrap_or("").to_string(),
                name: name.clone(),
                arguments: json!({}),
                thought_signature: None,
            },
            args_buf: String::new(),
        });
        if let Some(si) = stream_index {
            self.tool_by_index.insert(si, index);
        }
        if let Some(i) = id {
            self.tool_by_id.insert(i.to_string(), index);
        }
        events.push(E::ToolcallStart {
            content_index: index,
            id: id.unwrap_or("").to_string(),
            name,
        });
        index
    }

    /// Apply one parsed `data: {chunk}` value, returning the events it produces.
    fn push_chunk(&mut self, v: &Value) -> Vec<AssistantMessageEvent> {
        let mut events: Vec<AssistantMessageEvent> = Vec::new();

        // `Start` rides the first chunk, carrying the still-empty message.
        if !self.started {
            self.started = true;
            events.push(E::Start {
                partial: self.partial.clone(),
            });
        }

        // Each streamed chunk carries the same completion id; keep the first.
        if self.partial.response_id.is_none() {
            if let Some(id) = v.get("id").and_then(Value::as_str) {
                if !id.is_empty() {
                    self.partial.response_id = Some(id.to_string());
                }
            }
        }
        if self.partial.response_model.is_none() {
            if let Some(m) = v.get("model").and_then(Value::as_str) {
                if !m.is_empty() && m != self.partial.model {
                    self.partial.response_model = Some(m.to_string());
                }
            }
        }

        // Usage typically arrives on a terminal chunk with `choices: []`.
        let chunk_usage = v.get("usage").filter(|u| !u.is_null());
        if let Some(usage) = chunk_usage {
            self.set_usage(usage);
        }

        let choice = v
            .get("choices")
            .and_then(Value::as_array)
            .and_then(|a| a.first());
        let Some(choice) = choice else {
            return events;
        };

        if let Some(reason) = choice.get("finish_reason").and_then(Value::as_str) {
            let (stop, err) = map_stop_reason(reason);
            self.final_stop = stop;
            self.final_error = err;
            self.has_finish_reason = true;
        }

        // Fallback: some providers report usage on the choice instead.
        if chunk_usage.is_none() {
            if let Some(usage) = choice.get("usage").filter(|u| !u.is_null()) {
                self.set_usage(usage);
            }
        }

        let Some(delta) = choice.get("delta") else {
            return events;
        };

        self.read_reasoning(delta, &mut events);

        if let Some(text) = delta.get("content").and_then(Value::as_str) {
            if !text.is_empty() {
                self.thinking_index = None;
                let index = self.ensure_text_block(&mut events);
                if let Some(ActiveBlock::Text(b)) = self.blocks.get_mut(index) {
                    b.text.push_str(text);
                }
                events.push(E::TextDelta {
                    content_index: index,
                    delta: text.to_string(),
                });
            }
        }

        if let Some(tool_calls) = delta.get("tool_calls").and_then(Value::as_array) {
            for tc in tool_calls {
                self.thinking_index = None;
                let index = self.ensure_tool_block(tc, &mut events);
                let mut delta_str = String::new();
                // Fill in id, name, and argument fragments as they appear.
                if let Some(ActiveBlock::ToolUse { call, args_buf }) = self.blocks.get_mut(index) {
                    if call.id.is_empty() {
                        if let Some(new_id) = tc.get("id").and_then(Value::as_str) {
                            if !new_id.is_empty() {
                                call.id = new_id.to_string();
                            }
                        }
                    }
                    if call.name.is_empty() {
                        if let Some(name) = tc.pointer("/function/name").and_then(Value::as_str) {
                            if !name.is_empty() {
                                call.name = name.to_string();
                            }
                        }
                    }
                    if let Some(args) = tc
                        .pointer("/function/arguments")
                        .and_then(Value::as_str)
                        .filter(|s| !s.is_empty())
                    {
                        delta_str = args.to_string();
                        // Keep the text only. `finish` parses it once to avoid
                        // quadratic reparsing on every delta.
                        args_buf.push_str(args);
                    }
                }
                if let Some(id) = tc
                    .get("id")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                {
                    self.tool_by_id.entry(id.to_string()).or_insert(index);
                }
                events.push(E::ToolcallDelta {
                    content_index: index,
                    delta: delta_str,
                });
            }
        }

        events
    }

    /// Finalize the stream, emit `*_end` for each block, and return the
    /// terminal `Done` or `Error` event.
    fn finish(mut self) -> Vec<AssistantMessageEvent> {
        let mut events: Vec<AssistantMessageEvent> = Vec::new();
        let mut content = Vec::with_capacity(self.blocks.len());

        for (index, block) in self.blocks.into_iter().enumerate() {
            match block {
                ActiveBlock::Text(b) => {
                    events.push(E::TextEnd {
                        content_index: index,
                        content: b.text.clone(),
                    });
                    content.push(AssistantContent::Text(b));
                }
                ActiveBlock::Thinking(b) => {
                    events.push(E::ThinkingEnd {
                        content_index: index,
                        content: b.thinking.clone(),
                    });
                    content.push(AssistantContent::Thinking(b));
                }
                ActiveBlock::ToolUse { mut call, args_buf } => {
                    call.arguments = if args_buf.trim().is_empty() {
                        json!({})
                    } else {
                        parse_json_with_repair::<Value>(&args_buf)
                            .unwrap_or_else(|_| parse_streaming_json(Some(&args_buf)))
                    };
                    events.push(E::ToolcallEnd {
                        content_index: index,
                        tool_call: call.clone(),
                    });
                    content.push(AssistantContent::ToolCall(call));
                }
            }
        }

        self.partial.content = content;
        self.partial.stop_reason = self.final_stop;
        if self.final_stop == StopReason::Error {
            self.partial.error_message = self
                .final_error
                .or_else(|| Some("The model stopped with an error".to_string()));
            events.push(E::Error {
                reason: StopReason::Error,
                error: self.partial,
            });
            return events;
        }
        // Treat a stream that ends without `finish_reason` as malformed.
        if !self.has_finish_reason {
            self.partial.stop_reason = StopReason::Error;
            self.partial.error_message = Some("stream ended without finish_reason".to_string());
            self.partial.failure = Some(Box::new(crate::types::ProviderFailure {
                class: crate::types::FailureClass::Transport,
                status: None,
                retry_after_ms: None,
            }));
            events.push(E::Error {
                reason: StopReason::Error,
                error: self.partial,
            });
            return events;
        }
        // The stream is done, so move the message out without a copy.
        events.push(E::Done {
            reason: self.final_stop,
            message: self.partial,
        });
        events
    }

    /// Build a terminal `Error` event from the partial built so far.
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
}

/// Map an OpenAI chat-completions `finish_reason` to a [`StopReason`] and
/// optional error message.
fn map_stop_reason(reason: &str) -> (StopReason, Option<String>) {
    match reason {
        "stop" | "end" => (StopReason::Stop, None),
        "length" => (StopReason::Length, None),
        "function_call" | "tool_calls" => (StopReason::ToolUse, None),
        "content_filter" => (
            StopReason::Error,
            Some("Provider finish_reason: content_filter".to_string()),
        ),
        "network_error" => (
            StopReason::Error,
            Some("Provider finish_reason: network_error".to_string()),
        ),
        other => (
            StopReason::Error,
            Some(format!("Provider finish_reason: {other}")),
        ),
    }
}

/// Map a raw byte stream of OpenAI chat-completions SSE onto
/// [`AssistantMessageEvent`]s. Generic over the byte/error types so it can be
/// driven by `reqwest` in production and by an in-memory stream in tests.
fn map_openai_sse<S, B, Err>(
    byte_stream: S,
    ctx: std::sync::Arc<RequestMetadata>,
) -> impl Stream<Item = AssistantMessageEvent> + Send
where
    S: Stream<Item = Result<B, Err>> + Send + 'static,
    B: AsRef<[u8]> + Send + 'static,
    Err: std::fmt::Display + Send + 'static,
{
    async_stream::stream! {
        let mut decoder = OpenAiSseDecoder::new(&ctx);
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
                    for event in decoder.finish() {
                        let terminal = event.is_terminal();
                        yield event;
                        if terminal { return; }
                    }
                    return;
                }
                let Ok(value) = serde_json::from_str::<Value>(&data) else { continue };
                // An error object terminates the stream immediately.
                if value.get("error").is_some_and(|e| !e.is_null()) {
                    let message = value
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .unwrap_or("provider error")
                        .to_string();
                    yield super::sse::with_failure(decoder.stream_error(message), super::sse::wire_failure(&value));
                    return;
                }
                for event in decoder.push_chunk(&value) {
                    yield event;
                }
            }
        }

        // Flush a trailing event with no terminating blank line.
        if let Some(data) = parse_sse_data(&framer.finish()) {
            if data == "[DONE]" {
                for event in decoder.finish() {
                    let terminal = event.is_terminal();
                    yield event;
                    if terminal { return; }
                }
                return;
            } else if let Ok(value) = serde_json::from_str::<Value>(&data) {
                if value.get("error").is_some_and(|e| !e.is_null()) {
                    let message = value
                        .pointer("/error/message")
                        .and_then(Value::as_str)
                        .unwrap_or("provider error")
                        .to_string();
                    yield super::sse::with_failure(decoder.stream_error(message), super::sse::wire_failure(&value));
                    return;
                }
                for event in decoder.push_chunk(&value) {
                    yield event;
                }
            }
        }

        // The byte stream ended without `[DONE]`: finalize from what we have.
        for event in decoder.finish() {
            let terminal = event.is_terminal();
            yield event;
            if terminal { return; }
        }
    }
}

#[cfg(test)]
fn build_openai_request_body(
    model: &Model,
    context: &Context,
    options: &StreamOptions,
    reasoning: Option<ThinkingLevel>,
) -> Value {
    build_openai_request_body_with_options(model, context, options, reasoning, Some("fixture1:"))
        .unwrap()
}

#[cfg(test)]
#[path = "openai_cache_tests.rs"]
mod openai_cache_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{Modality, ModelCompat, ModelCost, Usage, UserMessage};
    use futures::executor::block_on;

    fn drive(sse: &str) -> Vec<AssistantMessageEvent> {
        let bytes: Vec<Result<Vec<u8>, std::io::Error>> = vec![Ok(sse.as_bytes().to_vec())];
        let stream = futures::stream::iter(bytes);
        let ctx = RequestMetadata::new("endpoint", "fixture-api", "openai", "gpt-5.5");
        block_on(map_openai_sse(stream, ctx).collect())
    }

    /// One `data: {json}` SSE event.
    fn chunk(data: Value) -> String {
        format!("data: {data}\n\n")
    }

    fn done() -> String {
        "data: [DONE]\n\n".to_string()
    }

    #[test]
    fn maps_text_stream_and_usage() {
        let sse = chunk(json!({
            "id": "chatcmpl-1", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "role": "assistant", "content": "Hel" } }]
        })) + &chunk(json!({
            "id": "chatcmpl-1",
            "choices": [{ "index": 0, "delta": { "content": "lo" } }]
        })) + &chunk(json!({
            "id": "chatcmpl-1",
            "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
        })) + &chunk(json!({
            "id": "chatcmpl-1", "choices": [],
            "usage": { "prompt_tokens": 10, "completion_tokens": 5, "prompt_tokens_details": { "cached_tokens": 2 } }
        })) + &done();

        let events = drive(&sse);
        assert!(matches!(events.first(), Some(E::Start { .. })));
        let text: String = events
            .iter()
            .filter_map(|e| match e {
                E::TextDelta { delta, .. } => Some(delta.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "Hello");
        // A text_end carries the assembled content.
        assert!(events
            .iter()
            .any(|e| matches!(e, E::TextEnd { content, .. } if content == "Hello")));
        match events.last().expect("done") {
            E::Done { reason, message } => {
                assert_eq!(*reason, StopReason::Stop);
                assert_eq!(message.response_id.as_deref(), Some("chatcmpl-1"));
                assert_eq!(message.api, crate::types::api::OPENAI_COMPLETIONS);
                assert_eq!(
                    message.content,
                    vec![AssistantContent::Text(TextContent {
                        text: "Hello".to_string(),
                        text_signature: None,
                    })]
                );
                // input = prompt(10) - cache_read(2); total = 8 + 5 + 2.
                assert_eq!(
                    message.usage,
                    Usage {
                        input: 8,
                        output: 5,
                        cache_read: 2,
                        cache_write: 0,
                        cache_write1h: None,
                        total_tokens: 15,
                        cost: Default::default(),
                    }
                );
            }
            other => panic!("expected Done, got {other:?}"),
        }
    }

    #[test]
    fn maps_tool_call_stream() {
        let sse = chunk(json!({
            "id": "c", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "tool_calls": [{
                "index": 0, "id": "call_1", "type": "function",
                "function": { "name": "read", "arguments": "" }
            }] } }]
        })) + &chunk(json!({
            "choices": [{ "index": 0, "delta": { "tool_calls": [{
                "index": 0, "function": { "arguments": "{\"path\":" }
            }] } }]
        })) + &chunk(json!({
            "choices": [{ "index": 0, "delta": { "tool_calls": [{
                "index": 0, "function": { "arguments": "\"a.txt\"}" }
            }] } }]
        })) + &chunk(json!({
            "choices": [{ "index": 0, "delta": {}, "finish_reason": "tool_calls" }]
        })) + &done();

        let events = drive(&sse);
        // A toolcall_end carries the fully-parsed call.
        let end = events
            .iter()
            .find_map(|e| match e {
                E::ToolcallEnd { tool_call, .. } => Some(tool_call.clone()),
                _ => None,
            })
            .expect("toolcall_end");
        assert_eq!(end.id, "call_1");
        assert_eq!(end.name, "read");
        assert_eq!(end.arguments, json!({ "path": "a.txt" }));

        match events.last().expect("done") {
            E::Done { reason, message } => {
                assert_eq!(*reason, StopReason::ToolUse);
                assert_eq!(
                    message.content,
                    vec![AssistantContent::ToolCall(ToolCall {
                        id: "call_1".to_string(),
                        name: "read".to_string(),
                        arguments: json!({ "path": "a.txt" }),
                        thought_signature: None,
                    })]
                );
            }
            other => panic!("expected Done, got {other:?}"),
        }
    }

    #[test]
    fn maps_error_chunk() {
        let sse = chunk(json!({
            "id": "c", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "content": "hi" } }]
        })) + &chunk(
            json!({ "error": { "message": "rate limited", "type": "rate_limit_error" } }),
        );
        let events = drive(&sse);
        match events.last().expect("error") {
            E::Error { reason, error } => {
                assert_eq!(*reason, StopReason::Error);
                assert_eq!(error.error_message.as_deref(), Some("rate limited"));
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn handles_done_sentinel() {
        // `[DONE]` terminates the stream; data after it is ignored.
        let sse = chunk(json!({
            "id": "c", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "content": "hi" }, "finish_reason": "stop" }]
        })) + &done()
            + &chunk(json!({ "choices": [{ "index": 0, "delta": { "content": "ignored" } }] }));
        let events = drive(&sse);
        assert!(matches!(events.last(), Some(E::Done { .. })));
        let text: String = events
            .iter()
            .filter_map(|e| match e {
                E::TextDelta { delta, .. } => Some(delta.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(text, "hi");
    }

    #[test]
    fn stream_without_finish_reason_is_error() {
        // No finish_reason and no `[DONE]`: the byte stream just ends.
        let sse = chunk(json!({
            "id": "c", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "content": "partial" } }]
        }));
        let events = drive(&sse);
        match events.last().expect("error") {
            E::Error { reason, error } => {
                assert_eq!(*reason, StopReason::Error);
                assert!(error
                    .error_message
                    .as_deref()
                    .is_some_and(|m| m.contains("finish_reason")));
            }
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn maps_content_filter_finish_to_error() {
        let sse = chunk(json!({
            "id": "c", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "content": "x" }, "finish_reason": "content_filter" }]
        })) + &done();
        let events = drive(&sse);
        match events.last().expect("error") {
            E::Error { reason, .. } => assert_eq!(*reason, StopReason::Error),
            other => panic!("expected Error, got {other:?}"),
        }
    }

    #[test]
    fn split_across_chunks_still_parses() {
        let sse = chunk(json!({
            "id": "c", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "content": "hi" } }]
        })) + &chunk(json!({
            "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
        })) + &done();
        // Split into small chunks to exercise cross-chunk buffering.
        let chunks: Vec<Result<Vec<u8>, std::io::Error>> =
            sse.as_bytes().chunks(5).map(|c| Ok(c.to_vec())).collect();
        let ctx = RequestMetadata::new("endpoint", "fixture-api", "openai", "gpt-5.5");
        let events =
            block_on(map_openai_sse(futures::stream::iter(chunks), ctx).collect::<Vec<_>>());
        match events.last().expect("done") {
            E::Done { message, .. } => assert_eq!(
                message.content,
                vec![AssistantContent::Text(TextContent {
                    text: "hi".to_string(),
                    text_signature: None,
                })]
            ),
            other => panic!("expected Done, got {other:?}"),
        }
    }

    /// A network chunk can end inside a multi-byte character. The decoder must
    /// join the bytes, not replace each half with U+FFFD.
    #[test]
    fn multibyte_text_split_across_chunks_stays_exact() {
        let text = "café ☕ 日本語 🦀";
        // Raw UTF-8 in the JSON, as providers send it (serde_json does not
        // escape non-ASCII characters).
        let sse = chunk(json!({
            "id": "c", "model": "gpt-5.5",
            "choices": [{ "index": 0, "delta": { "content": text } }]
        })) + &chunk(json!({
            "choices": [{ "index": 0, "delta": {}, "finish_reason": "stop" }]
        })) + &done();
        for size in 1..=5 {
            let chunks: Vec<Result<Vec<u8>, std::io::Error>> = sse
                .as_bytes()
                .chunks(size)
                .map(|c| Ok(c.to_vec()))
                .collect();
            let ctx = RequestMetadata::new("endpoint", "fixture-api", "openai", "gpt-5.5");
            let events =
                block_on(map_openai_sse(futures::stream::iter(chunks), ctx).collect::<Vec<_>>());
            match events.last().expect("done") {
                E::Done { message, .. } => assert_eq!(
                    message.content,
                    vec![AssistantContent::Text(TextContent {
                        text: text.to_string(),
                        text_signature: None,
                    })],
                    "chunk size {size}"
                ),
                other => panic!("expected Done, got {other:?}"),
            }
        }
    }

    // --- request building tests ---

    fn test_model(compat: Option<ModelCompat>) -> Model {
        Model {
            id: "gpt-5.5".to_string(),
            name: "gpt-5.5".to_string(),
            api: crate::types::api::OPENAI_COMPLETIONS.to_string(),
            provider: "openai".to_string(),
            base_url: "http://127.0.0.1:1234".to_string(),
            reasoning: true,
            thinking_level_map: None,
            input: vec![Modality::Text],
            cost: ModelCost::default(),
            context_window: 200000,
            max_tokens: 8192,
            headers: None,
            compat,
        }
    }

    fn single_user_context() -> Context {
        Context {
            messages: vec![Message::User(UserMessage {
                content: UserContent::Text("hi".to_string()),
                timestamp: 0,
            })],
            ..Default::default()
        }
    }

    #[test]
    fn builds_request_with_roles_tools_and_reasoning() {
        let model = test_model(Some(ModelCompat {
            supports_developer_role: Some(true),
            supports_reasoning_effort: Some(true),
            max_tokens_field: Some(MaxTokensField::MaxCompletionTokens),
            ..Default::default()
        }));
        let context = Context {
            system_prompt: Some("be helpful".to_string()),
            messages: vec![
                Message::User(UserMessage {
                    content: UserContent::Text("read a.txt".to_string()),
                    timestamp: 0,
                }),
                Message::Assistant(AssistantMessage {
                    content: vec![AssistantContent::ToolCall(ToolCall {
                        id: "tc1".to_string(),
                        name: "read".to_string(),
                        arguments: json!({ "path": "a.txt" }),
                        thought_signature: None,
                    })],
                    stop_reason: StopReason::ToolUse,
                    ..Default::default()
                }),
                Message::ToolResult(ToolResultMessage {
                    tool_call_id: "tc1".to_string(),
                    tool_name: "read".to_string(),
                    content: vec![InputContent::Text(TextContent {
                        text: "file body".to_string(),
                        text_signature: None,
                    })],
                    details: None,
                    is_error: false,
                    timestamp: 0,
                }),
            ],
            tools: Some(vec![Tool {
                name: "read".to_string(),
                description: "reads a file".to_string(),
                parameters: json!({ "type": "object" }),
            }]),
        };

        let body = build_openai_request_body(
            &model,
            &context,
            &StreamOptions::default(),
            Some(ThinkingLevel::High),
        );

        assert_eq!(body["model"], "gpt-5.5");
        assert_eq!(body["stream"], true);
        assert_eq!(body["stream_options"]["include_usage"], true);

        let msgs = body["messages"].as_array().expect("messages array");
        // System prompt rides the developer role (compat enables it).
        assert_eq!(msgs[0]["role"], "developer");
        assert_eq!(msgs[0]["content"], "be helpful");
        assert_eq!(msgs[1]["role"], "user");
        // Assistant turn carries a function tool_call with stringified arguments.
        assert_eq!(msgs[2]["role"], "assistant");
        assert_eq!(msgs[2]["tool_calls"][0]["id"], "tc1");
        assert_eq!(msgs[2]["tool_calls"][0]["type"], "function");
        assert_eq!(msgs[2]["tool_calls"][0]["function"]["name"], "read");
        assert_eq!(
            msgs[2]["tool_calls"][0]["function"]["arguments"],
            "{\"path\":\"a.txt\"}"
        );
        // Tool result becomes a `role: "tool"` message.
        assert_eq!(msgs[3]["role"], "tool");
        assert_eq!(msgs[3]["tool_call_id"], "tc1");
        assert_eq!(msgs[3]["content"], "file body");

        // Tools array.
        assert_eq!(body["tools"][0]["type"], "function");
        assert_eq!(body["tools"][0]["function"]["name"], "read");
        assert_eq!(body["tools"][0]["function"]["parameters"]["type"], "object");

        // Token cap uses the max_completion_tokens field.
        assert_eq!(body["max_completion_tokens"], 8192);
        assert!(body.get("max_tokens").is_none());

        // Reasoning effort is present (High -> "high").
        assert_eq!(body["reasoning_effort"], "high");
    }

    #[test]
    fn uses_max_tokens_field_and_omits_reasoning_when_unsupported() {
        // No compat -> legacy max_tokens, no reasoning_effort even when requested.
        let model = test_model(None);
        let body = build_openai_request_body(
            &model,
            &single_user_context(),
            &StreamOptions::default(),
            Some(ThinkingLevel::High),
        );
        assert_eq!(body["max_tokens"], 8192);
        assert!(body.get("max_completion_tokens").is_none());
        assert!(body.get("reasoning_effort").is_none());
        // No tools provided.
        assert!(body.get("tools").is_none());
        // Default system role when developer support is not declared.
        // (No system prompt here, so just confirm the single user message.)
        assert_eq!(body["messages"][0]["role"], "user");
    }

    #[test]
    fn temperature_dropped_when_reasoning_set() {
        let model = test_model(Some(ModelCompat {
            supports_reasoning_effort: Some(true),
            ..Default::default()
        }));
        let options = StreamOptions {
            temperature: Some(0.5),
            ..Default::default()
        };
        // With reasoning: temperature must be dropped.
        let with = build_openai_request_body(
            &model,
            &single_user_context(),
            &options,
            Some(ThinkingLevel::Low),
        );
        assert!(with.get("temperature").is_none());
        assert_eq!(with["reasoning_effort"], "low");
        // Without reasoning: temperature passes through.
        let without = build_openai_request_body(&model, &single_user_context(), &options, None);
        assert_eq!(without["temperature"], 0.5);
    }

    #[test]
    fn xhigh_reasoning_maps_to_high() {
        let model = test_model(Some(ModelCompat {
            supports_reasoning_effort: Some(true),
            ..Default::default()
        }));
        let body = build_openai_request_body(
            &model,
            &single_user_context(),
            &StreamOptions::default(),
            Some(ThinkingLevel::Xhigh),
        );
        assert_eq!(body["reasoning_effort"], "high");
    }
}
