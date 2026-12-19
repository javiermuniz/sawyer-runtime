//! The Responses event mapper, shared by the HTTP and WebSocket transports.
//!
//! A transport decodes its frames to JSON events and gives each one to
//! [`Mapper::event`]. The mapper holds tool calls until `response.completed`,
//! so a response that ends early executes no tool.

use crate::event::AssistantMessageEvent as E;
use crate::types::*;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};

/// Project visible content only. Opaque reasoning stays in replay metadata.
pub(super) fn project<'a>(
    items: impl IntoIterator<Item = &'a Value>,
) -> Result<Vec<AssistantContent>, String> {
    let mut content = Vec::new();
    let mut call_ids = BTreeSet::new();
    for item in items {
        if item["type"] == "function_call"
            && item["status"]
                .as_str()
                .is_some_and(|s| matches!(s, "incomplete" | "in_progress" | "failed"))
        {
            return Err("Responses output item is not complete".into());
        }
        match item["type"].as_str() {
            Some("message") => {
                if let Some(parts) = item["content"].as_array() {
                    for part in parts {
                        let field = match part["type"].as_str() {
                            Some("output_text") => "text",
                            Some("refusal") => "refusal",
                            _ => {
                                return Err("Responses message has unsupported content type".into())
                            }
                        };
                        if let Some(text) = part[field].as_str() {
                            content.push(AssistantContent::Text(TextContent {
                                text: text.into(),
                                ..Default::default()
                            }));
                        }
                    }
                }
            }
            Some("reasoning") => {
                if let Some(parts) = item["summary"].as_array() {
                    for part in parts {
                        if let Some(text) = part["text"].as_str() {
                            content.push(AssistantContent::Thinking(ThinkingContent {
                                thinking: text.into(),
                                ..Default::default()
                            }));
                        }
                    }
                }
            }
            Some("function_call") => {
                let arguments: Value = serde_json::from_str(
                    item["arguments"].as_str().unwrap_or(""),
                )
                .map_err(|_| "Responses function arguments are not valid JSON".to_owned())?;
                if !arguments.is_object() {
                    return Err("Responses function arguments must be an object".into());
                }
                let id = item["call_id"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or("Responses function call has no call_id")?;
                if !call_ids.insert(id) {
                    return Err("Responses function call has duplicate call_id".into());
                }
                let name = item["name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or("Responses function call has no name")?;
                content.push(AssistantContent::ToolCall(ToolCall {
                    id: id.into(),
                    name: name.into(),
                    arguments,
                    thought_signature: None,
                }));
            }
            _ => return Err("Responses output has unsupported item type".into()),
        }
    }
    Ok(content)
}

/// Append `delta` to a JSON string in place. A value that is not a string
/// becomes `delta`. A copy of all the text per delta costs the square of its
/// length.
fn append_text(value: &mut Value, delta: &str) {
    match value {
        Value::String(text) => text.push_str(delta),
        other => *other = Value::String(delta.to_owned()),
    }
}

pub(super) struct Mapper {
    message: AssistantMessage,
    items: BTreeMap<usize, Value>,
    completed: BTreeSet<usize>,
    endpoint: String,
}
impl Mapper {
    /// `endpoint` is the HTTP endpoint for both transports. The replay
    /// metadata records it, so a later request on the other transport can
    /// replay the native items.
    pub(super) fn new(provider: String, model: String, endpoint: String) -> Self {
        Self {
            message: AssistantMessage {
                api: api::OPENAI_RESPONSES.into(),
                provider,
                model,
                ..Default::default()
            },
            items: BTreeMap::new(),
            completed: BTreeSet::new(),
            endpoint,
        }
    }
    pub(super) fn start(&self) -> E {
        E::Start {
            partial: self.message.clone(),
        }
    }

    pub(super) fn error(&mut self, message: String, class: FailureClass) -> E {
        self.message
            .content
            .retain(|c| !matches!(c, AssistantContent::ToolCall(_)));
        self.message.responses_replay = None;
        self.message.stop_reason = StopReason::Error;
        self.message.error_message = Some(message);
        self.message.failure = Some(Box::new(ProviderFailure {
            class,
            status: None,
            retry_after_ms: None,
        }));
        E::Error {
            reason: StopReason::Error,
            error: self.message.clone(),
        }
    }
    fn identity(&mut self, response: &Value) {
        if let Some(id) = response["id"].as_str() {
            self.message.response_id = Some(id.into());
        }
        if let Some(model) = response["model"]
            .as_str()
            .filter(|m| *m != self.message.model)
        {
            self.message.response_model = Some(model.into());
        }
        if let Some(u) = response.get("usage") {
            let input = u["input_tokens"].as_u64().unwrap_or(0);
            let read = u["input_tokens_details"]["cached_tokens"]
                .as_u64()
                .unwrap_or(0);
            let write = u["input_tokens_details"]["cache_write_tokens"]
                .as_u64()
                .or_else(|| u["cache_creation_input_tokens"].as_u64())
                .unwrap_or(0);
            self.message.usage.input = input.saturating_sub(read).saturating_sub(write);
            self.message.usage.cache_read = read;
            self.message.usage.cache_write = write;
            self.message.usage.output = u["output_tokens"].as_u64().unwrap_or(0);
            self.message.usage.total_tokens = u["total_tokens"]
                .as_u64()
                .unwrap_or(input.saturating_add(self.message.usage.output));
        }
    }
    pub(super) fn event(&mut self, event: Value) -> Vec<E> {
        let kind = event["type"].as_str().unwrap_or("");
        match kind {
            "response.created" | "response.in_progress" => self.identity(&event["response"]),
            "response.output_item.added" | "response.output_item.done" => {
                if let Some(index) = event["output_index"].as_u64() {
                    self.items.insert(index as usize, event["item"].clone());
                    if kind == "response.output_item.done" {
                        self.completed.insert(index as usize);
                    }
                }
            }
            "response.output_text.delta"
            | "response.refusal.delta"
            | "response.reasoning_summary_text.delta"
            | "response.function_call_arguments.delta" => {
                let index = event["output_index"].as_u64().unwrap_or(0) as usize;
                if let Some(item) = self.items.get_mut(&index) {
                    let delta = event["delta"].as_str().unwrap_or("");
                    if kind == "response.function_call_arguments.delta" {
                        append_text(&mut item["arguments"], delta);
                        // A call stays out of the published content until the
                        // response completes, and the items before it did not
                        // change. So this delta has nothing to publish.
                        return Vec::new();
                    } else {
                        let (field, index_field, part_type) =
                            if kind == "response.output_text.delta" {
                                ("content", "content_index", "output_text")
                            } else if kind == "response.refusal.delta" {
                                ("content", "content_index", "refusal")
                            } else {
                                ("summary", "summary_index", "summary_text")
                            };
                        let part_index = event[index_field].as_u64().unwrap_or(0) as usize;
                        // Reject unreasonable indices rather than allocating from untrusted input.
                        if part_index > 4096 {
                            return vec![self.error(
                                "Responses content index exceeds limit".into(),
                                FailureClass::Permanent,
                            )];
                        }
                        let mut parts = match item[field].take() {
                            Value::Array(parts) => parts,
                            _ => Vec::new(),
                        };
                        while parts.len() <= part_index {
                            parts.push(json!({"type":part_type,"text":""}));
                        }
                        let text_field = if part_type == "refusal" {
                            "refusal"
                        } else {
                            "text"
                        };
                        append_text(&mut parts[part_index][text_field], delta);
                        item[field] = Value::Array(parts);
                    }
                }
            }
            "response.completed" => {
                let response = &event["response"];
                self.identity(response);
                if response["status"]
                    .as_str()
                    .is_some_and(|s| s != "completed")
                {
                    return vec![self.error(
                        "Responses completion has unsuccessful status".into(),
                        FailureClass::Permanent,
                    )];
                }
                if !response["output"].is_array() && self.completed.len() != self.items.len() {
                    return vec![self.error(
                        "Responses completion omitted unfinished output items".into(),
                        FailureClass::Permanent,
                    )];
                }
                let items = response["output"]
                    .as_array()
                    .cloned()
                    .unwrap_or_else(|| self.items.values().cloned().collect());
                let content = match project(&items) {
                    Ok(c) => c,
                    Err(e) => return vec![self.error(e, FailureClass::Permanent)],
                };
                let mut events = match self.publish(content) {
                    Ok(events) => events,
                    Err(error) => return vec![self.error(error, FailureClass::Permanent)],
                };
                self.message.stop_reason = if self
                    .message
                    .content
                    .iter()
                    .any(|c| matches!(c, AssistantContent::ToolCall(_)))
                {
                    StopReason::ToolUse
                } else {
                    StopReason::Stop
                };
                for (content_index, content) in self.message.content.iter().enumerate() {
                    events.push(match content {
                        AssistantContent::Text(t) => E::TextEnd {
                            content_index,
                            content: t.text.clone(),
                        },
                        AssistantContent::Thinking(t) => E::ThinkingEnd {
                            content_index,
                            content: t.thinking.clone(),
                        },
                        AssistantContent::ToolCall(t) => E::ToolcallEnd {
                            content_index,
                            tool_call: t.clone(),
                        },
                    });
                }
                // Replay duplicates visible text intentionally for lossless native round trips.
                // Attach it only to Done, not to incremental partial messages.
                self.message.responses_replay = Some(Box::new(ResponsesReplay {
                    version: 1,
                    endpoint: self.endpoint.clone(),
                    items,
                }));
                // The stream is done, so the message moves out with no copy.
                events.push(E::Done {
                    reason: self.message.stop_reason,
                    message: std::mem::take(&mut self.message),
                });
                return events;
            }
            "response.incomplete" | "response.failed" | "error" => {
                self.identity(&event["response"]);
                let error = event.get("response").unwrap_or(&event);
                let class = if kind == "response.incomplete"
                    && error
                        .pointer("/incomplete_details/reason")
                        .and_then(Value::as_str)
                        == Some("max_output_tokens")
                {
                    FailureClass::OutputLimit
                } else if kind == "error" && error.get("error").is_none() {
                    crate::sse::wire_failure(&json!({"error":error}))
                } else {
                    crate::sse::wire_failure(error)
                };
                // Do not include the output array, which can contain opaque reasoning.
                let detail = error
                    .pointer("/error/message")
                    .or_else(|| error.get("message"))
                    .or_else(|| error.pointer("/incomplete_details/reason"))
                    .and_then(Value::as_str)
                    .unwrap_or("unsuccessful response");
                return vec![self.error(format!("{kind}: {detail}"), class)];
            }
            _ => return Vec::new(),
        }
        // Publish the contiguous visible prefix, including its first unfinished item.
        // That item can still add blocks, so later items must wait.
        // A tool blocks publication until successful response completion.
        let mut visible = Vec::new();
        for (expected, (index, item)) in self.items.iter().enumerate() {
            if *index != expected || item["type"] == "function_call" {
                break;
            }
            visible.push(item);
            if !self.completed.contains(index) {
                break;
            }
        }
        match project(visible).and_then(|content| self.publish(content)) {
            Ok(events) => events,
            Err(error) => vec![self.error(error, FailureClass::Permanent)],
        }
    }
    fn publish(&mut self, content: Vec<AssistantContent>) -> Result<Vec<E>, String> {
        for (index, before) in self.message.content.iter().enumerate() {
            let unchanged = match (before, content.get(index)) {
                (AssistantContent::Text(a), Some(AssistantContent::Text(b))) => {
                    b.text.starts_with(&a.text)
                }
                (AssistantContent::Thinking(a), Some(AssistantContent::Thinking(b))) => {
                    b.thinking.starts_with(&a.thinking)
                }
                _ => false,
            };
            if !unchanged {
                return Err("Responses output changed published content".into());
            }
        }
        let old = std::mem::replace(&mut self.message.content, content);
        let mut events = Vec::new();
        for (content_index, block) in self.message.content.iter().enumerate() {
            match block {
                AssistantContent::Text(t) => {
                    let before = match old.get(content_index) {
                        Some(AssistantContent::Text(t)) => Some(t.text.as_str()),
                        _ => None,
                    };
                    if before.is_none() {
                        events.push(E::TextStart { content_index });
                    }
                    let delta = t.text.strip_prefix(before.unwrap_or("")).unwrap_or(&t.text);
                    if !delta.is_empty() {
                        events.push(E::TextDelta {
                            content_index,
                            delta: delta.into(),
                        });
                    }
                }
                AssistantContent::Thinking(t) => {
                    let before = match old.get(content_index) {
                        Some(AssistantContent::Thinking(t)) => Some(t.thinking.as_str()),
                        _ => None,
                    };
                    if before.is_none() {
                        events.push(E::ThinkingStart { content_index });
                    }
                    let delta = t
                        .thinking
                        .strip_prefix(before.unwrap_or(""))
                        .unwrap_or(&t.thinking);
                    if !delta.is_empty() {
                        events.push(E::ThinkingDelta {
                            content_index,
                            delta: delta.into(),
                        });
                    }
                }
                AssistantContent::ToolCall(call) => {
                    // A call is published one time, complete. Do not start it again.
                    if !matches!(old.get(content_index), Some(AssistantContent::ToolCall(_))) {
                        events.push(E::ToolcallStart {
                            content_index,
                            id: call.id.clone(),
                            name: call.name.clone(),
                        });
                    }
                }
            }
        }
        Ok(events)
    }
}
