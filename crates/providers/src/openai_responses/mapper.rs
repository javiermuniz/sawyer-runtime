//! The Responses event mapper, shared by the HTTP and WebSocket transports.
//!
//! A transport decodes its frames to JSON events and gives each one to
//! [`Mapper::event`]. The mapper holds tool calls until `response.completed`,
//! so a response that ends early executes no tool.

use crate::event::AssistantMessageEvent as E;
use crate::sse::RequestMetadata;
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
        if item["type"] != "function_call" {
            project_parts(item, 0, |_, block| content.push(block))?;
            continue;
        }
        if item["status"]
            .as_str()
            .is_some_and(|s| matches!(s, "incomplete" | "in_progress" | "failed"))
        {
            return Err("Responses output item is not complete".into());
        }
        let arguments: Value = serde_json::from_str(item["arguments"].as_str().unwrap_or(""))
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
    Ok(content)
}

fn project_parts(
    item: &Value,
    first: usize,
    mut push: impl FnMut(usize, AssistantContent),
) -> Result<(), String> {
    let field = match item["type"].as_str() {
        Some("message") => "content",
        Some("reasoning") => "summary",
        _ => return Err("Responses output has unsupported item type".into()),
    };
    if let Some(parts) = item[field].as_array() {
        for (index, part) in parts.iter().enumerate().skip(first) {
            if field == "summary" {
                if let Some(text) = part["text"].as_str() {
                    push(
                        index,
                        AssistantContent::Thinking(ThinkingContent {
                            thinking: text.into(),
                            ..Default::default()
                        }),
                    );
                }
            } else {
                let key = match part["type"].as_str() {
                    Some("output_text") => "text",
                    Some("refusal") => "refusal",
                    _ => return Err("Responses message has unsupported content type".into()),
                };
                if let Some(text) = part[key].as_str() {
                    push(
                        index,
                        AssistantContent::Text(TextContent {
                            text: text.into(),
                            ..Default::default()
                        }),
                    );
                }
            }
        }
    }
    Ok(())
}

// IndexMut allocates a key even when the field already exists.
fn append_text(value: &mut Value, key: &str, delta: &str) -> Result<(), String> {
    if let Some(Value::String(text)) = value.get_mut(key) {
        text.push_str(delta);
    } else if value.is_object() || value.is_null() {
        value[key] = Value::String(delta.to_owned());
    } else {
        return Err("Responses delta target is not an object".into());
    }
    Ok(())
}

enum Part {
    Text,
    Refusal,
    Summary,
}

pub(super) struct Mapper<'a> {
    metadata: &'a RequestMetadata,
    message: AssistantMessage,
    items: BTreeMap<usize, Value>,
    completed: BTreeSet<usize>,
    // The contiguous prefix includes at most one unfinished item and no calls.
    visible: usize,
    // One sorted (output, part) pair per published block. Parts without text
    // have no block, so the native part index is not a content index.
    positions: Vec<(usize, usize)>,
}
impl<'a> Mapper<'a> {
    pub(super) fn new(metadata: &'a RequestMetadata) -> Self {
        Self {
            metadata,
            message: AssistantMessage::default(),
            items: BTreeMap::new(),
            completed: BTreeSet::new(),
            visible: 0,
            positions: Vec::new(),
        }
    }
    fn labeled(&self, message: AssistantMessage) -> AssistantMessage {
        AssistantMessage {
            api: self.metadata.api.clone(),
            provider: self.metadata.provider.clone(),
            model: self.metadata.model.clone(),
            ..message
        }
    }
    pub(super) fn start(&self) -> E {
        E::Start {
            partial: self.labeled(self.message.clone()),
        }
    }

    pub(super) fn error(&mut self, message: String, class: FailureClass) -> E {
        let mut error = std::mem::take(&mut self.message);
        error
            .content
            .retain(|c| !matches!(c, AssistantContent::ToolCall(_)));
        error.responses_replay = None;
        error.stop_reason = StopReason::Error;
        error.error_message = Some(message);
        error.failure = Some(Box::new(ProviderFailure {
            class,
            status: None,
            retry_after_ms: None,
        }));
        E::Error {
            reason: StopReason::Error,
            error: self.labeled(error),
        }
    }
    fn identity(&mut self, response: &Value) {
        if let Some(id) = response["id"].as_str() {
            self.message.response_id = Some(id.into());
        }
        if let Some(model) = response["model"]
            .as_str()
            .filter(|m| *m != self.metadata.model)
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
    pub(super) fn event(&mut self, mut event: Value) -> Vec<E> {
        let kind = event["type"].as_str().unwrap_or("");
        let result = match kind {
            "response.created" | "response.in_progress" => {
                self.identity(&event["response"]);
                return Vec::new();
            }
            "response.output_item.added" | "response.output_item.done" => {
                let Some(index) = event["output_index"].as_u64() else {
                    return Vec::new();
                };
                let index = index as usize;
                if kind == "response.output_item.done" {
                    self.completed.insert(index);
                }
                self.items.insert(index, event["item"].take());
                self.refresh(index, 0)
            }
            "response.function_call_arguments.delta" => {
                let index = event["output_index"].as_u64().unwrap_or(0) as usize;
                let Some(item) = self.items.get_mut(&index) else {
                    return Vec::new();
                };
                append_text(item, "arguments", event["delta"].as_str().unwrap_or(""))
                    .map(|()| Vec::new())
            }
            "response.output_text.delta" => self.delta(event, Part::Text),
            "response.refusal.delta" => self.delta(event, Part::Refusal),
            "response.reasoning_summary_text.delta" => self.delta(event, Part::Summary),
            "response.completed" => self.complete(&mut event["response"]),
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
        };
        result.unwrap_or_else(|error| vec![self.error(error, FailureClass::Permanent)])
    }

    fn delta(&mut self, mut event: Value, kind: Part) -> Result<Vec<E>, String> {
        let (field, index_field, part_type, key) = match kind {
            Part::Text => ("content", "content_index", "output_text", "text"),
            Part::Refusal => ("content", "content_index", "refusal", "refusal"),
            Part::Summary => ("summary", "summary_index", "summary_text", "text"),
        };
        let index = event["output_index"].as_u64().unwrap_or(0) as usize;
        let Some(item) = self.items.get_mut(&index) else {
            return Ok(Vec::new());
        };
        let part = event[index_field].as_u64().unwrap_or(0) as usize;
        if part > 4096 {
            return Err("Responses content index exceeds limit".into());
        }
        let delta = match event.get_mut("delta").map(Value::take) {
            Some(Value::String(text)) => text,
            _ => String::new(),
        };
        let visible = index < self.visible
            && match kind {
                Part::Summary => item["type"] == "reasoning",
                Part::Text | Part::Refusal => item["type"] == "message",
            };
        if !item[field].is_array() && (item.is_object() || item.is_null()) {
            item[field] = Value::Array(Vec::new());
        }
        let parts = item
            .get_mut(field)
            .and_then(Value::as_array_mut)
            .ok_or("Responses delta target is not an object")?;
        let first = part.min(parts.len());
        while parts.len() <= part {
            parts.push(json!({"type":part_type,"text":""}));
        }
        append_text(&mut parts[part], key, &delta)?;
        if !visible || (field == "content" && parts[part]["type"] != part_type) {
            return Ok(Vec::new());
        }
        match self.positions.binary_search(&(index, part)) {
            Ok(content_index) => self.append(content_index, delta),
            // A new part can also introduce empty blocks before it.
            Err(_) => self.refresh(index, first),
        }
    }

    // Both the replay string and the published block grow by the same suffix.
    // No earlier byte or block can change on this path.
    fn append(&mut self, content_index: usize, delta: String) -> Result<Vec<E>, String> {
        if delta.is_empty() {
            return Ok(Vec::new());
        }
        match &mut self.message.content[content_index] {
            AssistantContent::Text(t) => {
                t.text.push_str(&delta);
                Ok(vec![E::TextDelta {
                    content_index,
                    delta,
                }])
            }
            AssistantContent::Thinking(t) => {
                t.thinking.push_str(&delta);
                Ok(vec![E::ThinkingDelta {
                    content_index,
                    delta,
                }])
            }
            AssistantContent::ToolCall(_) => Ok(Vec::new()),
            _ => Err("unsupported assistant content variant".into()),
        }
    }

    // Only structural changes can replace a published prefix. Reconcile from
    // the first affected part through any items that just became visible.
    fn refresh(&mut self, index: usize, part: usize) -> Result<Vec<E>, String> {
        if index > self.visible || (index > 0 && !self.completed.contains(&(index - 1))) {
            return Ok(Vec::new());
        }
        let start = self.positions.partition_point(|&pos| pos < (index, part));
        self.positions.truncate(start);
        self.visible = index;
        let mut content = Vec::new();
        for (&output, item) in self.items.range(index..) {
            if output != self.visible || item["type"] == "function_call" {
                break;
            }
            let first = if output == index { part } else { 0 };
            project_parts(item, first, |part, block| {
                self.positions.push((output, part));
                content.push(block);
            })?;
            self.visible += 1;
            if !self.completed.contains(&output) {
                break;
            }
        }
        self.publish(start, content)
    }

    fn complete(&mut self, response: &mut Value) -> Result<Vec<E>, String> {
        self.identity(response);
        if response["status"]
            .as_str()
            .is_some_and(|s| s != "completed")
        {
            return Err("Responses completion has unsuccessful status".into());
        }
        let items = match response.get_mut("output").map(Value::take) {
            Some(Value::Array(items)) => items,
            _ if self.completed.len() == self.items.len() => {
                std::mem::take(&mut self.items).into_values().collect()
            }
            _ => return Err("Responses completion omitted unfinished output items".into()),
        };
        let mut events = self.publish(0, project(&items)?)?;
        let mut message = std::mem::take(&mut self.message);
        message.stop_reason = StopReason::Stop;
        for (content_index, content) in message.content.iter().enumerate() {
            events.push(match content {
                AssistantContent::Text(t) => E::TextEnd {
                    content_index,
                    content: t.text.clone(),
                },
                AssistantContent::Thinking(t) => E::ThinkingEnd {
                    content_index,
                    content: t.thinking.clone(),
                },
                AssistantContent::ToolCall(t) => {
                    message.stop_reason = StopReason::ToolUse;
                    E::ToolcallEnd {
                        content_index,
                        tool_call: t.clone(),
                    }
                }
                _ => return Err("unsupported assistant content variant".into()),
            });
        }
        // Attach replay only to Done, not to incremental partial messages.
        message.responses_replay = Some(Box::new(ResponsesReplay {
            version: 1,
            endpoint: self.metadata.endpoint.clone(),
            items,
        }));
        events.push(E::Done {
            reason: message.stop_reason,
            message: self.labeled(message),
        });
        Ok(events)
    }

    fn publish(&mut self, start: usize, content: Vec<AssistantContent>) -> Result<Vec<E>, String> {
        const CHANGED: &str = "Responses output changed published content";
        let old = &self.message.content[start..];
        if content.len() < old.len() {
            return Err(CHANGED.into());
        }
        let mut events = Vec::new();
        for (offset, block) in content.iter().enumerate() {
            let content_index = start + offset;
            match (old.get(offset), block) {
                (before, AssistantContent::Text(t)) => {
                    let delta = match before {
                        Some(AssistantContent::Text(a)) => {
                            t.text.strip_prefix(&a.text).ok_or(CHANGED)?
                        }
                        None => {
                            events.push(E::TextStart { content_index });
                            &t.text
                        }
                        _ => return Err(CHANGED.into()),
                    };
                    if !delta.is_empty() {
                        events.push(E::TextDelta {
                            content_index,
                            delta: delta.into(),
                        });
                    }
                }
                (before, AssistantContent::Thinking(t)) => {
                    let delta = match before {
                        Some(AssistantContent::Thinking(a)) => {
                            t.thinking.strip_prefix(&a.thinking).ok_or(CHANGED)?
                        }
                        None => {
                            events.push(E::ThinkingStart { content_index });
                            &t.thinking
                        }
                        _ => return Err(CHANGED.into()),
                    };
                    if !delta.is_empty() {
                        events.push(E::ThinkingDelta {
                            content_index,
                            delta: delta.into(),
                        });
                    }
                }
                (None, AssistantContent::ToolCall(call)) => events.push(E::ToolcallStart {
                    content_index,
                    id: call.id.clone(),
                    name: call.name.clone(),
                }),
                _ => return Err(CHANGED.into()),
            }
        }
        if start == 0 {
            self.message.content = content;
        } else {
            self.message.content.truncate(start);
            self.message.content.extend(content);
        }
        Ok(events)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn thousands_of_deltas_grow_one_buffer_geometrically() {
        let metadata = RequestMetadata::new("endpoint", api::OPENAI_RESPONSES, "p", "m");
        let mut mapper = Mapper::new(&metadata);
        mapper.event(json!({"type":"response.output_item.done","output_index":0,
            "item":{"type":"reasoning","summary":[{"text":"x".repeat(65536)}]}}));
        mapper.event(json!({"type":"response.output_item.added","output_index":1,
            "item":{"type":"message","content":[{"type":"output_text","text":""}]}}));
        let AssistantContent::Thinking(prefix) = &mapper.message.content[0] else {
            panic!("thinking")
        };
        let prefix_buffer = prefix.thinking.as_ptr();
        let mut capacity = 0;
        let mut growths = 0;
        for _ in 0..4096 {
            let events = mapper
                .event(json!({"type":"response.output_text.delta","output_index":1,"delta":"é"}));
            assert!(
                matches!(&events[..], [E::TextDelta { content_index: 1, delta }] if delta == "é")
            );
            let [AssistantContent::Thinking(prefix), AssistantContent::Text(block)] =
                &mapper.message.content[..]
            else {
                panic!("visible blocks")
            };
            assert_eq!(prefix.thinking.as_ptr(), prefix_buffer);
            if block.text.capacity() != capacity {
                capacity = block.text.capacity();
                growths += 1;
            }
        }
        assert!(growths <= 16, "{growths} buffer growths");
        assert_eq!(
            project(mapper.items.values()).unwrap(),
            mapper.message.content
        );
    }

    #[test]
    fn sparse_parts_and_interleaved_deltas_keep_their_published_indices() {
        let metadata = RequestMetadata::new("endpoint", api::OPENAI_RESPONSES, "p", "m");
        let mut mapper = Mapper::new(&metadata);
        mapper.event(json!({"type":"response.output_item.done","output_index":0,
            "item":{"type":"reasoning","summary":[{}, {"text":"plan"}]}}));
        mapper.event(json!({"type":"response.output_item.added","output_index":1,
            "item":{"type":"message","content":[]}}));
        let refusal = json!({"type":"response.refusal.delta","output_index":1,"content_index":2,"delta":"no"});
        let initial = mapper.event(refusal.clone());
        assert!(matches!(
            &initial[..],
            [
                E::TextStart { content_index: 1 },
                E::TextDelta {
                    content_index: 1,
                    ..
                }
            ]
        ));
        let events = mapper.event(
            json!({"type":"response.reasoning_summary_text.delta","summary_index":1,"delta":"!"}),
        );
        assert!(
            matches!(&events[..], [E::ThinkingDelta { content_index: 0, delta }] if delta == "!")
        );
        assert!(
            matches!(&mapper.event(refusal)[..], [E::TextDelta { content_index: 1, delta }] if delta == "no")
        );
        assert_eq!(
            project(mapper.items.values()).unwrap(),
            mapper.message.content
        );
        let events = mapper.event(json!({"type":"response.refusal.delta","output_index":1,"content_index":0,"delta":"changed"}));
        let [E::Error { error, .. }] = &events[..] else {
            panic!("changed prefix")
        };
        assert!(matches!(&error.content[1], AssistantContent::Text(t) if t.text == "nono"));
    }
}
