use super::wire::project;
use crate::options::StreamOptions;
use crate::types::*;
use serde_json::{json, Value};
use std::collections::HashSet;

pub(super) fn build(
    model: &Model,
    context: &Context,
    options: &StreamOptions,
    reasoning: Option<ThinkingLevel>,
    endpoint: &str,
) -> Result<Value, String> {
    let mut input = Vec::new();
    if let Some(system) = context.system_prompt.as_ref().filter(|s| !s.is_empty()) {
        input.push(json!({"role":"developer","content":system}));
    }
    // Remove unmatched results before the shared helper synthesizes missing results.
    let mut pending = HashSet::new();
    let mut clean = Vec::with_capacity(context.messages.len());
    for message in &context.messages {
        let keep = match message {
            Message::Assistant(a) => {
                pending.clear();
                if !matches!(a.stop_reason, StopReason::Error | StopReason::Aborted) {
                    pending.extend(a.content.iter().filter_map(|c| match c {
                        AssistantContent::ToolCall(t) => Some(t.id.as_str()),
                        _ => None,
                    }));
                }
                true
            }
            Message::User(_) => {
                pending.clear();
                true
            }
            Message::ToolResult(t) => pending.remove(t.tool_call_id.as_str()),
            _ => return Err("unsupported message variant".into()),
        };
        if keep {
            clean.push(message);
        }
    }
    for message in super::super::sse::transform_messages(clean)? {
        match message.as_ref() {
            Message::User(u) => {
                let content = match &u.content {
                    UserContent::Text(text) => json!([{"type":"input_text","text":text}]),
                    UserContent::Blocks(parts) => Value::Array(
                        parts
                            .iter()
                            .map(input_part)
                            .collect::<Result<Vec<_>, _>>()?,
                    ),
                };
                input.push(json!({"role":"user","content":content}));
            }
            Message::ToolResult(t) => {
                let output: Vec<_> = t.content.iter().map(input_part).collect::<Result<_, _>>()?;
                input.push(
                    json!({"type":"function_call_output","call_id":t.tool_call_id,"output":output}),
                );
            }
            Message::Assistant(a) => {
                let replay = a.responses_replay.as_ref().filter(|r| {
                    r.version == 1
                        && r.endpoint == endpoint
                        && a.api == api::OPENAI_RESPONSES
                        && a.provider == model.provider
                        && a.model == model.id
                        && project(&r.items).is_ok_and(|c| c == a.content)
                });
                if let Some(replay) = replay {
                    input.extend(replay.items.clone());
                    continue;
                }
                for content in &a.content {
                    match content {
                        AssistantContent::Text(t) => input.push(json!({"role":"assistant","content":[{"type":"output_text","text":t.text}]})),
                        AssistantContent::ToolCall(t) => input.push(json!({"type":"function_call","call_id":t.id,"name":t.name,"arguments":t.arguments.to_string()})),
                        AssistantContent::Thinking(_) => {}
                        _ => return Err("unsupported assistant content variant".into()),
                    }
                }
            }
            _ => return Err("unsupported message variant".into()),
        }
    }
    let mut body = json!({"model":model.id,"input":input,"store":false,"stream":true,"include":["reasoning.encrypted_content"]});
    if let Some(cap) = options.max_tokens {
        body["max_output_tokens"] = json!(cap.max(1));
    }
    if let Some(session) = options.session_id.as_ref().filter(|s| !s.is_empty()) {
        body["prompt_cache_key"] = json!(session);
    }
    if let Some(tools) = context.tools.as_ref().filter(|t| !t.is_empty()) {
        body["tools"] = Value::Array(tools.iter().map(|t| json!({"type":"function","name":t.name,"description":t.description,"parameters":t.parameters,"strict":false})).collect());
        body["tool_choice"] = json!("auto");
        body["parallel_tool_calls"] = json!(true);
    }
    let effort = match reasoning.filter(|_| {
        model.reasoning
            && model
                .compat
                .as_ref()
                .and_then(|c| c.supports_reasoning_effort)
                != Some(false)
    }) {
        Some(level) => {
            let (key, default) = match level {
                ThinkingLevel::Minimal => (ModelThinkingLevel::Minimal, "minimal"),
                ThinkingLevel::Low => (ModelThinkingLevel::Low, "low"),
                ThinkingLevel::Medium => (ModelThinkingLevel::Medium, "medium"),
                ThinkingLevel::High => (ModelThinkingLevel::High, "high"),
                ThinkingLevel::Xhigh => (ModelThinkingLevel::Xhigh, "xhigh"),
                _ => return Err("unsupported thinking level".into()),
            };
            model
                .thinking_level_map
                .as_ref()
                .and_then(|m| m.get(&key))
                .cloned()
                .unwrap_or_else(|| Some(default.into()))
        }
        None => None,
    };
    if let Some(effort) = &effort {
        body["reasoning"] = json!({"effort":effort,"summary":"auto"});
    }
    if effort.is_none() && model.compat.as_ref().and_then(|c| c.supports_temperature) != Some(false)
    {
        if let Some(temperature) = options.temperature {
            body["temperature"] = json!(temperature);
        }
    }
    Ok(body)
}

fn input_part(content: &InputContent) -> Result<Value, String> {
    match content {
        InputContent::Text(t) => Ok(json!({"type":"input_text","text":t.text})),
        InputContent::Image(i) => Ok(
            json!({"type":"input_image","image_url":format!("data:{};base64,{}",i.mime_type,i.data)}),
        ),
        _ => Err("unsupported input content variant".into()),
    }
}
