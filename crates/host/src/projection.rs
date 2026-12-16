//! Typed wire projection; provider replay fields remain opaque to the kernel.
use sawyer_runtime::protocol as rt;
use sawyer_runtime_messages::{AssistantContent, InputContent, Message, UserContent};
use serde_json::Value;

pub fn encode(id: rt::Id, message: &Message) -> Result<rt::Message, serde_json::Error> {
    crate::codec::encode(id, message)
}

fn has_invalid_calls(message: &rt::Message) -> bool {
    message.role == rt::Role::Assistant
        && message.content.iter().any(
            |block| matches!(block, rt::Content::ToolCall(call) if !call.arguments.is_complete()),
        )
}

/// Render malformed arguments as received. This view is not a replay receipt.
pub(crate) fn display(message: &rt::Message) -> Result<Message, String> {
    if has_invalid_calls(message) {
        return crate::codec::invalid_view(message, |call| match &call.arguments {
            rt::Arguments::Invalid { raw, .. } => Ok(Value::String(raw.clone())),
            _ => Err("expected malformed call".into()),
        });
    }
    decode_replay(message)
}

/// Read a stored message for display. Malformed call views cannot be encoded as receipts.
pub fn decode(message: &rt::Message) -> Result<Message, String> {
    display(message)
}

fn decode_replay(message: &rt::Message) -> Result<Message, String> {
    crate::codec::validate_replay(message)?;
    if sawyer_runtime::interrupted::is_interrupted(message) {
        let mut dropped_images = 0usize;
        let content = sawyer_runtime::interrupted::visible_content(message)
            .filter_map(|c| match c {
                rt::Content::Text(text) => Some(AssistantContent::Text(
                    sawyer_runtime_messages::TextContent {
                        text: text.clone(),
                        text_signature: None,
                    },
                )),
                _ => {
                    dropped_images += 1;
                    None
                }
            })
            .collect();
        return Ok(Message::Assistant(
            sawyer_runtime_messages::AssistantMessage {
                content,
                // This is a safe history projection, not the original failed turn.
                // Error/Aborted would be removed by the provider input transform.
                stop_reason: sawyer_runtime_messages::StopReason::Stop,
                diagnostics: Some(vec![sawyer_runtime_messages::AssistantMessageDiagnostic {
                    kind: "runtime.interrupted".into(),
                    timestamp: 0,
                    error: None,
                    details: Some(
                        serde_json::json!({"operation":message.metadata.get(sawyer_runtime::interrupted::NAMESPACE),"omitted_images":dropped_images}),
                    ),
                }]),
                ..Default::default()
            },
        ));
    }
    if let Some(decoded) = crate::codec::decode(message)? {
        return Ok(decoded);
    }
    // Runtime-generated control and suppressed-tool messages have no old wire envelope.
    match message.role {
        rt::Role::User => {
            let mut content = Vec::new();
            for block in &message.content {
                content.push(match block {
                    rt::Content::Text(text) => {
                        InputContent::Text(sawyer_runtime_messages::TextContent {
                            text: text.clone(),
                            text_signature: None,
                        })
                    }
                    rt::Content::Image {
                        mime,
                        source: Value::String(data),
                    } => InputContent::Image(sawyer_runtime_messages::ImageContent {
                        mime_type: mime.clone(),
                        data: data.clone(),
                    }),
                    _ => return Err("unsupported generated typed user content".into()),
                });
            }
            Ok(Message::User(sawyer_runtime_messages::UserMessage {
                content: UserContent::Blocks(content),
                timestamp: 0,
            }))
        }
        rt::Role::Tool => {
            let [rt::Content::ToolResult { call, value, error }] = message.content.as_slice()
            else {
                return Err("invalid generated tool result".into());
            };
            decode_tool_result(
                call,
                value,
                *error,
                message
                    .metadata
                    .get("tool_name")
                    .and_then(Value::as_str)
                    .unwrap_or_default(),
            )
            .map(Message::ToolResult)
        }
        _ => Err("missing typed wire envelope".into()),
    }
}

/// Read the same stored receipt from a paired message or an unpaired committed
/// ToolRecord, without manufacturing and cloning a temporary kernel Message.
pub(crate) fn decode_tool_result(
    call: &rt::Id,
    value: &Value,
    error: bool,
    tool_name: &str,
) -> Result<sawyer_runtime_messages::ToolResultMessage, String> {
    if value.get("toolCallId").is_some() {
        let mut result: sawyer_runtime_messages::ToolResultMessage =
            serde_json::from_value(value.clone()).map_err(|e| e.to_string())?;
        // Option<Value> maps explicit JSON null to None on deserialize.
        // Presence is part of the typed wire: match the generated-result
        // branch below without changing the message type or stored form.
        if value.get("details").is_some_and(Value::is_null) {
            result.details = Some(Value::Null);
        }
        if result.tool_call_id != call.0 || result.is_error != error {
            return Err("typed tool result pairing mismatch".into());
        }
        return Ok(result);
    }
    let content = if let Some(blocks) = value.get("content") {
        serde_json::from_value(blocks.clone()).map_err(|e| e.to_string())?
    } else {
        vec![InputContent::Text(sawyer_runtime_messages::TextContent {
            text: value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string()),
            text_signature: None,
        })]
    };
    Ok(sawyer_runtime_messages::ToolResultMessage {
        tool_call_id: call.0.clone(),
        tool_name: tool_name.into(),
        content,
        details: value.get("details").cloned(),
        is_error: error,
        timestamp: 0,
    })
}

fn round_prefix(prefix: &str) -> Option<(u64, u64)> {
    let (run, round) = prefix.split_once(':')?;
    let (run, round): (u64, u64) = (run.parse().ok()?, round.parse().ok()?);
    (run != 0 && round != 0 && prefix == format!("{run}:{round}")).then_some((run, round))
}

/// Malformed calls can enter provider history only as members of a complete, ordered result group.
pub(crate) fn provider_message(
    history: &sawyer_runtime::records::Records<rt::Message>,
    index: usize,
) -> Result<Message, String> {
    let message = &history[index];
    if !has_invalid_calls(message) {
        return decode_replay(message);
    }
    let mut group = message
        .id
        .0
        .strip_suffix(":assistant")
        .and_then(round_prefix);
    let mut ids = std::collections::BTreeSet::new();
    let calls = message.content.iter().filter_map(|part| match part {
        rt::Content::ToolCall(call) => Some(call),
        _ => None,
    });
    for (ordinal, call) in calls.enumerate() {
        let result = history
            .get(index + 1 + ordinal)
            .ok_or("malformed replay call lacks a paired result")?;
        let prefix = result
            .id
            .0
            .strip_suffix(&format!(":{}:result", call.id.0))
            .and_then(round_prefix)
            .ok_or("invalid result identity")?;
        let [rt::Content::ToolResult {
            call: id,
            error,
            value,
        }] = result.content.as_slice()
        else {
            return Err("expected paired tool result".into());
        };
        if result.role != rt::Role::Tool
            || id != &call.id
            || call.id.0.is_empty()
            || !ids.insert(&call.id)
            || group.is_some_and(|g| g != prefix)
            || result.metadata.get("tool_name").and_then(Value::as_str) != Some(call.name.as_str())
        {
            return Err("malformed replay result group mismatch".into());
        }
        group = Some(prefix);
        if call.arguments.is_complete() {
            continue;
        }
        // v17 paired rows have no marker. Only a generated error result with this identity qualifies.
        let code = crate::codec::skip_code(result)?;
        if !*error
            || !value.is_string()
            || !matches!(
                code,
                None | Some(
                    rt::SkipCauseCode::InvalidArguments
                        | rt::SkipCauseCode::Truncated
                        | rt::SkipCauseCode::Legacy
                )
            )
        {
            return Err("malformed replay call has no matching skipped result".into());
        }
    }
    crate::codec::invalid_view(message, |_| Ok(serde_json::json!({})))
}

/// Project the exact frozen context, including a committed summary or one-request trim.
pub fn decode_context(
    snapshot: &sawyer_runtime::checkpoint::Checkpoint,
) -> Result<Vec<Message>, String> {
    let mut messages = Vec::new();
    let context = snapshot.model_context();
    for (index, message) in context.iter().enumerate() {
        let decoded = provider_message(context, index)?;
        if sawyer_runtime::interrupted::is_interrupted(message)
            && matches!(&decoded,Message::Assistant(a) if a.content.is_empty())
        {
            continue;
        }
        messages.push(decoded);
    }
    Ok(messages)
}

#[cfg(test)]
mod tests {
    use super::*;

    use sawyer_runtime_messages::{AssistantMessage, StopReason, TextContent, ToolCall};
    fn faux_text(text: impl Into<String>) -> AssistantContent {
        AssistantContent::Text(TextContent {
            text: text.into(),
            text_signature: None,
        })
    }
    fn faux_tool_call(
        name: impl Into<String>,
        arguments: Value,
        id: impl Into<String>,
    ) -> AssistantContent {
        AssistantContent::ToolCall(ToolCall {
            id: id.into(),
            name: name.into(),
            arguments,
            thought_signature: None,
        })
    }
    fn faux_assistant_message(
        content: Vec<AssistantContent>,
        stop_reason: StopReason,
    ) -> AssistantMessage {
        AssistantMessage {
            content,
            api: "faux".into(),
            provider: "faux".into(),
            model: "faux-1".into(),
            stop_reason,
            ..Default::default()
        }
    }
    #[test]
    fn unsupported_interrupted_image_cannot_poison_future_requests() {
        let partial = rt::Message {
            id: rt::Id("foreign".into()),
            role: rt::Role::Assistant,
            content: vec![rt::Content::Image {
                mime: "image/png".into(),
                source: serde_json::json!("raw-image"),
            }],
            metadata: Default::default(),
        };
        let state = sawyer_runtime::conformance::interrupted_context(partial.clone()).unwrap();
        let Message::Assistant(projected) = decode(&state.messages[1]).unwrap() else {
            panic!("diagnostic")
        };
        assert!(projected.content.is_empty());
        assert_eq!(
            projected.diagnostics.unwrap()[0].details.as_ref().unwrap()["omitted_images"],
            1
        );
        assert_eq!(decode_context(&state).unwrap().len(), 2);
        assert_eq!(state.interrupted[0].message, partial);
    }
    #[test]
    fn shared_interrupted_context_fixture() {
        let raw = Message::Assistant(faux_assistant_message(
            vec![
                faux_text("visible"),
                faux_tool_call("write", serde_json::json!({}), "partial-call"),
            ],
            sawyer_runtime_messages::StopReason::Aborted,
        ));
        let partial = encode(rt::Id("partial".into()), &raw).unwrap();
        let state = sawyer_runtime::conformance::interrupted_context(partial.clone()).unwrap();
        let request = decode_context(&state).unwrap();
        assert_eq!(request.len(), 3);
        let Message::Assistant(projected) = &request[1] else {
            panic!("assistant")
        };
        assert_eq!(projected.content, vec![faux_text("visible")]);
        assert_eq!(
            projected.stop_reason,
            sawyer_runtime_messages::StopReason::Stop
        );
        assert!(projected.responses_replay.is_none());
        assert_eq!(
            projected.diagnostics.as_ref().unwrap()[0].kind,
            "runtime.interrupted"
        );
        assert_eq!(state.interrupted[0].message, partial);
        assert_eq!(decode(&state.interrupted[0].message).unwrap(), raw);
    }

    #[test]
    fn shared_prepared_context_fixture() {
        let assistant = Message::Assistant(faux_assistant_message(
            vec![faux_text("retained")],
            sawyer_runtime_messages::StopReason::Stop,
        ));
        let state = sawyer_runtime::conformance::prepared_context(
            encode(rt::Id("a".into()), &assistant).unwrap(),
        )
        .unwrap();
        let actual = decode_context(&state).unwrap();
        assert_eq!(actual.len(), 3);
        assert_eq!(actual[1], assistant);
        assert_eq!(actual[0], decode(&state.model_context()[0]).unwrap());
        assert_eq!(actual[2], decode(&state.model_context()[2]).unwrap());
        assert_eq!(state.messages.len(), 4);
    }

    #[test]
    fn shared_steering_fixture() {
        sawyer_runtime::conformance::steering(|round| {
            let mut content = vec![faux_text(round["text"].as_str().unwrap())];
            content.extend(round["calls"].as_array().unwrap().iter().map(|c| {
                faux_tool_call(
                    c["name"].as_str().unwrap(),
                    c["arguments"].clone(),
                    c["id"].as_str().unwrap(),
                )
            }));
            let message = Message::Assistant(faux_assistant_message(
                content,
                sawyer_runtime_messages::StopReason::Stop,
            ));
            encode(rt::Id(round["text"].as_str().unwrap().into()), &message)
                .map_err(|e| rt::Error::Operation(e.to_string()))
        })
        .unwrap();
    }

    #[test]
    fn opaque_provider_replay_signatures_and_images_round_trip() {
        let messages = [
            serde_json::json!({"role":"user","timestamp":1,"content":[{"type":"image","data":"aW1hZ2U=","mimeType":"image/png"}]}),
            serde_json::json!({"role":"assistant","content":[{"type":"thinking","thinking":"","thinkingSignature":"opaque","redacted":true},{"type":"toolCall","id":"c","name":"read","arguments":{},"thoughtSignature":"sig"}],"api":"openai-responses","provider":"openai","model":"m","usage":{"input":1,"output":1,"cacheRead":0,"cacheWrite":0,"totalTokens":2,"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"total":0}},"stopReason":"toolUse","timestamp":1,"responsesReplay":{"version":1,"endpoint":"responses","items":[{"type":"reasoning","encrypted_content":"encrypted"}]}}),
        ];
        for (index, value) in messages.into_iter().enumerate() {
            let message: Message = serde_json::from_value(value).unwrap();
            let encoded = encode(rt::Id(index.to_string()), &message).unwrap();
            let checkpointed =
                serde_json::from_slice(&serde_json::to_vec(&encoded).unwrap()).unwrap();
            assert_eq!(decode(&checkpointed).unwrap(), message);
        }
    }
}

#[cfg(test)]
#[path = "projection_details_tests.rs"]
pub(crate) mod detail_tests;
