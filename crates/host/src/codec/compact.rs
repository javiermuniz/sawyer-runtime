//! Compact replay for imported history. Live receipts still use v2 because
//! admission retries compare the whole message, including its metadata.
use super::*;

pub(super) const KEY: &str = "runtime.replay.v3";

// Keep the timestamp first for views that do not need the whole message.
// The role and the exact tuple length identify each shape. A user needs only
// the timestamp. Results retain both pairing fields for the integrity check.
type Assistant = (i64, Api, Provider, String, StopReason, Option<Usage>, Shape);
type ResultFields = (i64, String, String, bool);

#[derive(Serialize, Deserialize)]
enum Shape {
    Text,
    Call,
}

/// Encode an imported message. Use the original codec for all other shapes.
pub fn encode_import(id: rt::Id, source: &Message) -> Result<rt::Message, serde_json::Error> {
    let (role, part, fields) = match source {
        Message::User(UserMessage {
            timestamp,
            content: UserContent::Text(text),
        }) => (
            rt::Role::User,
            rt::Content::Text(text.clone()),
            Value::from(*timestamp),
        ),
        Message::Assistant(AssistantMessage {
            api,
            provider,
            model,
            stop_reason,
            usage,
            timestamp,
            content,
            response_model: None,
            response_id: None,
            responses_replay: None,
            diagnostics: None,
            error_message: None,
            failure: None,
        }) => {
            let (part, shape) = match content.as_slice() {
                [AssistantContent::Text(TextContent {
                    text,
                    text_signature: None,
                })] => (rt::Content::Text(text.clone()), Shape::Text),
                [AssistantContent::ToolCall(ToolCall {
                    id: call,
                    name,
                    arguments,
                    thought_signature: None,
                })] => {
                    let arguments = import_arguments(arguments)?;
                    (
                        rt::Content::ToolCall(rt::Call {
                            id: rt::Id(call.clone()),
                            name: name.clone(),
                            arguments,
                            metadata: Default::default(),
                        }),
                        Shape::Call,
                    )
                }
                _ => return encode(id, source),
            };
            let usage = (usage != &Usage::default()).then_some(usage);
            let fields =
                serde_json::to_value((timestamp, api, provider, model, stop_reason, usage, shape))?;
            (rt::Role::Assistant, part, fields)
        }
        Message::ToolResult(ToolResultMessage {
            tool_call_id,
            tool_name,
            content,
            details: None,
            is_error,
            timestamp,
        }) => {
            let [InputContent::Text(TextContent {
                text,
                text_signature: None,
            })] = content.as_slice()
            else {
                return encode(id, source);
            };
            let part = rt::Content::ToolResult {
                call: rt::Id(tool_call_id.clone()),
                value: Value::String(text.clone()),
                error: *is_error,
            };
            let fields = serde_json::to_value((timestamp, tool_call_id, tool_name, is_error))?;
            (rt::Role::Tool, part, fields)
        }
        _ => return encode(id, source),
    };
    Ok(rt::Message {
        id,
        role,
        content: vec![part],
        metadata: [(KEY.into(), fields)].into(),
    })
}

fn import_arguments(arguments: &Value) -> Result<rt::Arguments, serde_json::Error> {
    if arguments.is_object() {
        let json = serde_json::to_string(arguments)?;
        // Escaped text can grow on the heap and must be escaped again on disk.
        if !json.contains('\\') {
            return rt::JsonObjectText::new(json).map(rt::Arguments::CompleteJson);
        }
    }
    Ok(rt::Arguments::Complete(arguments.clone()))
}

// Validate without copying text or parsing call arguments. Only projection
// needs an owned payload.
enum Imported<'a> {
    User(i64, &'a str),
    Assistant(Assistant, &'a rt::Content),
    Result(ResultFields, &'a str),
}

pub(super) fn validate(message: &rt::Message, fields: &Value) -> Result<(), String> {
    read(message, fields).map(|_| ())
}

pub(super) fn decode(message: &rt::Message, fields: &Value) -> Result<Message, String> {
    read(message, fields)?.decode()
}

fn read<'a>(message: &'a rt::Message, fields: &Value) -> Result<Imported<'a>, String> {
    if let Some(key) = message.metadata.keys().find(|key| key.as_str() != KEY) {
        return Err(format!("unexpected compact replay metadata key: {key}"));
    }
    match (message.role, message.content.as_slice()) {
        (rt::Role::User, [rt::Content::Text(text)]) => {
            let timestamp = fields.as_i64().ok_or("invalid compact user timestamp")?;
            Ok(Imported::User(timestamp, text))
        }
        (rt::Role::Assistant, [part]) => {
            let fields = Assistant::deserialize(fields).map_err(|e| e.to_string())?;
            let (.., shape) = &fields;
            let valid = match (shape, part) {
                (Shape::Text, rt::Content::Text(_)) => true,
                (Shape::Call, rt::Content::ToolCall(call)) => {
                    call.metadata.is_empty() && call.arguments.is_complete()
                }
                _ => false,
            };
            if !valid {
                return Err("compact assistant block mismatch".into());
            }
            Ok(Imported::Assistant(fields, part))
        }
        (
            rt::Role::Tool,
            [rt::Content::ToolResult {
                call,
                value: Value::String(text),
                error,
            }],
        ) => {
            let fields = ResultFields::deserialize(fields).map_err(|e| e.to_string())?;
            let (_, id, _, is_error) = &fields;
            if *id != call.0 || is_error != error {
                return Err("typed tool result pairing mismatch".into());
            }
            Ok(Imported::Result(fields, text))
        }
        _ => Err("compact replay role or content mismatch".into()),
    }
}

impl Imported<'_> {
    fn decode(self) -> Result<Message, String> {
        Ok(match self {
            Self::User(timestamp, text) => Message::User(UserMessage {
                timestamp,
                content: UserContent::Text(text.into()),
            }),
            Self::Assistant((timestamp, api, provider, model, stop_reason, usage, _), part) => {
                let block = match part {
                    rt::Content::Text(text) => AssistantContent::Text(TextContent {
                        text: text.clone(),
                        text_signature: None,
                    }),
                    rt::Content::ToolCall(call) => AssistantContent::ToolCall(ToolCall {
                        id: call.id.0.clone(),
                        name: call.name.clone(),
                        arguments: call
                            .arguments
                            .parsed()
                            .ok_or("incomplete typed replay call")?
                            .into_owned(),
                        thought_signature: None,
                    }),
                    _ => return Err("compact assistant block mismatch".into()),
                };
                Message::Assistant(AssistantMessage {
                    timestamp,
                    api,
                    provider,
                    model,
                    stop_reason,
                    usage: usage.unwrap_or_default(),
                    content: vec![block],
                    ..Default::default()
                })
            }
            Self::Result((timestamp, tool_call_id, tool_name, is_error), text) => {
                Message::ToolResult(ToolResultMessage {
                    timestamp,
                    tool_call_id,
                    tool_name,
                    is_error,
                    details: None,
                    content: vec![InputContent::Text(TextContent {
                        text: text.into(),
                        text_signature: None,
                    })],
                })
            }
        })
    }
}
