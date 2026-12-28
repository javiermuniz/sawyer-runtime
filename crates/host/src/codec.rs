//! Typed replay remainder. Canonical content is the only owner of its payload.
use sawyer_runtime::protocol as rt;
use sawyer_runtime_messages::{types::*, Message};
use serde::{de::value::MapDeserializer, Deserialize, Serialize};
use serde_json::Value;

mod compact;
pub use compact::encode_import;

/// Check canonical import fields without rejecting candidates from the v2 encoder.
/// The caller checks the source ID separately.
pub fn matches_import(
    candidate: &rt::Message,
    source: &Message,
) -> Result<bool, serde_json::Error> {
    let encoder = if candidate.metadata.contains_key(compact::KEY) {
        encode_import
    } else {
        encode
    };
    Ok(encoder(candidate.id.clone(), source)? == *candidate)
}

// Projection and validation must classify the same typed receipts.
pub(crate) mod result_fields {
    pub const CALL_ID: &str = "toolCallId";
    pub const CONTENT: &str = "content";
    pub const DETAILS: &str = "details";
}

const INVALID_VIEW: &str = "runtime.invalid_call_view";
pub const REPLAY: &str = "runtime.replay.v2";
pub const THINKING: &str = "runtime.thinking.v1";
pub const COMPACTION: &str = "runtime.compaction.v2";
pub const INTERRUPTED_TOOL_ARGUMENTS: &str = "runtime.interrupted_tool_arguments.v1";

#[derive(Serialize, Deserialize)]
#[serde(tag = "role", rename_all = "camelCase", deny_unknown_fields)]
enum Residual {
    User(UserResidual),
    Assistant(Box<AssistantResidual>),
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct UserResidual {
    timestamp: i64,
    shape: UserShape,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
enum UserShape {
    Text,
    Blocks(Vec<Block>),
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
enum Block {
    Text(TextResidual),
    Image,
    Thinking,
    ToolCall,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TextResidual {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    text_signature: Option<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AssistantResidual {
    api: Api,
    provider: Provider,
    model: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    response_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    responses_replay: Option<Box<ResponsesReplay>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    diagnostics: Option<Vec<AssistantMessageDiagnostic>>,
    usage: Usage,
    stop_reason: StopReason,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    error_message: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    failure: Option<Box<ProviderFailure>>,
    timestamp: i64,
    blocks: Vec<Block>,
}

/// The v2 encoder borrows provider data until the JSON value owns it.
#[derive(Serialize)]
#[serde(tag = "role", rename = "assistant", rename_all = "camelCase")]
struct AssistantResidualRef<'a> {
    api: &'a str,
    provider: &'a str,
    model: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    response_model: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    response_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    responses_replay: Option<&'a ResponsesReplay>,
    #[serde(skip_serializing_if = "Option::is_none")]
    diagnostics: Option<&'a [AssistantMessageDiagnostic]>,
    usage: &'a Usage,
    stop_reason: StopReason,
    #[serde(skip_serializing_if = "Option::is_none")]
    error_message: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    failure: Option<&'a ProviderFailure>,
    timestamp: i64,
    blocks: &'a [Block],
}

fn text(input: &TextContent) -> (rt::Content, Block) {
    let TextContent {
        text,
        text_signature,
    } = input;
    (
        rt::Content::Text(text.clone()),
        Block::Text(TextResidual {
            text_signature: text_signature.clone(),
        }),
    )
}
fn input(input: &InputContent) -> Result<(rt::Content, Block), serde_json::Error> {
    match input {
        InputContent::Text(t) => Ok(text(t)),
        InputContent::Image(ImageContent { data, mime_type }) => Ok((
            rt::Content::Image {
                mime: mime_type.clone(),
                source: Value::String(data.clone()),
            },
            Block::Image,
        )),
        _ => Err(serde::ser::Error::custom(
            "unsupported input content variant",
        )),
    }
}

/// Encode a borrowed draft without taking ownership of its attachments.
pub fn encode_user(id: rt::Id, message: &UserMessage) -> Result<rt::Message, serde_json::Error> {
    let (content, shape) = match &message.content {
        UserContent::Text(t) => (vec![rt::Content::Text(t.clone())], UserShape::Text),
        UserContent::Blocks(blocks) => {
            let mut content = Vec::with_capacity(blocks.len());
            let mut out_blocks = Vec::with_capacity(blocks.len());
            for block in blocks {
                let (part, remainder) = input(block)?;
                content.push(part);
                out_blocks.push(remainder);
            }
            (content, UserShape::Blocks(out_blocks))
        }
    };
    let residual = Residual::User(UserResidual {
        timestamp: message.timestamp,
        shape,
    });
    Ok(rt::Message {
        id,
        role: rt::Role::User,
        content,
        metadata: rt::MessageMetadata::from([(REPLAY.into(), serde_json::to_value(residual)?)]),
    })
}

pub fn encode(id: rt::Id, source: &Message) -> Result<rt::Message, serde_json::Error> {
    let (role, content, residual) = match source {
        Message::User(message) => return encode_user(id, message),
        Message::Assistant(AssistantMessage {
            content,
            api,
            provider,
            model,
            response_model,
            response_id,
            responses_replay,
            diagnostics,
            usage,
            stop_reason,
            error_message,
            failure,
            timestamp,
        }) => {
            if diagnostics
                .as_ref()
                .is_some_and(|ds| ds.iter().any(|d| d.kind == INVALID_VIEW))
            {
                return Err(serde::ser::Error::custom(
                    "invalid call projections cannot become model receipts",
                ));
            }
            let mut canonical = Vec::with_capacity(content.len());
            let mut blocks = Vec::with_capacity(content.len());
            for block in content {
                let (part, remainder) = match block {
                    AssistantContent::Text(t) => text(t),
                    AssistantContent::Thinking(t) => {
                        // Exhaustive even though the canonical extension owns all fields.
                        let ThinkingContent {
                            thinking: _,
                            thinking_signature: _,
                            redacted: _,
                        } = t;
                        (
                            rt::Content::Extension {
                                namespace: THINKING.into(),
                                value: serde_json::to_value(t)?,
                            },
                            Block::Thinking,
                        )
                    }
                    AssistantContent::ToolCall(ToolCall {
                        id,
                        name,
                        arguments,
                        thought_signature,
                    }) => (
                        rt::Content::ToolCall(rt::Call {
                            id: rt::Id(id.clone()),
                            name: name.clone(),
                            arguments: rt::Arguments::Complete(arguments.clone()),
                            metadata: std::collections::BTreeMap::from([(
                                "thought_signature".into(),
                                serde_json::to_value(thought_signature)?,
                            )]),
                        }),
                        Block::ToolCall,
                    ),
                    _ => {
                        return Err(serde::ser::Error::custom(
                            "unsupported assistant content variant",
                        ))
                    }
                };
                canonical.push(part);
                blocks.push(remainder);
            }
            let residual = AssistantResidualRef {
                api,
                provider,
                model,
                response_model: response_model.as_deref(),
                response_id: response_id.as_deref(),
                responses_replay: responses_replay.as_deref(),
                diagnostics: diagnostics.as_deref(),
                usage,
                stop_reason: *stop_reason,
                error_message: error_message.as_deref(),
                failure: failure.as_deref(),
                timestamp: *timestamp,
                blocks: &blocks,
            };
            (
                rt::Role::Assistant,
                canonical,
                Some(serde_json::to_value(residual)?),
            )
        }
        Message::ToolResult(result) => {
            let ToolResultMessage {
                tool_call_id,
                tool_name: _,
                content: _,
                details: _,
                is_error,
                timestamp: _,
            } = result;
            (
                rt::Role::Tool,
                vec![rt::Content::ToolResult {
                    call: rt::Id(tool_call_id.clone()),
                    value: serde_json::to_value(result)?,
                    error: *is_error,
                }],
                None,
            )
        }
        _ => return Err(serde::ser::Error::custom("unsupported message variant")),
    };
    let mut metadata = rt::MessageMetadata::new();
    if let Some(residual) = residual {
        metadata.insert(REPLAY.into(), residual);
    }
    Ok(rt::Message {
        id,
        role,
        content,
        metadata,
    })
}

fn input_decode(block: &rt::Content, shape: Block) -> Result<InputContent, String> {
    match (block, shape) {
        (rt::Content::Text(text), Block::Text(TextResidual { text_signature })) => {
            Ok(InputContent::Text(TextContent {
                text: text.clone(),
                text_signature,
            }))
        }
        (
            rt::Content::Image {
                mime,
                source: Value::String(data),
            },
            Block::Image,
        ) => Ok(InputContent::Image(ImageContent {
            data: data.clone(),
            mime_type: mime.clone(),
        })),
        _ => Err("typed replay input block kind mismatch".into()),
    }
}

pub(crate) fn skip_code(message: &rt::Message) -> Result<Option<rt::SkipCauseCode>, String> {
    let Some(value) = message.metadata.get(rt::SUPPRESSION_METADATA) else {
        return Ok(None);
    };
    let code = rt::SkipCauseCode::deserialize(value).map_err(|e| e.to_string())?;
    let is_error = code.is_error();
    if message.role != rt::Role::Tool
        || !message
            .metadata
            .get("tool_name")
            .is_some_and(Value::is_string)
        || !matches!(message.content.as_slice(), [rt::Content::ToolResult { error, value: Value::String(_), .. }] if *error == is_error)
    {
        return Err("invalid skipped result metadata".into());
    }
    Ok(Some(code))
}

fn validate_keys(message: &rt::Message) -> Result<(), String> {
    skip_code(message)?;
    for key in message.metadata.keys() {
        if ![
            REPLAY,
            COMPACTION,
            INTERRUPTED_TOOL_ARGUMENTS,
            sawyer_runtime::interrupted::NAMESPACE,
            sawyer_runtime::input::EXTERNAL_INPUT,
            "tool_name",
            rt::SUPPRESSION_METADATA,
            rt::NESTED_METADATA,
        ]
        .contains(&key.as_str())
        {
            return Err(format!("unknown message metadata key: {key}"));
        }
    }
    for part in &message.content {
        match part {
            rt::Content::Extension { namespace, .. }
                if namespace != THINKING && namespace != sawyer_runtime::interrupted::NAMESPACE =>
            {
                return Err(format!("unknown content extension namespace: {namespace}"));
            }
            rt::Content::ToolCall(call) => {
                if call.metadata.len() != 1 || !call.metadata.contains_key("thought_signature") {
                    return Err("invalid call metadata keys".into());
                }
                Option::<&str>::deserialize(&call.metadata["thought_signature"])
                    .map_err(|e| e.to_string())?;
            }
            _ => {}
        }
    }
    if let Some(value) = message.metadata.get(COMPACTION) {
        crate::compaction::StoredCompaction::deserialize(value).map_err(|e| e.to_string())?;
    }
    Ok(())
}

pub(crate) fn decode(message: &rt::Message) -> Result<Option<Message>, String> {
    decode_with(message, |_| Err("incomplete typed replay call".into()))
}

/// Build a view only. The encoder rejects this diagnostic on any later receipt.
pub(crate) fn invalid_view(
    message: &rt::Message,
    arguments: impl Fn(&rt::Call) -> Result<Value, String>,
) -> Result<Message, String> {
    let Some(Message::Assistant(mut assistant)) = decode_with(message, arguments)? else {
        return Err("invalid call has no typed assistant envelope".into());
    };
    assistant.responses_replay = None;
    assistant
        .diagnostics
        .get_or_insert_with(Vec::new)
        .push(AssistantMessageDiagnostic {
            kind: INVALID_VIEW.into(),
            timestamp: assistant.timestamp,
            error: None,
            details: None,
        });
    Ok(Message::Assistant(assistant))
}

fn decode_with(
    message: &rt::Message,
    invalid: impl Fn(&rt::Call) -> Result<Value, String>,
) -> Result<Option<Message>, String> {
    if let Some(fields) = message.metadata.get(compact::KEY) {
        return compact::decode(message, fields).map(Some);
    }
    // The typed decoder checks the block shapes and fields as it builds the message.
    // Check nested receipts separately because they are not part of that view.
    validate_keys(message)?;
    validate_interrupted_payloads(message)?;
    let Some(value) = message.metadata.get(REPLAY) else {
        return Ok(None);
    };
    let residual = Residual::deserialize(value).map_err(|e| e.to_string())?;
    let content = &message.content;
    match (message.role, residual) {
        (rt::Role::User, Residual::User(UserResidual { timestamp, shape })) => {
            let content = match shape {
                UserShape::Text => {
                    let [rt::Content::Text(text)] = content.as_slice() else {
                        return Err("typed replay text shape mismatch".into());
                    };
                    UserContent::Text(text.clone())
                }
                UserShape::Blocks(blocks) => {
                    if blocks.len() != content.len() {
                        return Err("typed replay block count mismatch".into());
                    }
                    UserContent::Blocks(
                        content
                            .iter()
                            .zip(blocks)
                            .map(|(c, b)| input_decode(c, b))
                            .collect::<Result<_, _>>()?,
                    )
                }
            };
            Ok(Some(Message::User(UserMessage { timestamp, content })))
        }
        (rt::Role::Assistant, Residual::Assistant(remainder)) => {
            let AssistantResidual {
                api,
                provider,
                model,
                response_model,
                response_id,
                responses_replay,
                diagnostics,
                usage,
                stop_reason,
                error_message,
                failure,
                timestamp,
                blocks,
            } = *remainder;
            if blocks.len() != content.len() {
                return Err("typed replay block count mismatch".into());
            }
            let content = content
                .iter()
                .zip(blocks)
                .map(|(c, b)| match (c, b) {
                    (rt::Content::Text(text), Block::Text(TextResidual { text_signature })) => {
                        Ok(AssistantContent::Text(TextContent {
                            text: text.clone(),
                            text_signature,
                        }))
                    }
                    (rt::Content::Extension { namespace, value }, Block::Thinking)
                        if namespace == THINKING =>
                    {
                        ThinkingContent::deserialize(value)
                            .map(AssistantContent::Thinking)
                            .map_err(|e| e.to_string())
                    }
                    (rt::Content::ToolCall(call), Block::ToolCall) => {
                        let arguments = match &call.arguments {
                            rt::Arguments::Invalid { .. } => invalid(call)?,
                            args => args
                                .parsed()
                                .ok_or("incomplete typed replay call")?
                                .into_owned(),
                        };
                        if call.metadata.len() != 1 {
                            return Err("typed replay call metadata mismatch".into());
                        }
                        let signature = call
                            .metadata
                            .get("thought_signature")
                            .ok_or("missing typed call signature")?;
                        let thought_signature =
                            Option::<String>::deserialize(signature).map_err(|e| e.to_string())?;
                        Ok(AssistantContent::ToolCall(ToolCall {
                            id: call.id.0.clone(),
                            name: call.name.clone(),
                            arguments,
                            thought_signature,
                        }))
                    }
                    _ => Err("typed replay assistant block kind mismatch".into()),
                })
                .collect::<Result<_, String>>()?;
            Ok(Some(Message::Assistant(AssistantMessage {
                content,
                api,
                provider,
                model,
                response_model,
                response_id,
                responses_replay,
                diagnostics,
                usage,
                stop_reason,
                error_message,
                failure,
                timestamp,
            })))
        }
        _ => Err("typed replay role mismatch".into()),
    }
}

/// Borrows the payload of a typed text-form user message without decoding or
/// copying its content. Unsupported or malformed residual shapes return None.
/// This is an observation, not a validity signal: callers must still perform
/// normal codec validation, including metadata and content validation.
pub fn user_text(message: &rt::Message) -> Option<&str> {
    if message.role != rt::Role::User {
        return None;
    }
    let [rt::Content::Text(text)] = message.content.as_slice() else {
        return None;
    };
    if let Some(fields) = message.metadata.get(compact::KEY) {
        return fields.as_i64().map(|_| text.as_str());
    }
    let residual = message.metadata.get(REPLAY)?;
    // Reject block/assistant shapes before deserialization: even an arbitrary
    // residual must not make this accessor allocate their payloads.
    if residual.get("role").and_then(Value::as_str) != Some("user")
        || residual.get("shape").and_then(Value::as_str) != Some("text")
    {
        return None;
    }
    match Residual::deserialize(residual).ok()? {
        Residual::User(UserResidual {
            shape: UserShape::Text,
            ..
        }) => Some(text),
        _ => None,
    }
}

pub fn timestamp(message: &rt::Message) -> Option<i64> {
    if let Some(fields) = message.metadata.get(compact::KEY) {
        return fields.as_i64().or_else(|| fields.get(0)?.as_i64());
    }
    message
        .metadata
        .get(REPLAY)
        .and_then(|v| v.get("timestamp"))
        .and_then(Value::as_i64)
        .or_else(|| match message.content.as_slice() {
            [rt::Content::ToolResult { value, .. }] => {
                value.get("timestamp").and_then(Value::as_i64)
            }
            _ => None,
        })
}

#[cfg(test)]
#[path = "codec_tests.rs"]
mod tests;

fn validate_shallow(message: &rt::Message) -> Result<(), String> {
    validate_shallow_with(message, false)
}

fn validate_shallow_with(message: &rt::Message, invalid_view: bool) -> Result<(), String> {
    if let Some(fields) = message.metadata.get(compact::KEY) {
        return compact::validate(message, fields);
    }
    validate_keys(message)?;
    for part in &message.content {
        if let rt::Content::Extension { namespace, value } = part {
            if namespace == THINKING {
                ThinkingContent::deserialize(value).map_err(|e| e.to_string())?;
            }
        }
    }
    if let Some(value) = message.metadata.get(REPLAY) {
        let residual = Residual::deserialize(value).map_err(|e| e.to_string())?;
        match (message.role, residual) {
            (
                rt::Role::User,
                Residual::User(UserResidual {
                    shape: UserShape::Text,
                    ..
                }),
            ) => {
                if !matches!(message.content.as_slice(), [rt::Content::Text(_)]) {
                    return Err("typed replay text shape mismatch".into());
                }
            }
            (
                rt::Role::User,
                Residual::User(UserResidual {
                    shape: UserShape::Blocks(blocks),
                    ..
                }),
            ) => validate_blocks(&message.content, blocks, false, false)?,
            (rt::Role::Assistant, Residual::Assistant(remainder)) => {
                validate_blocks(&message.content, remainder.blocks, true, invalid_view)?
            }
            _ => return Err("typed replay role mismatch".into()),
        }
    }
    if let [rt::Content::ToolResult { call, value, error }] = message.content.as_slice() {
        if value.get(result_fields::CALL_ID).is_some() {
            let result = validate_result(value).map_err(|e| e.to_string())?;
            if result.tool_call_id != call.0 || result.is_error != *error {
                return Err("typed tool result pairing mismatch".into());
            }
        }
    }
    Ok(())
}

// Use the wire decoders, not a second schema. Only opaque details and checked
// strings can be omitted. The field mutation test checks both decoders for parity.
fn validate_result(value: &Value) -> Result<ToolResultMessage, serde_json::Error> {
    let Some(fields) = value.as_object() else {
        return ToolResultMessage::deserialize(value);
    };
    let parts = fields.get(result_fields::CONTENT).and_then(Value::as_array);
    let empty = Value::Array(Vec::new());
    let fields = fields.iter().map(|(k, v)| {
        let field = match k.as_str() {
            result_fields::CONTENT if parts.is_some() => &empty,
            result_fields::DETAILS => &Value::Null,
            _ => v,
        };
        (k.as_str(), field)
    });
    let mut result = ToolResultMessage::deserialize(MapDeserializer::new(fields))?;
    let Some(parts) = parts else {
        return Ok(result);
    };
    result.content.reserve_exact(parts.len());
    for part in parts {
        result.content.push(validate_input(part)?);
    }
    Ok(result)
}

fn validate_input(part: &Value) -> Result<InputContent, serde_json::Error> {
    let Some(block) = part.as_object() else {
        return InputContent::deserialize(part);
    };
    let empty = Value::String(String::new());
    let fields = block.iter().map(|(key, value)| {
        // Leave the tag, unrecognized fields and malformed values intact.
        let field = match (key.as_str(), value) {
            ("text" | "data" | "textSignature", Value::String(_)) => &empty,
            _ => value,
        };
        (key.as_str(), field)
    });
    InputContent::deserialize(MapDeserializer::new(fields))
}

fn validate_blocks(
    content: &[rt::Content],
    blocks: Vec<Block>,
    assistant: bool,
    invalid_view: bool,
) -> Result<(), String> {
    if content.len() != blocks.len() {
        return Err("typed replay block count mismatch".into());
    }
    for (part, block) in content.iter().zip(blocks) {
        match (part, block) {
            (rt::Content::Text(_), Block::Text(_)) => {}
            (
                rt::Content::Image {
                    source: Value::String(_),
                    ..
                },
                Block::Image,
            ) if !assistant => {}
            // The envelope checks already covered extension values and call metadata.
            (rt::Content::Extension { namespace, .. }, Block::Thinking)
                if assistant && namespace == THINKING => {}
            (rt::Content::ToolCall(call), Block::ToolCall) if assistant => {
                if !invalid_view && !call.arguments.is_complete() {
                    return Err("typed replay call shape mismatch".into());
                }
            }
            _ => return Err("typed replay block kind mismatch".into()),
        }
    }
    Ok(())
}

/// Message-bearing checkpoint fields, with reuse only from the validated image.
pub fn validate_checkpoint(
    before: Option<&sawyer_runtime::checkpoint::Checkpoint>,
    after: &sawyer_runtime::checkpoint::Checkpoint,
) -> Result<(), String> {
    after.visit_changed_messages(before, validate)
}

fn validate_interrupted_payloads(message: &rt::Message) -> Result<(), String> {
    fn push_nested(parent: &rt::Message, pending: &mut Vec<rt::Message>) -> Result<(), String> {
        for part in &parent.content {
            if let rt::Content::Extension { namespace, value } = part {
                if namespace == sawyer_runtime::interrupted::NAMESPACE {
                    pending.push(rt::Message::deserialize(value).map_err(|e| e.to_string())?);
                }
            }
        }
        Ok(())
    }

    // Walk nested messages without recursion. The common case needs no allocation.
    let mut pending = Vec::new();
    push_nested(message, &mut pending)?;
    while let Some(next) = pending.pop() {
        validate_shallow(&next)?;
        push_nested(&next, &mut pending)?;
    }
    Ok(())
}

/// Canonical history can contain malformed arguments. This does not authorize replay.
///
/// This is the one check of the list of the nested calls of a result
/// message. The check reads the arguments of each call, so it runs one time
/// for a message that enters the checkpoint, and not for each model request.
pub fn validate(message: &rt::Message) -> Result<(), String> {
    validate_shallow_with(message, true)?;
    rt::nested_calls(message).map_err(|e| e.to_string())?;
    validate_interrupted_payloads(message)
}

pub(crate) fn validate_replay(message: &rt::Message) -> Result<(), String> {
    validate_shallow(message)?;
    validate_interrupted_payloads(message)
}
