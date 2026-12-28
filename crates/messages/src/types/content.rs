//! Content blocks and per-role content enums.
//!
//! Each block struct omits its own `type` field.
//! The `type` tag lives on the internally tagged content enums (`InputContent`, `AssistantContent`).
//! This produces wire JSON such as `{"type":"text","text":"hi"}`.

use serde::{Deserialize, Serialize};

/// Optional structured form of `TextContent::text_signature`.
///
/// `textSignature` is stored as an opaque string that some providers populate with this JSON object.
/// [`TextContent`] keeps the raw string so non-JSON signatures survive unchanged.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub struct TextSignatureV1 {
    pub v: u8,
    pub id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub phase: Option<TextSignaturePhase>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum TextSignaturePhase {
    Commentary,
    FinalAnswer,
}

/// `{ type: "text", text, textSignature? }`
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TextContent {
    pub text: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_signature: Option<String>,
}

/// `{ type: "thinking", thinking, thinkingSignature?, redacted? }`
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ThinkingContent {
    pub thinking: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_signature: Option<String>,
    /// When true, the content was redacted by safety filters; the opaque
    /// encrypted payload lives in `thinking_signature` for multi-turn replay.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redacted: Option<bool>,
}

/// `{ type: "image", data, mimeType }` — `data` is base64-encoded.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageContent {
    /// Base64-encoded image bytes.
    pub data: String,
    /// e.g. `"image/png"`, `"image/jpeg"`.
    pub mime_type: String,
}

/// `{ type: "toolCall", id, name, arguments, thoughtSignature? }`
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ToolCall {
    pub id: String,
    pub name: String,
    /// Parsed JSON arguments object.
    /// Kept as a general `Value` to tolerate partial or non-object streaming payloads.
    pub arguments: serde_json::Value,
    /// Google-specific opaque signature for reusing thought context.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thought_signature: Option<String>,
}

/// Content allowed in user and tool-result messages: text or image.
///
/// Internally tagged on `type` (`"text"` or `"image"`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum InputContent {
    Text(TextContent),
    Image(ImageContent),
}

/// Content produced by the assistant: text, thinking, or a tool call.
///
/// Internally tagged on `type` (`"text"` | `"thinking"` | `"toolCall"`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
pub enum AssistantContent {
    Text(TextContent),
    Thinking(ThinkingContent),
    ToolCall(ToolCall),
}
