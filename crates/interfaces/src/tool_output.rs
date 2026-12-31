//! Model content and presentation details returned by a tool.
use sawyer_runtime_messages::{ImageContent, InputContent, TextContent};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// How the tool calls in one assistant message are executed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ToolExecutionMode {
    /// Each tool call is executed to completion before the next begins.
    Sequential,
    /// Allowed tool calls execute concurrently.
    #[default]
    Parallel,
}

/// Execution lifecycle of a registered tool.
///
/// Exhaustive for safety: adding a new execution behavior must cause a compile
/// error in controller dispatch and schema projection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ToolBehavior {
    /// Can block up to the runtime job timeout before moving to the background,
    /// or move to the background immediately when requested.
    #[default]
    Async,
    /// Blocks the turn up to the runtime job timeout, then times out.
    Sync,
    /// Moves to the background immediately on every call.
    AlwaysAsync,
}

/// Timeout policy when a `Sync` tool runs.
///
/// Exhaustive for safety: adding a new timeout policy must cause a compile
/// error in controller dispatch.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TimeoutPolicy {
    /// Apply the runtime job timeout.
    #[default]
    RuntimeDefault,
    /// The tool enforces its own internal timeout.
    ToolManaged,
}

/// Final or partial result produced by a tool.
#[derive(Clone, Debug, Serialize)]
pub struct ToolOutput {
    /// Text/image content returned to the model.
    pub content: Vec<InputContent>,
    /// Structured details for logs and UI presentation.
    pub details: Value,
    /// Hint to stop the agent after the current tool batch.
    /// The loop stops early only when every finalized result in the batch sets this flag.
    #[serde(default)]
    pub terminate: bool,
}

impl ToolOutput {
    /// A successful text result.
    pub fn text(text: impl Into<String>) -> Self {
        Self {
            content: vec![InputContent::Text(TextContent {
                text: text.into(),
                text_signature: None,
            })],
            details: Value::Null,
            terminate: false,
        }
    }

    /// Build a successful result with one image block (base64 `data` and `mime_type`, for example `"image/png"`).
    /// The block stays unchanged inside [`sawyer_runtime_messages::ToolResultMessage`].
    pub fn image(data: impl Into<String>, mime_type: impl Into<String>) -> Self {
        Self {
            content: vec![InputContent::Image(ImageContent {
                data: data.into(),
                mime_type: mime_type.into(),
            })],
            details: Value::Null,
            terminate: false,
        }
    }

    /// A successful result from explicit content blocks (mixed text and images).
    pub fn blocks(content: Vec<InputContent>) -> Self {
        Self {
            content,
            details: Value::Null,
            terminate: false,
        }
    }

    /// Mark this result as terminating the batch.
    pub fn terminating(mut self) -> Self {
        self.terminate = true;
        self
    }
}

/// Error returned by a tool execution.
/// The loop converts this error into an error tool result whose text is the error message.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct ToolError(pub String);

impl ToolError {
    pub fn new(message: impl Into<String>) -> Self {
        Self(message.into())
    }
}
