//! Core data types shared across all providers: messages, content blocks,
//! tools, usage, and model descriptors.
//!
//! Split into:
//! - [`content`] — content blocks and per-role content enums
//! - [`message`] — messages, usage and cost, stop reasons, diagnostics, tools, and context
//! - [`model`] — providers, APIs, thinking levels, transport and cache options, `Model`, and compatibility flags

pub mod content;
pub mod message;
pub mod model;

pub use content::{
    AssistantContent, ImageContent, InputContent, TextContent, TextSignaturePhase, TextSignatureV1,
    ThinkingContent, ToolCall,
};
pub use message::{
    AssistantMessage, AssistantMessageDiagnostic, Context, Cost, DiagnosticErrorInfo, FailureClass,
    Message, ProviderFailure, ResponsesReplay, StopReason, Tool, ToolResultMessage, Usage,
    UserContent, UserMessage,
};
pub use model::{
    api, provider, Api, CacheControlFormat, CacheRetention, DataCollection, MaxTokensField,
    Modality, Model, ModelCompat, ModelCost, ModelThinkingLevel, OpenRouterRouting, Provider,
    ThinkingBudgets, ThinkingFormat, ThinkingLevel, ThinkingLevelMap, Transport,
    VercelGatewayRouting,
};

#[cfg(test)]
mod serde_tests;
