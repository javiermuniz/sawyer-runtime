//! The provisional tool seam for the shared host and MCP client.
//!
//! Declarations are inputs to trusted host policy, never authority to execute.
//! The kernel's grant stays in the host; this crate cannot construct one.
use crate::{AbortSignal, ToolError, ToolOutput};
use futures::stream::BoxStream;
use serde_json::Value;

#[derive(Clone, Debug)]
pub struct ToolDefinition {
    pub name: String,
    pub label: String,
    pub description: String,
    pub parameters: Value,
}

/// An advisory effect classification. Absence of knowledge is not read-only.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ToolEffect {
    ReadOnly,
    #[default]
    NonIdempotent,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ToolCheck {
    pub effect: ToolEffect,
}

#[derive(Clone, Debug)]
pub struct ToolInvocation {
    pub call_id: String,
    pub arguments: Value,
}

#[derive(Clone, Debug)]
pub enum ToolCompletion {
    Known { output: ToolOutput, error: bool },
    Uncertain { reason: String },
}

#[derive(Clone, Debug)]
pub enum ToolEvent {
    Progress(ToolOutput),
    Complete(ToolCompletion),
}

pub type ToolEventStream<'a> = BoxStream<'a, ToolEvent>;

/// One selected tool. The host binds this object to its checked arguments and
/// authorized operation. It validates/coerces the schema before `check`.
///
/// Execute emits progress and one Complete. The host treats missing completion
/// as uncertainty, never success. A cancellation request does not prove a remote
/// change was not applied: the host keeps polling running tools for their result.
pub trait Tool: Send + Sync {
    fn definition(&self) -> ToolDefinition;

    /// No tool effect may be performed here. The default effect is conservative
    /// (NonIdempotent). The caller supplies static scheduling restrictions in
    /// its catalog; checking arguments cannot weaken the batch policy.
    fn check(&self, _arguments: &Value) -> Result<ToolCheck, ToolError> {
        Ok(ToolCheck::default())
    }

    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_>;
}
