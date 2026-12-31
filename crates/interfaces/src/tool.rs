//! The provisional tool seam for the shared host and MCP client.
//!
//! Declarations are inputs to trusted host policy, never authority to execute.
//! The kernel's grant stays in the host; this crate cannot construct one.
use crate::{AbortSignal, NestedCalls, TimeoutPolicy, ToolBehavior, ToolError, ToolOutput};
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
///
/// Exhaustive by design: a wildcard arm can treat a new effect class as
/// read-only.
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
    /// Pre-allocated job identity for async and always-async invocations.
    pub job_id: Option<String>,
}

/// Exhaustive by design: a wildcard arm can hide a new end that means an
/// effect can exist.
#[derive(Clone, Debug)]
pub enum ToolCompletion {
    Known { output: ToolOutput, error: bool },
    Uncertain { reason: String },
}

/// Exhaustive by design: this enum carries [`ToolCompletion`], and a wildcard
/// arm can hide a completion.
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

    /// Execution lifecycle of this tool. The default is [`ToolBehavior::Async`].
    fn behavior(&self) -> ToolBehavior {
        ToolBehavior::Async
    }

    /// Timeout policy for synchronous runs of this tool.
    fn timeout_policy(&self) -> TimeoutPolicy {
        TimeoutPolicy::RuntimeDefault
    }

    /// Return true if dropping this tool on abort or timeout is safe and leaves
    /// no unknown external change.
    fn abort_by_drop(&self) -> bool {
        false
    }

    /// Optional concise label for one invocation in job lists and UI views.
    fn label_for(&self, _arguments: &Value) -> Option<String> {
        None
    }

    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_>;

    /// Execute with a handle that makes nested calls to other tools. The host
    /// calls this method. A tool that makes no nested call keeps the default,
    /// which calls [`Tool::execute`].
    ///
    /// Each nested call needs its own authorization. The result of this call
    /// commits only after each nested call has a known end.
    ///
    /// A tool that makes nested calls must declare [`ToolBehavior::Sync`].
    /// A tool that makes nested calls must make each effect through a nested
    /// call. It must make no effect of its own. The host cannot check this.
    /// The reason is the rule for a nested call of a sequential tool: such a
    /// call starts only when each other call of the model waits for a
    /// sequential nested call of its own. The wait of such a call can end
    /// while the sequential nested call runs, for example after a cancel.
    /// That call then continues, and the host starts none of its nested
    /// calls until the sequential nested call ends. An effect that the tool
    /// makes by itself would then run beside the sequential call.
    ///
    /// When this tool ends, the host sends an abort request to each of its
    /// nested calls that still runs, through the signal of the called tool.
    /// The rule for a cancellation request holds for that request too: the
    /// called tool gives its own receipt, and that receipt is `Uncertain` if
    /// the tool stopped in the middle of an effect.
    ///
    /// A tool that needs the end of each nested call before its own result,
    /// for example to report the calls of a script that failed, calls
    /// [`NestedCalls::close`].
    fn execute_nested(
        &self,
        invocation: ToolInvocation,
        signal: AbortSignal,
        calls: NestedCalls,
    ) -> ToolEventStream<'_> {
        drop(calls);
        self.execute(invocation, signal)
    }
}
