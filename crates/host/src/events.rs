//! Typed event vocabulary shared by controller consumers.
pub use sawyer_runtime::protocol::SkipCauseCode;
use sawyer_runtime_interfaces::ToolOutput as AgentToolResult;
use sawyer_runtime_messages::{AssistantMessageEvent, Message, ToolResultMessage};
use serde::Serialize;
use serde_json::Value;

/// Events emitted by the agent loop.
///
/// `agent_end` is the last event.
/// Its `messages` field holds the messages produced during this run.
#[derive(Clone, Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AgentEvent {
    AgentStart,
    /// Pending work needs an explicit host action before a run can begin.
    RunBlocked {
        reason: String,
    },
    /// Presentation failure, not a model message. Close live buffers and stop
    /// this run; durable work remains available after reopening its stores.
    RunError {
        error: String,
    },
    /// No result is known for this tool. Do not display a fabricated completion
    /// or retry it. An authenticated reconciliation may later provide a result.
    #[serde(rename_all = "camelCase")]
    ToolRecoveryRequired {
        tool_call_id: String,
        tool_name: String,
        reason: String,
    },
    #[serde(rename_all = "camelCase")]
    AgentEnd {
        messages: Vec<Message>,
    },
    TurnStart,
    #[serde(rename_all = "camelCase")]
    TurnEnd {
        message: Message,
        tool_results: Vec<ToolResultMessage>,
    },
    #[serde(rename_all = "camelCase")]
    MessageStart {
        message: Message,
    },
    #[serde(rename_all = "camelCase")]
    /// One streamed delta of the assistant message.
    /// It carries no full message snapshot because copying per delta is quadratic in message length.
    /// Feed these events to `sawyer_runtime_messages::PartialAccumulator` to rebuild the message.
    MessageUpdate {
        /// Boxed to keep the enum small. Serializes inline.
        assistant_message_event: Box<AssistantMessageEvent>,
    },
    #[serde(rename_all = "camelCase")]
    MessageEnd {
        message: Message,
    },
    #[serde(rename_all = "camelCase")]
    ToolExecutionStart {
        tool_call_id: String,
        tool_name: String,
        args: Value,
    },
    #[serde(rename_all = "camelCase")]
    ToolExecutionUpdate {
        tool_call_id: String,
        tool_name: String,
        args: Value,
        partial_result: AgentToolResult,
    },
    #[serde(rename_all = "camelCase")]
    ToolExecutionEnd {
        tool_call_id: String,
        tool_name: String,
        result: AgentToolResult,
        is_error: bool,
    },
    /// The call has a committed suppression and no execution reservation.
    #[serde(rename_all = "camelCase")]
    ToolExecutionSkipped {
        tool_call_id: String,
        tool_name: String,
        cause: SkipCauseCode,
        reason: String,
        is_error: bool,
    },
    /// Auto-compaction started summarizing older in-context history.
    /// Followed by [`AgentEvent::Compaction`] or [`AgentEvent::CompactionFailed`]
    /// unless the run ends early.
    #[serde(rename_all = "camelCase")]
    CompactionStart {
        /// True when context overflow recovery triggered compaction.
        overflow: bool,
    },
    /// Auto-compaction replaced older in-context history with a summary (M11d).
    #[serde(rename_all = "camelCase")]
    Compaction {
        tokens_before: usize,
        tokens_after: usize,
        /// Messages left out of the summary input to fit the model window.
        #[serde(default)]
        omitted_messages: usize,
        /// Items cut to a shorter length in the summary input.
        #[serde(default)]
        truncated_items: usize,
    },
    /// Auto-compaction was needed but did not happen: the summary failed, was
    /// empty or cut off, or did not shrink the context. The in-context history
    /// is unchanged.
    #[serde(rename_all = "camelCase")]
    CompactionFailed {
        error: String,
    },
    /// A transient turn error is retried after exponential backoff.
    /// Emitted before the backoff delay, after which the same turn runs again.
    #[serde(rename_all = "camelCase")]
    Retry {
        /// 1-based retry number (the Nth retry of this turn).
        attempt: usize,
        /// Configured maximum number of retries.
        max_attempts: usize,
        /// Backoff delay before the retry, in milliseconds.
        delay_ms: u64,
        /// The transient error that triggered the retry.
        error_message: String,
    },
    /// The `max_turns` safety cap was reached and the run is ending. A distinct
    /// signal from a normal stop so callers can tell the cap apart from the
    /// model deciding it was done. Followed by the terminal `AgentEnd`.
    #[serde(rename_all = "camelCase")]
    MaxTurns {
        max_turns: usize,
    },
    /// The turn stopped at the model's output-token cap, not because the model
    /// was done. Like [`AgentEvent::MaxTurns`], a distinct signal: without it a
    /// cut-off turn is indistinguishable from a finished one, and a turn cut off
    /// before it emitted anything looks like the agent simply had nothing to
    /// say. Emitted after the turn's assistant message, which may hold a partial
    /// answer, partial tool calls, or nothing at all.
    #[serde(rename_all = "camelCase")]
    Truncated {
        /// The output-token cap the request carried, when the caller set one.
        /// `None` means the provider's own default applied.
        max_tokens: Option<u64>,
        /// Whether the truncated turn produced any assistant text. `false` is
        /// the severe case: the whole budget went to hidden reasoning.
        has_text: bool,
    },
}
