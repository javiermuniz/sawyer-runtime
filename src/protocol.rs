use crate::records::{Record, Records};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

mod metadata;
pub use metadata::MessageMetadata;
mod suppression;
pub use suppression::{NotRunCode, SkipCauseCode, SuppressionCause};

pub const SCHEMA_VERSION: u32 = 19;
/// Principal assigned to runtime background job observations.
pub const JOB_PRINCIPAL: &str = "runtime:job";
/// Control identifier prefix for runtime background job observations.
pub const JOB_RECEIPT_PREFIX: &str = "job-result:";
/// Message identifier prefix for runtime background job observations.
pub const JOB_MESSAGE_PREFIX: &str = "job-message:";
/// Public cause code on a paired tool message. Historical messages can omit it.
pub const SUPPRESSION_METADATA: &str = "runtime.skip_cause";
/// The nested calls of a call, on the paired tool message of that call: a
/// list of [`NestedSummary`]. A message of a call with no nested call has no
/// such key. Read it with [`nested_calls`].
pub const NESTED_METADATA: &str = "runtime.nested_calls";

/// An identifier is never a filesystem path. Hosts choose storage locations.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Id(pub String);

/// Fencing identity, scoped to a lane. A round is a budget counter and is not
/// sufficient to distinguish retries, reopened owners or authorization answers.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct OperationId {
    pub lane: Id,
    pub owner: u64,
    pub run: u64,
    pub sequence: u64,
}

/// Issued only after the ownership claim commits. This is a fencing token,
/// not a substitute for the host's authentication or capability checks.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerToken {
    pub(crate) lane: Id,
    pub(crate) generation: u64,
    pub(crate) run: u64,
}
impl OwnerToken {
    pub fn generation(&self) -> u64 {
        self.generation
    }
    pub fn run(&self) -> u64 {
        self.run
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Message {
    pub id: Id,
    pub role: Role,
    #[serde(deserialize_with = "read_content")]
    pub content: Vec<Content>,
    /// Provider replay data, including signatures and encrypted reasoning.
    /// Compaction must retain these fields with their associated message.
    pub metadata: MessageMetadata,
}

// JSON arrays have no size hint. Do not retain four Content slots for one block.
fn read_content<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<Content>, D::Error> {
    Box::<[Content]>::deserialize(d).map(Vec::from)
}

/// The end of a nested call, in the result message of its parent call.
///
/// Exhaustive by design: a wildcard arm can hide a new end that means an
/// effect can exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NestedEnd {
    /// The tool of the call gave a receipt. `error`: the receipt is an error.
    Completed { error: bool },
    /// The call received a dispatch reservation, and its tool did not run.
    NotRun(NotRunCode),
    /// The call did not start.
    Skipped(SkipCauseCode),
    /// The result of the call is not known.
    Unknown,
}

/// One nested call in the result message of its parent call: the call with
/// the identity that the kernel made, and its end. The message does not keep
/// the result value of a nested call.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NestedSummary {
    pub call: Call,
    pub end: NestedEnd,
}

/// The nested calls of the call of a paired tool message, in the order of
/// the calls. The list is empty for a call with no nested call.
///
/// The kernel writes the list in the commit that writes the message. Thus
/// the list has the life of the message: it stays after the retention of
/// the round, and after an edit that keeps the message.
pub fn nested_calls(message: &Message) -> Result<Vec<NestedSummary>, Error> {
    let Some(value) = message.metadata.get(NESTED_METADATA) else {
        return Ok(Vec::new());
    };
    let list = Vec::<NestedSummary>::deserialize(value)
        .map_err(|error| Error::Operation(format!("invalid nested call list: {error}")))?;
    // The kernel writes no empty list, and only on a tool message.
    if list.is_empty() || message.role != Role::Tool {
        return Err(Error::Operation("invalid nested call list".into()));
    }
    Ok(list)
}

/// Trusted import provenance, independent of the provider's message roles.
/// Hosts name only actual input entries (person or external sender), never replay
/// or tool-attachment rows. Boundaries confer no authority.
/// No Deserialize: provider data cannot install these boundaries.
pub struct ImportedHistory {
    pub(crate) messages: Records<Message>,
    pub(crate) input_turns: Vec<usize>,
}
impl ImportedHistory {
    pub fn new(messages: Vec<Message>, input_turns: Vec<usize>) -> Result<Self, Error> {
        let messages = messages.into();
        validate_input_turns(&messages, &input_turns)?;
        Ok(Self {
            messages,
            input_turns,
        })
    }
}
/// Unclassified history is safe to execute, but supplies no regeneration target.
impl From<Vec<Message>> for ImportedHistory {
    fn from(messages: Vec<Message>) -> Self {
        Self {
            messages: messages.into(),
            input_turns: Vec::new(),
        }
    }
}
pub(crate) fn validate_input_turns(
    messages: &Records<Message>,
    turns: &[usize],
) -> Result<(), Error> {
    if turns.windows(2).any(|pair| pair[0] >= pair[1])
        || turns
            .iter()
            .any(|index| messages.get(*index).is_none_or(|m| m.role != Role::User))
    {
        return Err(Error::Operation("invalid trusted input boundary".into()));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Role {
    System,
    User,
    Assistant,
    Tool,
}

/// Exhaustive by design: new host or provider content uses
/// [`Content::Extension`], and streaming readers must decide a rule for each
/// kernel variant.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Content {
    Text(String),
    Image {
        mime: String,
        source: Value,
    },
    ToolCall(Call),
    ToolResult {
        call: Id,
        value: Value,
        error: bool,
    },
    /// Lossless ordered content that the host/provider understands.
    Extension {
        namespace: String,
        value: Value,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Call {
    pub id: Id,
    pub name: String,
    /// Keep malformed input instead of substituting empty arguments.
    pub arguments: Arguments,
    pub metadata: BTreeMap<String, Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Arguments {
    Complete(Value),
    /// Complete object arguments with their exact provider spelling. The
    /// kernel classifies this variant without parsing it.
    CompleteJson(JsonObjectText),
    Invalid {
        raw: String,
        reason: String,
    },
}

/// Trace seam for observing raw JSON argument validation and parsing.
/// Production code uses the zero-sized [`NoopParseTrace`].
pub trait ParseTrace {
    fn on_validation(&self, _bytes: usize) {}
    fn on_access(&self, _bytes: usize) {}
}

#[derive(Clone, Copy, Default)]
pub struct NoopParseTrace;
impl ParseTrace for NoopParseTrace {}

/// One validated JSON object string, with representation-sensitive equality.
/// Validation discards the parsed value; no second payload or cache is kept.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[serde(transparent)]
pub struct JsonObjectText(String);

impl JsonObjectText {
    pub fn new(text: String) -> Result<Self, serde_json::Error> {
        Self::new_with_trace(text, &NoopParseTrace)
    }

    /// Validate a JSON object string while notifying `trace`.
    pub fn new_with_trace(
        text: String,
        trace: &impl ParseTrace,
    ) -> Result<Self, serde_json::Error> {
        trace.on_validation(text.len());
        let value: Value = serde_json::from_str(&text)?;
        if !value.is_object() {
            return Err(serde::de::Error::custom(
                "tool arguments must be a JSON object",
            ));
        }
        Ok(Self(text))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for JsonObjectText {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let text = String::deserialize(deserializer)?;
        Self::new(text).map_err(serde::de::Error::custom)
    }
}

impl Arguments {
    pub fn is_complete(&self) -> bool {
        matches!(self, Self::Complete(_) | Self::CompleteJson(_))
    }

    /// Host semantic access. A raw object is parsed on each call; keep the
    /// returned value for the whole host operation. Never use in a kernel
    /// transition, equality check or serializer.
    pub fn parsed(&self) -> Option<std::borrow::Cow<'_, Value>> {
        self.parsed_with_trace(&NoopParseTrace)
    }

    /// Parse arguments while notifying `trace` when raw JSON text is decoded.
    pub fn parsed_with_trace(
        &self,
        trace: &impl ParseTrace,
    ) -> Option<std::borrow::Cow<'_, Value>> {
        match self {
            Self::Complete(value) => Some(std::borrow::Cow::Borrowed(value)),
            // The private constructor/deserializer already validated the string.
            // Keep a fallible boundary rather than panic if that contract changes.
            Self::CompleteJson(text) => {
                trace.on_access(text.as_str().len());
                serde_json::from_str(text.as_str())
                    .ok()
                    .map(std::borrow::Cow::Owned)
            }
            Self::Invalid { .. } => None,
        }
    }

    /// Wire replay without parsing. Invalid input is deliberately not promoted
    /// into a complete generated call.
    pub fn json_text(&self) -> Option<std::borrow::Cow<'_, str>> {
        match self {
            Self::Complete(value) => Some(std::borrow::Cow::Owned(value.to_string())),
            Self::CompleteJson(text) => Some(std::borrow::Cow::Borrowed(text.as_str())),
            Self::Invalid { .. } => None,
        }
    }
}

#[cfg(test)]
#[path = "argument_tests.rs"]
mod argument_tests;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ControlKind {
    Steer(Record<Message>),
    FollowUp(Record<Message>),
    /// Host-supplied untrusted data, without user-message or steering authority.
    Observation(Record<Message>),
    /// Message-free continuation issued only by a committed history edit.
    Retry(Value),
    /// Payload-free receipt; cannot be submitted as a new control.
    Erased(ControlClass),
    Pause,
    Resume,
    Cancel,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ControlClass {
    Steer,
    FollowUp,
    Observation,
    Retry,
    Pause,
    Resume,
    Cancel,
}
impl ControlKind {
    /// After application, the transcript shares this record with the control.
    pub(crate) fn message(&self) -> Option<&Record<Message>> {
        match self {
            Self::Steer(m) | Self::FollowUp(m) | Self::Observation(m) => Some(m),
            _ => None,
        }
    }

    pub fn class(&self) -> ControlClass {
        match self {
            Self::Steer(_) => ControlClass::Steer,
            Self::FollowUp(_) => ControlClass::FollowUp,
            Self::Observation(_) => ControlClass::Observation,
            Self::Retry(_) => ControlClass::Retry,
            Self::Erased(class) => class.clone(),
            Self::Pause => ControlClass::Pause,
            Self::Resume => ControlClass::Resume,
            Self::Cancel => ControlClass::Cancel,
        }
    }
}

/// Authenticated provenance is supplied by the host, never by model output.
/// This type deliberately has no Deserialize implementation.
#[derive(Clone, Debug)]
pub struct AdmittedControl {
    pub id: Id,
    pub lane: Id,
    pub principal: String,
    pub scope: String,
    pub kind: ControlKind,
}

/// Explicit operator recovery, authenticated and authorized by the host for
/// this lane and scope. Model output cannot deserialize this authority.
#[derive(Clone, Debug)]
pub struct AdmittedDismissal {
    pub id: Id,
    pub lane: Id,
    pub scope: String,
    pub principal: String,
    pub control: Id,
    pub reason: String,
}

/// Immutable audit fact and the receipt returned after its transaction commits.
/// The original control body and admitting principal remain in ControlRecord.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DismissalRecord {
    pub id: Id,
    pub principal: String,
    pub scope: String,
    pub reason: String,
    pub receipt: Receipt,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ControlRecord {
    /// Epoch immediately after this control invalidated work in its admission run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub barrier_epoch: Option<u64>,
    /// A current-run steer closes at termination if it has not been applied.
    /// Older checkpoints contain only transferable steering.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub run_bound: bool,
    pub id: Id,
    pub admission_run: u64,
    pub closed: bool,
    pub run: u64,
    pub sequence: u64,
    pub principal: String,
    pub scope: String,
    pub kind: ControlKind,
    pub applied: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Durability {
    Volatile,
    RestartSafe,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub id: Id,
    pub admission_run: u64,
    pub closed: bool,
    pub run: u64,
    pub sequence: u64,
    pub applied: bool,
    pub durability: Durability,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    pub rounds: u64,
    pub tools: u64,
    /// The number of tool calls that run at the same time. It holds for the
    /// calls of the model, and one more time for the nested calls of the
    /// round, for all parent calls together.
    pub parallel: usize,
    pub model_retries: u32,
    /// The number of nested calls that one parent call can make. The kernel
    /// refuses a call above it and records nothing. `tools` counts dispatch
    /// reservations only, so it does not bound a tool that repeats a call
    /// that the policy denies.
    #[serde(default = "Limits::default_nested")]
    pub nested: u64,
}
impl Limits {
    fn default_nested() -> u64 {
        1000
    }
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            rounds: 100,
            tools: 1000,
            parallel: 1,
            model_retries: 3,
            nested: Self::default_nested(),
        }
    }
}

/// A logical round is complete only after an accepted model result. Owner
/// replacement, malformed answers and steering cannot refresh these counters.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelBudget {
    pub round: u64,
    pub attempts_started: u64,
    pub transient_retries_used: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum BudgetReason {
    ModelRounds,
    ToolDispatches,
    ModelAttempts,
    ContextPreparations,
    ContextOverflow,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct BudgetRenewal {
    pub id: Id,
    pub principal: String,
    pub reason: String,
    pub limits: Limits,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelResult {
    pub message: Message,
    pub truncated: bool,
    pub usage: Value,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ModelFailure {
    pub message: String,
    pub transient: bool,
    pub output_started: bool,
    /// Canonical interrupted response, including opaque provider metadata.
    /// It is retained separately from executable model history.
    pub partial: Option<Message>,
    /// The host can reset its visible partial response before retrying.
    pub reset_supported: bool,
    pub retry_after_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum StreamResolution {
    Reset,
    Keep,
}

/// Precomputed safe projection, consumed only with a message control or Cancel.
/// Its operation references the raw InterruptedModel record, even if no visible
/// content can be projected into provider history.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PendingInterruption {
    pub operation: OperationId,
    pub message: Option<Message>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct InterruptedModel {
    pub operation: OperationId,
    /// Append-only transcript position at resolution, before any later control.
    pub message_count: usize,
    pub message: Message,
}

/// A grant binds the exact operation, epoch, run and current capability scope.
/// A host must reauthorize after restart; a persisted grant is not authority.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Grant {
    pub authorization: OperationId,
    pub run: u64,
    pub round: u64,
    pub epoch: u64,
    pub scope: String,
    pub policy_revision: String,
    pub call: Call,
    pub effect: EffectClass,
    pub parallel: bool,
    /// Trusted host authorization data bound to this exact grant. The kernel
    /// persists it unchanged through dispatch and uncertainty; model/tool output
    /// cannot replace it. Hosts validate their own versioned shape before use.
    #[serde(default)]
    pub host: Value,
}

/// Execution has its own identity; the authorization identity is retained so
/// the exact grant can be audited and an uncertain execution reconciled.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Dispatch {
    pub operation: OperationId,
    pub grant: Grant,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum EffectClass {
    ReadOnly,
    Idempotent { key: String },
    NonIdempotent,
}

/// Lifecycle state of a durable background job.
#[non_exhaustive]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Running,
    Completed { error: bool },
    Cancelled,
    Interrupted,
}

impl JobState {
    /// Return true while this job can still complete or be cancelled.
    pub fn is_active(self) -> bool {
        matches!(self, Self::Queued | Self::Running)
    }

    /// Return true once this job reached a final state.
    pub fn is_terminal(self) -> bool {
        !self.is_active()
    }
}

/// One background job recorded in a checkpoint.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct JobRecord {
    pub id: Id,
    pub short_id: String,
    pub call_id: Id,
    pub tool_name: String,
    pub label: String,
    pub round: u64,
    pub branch: u64,
    pub state: JobState,
    #[serde(default, skip_serializing_if = "Value::is_null")]
    pub metadata: Value,
}

/// Return true if `control` is a runtime background job observation.
pub fn is_job_observation(control: &ControlRecord) -> bool {
    let ControlKind::Observation(message) = &control.kind else {
        return false;
    };
    control.principal == JOB_PRINCIPAL
        && control
            .id
            .0
            .strip_prefix(JOB_RECEIPT_PREFIX)
            .is_some_and(|id| message.id.0.strip_prefix(JOB_MESSAGE_PREFIX) == Some(id))
}

/// Return true if `message` is a runtime background job observation message.
pub fn is_job_observation_message(message: &Message) -> bool {
    message.role == Role::User
        && message
            .id
            .0
            .strip_prefix(JOB_MESSAGE_PREFIX)
            .is_some_and(|suffix| !suffix.is_empty())
        && crate::input::source(message).is_some_and(|source| source.sender == "job")
}

/// Exhaustive by design: a wildcard arm can hide a new end that means an
/// effect can exist.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ToolOutcome {
    Completed {
        value: Value,
        error: bool,
        terminate: bool,
    },
    /// The call detached into a durable background job.
    /// `value` is the immediate handle result message for the model.
    Backgrounded { job: Box<JobRecord>, value: Value },
    /// The call received a dispatch reservation, and its tool did not run.
    /// `value` is the result message for the model.
    NotRun { value: Value, code: NotRunCode },
    /// The executor cannot establish whether an external effect completed.
    Uncertain { reason: String },
}

impl ToolOutcome {
    /// Return true when this outcome is known.
    pub fn is_known(&self) -> bool {
        !matches!(self, Self::Uncertain { .. })
    }
}

/// An unresolved execution retained after an explicitly authorized successor.
/// Projection into context is not a successful or failed execution result.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct UnknownRecord {
    pub dispatch: Dispatch,
    pub reason: String,
    /// The call that made this call, for a nested call. A nested call has no
    /// result message of its own: the result message of its parent call
    /// stands for it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Id>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Terminal {
    Completed,
    Cancelled,
    Budget,
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum AuthorizationAnswer {
    Granted,
    Waiting,
    Denied,
    Refused,
}

/// The host chooses the history contract explicitly; no consumer name selects it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum HistoryDisposition {
    Erase,
    Preserve,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum HistoryEdit {
    Clear(HistoryDisposition),
    Retract,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum EventKind {
    ContextIntent {
        request: crate::context::ContextRequest,
    },
    ContextResult {
        request: crate::context::ContextRequest,
        answer: crate::context::ContextAnswer,
    },
    ContextFailed {
        request: crate::context::ContextRequest,
        reason: String,
        continue_on_failure: bool,
    },
    Accepted {
        id: Id,
        run: u64,
        sequence: u64,
    },
    Transferred {
        id: Id,
        from: u64,
        to: u64,
    },
    Applied {
        id: Id,
        sequence: u64,
    },
    ModelIntent {
        operation: OperationId,
        round: u64,
        attempt: u32,
    },
    ModelResult {
        operation: OperationId,
        round: u64,
        usage: Value,
    },
    /// Diagnostic retained across overflow preparation/restart. Reducer
    /// decisions never read this event; hosts supply bounded, redacted text.
    ModelOverflow {
        operation: OperationId,
        round: u64,
        message: String,
    },
    ModelRetry {
        operation: OperationId,
        round: u64,
        delay_ms: u64,
        reset_partial: bool,
        /// Retained even when the provider failed before producing output.
        message: String,
    },
    ToolIntent {
        operation: OperationId,
        round: u64,
        call: Id,
        /// The call that made this call, for a nested call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<Id>,
    },
    ToolResult {
        operation: OperationId,
        round: u64,
        call: Id,
        /// The call that made this call, for a nested call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<Id>,
    },
    Suppressed {
        call: Id,
        reason: SuppressionCause,
        /// The call that made this call, for a nested call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<Id>,
    },
    ApprovalWaiting {
        call: Id,
        /// The call that made this call, for a nested call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<Id>,
    },
    /// A running call made a nested call. The later events of the nested call
    /// carry its `call` identity and the same `parent` identity.
    NestedCall {
        parent: Id,
        call: Id,
    },
    PolicyChanged {
        revision: String,
    },
    AuthorizationIntent {
        operation: OperationId,
        call: Id,
        policy_revision: String,
        /// The call that made this call, for a nested call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<Id>,
    },
    AuthorizationAnswered {
        operation: OperationId,
        policy_revision: String,
        answer: AuthorizationAnswer,
    },
    /// A call has an unknown result: at its receipt, or at a restart.
    RecoveryRequired {
        call: Id,
        dispatch: Box<Dispatch>,
        reason: String,
        /// The call that made this call, for a nested call.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent: Option<Id>,
    },
    StreamResolutionIntent {
        operation: OperationId,
        model: OperationId,
        resolution: StreamResolution,
    },
    StreamResolved {
        operation: OperationId,
        model: OperationId,
        resolution: StreamResolution,
    },
    ControlClosed {
        id: Id,
    },
    ControlDismissed(DismissalRecord),
    BudgetExhausted {
        reason: BudgetReason,
    },
    BudgetRenewed(BudgetRenewal),
    /// Original renewal identity retained after its explanation is erased.
    ErasedBudgetRenewal {
        id: Id,
        principal: String,
    },
    /// Original receipt retained after its operator explanation is erased.
    ErasedDismissal(DismissalRecord),
    HistoryEdited {
        kind: HistoryEdit,
        retained: usize,
    },
    JobStarted {
        job: Id,
        call: Id,
        tool: String,
    },
    JobCompleted {
        job: Id,
        state: JobState,
    },
    Paused,
    Finished(Terminal),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Event {
    pub sequence: u64,
    pub run: u64,
    pub epoch: u64,
    pub kind: EventKind,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("unsupported checkpoint schema {0}")]
    Schema(u32),
    #[error("control is not admitted for this lane and capability scope")]
    Admission,
    #[error("identifier reused with different content")]
    Conflict,
    #[error("stale or invalid operation: {0}")]
    Operation(String),
    #[error("storage: {0}")]
    Storage(String),
    #[error("execution owner is no longer current")]
    StaleOwner,
    #[error("lane already has an execution owner")]
    Busy,
}

/// Entry observation for a terminal lane, not a new terminal result. A later
/// admission/reconciliation may change it; workers still recheck the revision.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SuccessorBlock {
    NoPendingMessage,
    Budget,
    UnresolvedTools,
}
