//! Deterministic transitions. Call through a transactional store in production.
use crate::{
    protocol::*,
    records::{Record, Records},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Phase {
    Ready,
    Model {
        operation: OperationId,
        round: u64,
        epoch: u64,
        attempt: u32,
    },
    ModelFailed {
        model: OperationId,
        round: u64,
        epoch: u64,
        attempt: u32,
        failure: Record<ModelFailure>,
        resolved: bool,
        /// Presentation choice survives owner replacement; only its ticket changes.
        chosen_resolution: Option<StreamResolution>,
        resolving: Option<(OperationId, StreamResolution)>,
    },
    Tools,
    Finishing,
    Terminal(Terminal),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum ToolState {
    Pending,
    Authorizing,
    WaitingApproval,
    Prepared(Grant),
    Running(Dispatch),
    Done(ToolOutcome),
    Suppressed(SuppressionCause),
    Uncertain { dispatch: Dispatch, reason: String },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ToolRecord {
    pub round: u64,
    pub epoch: u64,
    pub call: Call,
    pub state: ToolState,
    pub authorization: Option<OperationId>,
    pub execution: Option<OperationId>,
    pub paired: bool,
    /// The known result that the tool of this call gave, while the state of
    /// the call is an unknown result because a nested call has an unknown
    /// result. [`Checkpoint::reconcile`] uses it. See
    /// [`Checkpoint::tool_result`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub held: Option<ToolOutcome>,
}

/// What a nested record keeps of the result value of its call.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum NestedValue {
    /// The record keeps the receipt only. The runner gave the value to the
    /// parent call, and the model sees the value only in the parent's result.
    NotKept,
}

/// The state of a nested call. It has the steps of [`ToolState`]. A completed
/// nested call has no value field: see [`NestedValue`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum NestedState {
    Pending,
    Authorizing,
    WaitingApproval,
    Prepared(Grant),
    Running(Dispatch),
    /// The receipt of a call that ran.
    Completed {
        error: bool,
        value: NestedValue,
    },
    /// The call received a dispatch reservation, and its tool did not run.
    NotRun(NotRunCode),
    Suppressed(SuppressionCause),
    Uncertain {
        dispatch: Dispatch,
        reason: String,
    },
}

impl NestedState {
    /// No dispatch reservation exists, and one can still follow.
    pub fn is_unstarted(&self) -> bool {
        self.step().is_unstarted()
    }

    pub fn is_running(&self) -> bool {
        matches!(self, Self::Running(_))
    }

    /// The call has a known end: a receipt or a suppression.
    pub fn is_settled(&self) -> bool {
        matches!(self.step(), Step::Settled)
    }
}

/// One call that a running call made: a nested call. The records are a list
/// of their own, so the list of the model's calls keeps its shape, and a
/// change of one nested call writes one record.
///
/// A nested call has the round and the epoch of its parent. It has no nested
/// calls of its own, and it gets no model message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct NestedRecord {
    /// The dispatch of the call that made this call.
    pub parent: OperationId,
    pub round: u64,
    pub epoch: u64,
    pub call: Call,
    pub state: NestedState,
    pub authorization: Option<OperationId>,
    pub execution: Option<OperationId>,
}

impl NestedRecord {
    /// The end of this call for a reader. `None`: the call has no end. It
    /// waits for its start, or it runs.
    pub fn end(&self) -> Option<NestedEnd> {
        match &self.state {
            NestedState::Completed { error, .. } => Some(NestedEnd::Completed { error: *error }),
            NestedState::NotRun(code) => Some(NestedEnd::NotRun(*code)),
            NestedState::Suppressed(cause) => Some(NestedEnd::Skipped(cause.projection().0)),
            NestedState::Uncertain { .. } => Some(NestedEnd::Unknown),
            _ => None,
        }
    }

    /// What the result message of the parent call keeps of this call. The
    /// commit that writes the message is the last time that the kernel reads
    /// the record. Thus a call with no end at that commit has a result that
    /// is not known.
    fn summary(&self) -> NestedSummary {
        NestedSummary {
            call: self.call.clone(),
            end: self.end().unwrap_or(NestedEnd::Unknown),
        }
    }
}

/// The list of the nested calls of the call with this dispatch reservation,
/// in the order of the calls. The result message of the call and the answer
/// of a close have the list from this one function.
fn nested_list(nested: &Records<NestedRecord>, parent: &OperationId) -> Vec<NestedSummary> {
    nested
        .iter()
        .filter(|record| record.parent == *parent)
        .map(NestedRecord::summary)
        .collect()
}

/// The answer of [`Checkpoint::nest_call`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum NestedAdmission {
    /// The kernel recorded the call with this identity.
    Recorded(Id),
    /// The kernel recorded nothing, and the call cannot start. The cause is
    /// [`SuppressionCause::ParentEnded`] if the parent call does not run. It
    /// is the cause of the control if the parent call is behind a steer or
    /// cancel barrier. It is [`SuppressionCause::NestedUnknown`] if an
    /// earlier nested call of the parent has an unknown result.
    Refused(SuppressionCause),
}

/// The step of a call. A call of the model and a nested call have the same
/// steps, so the kernel has one function for each transition, and that
/// function is generic over [`CallRecord`].
#[derive(Clone, Copy)]
pub(crate) enum Step<'a> {
    Pending,
    Authorizing,
    WaitingApproval,
    Prepared(&'a Grant),
    Running(&'a Dispatch),
    /// A known end: a result, a receipt or a suppression.
    Settled,
    Uncertain(&'a Dispatch, &'a str),
}

impl Step<'_> {
    /// The name of the step in the models and in a test message.
    fn name(self) -> &'static str {
        match self {
            Step::Pending => "pending",
            Step::Authorizing => "authorizing",
            Step::WaitingApproval => "waiting",
            Step::Prepared(_) => "prepared",
            Step::Running(_) => "running",
            Step::Settled => "done",
            Step::Uncertain(..) => "uncertain",
        }
    }
    /// No dispatch reservation exists, and one can still follow.
    pub(crate) fn is_unstarted(self) -> bool {
        matches!(
            self,
            Self::Pending | Self::Authorizing | Self::WaitingApproval | Self::Prepared(_)
        )
    }

    fn activity(self) -> Activity {
        match self {
            Self::Running(dispatch) => Activity::Running {
                parallel: dispatch.grant.parallel,
            },
            Self::Settled => Activity::Settled,
            _ => Activity::Open,
        }
    }
}

/// A transition that a call of the model and a nested call have in common.
pub(crate) enum Next {
    /// Back to the start. The call has no authorization operation.
    Pending,
    Authorizing(OperationId),
    WaitingApproval,
    Prepared(Grant),
    Running(Dispatch),
    Suppressed(SuppressionCause),
    Uncertain(Dispatch, String),
    /// The known result that the tool gave.
    Known(ToolOutcome),
}

/// What the shared transitions read and write of a call record. The two
/// record types are [`ToolRecord`], for a call of the model, and
/// [`NestedRecord`], for a call that a running call made.
pub(crate) trait CallRecord: Clone {
    /// The records of this kind in the checkpoint.
    fn of(checkpoint: &Checkpoint) -> &Records<Self>;
    fn of_mut(checkpoint: &mut Checkpoint) -> &mut Records<Self>;
    fn round(&self) -> u64;
    fn epoch(&self) -> u64;
    fn call(&self) -> &Call;
    /// The dispatch of the call that made this call. A call of the model
    /// has none.
    fn parent(&self) -> Option<&OperationId>;
    fn authorization(&self) -> Option<&OperationId>;
    fn execution(&self) -> Option<&OperationId>;
    /// Move the dispatch of an unknown result to a different lane.
    fn move_to(&mut self, lane: &Id);
    fn step(&self) -> Step<'_>;
    fn put(&mut self, next: Next);
}

/// The two state types have the same names for the steps that they share.
/// They differ in the known end: `$settled` matches it, `$not_run` matches a
/// call that did not run after dispatch, and `$known` makes it.
macro_rules! call_record {
    ($record:ident in $list:ident, $state:ident, parent: $parent:expr, settled: $settled:pat, not_run: $not_run:pat, known: $known:expr) => {
        impl $state {
            pub(crate) fn step(&self) -> Step<'_> {
                match self {
                    Self::Pending => Step::Pending,
                    Self::Authorizing => Step::Authorizing,
                    Self::WaitingApproval => Step::WaitingApproval,
                    Self::Prepared(grant) => Step::Prepared(grant),
                    Self::Running(dispatch) => Step::Running(dispatch),
                    Self::Uncertain { dispatch, reason } => Step::Uncertain(dispatch, reason),
                    Self::Suppressed(_) | $settled => Step::Settled,
                }
            }
            /// The name of the state in the models and in a test message.
            /// The two kinds of call have the same names.
            pub fn name(&self) -> &'static str {
                match self {
                    Self::Suppressed(_) => "suppressed",
                    $not_run => "not_run",
                    state => state.step().name(),
                }
            }
        }

        impl CallRecord for $record {
            fn of(checkpoint: &Checkpoint) -> &Records<Self> {
                &checkpoint.$list
            }
            fn of_mut(checkpoint: &mut Checkpoint) -> &mut Records<Self> {
                &mut checkpoint.$list
            }
            fn round(&self) -> u64 {
                self.round
            }
            fn epoch(&self) -> u64 {
                self.epoch
            }
            fn call(&self) -> &Call {
                &self.call
            }
            fn parent(&self) -> Option<&OperationId> {
                let parent: fn(&Self) -> Option<&OperationId> = $parent;
                parent(self)
            }
            fn authorization(&self) -> Option<&OperationId> {
                self.authorization.as_ref()
            }
            fn execution(&self) -> Option<&OperationId> {
                self.execution.as_ref()
            }
            fn move_to(&mut self, lane: &Id) {
                if let $state::Uncertain { dispatch, .. } = &mut self.state {
                    dispatch.operation.lane = lane.clone();
                    self.execution = Some(dispatch.operation.clone());
                }
            }
            fn step(&self) -> Step<'_> {
                self.state.step()
            }
            fn put(&mut self, next: Next) {
                let known: fn(ToolOutcome) -> $state = $known;
                self.state = match next {
                    Next::Pending => {
                        self.authorization = None;
                        $state::Pending
                    }
                    Next::Authorizing(operation) => {
                        self.authorization = Some(operation);
                        $state::Authorizing
                    }
                    Next::WaitingApproval => $state::WaitingApproval,
                    Next::Prepared(grant) => $state::Prepared(grant),
                    Next::Running(dispatch) => {
                        self.execution = Some(dispatch.operation.clone());
                        $state::Running(dispatch)
                    }
                    Next::Suppressed(cause) => $state::Suppressed(cause),
                    Next::Uncertain(dispatch, reason) => $state::Uncertain { dispatch, reason },
                    Next::Known(outcome) => known(outcome),
                };
            }
        }
    };
}

call_record!(
    ToolRecord in tools, ToolState,
    parent: |_| None,
    settled: Self::Done(_),
    not_run: Self::Done(ToolOutcome::NotRun { .. }),
    known: ToolState::Done
);
// The record of a nested call does not keep a result value.
call_record!(
    NestedRecord in nested, NestedState,
    parent: |nested| Some(&nested.parent),
    settled: Self::Completed { .. } | Self::NotRun(_),
    not_run: Self::NotRun(_),
    known: nested_outcome_state
);

fn nested_receipt(error: bool) -> NestedState {
    NestedState::Completed {
        error,
        value: NestedValue::NotKept,
    }
}

fn nested_outcome_state(outcome: ToolOutcome) -> NestedState {
    match outcome {
        ToolOutcome::Completed { error, .. } => nested_receipt(error),
        ToolOutcome::NotRun { code, .. } => NestedState::NotRun(code),
        ToolOutcome::Uncertain { .. } => nested_receipt(true),
    }
}

/// A call with a dispatch and no known end. See
/// [`Checkpoint::open_dispatches`].
pub struct OpenDispatch<'a> {
    pub dispatch: &'a Dispatch,
    /// The reason of an unknown result. A call that runs has none.
    pub unknown: Option<&'a str>,
    /// The dispatch of the call that made this call, for a nested call.
    pub parent: Option<&'a OperationId>,
}

/// The result of one pass of the scheduler over the calls of one kind.
enum Pass {
    Perform(Box<OperationEffect>),
    /// The pass changed a call. The scheduler starts again.
    Again,
    Idle,
}

/// A call that waits for the answer to its authorization.
#[derive(Clone, Copy)]
enum Awaiting {
    Tool(usize),
    Nested(usize),
}

/// What the order rule and the parallel rule read of one call.
#[derive(Clone, Copy)]
enum Activity {
    /// No known end and no dispatch that runs.
    Open,
    Running {
        parallel: bool,
    },
    Settled,
}

/// The parallel limit and the exclusive rule for one more dispatch in `scope`.
fn capacity_allows(scope: impl Iterator<Item = Activity>, grant: &Grant, limit: usize) -> bool {
    let mut running = 0usize;
    let mut exclusive = false;
    for activity in scope {
        if let Activity::Running { parallel } = activity {
            running += 1;
            exclusive |= !parallel;
        }
    }
    running < limit && !exclusive && (grant.parallel || running == 0)
}

/// The order rule: each earlier call is settled, or it runs in parallel.
fn order_allows(mut earlier: impl Iterator<Item = Activity>, grant: &Grant) -> bool {
    !earlier.any(|activity| match activity {
        Activity::Settled => false,
        Activity::Running { parallel } => !(parallel && grant.parallel),
        Activity::Open => true,
    })
}

/// Text of the unknown result that a nested call gives to its parent call.
fn nested_unknown(call: &Id, reason: &str) -> String {
    format!("nested call {} has an unknown result: {reason}", call.0)
}

/// A lane checkpoint includes controls for a serialized successor. Completion
/// and admission mutate this same record, so neither can lose an instruction.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Checkpoint {
    pub version: u32,
    pub lane: Id,
    pub scope: String,
    pub run: u64,
    pub owner_generation: u64,
    pub owner_active: bool,
    pub next_operation: u64,
    /// Last allocated identities; history pruning never resets them.
    pub next_control: u64,
    pub next_event: u64,
    pub policy_revision: String,
    pub epoch: u64,
    pub phase: Phase,
    pub limits: Limits,
    #[serde(default)]
    pub(crate) execution_policy: crate::policy::ExecutionPolicy,
    pub rounds: u64,
    pub dispatched: u64,
    /// A consumed Retry funds the next model context, not another run.
    pub retry_context: bool,
    pub paused: bool,
    pub cancel_requested: bool,
    pub budget_blocked: bool,
    pub budget_reason: Option<BudgetReason>,
    pub model_budget: Option<ModelBudget>,
    pub messages: Records<Message>,
    /// Indices of imported/applied person or external inputs, not replay-only user rows.
    pub(crate) input_turns: Vec<usize>,
    pub context: Option<crate::context::ContextState>,
    pub controls: Records<ControlRecord>,
    pub tools: Records<ToolRecord>,
    /// The calls that running calls made, in the order of the calls. A record
    /// stays as long as the round of its parent call stays in `tools`.
    #[serde(default, skip_serializing_if = "Records::is_empty")]
    pub nested: Records<NestedRecord>,
    /// Historical uncertainty is retained independently of the active batch.
    #[serde(default)]
    pub unknown_archive: Records<UnknownRecord>,
    pub erased_unknown: Vec<crate::edits::UnknownAudit>,
    pub interrupted: Records<InterruptedModel>,
    pub pending_interruption: Option<Record<PendingInterruption>>,
    pub events: Records<Event>,
    /// Versioned host context, kept separate from model-visible messages.
    pub host: crate::host_value::HostValue,
}

/// Typed ownership view derived from the persisted checkpoint fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerState {
    Idle { generation: u64 },
    Active { generation: u64 },
}

/// Typed budget view derived from the persisted checkpoint fields.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BudgetState {
    Available,
    Exhausted(Option<BudgetReason>),
}

/// External operation that a host must execute after its intent commits.
#[derive(Clone, Debug, PartialEq)]
pub enum OperationEffect {
    PrepareContext(crate::context::ContextRequest),
    Model {
        operation: OperationId,
        run: u64,
        round: u64,
        epoch: u64,
        attempt: u32,
    },
    Authorize {
        operation: OperationId,
        policy_revision: String,
        run: u64,
        round: u64,
        epoch: u64,
        scope: String,
        call: Call,
    },
    Execute(Dispatch),
    ResolveStream {
        operation: OperationId,
        model: OperationId,
        resolution: StreamResolution,
        partial: Option<Message>,
    },
}

/// Scheduler outcome from advancing a checkpoint.
// Keeping `OperationEffect` inline avoids a heap allocation on each scheduler step.
#[allow(clippy::large_enum_variant)]
#[derive(Clone, Debug, PartialEq)]
pub enum NextAction {
    Perform(OperationEffect),
    Wait,
    Finished(Terminal),
}

#[derive(Clone, Debug, PartialEq)]
pub enum Effect {
    PrepareContext(crate::context::ContextRequest),
    Model {
        operation: OperationId,
        run: u64,
        round: u64,
        epoch: u64,
        attempt: u32,
    },
    Authorize {
        operation: OperationId,
        policy_revision: String,
        run: u64,
        round: u64,
        epoch: u64,
        scope: String,
        call: Call,
    },
    Execute(Dispatch),
    ResolveStream {
        operation: OperationId,
        model: OperationId,
        resolution: StreamResolution,
        partial: Option<Message>,
    },
    Wait,
    Finished(Terminal),
}

impl From<OperationEffect> for Effect {
    fn from(effect: OperationEffect) -> Self {
        match effect {
            OperationEffect::PrepareContext(request) => Self::PrepareContext(request),
            OperationEffect::Model {
                operation,
                run,
                round,
                epoch,
                attempt,
            } => Self::Model {
                operation,
                run,
                round,
                epoch,
                attempt,
            },
            OperationEffect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => Self::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            },
            OperationEffect::Execute(dispatch) => Self::Execute(dispatch),
            OperationEffect::ResolveStream {
                operation,
                model,
                resolution,
                partial,
            } => Self::ResolveStream {
                operation,
                model,
                resolution,
                partial,
            },
        }
    }
}

impl From<NextAction> for Effect {
    fn from(action: NextAction) -> Self {
        match action {
            NextAction::Perform(effect) => effect.into(),
            NextAction::Wait => Self::Wait,
            NextAction::Finished(terminal) => Self::Finished(terminal),
        }
    }
}

impl From<Effect> for NextAction {
    fn from(effect: Effect) -> Self {
        match effect {
            Effect::PrepareContext(request) => {
                Self::Perform(OperationEffect::PrepareContext(request))
            }
            Effect::Model {
                operation,
                run,
                round,
                epoch,
                attempt,
            } => Self::Perform(OperationEffect::Model {
                operation,
                run,
                round,
                epoch,
                attempt,
            }),
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => Self::Perform(OperationEffect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            }),
            Effect::Execute(dispatch) => Self::Perform(OperationEffect::Execute(dispatch)),
            Effect::ResolveStream {
                operation,
                model,
                resolution,
                partial,
            } => Self::Perform(OperationEffect::ResolveStream {
                operation,
                model,
                resolution,
                partial,
            }),
            Effect::Wait => Self::Wait,
            Effect::Finished(terminal) => Self::Finished(terminal),
        }
    }
}

impl Checkpoint {
    pub fn new(
        lane: Id,
        scope: String,
        history: impl Into<ImportedHistory>,
        limits: Limits,
    ) -> Self {
        let ImportedHistory {
            messages,
            input_turns,
        } = history.into();
        Self {
            version: SCHEMA_VERSION,
            lane,
            scope,
            run: 1,
            owner_generation: 0,
            owner_active: false,
            next_operation: 0,
            next_control: 0,
            next_event: 0,
            policy_revision: "initial".into(),
            epoch: 0,
            phase: Phase::Ready,
            limits,
            execution_policy: crate::policy::ExecutionPolicy::default(),
            rounds: 0,
            dispatched: 0,
            retry_context: false,
            paused: false,
            cancel_requested: false,
            budget_blocked: false,
            budget_reason: None,
            model_budget: None,
            messages,
            input_turns,
            context: None,
            controls: Records::new(),
            tools: Records::new(),
            nested: Records::new(),
            unknown_archive: Records::new(),
            erased_unknown: Vec::new(),
            interrupted: Records::new(),
            pending_interruption: None,
            events: Records::new(),
            host: Value::Null.into(),
        }
    }

    /// Imported or empty history at rest, before the first owned run. No
    /// synthetic model result or Finished event is needed to make it idle.
    pub fn new_closed(
        lane: Id,
        scope: String,
        history: impl Into<ImportedHistory>,
        limits: Limits,
    ) -> Self {
        let mut state = Self::new(lane, scope, history, limits);
        state.run = 0;
        state.phase = Phase::Terminal(Terminal::Completed);
        state
    }

    pub fn input_turns(&self) -> &[usize] {
        &self.input_turns
    }

    /// Return the coupled ownership state for this checkpoint.
    pub fn owner_state(&self) -> OwnerState {
        if self.owner_active {
            OwnerState::Active {
                generation: self.owner_generation,
            }
        } else {
            OwnerState::Idle {
                generation: self.owner_generation,
            }
        }
    }

    /// Return the coupled budget state for this checkpoint.
    pub fn budget_state(&self) -> BudgetState {
        if self.budget_blocked {
            BudgetState::Exhausted(self.budget_reason.clone())
        } else {
            BudgetState::Available
        }
    }

    /// An admitted message needs the lane's owner to continue, unless an active
    /// model or an explicit recovery/suspension boundary blocks it. Hosts use
    /// this after reading Runtime::revision and recheck that revision before
    /// sleeping. This does not acquire ownership or authorize a successor.
    pub fn has_runnable_continuation(&self) -> bool {
        if matches!(self.phase, Phase::Terminal(_)) {
            return self.successor_blocker().is_none();
        }
        self.controls
            .iter()
            .any(|c| !c.applied && !c.closed && self.execution_policy.continuation_input(&c.kind))
            && !matches!(self.phase, Phase::Model { .. })
            && !self.budget_blocked
            && !self
                .tools
                .iter()
                .any(|t| matches!(t.state, ToolState::Uncertain { .. }))
            && (matches!(self.phase, Phase::Terminal(_))
                || (!self.paused && !self.cancel_requested))
    }

    pub fn validate(&self) -> Result<(), Error> {
        validate_input_turns(&self.messages, &self.input_turns)?;
        if self.version != SCHEMA_VERSION {
            return Err(Error::Schema(self.version));
        }
        // Saturated counters are invalid. A transaction that exhausts an event
        // counter is refused before commit/effect delivery, never wrapped.
        if self.next_control == u64::MAX
            || self.next_event == u64::MAX
            || self
                .controls
                .iter()
                .any(|c| c.sequence == 0 || c.sequence > self.next_control)
            || self
                .events
                .iter()
                .any(|e| e.sequence == 0 || e.sequence > self.next_event)
            || self
                .controls
                .records()
                .windows(2)
                .any(|pair| pair[0].sequence >= pair[1].sequence)
            || self
                .events
                .records()
                .windows(2)
                .any(|pair| pair[0].sequence >= pair[1].sequence)
        {
            return Err(Error::Operation(
                "invalid or exhausted history sequence".into(),
            ));
        }
        self.validate_nested()?;
        self.validate_barriers()?;
        for control in &self.controls {
            crate::input::validate_control(&control.kind)?;
            if control.run_bound
                && (control.run != control.admission_run
                    || control.kind.class() != ControlClass::Steer)
            {
                return Err(Error::Operation("invalid run-bound steering record".into()));
            }
            if matches!(control.kind, ControlKind::Erased(_)) && !control.applied && !control.closed
            {
                return Err(Error::Operation("actionable erased control".into()));
            }
        }
        let mut archived_operations = BTreeSet::new();
        for record in &self.unknown_archive {
            if record.dispatch.operation.lane != self.lane
                || record.dispatch.operation.run >= self.run
                || !archived_operations.insert((
                    record.dispatch.operation.run,
                    record.dispatch.operation.owner,
                    record.dispatch.operation.sequence,
                ))
            {
                return Err(Error::Operation("invalid unknown execution archive".into()));
            }
        }
        for record in &self.erased_unknown {
            if record.operation.lane != self.lane
                || record.operation.run > self.run
                || record.call.0.is_empty()
                || record.tool.is_empty()
                || !archived_operations.insert((
                    record.operation.run,
                    record.operation.owner,
                    record.operation.sequence,
                ))
            {
                return Err(Error::Operation("invalid erased unknown audit".into()));
            }
        }
        let mut dismissal_ids = BTreeSet::new();
        let mut dismissed_controls = BTreeSet::new();
        for event in &self.events {
            if let EventKind::ControlDismissed(record) | EventKind::ErasedDismissal(record) =
                &event.kind
            {
                let receipt = &record.receipt;
                if record.id.0.is_empty()
                    || record.principal.trim().is_empty()
                    || (record.reason.trim().is_empty()
                        && !matches!(event.kind, EventKind::ErasedDismissal(_)))
                    || record.scope != self.scope
                    || !dismissal_ids.insert(&record.id)
                    || !dismissed_controls.insert(&receipt.id)
                    || !receipt.closed
                    || receipt.applied
                    || !self.controls.iter().any(|control| {
                        control.id == receipt.id
                            && control.closed
                            && !control.applied
                            && control.sequence == receipt.sequence
                            && control.run == receipt.run
                            && control.admission_run == receipt.admission_run
                            && control.scope == record.scope
                    })
                {
                    return Err(Error::Operation("invalid dismissal audit record".into()));
                }
            }
        }
        if self
            .interrupted
            .iter()
            .any(|raw| raw.message_count > self.messages.len())
        {
            return Err(Error::Operation(
                "interrupted position exceeds transcript".into(),
            ));
        }
        if let Some(pending) = &self.pending_interruption {
            let Some(raw) = self
                .interrupted
                .iter()
                .find(|r| r.operation == pending.operation)
            else {
                return Err(Error::Operation(
                    "missing pending interruption record".into(),
                ));
            };
            // A pending partial never crosses an appended message: an accepted
            // answer clears it, while a message control consumes it first.
            if raw.message_count != self.messages.len() {
                return Err(Error::Operation(
                    "pending interruption position changed".into(),
                ));
            }
            if pending.message != crate::interrupted::projection(&raw.operation, &raw.message)? {
                return Err(Error::Operation(
                    "invalid pending interruption projection".into(),
                ));
            }
        }
        for (index, message) in self.messages.iter().enumerate() {
            if crate::interrupted::is_interrupted(message) {
                let operation: OperationId =
                    serde_json::from_value(message.metadata[crate::interrupted::NAMESPACE].clone())
                        .map_err(|e| Error::Operation(e.to_string()))?;
                if !self
                    .interrupted
                    .iter()
                    .any(|raw| raw.operation == operation && raw.message_count == index)
                {
                    return Err(Error::Operation(
                        "projected interruption position changed".into(),
                    ));
                }
            }
        }
        if let Some(context) = &self.context {
            context.validate(&self.messages)?;
        }
        if let Phase::Model { round, attempt, .. } | Phase::ModelFailed { round, attempt, .. } =
            &self.phase
        {
            if !self.model_budget.as_ref().is_some_and(|budget| {
                budget.round == *round
                    && budget.attempts_started > 0
                    && budget.transient_retries_used == *attempt
                    && u64::from(*attempt) < budget.attempts_started
            }) {
                return Err(Error::Operation(
                    "missing or inconsistent model attempt budget".into(),
                ));
            }
        }
        if let Phase::ModelFailed {
            chosen_resolution,
            resolving,
            ..
        } = &self.phase
        {
            if chosen_resolution.is_none()
                || resolving
                    .as_ref()
                    .is_some_and(|(_, mode)| Some(mode) != chosen_resolution.as_ref())
            {
                return Err(Error::Operation(
                    "missing or conflicting presentation choice".into(),
                ));
            }
        }
        if self.limits.parallel == 0 || self.lane.0.is_empty() || self.scope.is_empty() {
            return Err(Error::Operation(
                "empty lane/scope or zero concurrency".into(),
            ));
        }
        Ok(())
    }

    /// A nested call exists only for a call that started. It can start only
    /// while that call runs, and it runs only while that call has no known end.
    fn validate_nested(&self) -> Result<(), Error> {
        // Only a call with an unknown result holds a result of its tool.
        if self
            .tools
            .iter()
            .any(|tool| tool.held.is_some() && !matches!(tool.state, ToolState::Uncertain { .. }))
        {
            return Err(Error::Operation("invalid held tool result".into()));
        }
        if self.nested.is_empty() {
            return Ok(());
        }
        let parents: std::collections::BTreeMap<_, _> = self
            .tools
            .iter()
            .filter_map(|tool| Some((tool.execution.as_ref()?, tool)))
            .collect();
        let mut identities = BTreeSet::new();
        // The parents with a nested call that can still start, and those
        // with a nested call that has an unknown result.
        let (mut open, mut unknown) = (BTreeSet::new(), BTreeSet::new());
        for nested in &self.nested {
            let valid = parents.get(&nested.parent).is_some_and(|parent| {
                let runs = matches!(parent.state, ToolState::Running(_));
                nested.round == parent.round
                    && nested.epoch == parent.epoch
                    && match &nested.state {
                        state if state.is_unstarted() => runs,
                        // The host reconciles a nested call before its
                        // parent, so no parent has a known result here.
                        NestedState::Running(_) | NestedState::Uncertain { .. } => {
                            runs || matches!(parent.state, ToolState::Uncertain { .. })
                        }
                        _ => true,
                    }
            }) && !nested.call.id.0.is_empty()
                && identities.insert((&nested.parent, &nested.call.id));
            if !valid {
                return Err(Error::Operation("invalid nested tool record".into()));
            }
            if nested.state.is_unstarted() {
                open.insert(&nested.parent);
            } else if matches!(nested.state, NestedState::Uncertain { .. }) {
                unknown.insert(&nested.parent);
            }
        }
        // An unknown nested result ends the nested calls of its parent.
        if !open.is_disjoint(&unknown) {
            return Err(Error::Operation("invalid nested tool record".into()));
        }
        Ok(())
    }

    fn validate_barriers(&self) -> Result<(), Error> {
        let mut referenced = BTreeSet::new();
        let suppressed = self
            .tools
            .iter()
            .filter_map(|tool| match &tool.state {
                ToolState::Suppressed(cause) => Some((cause, tool.epoch, &tool.execution)),
                _ => None,
            })
            .chain(self.nested.iter().filter_map(|nested| match &nested.state {
                NestedState::Suppressed(cause) => Some((cause, nested.epoch, &nested.execution)),
                _ => None,
            }));
        for (cause, epoch, execution) in suppressed {
            if execution.is_some() {
                return Err(Error::Operation(
                    "suppressed tool has a dispatch reservation".into(),
                ));
            }
            let (id, steer) = match cause {
                SuppressionCause::Steer(id) => (id, true),
                SuppressionCause::Cancel(id) => (id, false),
                _ => continue,
            };
            let epoch = epoch
                .checked_add(1)
                .ok_or_else(|| Error::Operation("invalid suppression epoch".into()))?;
            referenced.insert((epoch, id, steer));
        }
        let mut last = 0;
        for control in &self.controls {
            let Some(epoch) = control.barrier_epoch else {
                continue;
            };
            let steer = match control.kind.class() {
                ControlClass::Steer => true,
                ControlClass::Cancel => false,
                _ => return Err(Error::Operation("invalid control barrier kind".into())),
            };
            if epoch <= last || epoch > self.epoch || control.admission_run > self.run {
                return Err(Error::Operation("invalid control barrier epoch".into()));
            }
            last = epoch;
            if control.admission_run == self.run {
                referenced.remove(&(epoch, &control.id, steer));
            }
        }
        if !referenced.is_empty() {
            return Err(Error::Operation("missing suppression control".into()));
        }
        Ok(())
    }

    /// Authenticated host configuration may change only before this run's first
    /// intent. Recovery never makes an already-started run fresh again. Hosts
    /// configure a successor in its start transaction, before dispatch can race.
    pub fn configure_run_limits(
        &mut self,
        owner: &OwnerToken,
        limits: Limits,
    ) -> Result<(), Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if limits.parallel == 0
            || !matches!(self.phase, Phase::Ready | Phase::Finishing)
            || self.rounds != 0
            || self.dispatched != 0
            || self.model_budget.is_some()
            || self.events.iter().any(|event| {
                event.run == self.run
                    && matches!(
                        event.kind,
                        EventKind::ContextIntent { .. }
                            | EventKind::ModelIntent { .. }
                            | EventKind::AuthorizationIntent { .. }
                            | EventKind::ToolIntent { .. }
                            | EventKind::StreamResolutionIntent { .. }
                    )
            })
        {
            return Err(Error::Operation(
                "run limits require a fresh run before its first intent".into(),
            ));
        }
        self.limits = limits;
        Ok(())
    }

    pub fn execution_policy(&self) -> &crate::policy::ExecutionPolicy {
        &self.execution_policy
    }

    /// Hosting policy is fixed before any admission or execution on this lane.
    pub fn configure_execution_policy(
        &mut self,
        policy: crate::policy::ExecutionPolicy,
    ) -> Result<(), Error> {
        if self.owner_generation != 0
            || self.next_operation != 0
            || self.next_event != 0
            || self.next_control != 0
        {
            return Err(Error::Operation(
                "execution policy must be configured on a new lane".into(),
            ));
        }
        self.execution_policy = policy;
        Ok(())
    }

    pub(crate) fn event(&mut self, kind: EventKind) {
        self.next_event = self.next_event.saturating_add(1);
        self.events.push(Event {
            sequence: self.next_event,
            run: self.run,
            epoch: self.epoch,
            kind,
        });
    }

    pub fn claim_owner(&mut self) -> Result<OwnerToken, Error> {
        self.validate()?;
        if self.owner_active {
            return Err(Error::Busy);
        }
        self.owner_generation = self
            .owner_generation
            .checked_add(1)
            .ok_or_else(|| Error::Operation("owner generation exhausted".into()))?;
        self.owner_active = true;
        Ok(OwnerToken {
            lane: self.lane.clone(),
            generation: self.owner_generation,
            run: self.run,
        })
    }

    pub fn owns(&self, owner: &OwnerToken) -> bool {
        self.owner_active
            && owner.lane == self.lane
            && owner.generation == self.owner_generation
            && owner.run == self.run
    }

    pub(crate) fn current_operation(&self, operation: &OperationId) -> bool {
        self.owner_active
            && operation.lane == self.lane
            && operation.run == self.run
            && operation.owner == self.owner_generation
            && operation.sequence > 0
            && operation.sequence <= self.next_operation
    }

    pub(crate) fn fresh_operation(&mut self) -> Result<OperationId, Error> {
        self.next_operation = self
            .next_operation
            .checked_add(1)
            .ok_or_else(|| Error::Operation("operation identity exhausted".into()))?;
        Ok(OperationId {
            lane: self.lane.clone(),
            owner: self.owner_generation,
            run: self.run,
            sequence: self.next_operation,
        })
    }

    pub fn release_owner(&mut self, owner: &OwnerToken) -> Result<(), Error> {
        if self.owns(owner) {
            self.recover()?;
            if let Some(keep) = self.retained_tool_rounds() {
                self.retain_tool_rounds(&keep);
            }
        }
        Ok(())
    }

    /// Only at owner release or Runtime::open, after recovery. Active observers
    /// retain their older checkpoint; no list index moves inside an owned run.
    /// A whole round stays if any record still needs pairing or recovery.
    pub(crate) fn retained_tool_rounds(&self) -> Option<BTreeSet<u64>> {
        let retained: BTreeSet<_> = self
            .tools
            .iter()
            .filter(|tool| {
                !tool.paired
                    || !matches!(
                        tool.state,
                        ToolState::Done(ToolOutcome::Completed { .. } | ToolOutcome::NotRun { .. })
                            | ToolState::Suppressed(_)
                    )
            })
            .map(|tool| tool.round)
            .collect();
        self.tools
            .iter()
            .any(|tool| !retained.contains(&tool.round))
            .then_some(retained)
    }

    /// Remove each round that [`Self::retained_tool_rounds`] does not keep. A
    /// nested record goes with the round of its parent call.
    pub(crate) fn retain_tool_rounds(&mut self, keep: &BTreeSet<u64>) {
        self.tools.retain(|tool| keep.contains(&tool.round));
        self.nested.retain(|nested| keep.contains(&nested.round));
    }

    /// Stable external message identity cannot alias history or pending input.
    /// There are no synthetic calls and no provider call-ID prefix to reserve.
    fn check_observation_identity(&self, observation: &Message) -> Result<(), Error> {
        let pending = self
            .controls
            .iter()
            .filter(|c| !c.applied && !c.closed)
            .filter_map(|c| match &c.kind {
                ControlKind::Observation(m) | ControlKind::Steer(m) | ControlKind::FollowUp(m) => {
                    Some(m)
                }
                _ => None,
            });
        if self
            .messages
            .iter()
            .chain(pending)
            .chain(
                self.pending_interruption
                    .iter()
                    .filter_map(|p| p.message.as_ref()),
            )
            .any(|message| message.id == observation.id)
        {
            return Err(Error::Operation(
                "observation identity collides with lane history or pending input".into(),
            ));
        }
        Ok(())
    }

    pub fn admit(&mut self, c: AdmittedControl, durability: Durability) -> Result<Receipt, Error> {
        if matches!(c.kind, ControlKind::Erased(_))
            || (matches!(c.kind, ControlKind::Retry(_))
                && !self.controls.iter().any(|old| old.id == c.id))
        {
            return Err(Error::Admission);
        }
        self.admit_inner(c, durability, false)
    }

    /// Admit a steer that may only be applied in the currently owned run.
    pub fn admit_current_steer(
        &mut self,
        c: AdmittedControl,
        durability: Durability,
    ) -> Result<Receipt, Error> {
        if !matches!(c.kind, ControlKind::Steer(_)) {
            return Err(Error::Admission);
        }
        self.admit_inner(c, durability, true)
    }

    pub(crate) fn admit_inner(
        &mut self,
        c: AdmittedControl,
        durability: Durability,
        run_bound: bool,
    ) -> Result<Receipt, Error> {
        self.validate()?;
        crate::input::validate_control(&c.kind)?;
        if c.lane != self.lane
            || c.scope != self.scope
            || c.principal.is_empty()
            || c.id.0.is_empty()
        {
            return Err(Error::Admission);
        }
        if let Some(old) = self.controls.iter().find(|r| r.id == c.id) {
            let body_matches = match &old.kind {
                ControlKind::Erased(class) => *class == c.kind.class(),
                kind => *kind == c.kind,
            };
            if old.principal != c.principal
                || old.scope != c.scope
                || !body_matches
                || old.run_bound != run_bound
            {
                return Err(Error::Conflict);
            }
            return Ok(Receipt {
                id: old.id.clone(),
                admission_run: old.admission_run,
                closed: old.closed,
                run: old.run,
                sequence: old.sequence,
                applied: old.applied,
                durability,
            });
        }
        if run_bound && (matches!(self.phase, Phase::Terminal(_)) || self.cancel_requested) {
            return Err(Error::Operation("the run has ended".into()));
        }
        if let ControlKind::Observation(observation) = &c.kind {
            self.check_observation_identity(observation)?;
        }
        let late = matches!(self.phase, Phase::Terminal(_));
        let context_input = matches!(
            c.kind,
            ControlKind::Steer(_)
                | ControlKind::FollowUp(_)
                | ControlKind::Observation(_)
                | ControlKind::Retry(_)
        );
        let closed = late && !context_input;
        let run = self.run + u64::from(late && context_input);
        let sequence = self
            .next_control
            .checked_add(1)
            .filter(|sequence| *sequence < u64::MAX)
            .ok_or_else(|| Error::Operation("control sequence exhausted".into()))?;
        // Admission is the barrier, application is a later context transition.
        let barrier_epoch = if !closed
            && run == self.run
            && matches!(c.kind, ControlKind::Steer(_) | ControlKind::Cancel)
        {
            self.epoch = self
                .epoch
                .checked_add(1)
                .ok_or_else(|| Error::Operation("control epoch exhausted".into()))?;
            Some(self.epoch)
        } else {
            None
        };
        self.next_control = sequence;
        if !closed && run == self.run {
            match c.kind {
                ControlKind::Pause => self.paused = true,
                ControlKind::Resume => self.paused = false,
                ControlKind::Cancel => self.cancel_requested = true,
                _ => {}
            }
        }
        self.controls.push(ControlRecord {
            barrier_epoch,
            run_bound,
            id: c.id.clone(),
            admission_run: self.run,
            closed,
            run,
            sequence,
            principal: c.principal,
            scope: c.scope,
            kind: c.kind,
            applied: false,
        });
        if closed {
            self.event(EventKind::ControlClosed { id: c.id.clone() });
        } else {
            self.event(EventKind::Accepted {
                id: c.id.clone(),
                run,
                sequence,
            });
        }
        Ok(Receipt {
            id: c.id,
            admission_run: self.run,
            closed,
            run,
            sequence,
            applied: false,
            durability,
        })
    }

    /// Close an accepted, unapplied instruction without applying or transferring
    /// it. Cancel and effect reconciliation must already have settled this lane.
    /// A repeat returns the original audit receipt, even after later execution.
    pub fn dismiss_control(
        &mut self,
        request: AdmittedDismissal,
        durability: Durability,
    ) -> Result<DismissalRecord, Error> {
        self.validate()?;
        if request.lane != self.lane
            || request.scope != self.scope
            || request.principal.trim().is_empty()
            || request.reason.trim().is_empty()
            || request.id.0.is_empty()
            || request.control.0.is_empty()
        {
            return Err(Error::Admission);
        }
        if let Some((old, erased)) = self.events.iter().find_map(|event| match &event.kind {
            EventKind::ControlDismissed(old) | EventKind::ErasedDismissal(old)
                if old.id == request.id =>
            {
                Some((old, matches!(event.kind, EventKind::ErasedDismissal(_))))
            }
            _ => None,
        }) {
            return if old.principal == request.principal
                && old.scope == request.scope
                && (erased || old.reason == request.reason)
                && old.receipt.id == request.control
            {
                Ok(old.clone())
            } else {
                Err(Error::Conflict)
            };
        }
        if self.owner_active
            || !matches!(self.phase, Phase::Terminal(_))
            || self.tools.iter().any(|tool| {
                matches!(
                    tool.state,
                    ToolState::Running(_) | ToolState::Uncertain { .. }
                )
            })
        {
            return Err(Error::Operation("dismissal requires a settled lane".into()));
        }
        let control = self
            .controls
            .select_mut(|c| c.id == request.control)
            .next()
            .ok_or_else(|| Error::Operation("unknown control to dismiss".into()))?;
        if control.applied || control.closed {
            return Err(Error::Conflict);
        }
        control.closed = true;
        let record = DismissalRecord {
            id: request.id,
            principal: request.principal,
            scope: request.scope,
            reason: request.reason,
            receipt: Receipt {
                id: control.id.clone(),
                admission_run: control.admission_run,
                run: control.run,
                sequence: control.sequence,
                closed: true,
                applied: false,
                durability,
            },
        };
        self.event(EventKind::ControlDismissed(record.clone()));
        Ok(record)
    }

    fn apply_suspension(&mut self) {
        for index in 0..self.controls.len() {
            let c = &self.controls[index];
            if c.run != self.run || c.applied || c.closed {
                continue;
            }
            match c.kind {
                ControlKind::Pause => self.paused = true,
                ControlKind::Resume => self.paused = false,
                ControlKind::Cancel => self.cancel_requested = true,
                _ => continue,
            }
            let id = c.id.clone();
            let sequence = c.sequence;
            self.controls[index].applied = true;
            self.event(EventKind::Applied { id, sequence });
        }
    }

    // Logical JSON and older native images contain both bodies. A message ID
    // is not unique. Share only after a full comparison at an input turn.
    pub(crate) fn share_applied_inputs(&mut self) {
        let mut turns = std::collections::BTreeMap::<_, Vec<usize>>::new();
        for &i in &self.input_turns {
            if let Some(m) = self
                .messages
                .records()
                .get(i)
                .filter(|m| m.input_owner().is_none())
            {
                turns.entry(m.id.clone()).or_default().push(i);
            }
        }
        if turns.is_empty() {
            return;
        }
        for control in self.controls.records() {
            let Some(input) = control.applied_input() else {
                continue;
            };
            let Some(indices) = turns.get_mut(&input.id) else {
                continue;
            };
            if let Some(pos) = indices
                .iter()
                .position(|&i| self.messages.records()[i] == input)
            {
                self.messages
                    .replace_shared(indices.swap_remove(pos), input);
            }
        }
    }

    fn apply_controls(
        &mut self,
        finishing: bool,
        one_follow_up: bool,
        released_follow_ups: &BTreeSet<Id>,
        child_receipts: &BTreeSet<Id>,
    ) {
        let follow_up_limit = if one_follow_up {
            1
        } else {
            self.execution_policy
                .follow_up_batch
                .map_or(usize::MAX, |limit| limit.get())
        };
        let mut follow_ups = 0usize;
        let steering_pending = self.controls.iter().any(|c| {
            c.run == self.run && !c.applied && !c.closed && matches!(c.kind, ControlKind::Steer(_))
        });
        let message_pending = steering_pending
            || (finishing
                && self.controls.iter().any(|c| {
                    c.run == self.run
                        && !c.applied
                        && !c.closed
                        && matches!(c.kind, ControlKind::FollowUp(_))
                }));
        let message_pending = message_pending
            || self.controls.iter().any(|c| {
                c.run == self.run
                    && !c.applied
                    && !c.closed
                    && matches!(c.kind, ControlKind::Observation(_))
                    && (self.execution_policy.observation_continuation
                        || child_receipts.contains(&c.id))
            });
        if self.paused
            || self.cancel_requested
            || self.rounds >= self.limits.rounds
            || self.dispatched >= self.limits.tools
            || self.model_attempts_exhausted(self.rounds.saturating_add(1))
        {
            return;
        }
        // Project a kept partial before the selected input. Under chat policy
        // an external input supplies the following user-role message.
        // Strict observations alone cannot consume the slot; retries bypass
        // this fresh-context boundary and keep their frozen request.
        let observations_allowed = message_pending || self.pending_interruption.is_none();
        if message_pending {
            self.append_pending_interruption();
        }
        for index in 0..self.controls.len() {
            let c = &self.controls[index];
            if c.run != self.run || c.applied || c.closed {
                continue;
            }
            match &c.kind {
                ControlKind::Retry(_) if finishing => {}
                ControlKind::Steer(_) => {}
                ControlKind::FollowUp(_) if released_follow_ups.contains(&c.id) => {}
                ControlKind::FollowUp(_)
                    if finishing && !steering_pending && follow_ups < follow_up_limit =>
                {
                    follow_ups += 1;
                }
                ControlKind::Observation(_)
                    if observations_allowed && (!finishing || message_pending) => {}
                _ => continue,
            }
            let id = c.id.clone();
            let sequence = c.sequence;
            self.controls[index].applied = true;
            if let Some(message) = self.controls.records()[index].applied_input() {
                self.input_turns.push(self.messages.len());
                self.messages.replace_shared(self.messages.len(), message);
            }
            self.event(EventKind::Applied { id, sequence });
        }
    }

    fn model_attempts_exhausted(&self, round: u64) -> bool {
        self.model_budget.as_ref().is_some_and(|budget| {
            budget.round == round && budget.attempts_started >= self.total_attempt_allowance()
        })
    }

    // Called in the same transaction as the intent, after its budget check.
    fn charge_model_attempt(&mut self, round: u64, retry: bool) -> u32 {
        let budget = self.model_budget.get_or_insert(ModelBudget {
            round,
            attempts_started: 0,
            transient_retries_used: 0,
        });
        if budget.round != round {
            *budget = ModelBudget {
                round,
                attempts_started: 0,
                transient_retries_used: 0,
            };
        }
        budget.attempts_started += 1;
        if retry {
            budget.transient_retries_used += 1;
        }
        budget.transient_retries_used
    }

    pub(crate) fn budget_exhausted(&mut self, reason: BudgetReason) -> NextAction {
        self.budget_reason = Some(reason.clone());
        self.event(EventKind::BudgetExhausted { reason });
        self.terminal(Terminal::Budget)
    }

    fn append_pending_interruption(&mut self) {
        if let Some(pending) = self.pending_interruption.take() {
            if let Some(message) = pending.into_inner().message {
                self.messages.push(message);
            }
        }
    }

    pub(crate) fn terminal(&mut self, outcome: Terminal) -> NextAction {
        if outcome == Terminal::Cancelled {
            self.append_pending_interruption();
        }
        let mut transferred = Vec::new();
        let mut closed = Vec::new();
        for c in self
            .controls
            .select_mut(|c| c.run == self.run && !c.applied && !c.closed)
        {
            if !c.run_bound
                && matches!(
                    c.kind,
                    ControlKind::Steer(_)
                        | ControlKind::FollowUp(_)
                        | ControlKind::Observation(_)
                        | ControlKind::Retry(_)
                )
            {
                c.run = self.run + 1;
                transferred.push(c.id.clone());
            } else {
                c.closed = true;
                closed.push(c.id.clone());
            }
        }
        for id in transferred {
            self.event(EventKind::Transferred {
                id,
                from: self.run,
                to: self.run + 1,
            });
        }
        for id in closed {
            self.event(EventKind::ControlClosed { id });
        }
        if outcome == Terminal::Budget {
            self.budget_blocked = true;
        }
        self.retry_context = false;
        self.phase = Phase::Terminal(outcome.clone());
        self.event(EventKind::Finished(outcome.clone()));
        NextAction::Finished(outcome)
    }

    /// Invalidate unreserved work at the accepted control barrier.
    pub fn suppress_stale(&mut self) {
        // All calls from one model response have its reservation epoch.
        let mut cached = None;
        self.suppress_stale_of::<ToolRecord>(&mut cached);
        // A call that runs keeps its reservation. Its nested calls with no
        // dispatch reservation are behind the same barrier.
        self.suppress_stale_of::<NestedRecord>(&mut cached);
    }

    fn suppress_stale_of<R: CallRecord>(&mut self, cached: &mut Option<(u64, SuppressionCause)>) {
        for i in 0..R::of(self).len() {
            let record = &R::of(self)[i];
            if record.round() != self.rounds || !self.is_stale_suppressible(record) {
                continue;
            }
            let epoch = record.epoch();
            let (seen, cause) = cached.get_or_insert_with(|| (epoch, self.barrier_cause(epoch)));
            if *seen != epoch {
                *seen = epoch;
                *cause = self.barrier_cause(epoch);
            }
            let cause = cause.clone();
            self.suppress::<R>(i, cause);
        }
    }

    /// The identity of the call that made the call at `index`. The events
    /// of a nested call carry it as their `parent`.
    fn caller<R: CallRecord>(&self, index: usize) -> Option<Id> {
        R::of(self)[index]
            .parent()
            .and_then(|parent| self.parent_call(parent))
    }

    /// A call takes a step only in the current round and epoch. A nested
    /// call takes one only while the call that made it runs.
    fn may_step<R: CallRecord>(&self, record: &R) -> bool {
        record.round() == self.rounds
            && record.epoch() == self.epoch
            && record
                .parent()
                .is_none_or(|parent| self.parent_runs(parent))
    }

    /// Each call with a dispatch and no known end: the calls of the model,
    /// and then the nested calls. A nested call has an effect of its own, so
    /// each reader of the unknown results reads both lists here.
    pub fn open_dispatches(&self) -> impl Iterator<Item = OpenDispatch<'_>> {
        fn of<'a, R: CallRecord + 'a>(
            checkpoint: &'a Checkpoint,
        ) -> impl Iterator<Item = OpenDispatch<'a>> {
            R::of(checkpoint).iter().filter_map(|record| {
                let (dispatch, unknown) = match record.step() {
                    Step::Running(dispatch) => (dispatch, None),
                    Step::Uncertain(dispatch, reason) => (dispatch, Some(reason)),
                    _ => return None,
                };
                Some(OpenDispatch {
                    dispatch,
                    unknown,
                    parent: record.parent(),
                })
            })
        }
        of::<ToolRecord>(self).chain(of::<NestedRecord>(self))
    }

    /// Each call with an unknown result, in the order of
    /// [`Self::open_dispatches`]. A nested call names the call that made it.
    pub fn unknown_calls(&self) -> impl Iterator<Item = UnknownRecord> + '_ {
        self.open_dispatches().filter_map(|open| {
            Some(UnknownRecord {
                dispatch: open.dispatch.clone(),
                reason: open.unknown?.into(),
                parent: open.parent.and_then(|parent| self.parent_call(parent)),
            })
        })
    }

    /// The record that runs with this dispatch, if each field of the record
    /// binds the dispatch. A nested call runs only for a call that runs.
    /// The answer has the dispatch of the call that made a nested call, and
    /// `None` for a call of the model.
    pub fn running_record(&self, dispatch: &Dispatch) -> Option<Option<&OperationId>> {
        fn of<'a, R: CallRecord + 'a>(
            checkpoint: &'a Checkpoint,
            dispatch: &Dispatch,
        ) -> Option<Option<&'a OperationId>> {
            let grant = &dispatch.grant;
            R::of(checkpoint)
                .iter()
                .find(|record| {
                    record.round() == grant.round
                        && record.epoch() == grant.epoch
                        && *record.call() == grant.call
                        && record.authorization() == Some(&grant.authorization)
                        && record.execution() == Some(&dispatch.operation)
                        && matches!(record.step(), Step::Running(current) if current == dispatch)
                        && record
                            .parent()
                            .is_none_or(|parent| checkpoint.parent_runs(parent))
                })
                .map(|record| record.parent())
        }
        of::<ToolRecord>(self, dispatch).or_else(|| of::<NestedRecord>(self, dispatch))
    }

    /// The nested call with this authorization operation. The answer has
    /// the identity of the call that made it. It is `None` if no nested call
    /// has this operation: the operation is then of a call of the model.
    pub fn nested_caller(&self, authorization: &OperationId) -> Option<Option<Id>> {
        self.nested
            .iter()
            .find(|nested| nested.authorization.as_ref() == Some(authorization))
            .map(|nested| self.parent_call(&nested.parent))
    }

    /// The call of the model with this dispatch reservation. A nested call
    /// names the call that made it with this operation.
    pub fn model_call(&self, dispatch: &OperationId) -> Option<&ToolRecord> {
        self.tools
            .iter()
            .find(|tool| tool.execution.as_ref() == Some(dispatch))
    }

    /// The identity of the call with this dispatch reservation.
    fn parent_call(&self, parent: &OperationId) -> Option<Id> {
        self.model_call(parent).map(|tool| tool.call.id.clone())
    }

    /// An earlier nested call of this dispatch has an unknown result.
    fn nested_unknown_reason(&self, parent: &OperationId) -> Option<String> {
        self.nested.iter().find_map(|nested| match &nested.state {
            NestedState::Uncertain { reason, .. } if nested.parent == *parent => {
                Some(nested_unknown(&nested.call.id, reason))
            }
            _ => None,
        })
    }

    /// Suppress each nested call of this dispatch that has no reservation.
    fn suppress_unstarted_nested(&mut self, parent: &OperationId, cause: &SuppressionCause) {
        for index in 0..self.nested.len() {
            let nested = &self.nested[index];
            if nested.parent == *parent && nested.state.is_unstarted() {
                self.suppress::<NestedRecord>(index, cause.clone());
            }
        }
    }

    /// Whether each nested call of this dispatch has an end: none can
    /// still start, and none runs.
    pub(crate) fn nested_closed(&self, parent: &OperationId) -> bool {
        !self
            .siblings(parent)
            .any(|nested| nested.state.is_unstarted() || nested.state.is_running())
    }

    pub(crate) fn has_running_nested(&self, parent: &OperationId) -> bool {
        self.nested
            .iter()
            .any(|nested| nested.parent == *parent && nested.state.is_running())
    }

    /// Whether the call with this dispatch reservation runs.
    fn parent_runs(&self, parent: &OperationId) -> bool {
        self.model_call(parent)
            .is_some_and(|tool| matches!(tool.state, ToolState::Running(_)))
    }

    /// A nested call still runs for a call of this round that does not run.
    /// The run waits for the receipt of that nested call.
    fn has_detached_nested(&self) -> bool {
        self.nested.iter().any(|nested| {
            nested.round == self.rounds
                && nested.state.is_running()
                && !self.parent_runs(&nested.parent)
        })
    }

    /// The nested calls of one parent, in the order of the calls.
    pub fn siblings<'a>(
        &'a self,
        parent: &'a OperationId,
    ) -> impl Iterator<Item = &'a NestedRecord> {
        self.nested
            .iter()
            .filter(move |nested| nested.parent == *parent)
    }

    /// A nested call of this round runs or has an unknown result with an
    /// exclusive grant.
    pub(crate) fn exclusive_nested_runs(&self) -> bool {
        self.nested.iter().any(|nested| {
            nested.round == self.rounds
                && match &nested.state {
                    NestedState::Running(dispatch) | NestedState::Uncertain { dispatch, .. } => {
                        !dispatch.grant.parallel
                    }
                    _ => false,
                }
        })
    }

    /// The call with this dispatch waits: it has a nested call with an
    /// exclusive grant and no dispatch. Its tool asked for that call. The
    /// kernel knows the mode of a call only from its grant, and a host can
    /// still deny a call with no grant, so a call with no grant does not
    /// count.
    pub(crate) fn waits_for_exclusive(&self, parent: &OperationId) -> bool {
        self.siblings(parent)
            .any(|nested| matches!(&nested.state, NestedState::Prepared(grant) if !grant.parallel))
    }

    /// The exclusive rule of the round, between calls with different
    /// parents. `parent` is the call that made the call with `grant`. A call
    /// of the model has none.
    ///
    /// - No call starts while an exclusive nested call of a different
    ///   parent runs or has an unknown result: no nested call, and no call
    ///   of the model.
    /// - An exclusive nested call starts only if no nested call of a
    ///   different parent runs, no exclusive nested call of a different
    ///   parent has an unknown result, and each other call of the model that
    ///   runs waits for an exclusive nested call of its own.
    ///
    /// The exception for a call that waits prevents a deadlock. Without it,
    /// two parallel parents that each ask for an exclusive nested call never
    /// end: each nested call waits for the end of the other parent, and each
    /// parent waits for its nested call.
    ///
    /// The kernel does not see an effect that the tool of a parent makes
    /// itself. A tool that makes nested calls must make each effect through
    /// a nested call. See specs/nested-tool-calls.md.
    pub(crate) fn round_allows(&self, parent: Option<&OperationId>, grant: &Grant) -> bool {
        // The modes of the nested calls of the other parents that hold starts:
        // each call that runs, and each exclusive call with an unknown result.
        let mut strangers = self
            .nested
            .iter()
            .filter(|nested| nested.round == self.rounds && Some(&nested.parent) != parent)
            .filter_map(|nested| match &nested.state {
                NestedState::Running(dispatch) => Some(dispatch.grant.parallel),
                NestedState::Uncertain { dispatch, .. } if !dispatch.grant.parallel => Some(false),
                _ => None,
            });
        let Some(parent) = parent.filter(|_| !grant.parallel) else {
            return strangers.all(|parallel| parallel);
        };
        strangers.next().is_none()
            && !self.tools.iter().any(|tool| {
                tool.round == self.rounds
                    && matches!(&tool.state, ToolState::Running(dispatch)
                        if dispatch.operation != *parent
                            && !self.waits_for_exclusive(&dispatch.operation))
            })
    }

    /// Whether the scheduler can reserve the dispatch of the granted call at
    /// `index`: the policy, the parallel rule, the order rule, and the
    /// exclusive rule of the round.
    ///
    /// The first two rules hold between the calls of the model in the
    /// round, and between the nested calls of one parent. The exclusive
    /// rule of the round holds between calls with different parents.
    fn may_start<R: CallRecord>(&self, index: usize, grant: &Grant) -> bool {
        let parent = R::of(self)[index].parent();
        let scope = || {
            R::of(self)
                .iter()
                .enumerate()
                .filter(|(_, other)| other.round() == self.rounds && other.parent() == parent)
                .map(|(place, other)| (place, other.step().activity()))
        };
        // The capacity holds for the calls of one kind in the round. For
        // nested calls, that is all parent calls together. Each parent
        // keeps its own place among the calls of the model.
        let running = R::of(self)
            .iter()
            .filter(|other| {
                other.round() == self.rounds && matches!(other.step(), Step::Running(_))
            })
            .count();
        grant.policy_revision == self.policy_revision
            && running < self.limits.parallel
            && capacity_allows(
                scope().map(|(_, activity)| activity),
                grant,
                self.limits.parallel,
            )
            && order_allows(
                scope()
                    .take_while(|(place, _)| *place < index)
                    .map(|(_, activity)| activity),
                grant,
            )
            && self.round_allows(parent, grant)
    }

    /// Whether the scheduler has an effect for a nested call. The caller
    /// checked the phase, the pause, and the cancel request. A nested call
    /// behind a control barrier gives a suppression, not an effect.
    fn has_ready_nested(&self) -> bool {
        let budget = self.dispatched < self.limits.tools;
        self.nested.iter().enumerate().any(|(index, nested)| {
            nested.round == self.rounds
                && nested.epoch == self.epoch
                && match &nested.state {
                    NestedState::Pending => self.parent_runs(&nested.parent),
                    NestedState::Prepared(grant) => {
                        budget
                            && self.parent_runs(&nested.parent)
                            && self.may_start::<NestedRecord>(index, grant)
                    }
                    _ => false,
                }
        })
    }

    fn barrier_cause(&self, epoch: u64) -> SuppressionCause {
        // Match the first crossing. Later controls must not relabel earlier work.
        let next = epoch.checked_add(1);
        self.controls
            .iter()
            .rev()
            .find_map(|control| {
                if control.admission_run != self.run
                    || control.barrier_epoch.is_none()
                    || control.barrier_epoch != next
                {
                    return None;
                }
                match control.kind.class() {
                    ControlClass::Steer => Some(SuppressionCause::Steer(control.id.clone())),
                    ControlClass::Cancel => Some(SuppressionCause::Cancel(control.id.clone())),
                    _ => None,
                }
            })
            .unwrap_or_else(|| SuppressionCause::Legacy(String::new()))
    }

    fn suppress<R: CallRecord>(&mut self, index: usize, reason: SuppressionCause) {
        let parent = self.caller::<R>(index);
        let record = &mut R::of_mut(self)[index];
        let call = record.call().id.clone();
        record.put(Next::Suppressed(reason.clone()));
        self.event(EventKind::Suppressed {
            call,
            reason,
            parent,
        });
    }

    /// Select one effect. Persist the resulting intent before performing it.
    /// Calling repeatedly admits parallel work, but each call is a separate
    /// reservation serialized against control acceptance.
    pub fn advance(&mut self, owner: &OwnerToken) -> Result<Effect, Error> {
        self.advance_action(owner).map(Effect::from)
    }

    /// Select the next scheduler action as a typed [`NextAction`].
    pub fn advance_action(&mut self, owner: &OwnerToken) -> Result<NextAction, Error> {
        self.advance_with_pacing(owner, false, &BTreeSet::new(), &BTreeSet::new())
    }

    fn effective_suspension(&self) -> (bool, bool) {
        let mut paused = self.paused;
        let mut cancel_requested = self.cancel_requested;
        for c in &self.controls {
            if c.run != self.run || c.applied || c.closed {
                continue;
            }
            match c.kind {
                ControlKind::Pause => paused = true,
                ControlKind::Resume => paused = false,
                ControlKind::Cancel => cancel_requested = true,
                _ => {}
            }
        }
        (paused, cancel_requested)
    }

    fn is_stale_suppressible<R: CallRecord>(&self, record: &R) -> bool {
        record.epoch() != self.epoch && record.step().is_unstarted()
    }

    fn has_ready_model_step(
        &self,
        paused: bool,
        cancel_requested: bool,
        ignore_current_round: bool,
    ) -> bool {
        let active_tools = self.tools.iter().any(|t| {
            (!ignore_current_round || t.round != self.rounds)
                && matches!(t.state, ToolState::Uncertain { .. } | ToolState::Running(_))
        });
        if active_tools {
            return false;
        }
        cancel_requested || !paused
    }

    /// Check whether advancing this checkpoint reserves work or reaches a terminal state.
    pub(crate) fn has_ready_effect(&self, owner: &OwnerToken) -> Result<bool, Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        let (paused, cancel_requested) = self.effective_suspension();
        if self.context.as_ref().is_some_and(|c| c.active.is_some()) {
            return Ok(false);
        }
        match &self.phase {
            Phase::Terminal(_) => Ok(true),
            Phase::Model { .. } => Ok(false),
            Phase::ModelFailed {
                resolving,
                failure,
                resolved,
                epoch,
                ..
            } => {
                if resolving.is_some() {
                    Ok(false)
                } else if failure.output_started && !*resolved {
                    Ok(true)
                } else if *epoch != self.epoch
                    || paused
                    || cancel_requested
                    || self
                        .context
                        .as_ref()
                        .is_some_and(|c| c.needs_overflow || !c.prepared)
                {
                    Ok(self.has_ready_model_step(paused, cancel_requested, false))
                } else {
                    Ok(true)
                }
            }
            Phase::Tools => {
                let mut running = 0usize;
                let mut has_uncertain = false;
                let mut has_exclusive = false;
                let mut all_settled = true;
                for tool in self.tools.iter().filter(|t| t.round == self.rounds) {
                    match &tool.state {
                        ToolState::Running(dispatch) => {
                            running += 1;
                            if !dispatch.grant.parallel {
                                has_exclusive = true;
                            }
                            all_settled = false;
                        }
                        ToolState::Uncertain { .. } => {
                            has_uncertain = true;
                            all_settled = false;
                        }
                        ToolState::Done(_) | ToolState::Suppressed(_) => {}
                        _ if self.is_stale_suppressible(tool) => {}
                        _ => {
                            all_settled = false;
                        }
                    }
                }
                if cancel_requested && running == 0 && !self.has_detached_nested() {
                    return Ok(true);
                }
                // A call that runs continues after an unknown result of a
                // different call, and so do its nested calls.
                if !paused && !cancel_requested && self.has_ready_nested() {
                    return Ok(true);
                }
                if has_uncertain {
                    return Ok(false);
                }
                if all_settled {
                    return Ok(self.has_ready_model_step(paused, cancel_requested, true));
                }
                if paused || cancel_requested {
                    return Ok(false);
                }
                // No call of the model takes a step of the scheduler while an
                // exclusive call runs, or while an exclusive nested call has an
                // unknown result.
                if has_exclusive || self.exclusive_nested_runs() || running >= self.limits.parallel
                {
                    return Ok(false);
                }
                let mut has_pending = false;
                let mut all_settled_without_prepared = true;
                for tool in self.tools.iter().filter(|t| t.round == self.rounds) {
                    if tool.epoch == self.epoch && tool.state == ToolState::Pending {
                        has_pending = true;
                        break;
                    }
                    if !matches!(
                        tool.state,
                        ToolState::Done(_) | ToolState::Suppressed(_) | ToolState::Prepared(_)
                    ) && !self.is_stale_suppressible(tool)
                    {
                        all_settled_without_prepared = false;
                    }
                }
                if has_pending {
                    return Ok(true);
                }
                if self.dispatched >= self.limits.tools {
                    return Ok(all_settled_without_prepared
                        && self.has_ready_model_step(paused, cancel_requested, true));
                }
                for (index, tool) in self.tools.iter().enumerate() {
                    if tool.round != self.rounds || tool.epoch != self.epoch {
                        continue;
                    }
                    let ToolState::Prepared(grant) = &tool.state else {
                        continue;
                    };
                    if grant.policy_revision != self.policy_revision
                        || (!grant.parallel && running > 0)
                    {
                        continue;
                    }
                    let blocked = self.tools.records()[..index]
                        .iter()
                        .filter(|t| t.round == self.rounds)
                        .any(|t| {
                            !matches!(t.state, ToolState::Done(_) | ToolState::Suppressed(_))
                                && !self.is_stale_suppressible::<ToolRecord>(t)
                                && !matches!(&t.state, ToolState::Running(d) if d.grant.parallel && grant.parallel)
                        });
                    if !blocked {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
            Phase::Ready | Phase::Finishing => {
                Ok(self.has_ready_model_step(paused, cancel_requested, false))
            }
        }
    }

    pub(crate) fn advance_with_pacing(
        &mut self,
        owner: &OwnerToken,
        one_follow_up: bool,
        released_follow_ups: &BTreeSet<Id>,
        child_receipts: &BTreeSet<Id>,
    ) -> Result<NextAction, Error> {
        self.validate()?;
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        self.apply_suspension();
        if self.context.as_ref().is_some_and(|c| c.active.is_some()) {
            return Ok(NextAction::Wait);
        }
        'schedule: loop {
            match &self.phase {
                Phase::Terminal(t) => return Ok(NextAction::Finished(t.clone())),
                Phase::Model { .. } => return Ok(NextAction::Wait),
                Phase::ModelFailed { .. } => {
                    if let Some(action) = self.settle_model_failure()? {
                        return Ok(action);
                    }
                    continue;
                }
                Phase::Tools => {
                    self.suppress_stale();
                    let mut running = 0usize;
                    let mut has_uncertain = false;
                    for tool in self.tools.iter().filter(|t| t.round == self.rounds) {
                        match tool.state {
                            ToolState::Running(_) => running += 1,
                            ToolState::Uncertain { .. } => has_uncertain = true,
                            _ => {}
                        }
                    }
                    // A nested call can still run for a call with an unknown
                    // result. A cancelled run waits for its receipt.
                    if self.cancel_requested && running == 0 && !self.has_detached_nested() {
                        // Keep the batch in call order. Unknown earlier results
                        // must be reconciled before later results enter context.
                        if !has_uncertain {
                            self.append_tool_results();
                        }
                        return Ok(self.terminal(Terminal::Cancelled));
                    }
                    // The parent of a nested call holds its own capacity. Thus
                    // nested calls come before the limit of the model's calls.
                    // A call that runs continues after an unknown result of
                    // a different call of the round, and so do its nested
                    // calls: this loop comes before that wait.
                    match self.schedule::<NestedRecord>(owner)? {
                        Pass::Perform(effect) => return Ok(NextAction::Perform(*effect)),
                        Pass::Again => continue 'schedule,
                        Pass::Idle => {}
                    }
                    if has_uncertain {
                        return Ok(NextAction::Wait);
                    }
                    if self.pair_tools(owner)? {
                        continue;
                    }
                    if self.paused || self.cancel_requested {
                        return Ok(NextAction::Wait);
                    }
                    // An exclusive call runs alone in the round: a call of the
                    // model, or a nested call that runs or has an unknown result.
                    let exclusive = self.exclusive_nested_runs()
                        || self.tools.iter().any(|t| {
                            t.round == self.rounds
                                && matches!(&t.state, ToolState::Running(d) if !d.grant.parallel)
                        });
                    if exclusive || running >= self.limits.parallel {
                        return Ok(NextAction::Wait);
                    }
                    match self.schedule::<ToolRecord>(owner)? {
                        Pass::Perform(effect) => return Ok(NextAction::Perform(*effect)),
                        Pass::Again => continue 'schedule,
                        Pass::Idle => {}
                    }
                    return Ok(NextAction::Wait);
                }
                Phase::Ready | Phase::Finishing => {
                    return self.request_model_with_pacing(
                        owner,
                        one_follow_up,
                        released_follow_ups,
                        child_receipts,
                    )
                }
            }
        }
    }

    /// A production authorization-intent transition. The scheduler selects a
    /// call; this method independently checks ownership and eligibility.
    pub fn authorize_call(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<Effect>, Error> {
        self.authorize_call_effect(owner, index)
            .map(|effect| effect.map(Effect::from))
    }

    /// Reserve one authorization intent as a typed [`OperationEffect`].
    pub fn authorize_call_effect(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<OperationEffect>, Error> {
        self.authorize_effect::<ToolRecord>(owner, index)
    }

    /// One pass of the scheduler over the calls of one kind in the round.
    fn schedule<R: CallRecord>(&mut self, owner: &OwnerToken) -> Result<Pass, Error> {
        for index in 0..R::of(self).len() {
            if self.paused || self.cancel_requested {
                break;
            }
            if R::of(self)[index].round() != self.rounds {
                continue;
            }
            if let Some(effect) = self.authorize_effect::<R>(owner, index)? {
                return Ok(Pass::Perform(Box::new(effect)));
            }
            if matches!(R::of(self)[index].step(), Step::Prepared(_))
                && self.dispatched >= self.limits.tools
            {
                self.suppress::<R>(index, SuppressionCause::Budget);
                return Ok(Pass::Again);
            }
            if let Some(effect) = self.reserve_effect::<R>(owner, index)? {
                return Ok(Pass::Perform(Box::new(effect)));
            }
        }
        Ok(Pass::Idle)
    }

    /// The authorization-intent transition for the call at `index`.
    fn authorize_effect<R: CallRecord>(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<OperationEffect>, Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if self.phase != Phase::Tools || self.paused || self.cancel_requested {
            return Ok(None);
        }
        let Some(record) = R::of(self).get(index) else {
            return Ok(None);
        };
        if !matches!(record.step(), Step::Pending) || !self.may_step(record) {
            return Ok(None);
        }
        let (round, epoch, call) = (record.round(), record.epoch(), record.call().clone());
        let operation = self.fresh_operation()?;
        R::of_mut(self)[index].put(Next::Authorizing(operation.clone()));
        let parent = self.caller::<R>(index);
        self.event(EventKind::AuthorizationIntent {
            operation: operation.clone(),
            call: call.id.clone(),
            policy_revision: self.policy_revision.clone(),
            parent,
        });
        Ok(Some(OperationEffect::Authorize {
            operation,
            policy_revision: self.policy_revision.clone(),
            run: self.run,
            round,
            epoch,
            scope: self.scope.clone(),
            call,
        }))
    }

    /// The dispatch reservation for the call at `index`.
    fn reserve_effect<R: CallRecord>(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<OperationEffect>, Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if self.phase != Phase::Tools
            || self.paused
            || self.cancel_requested
            || self.dispatched >= self.limits.tools
        {
            return Ok(None);
        }
        let Some(record) = R::of(self).get(index) else {
            return Ok(None);
        };
        let Step::Prepared(grant) = record.step() else {
            return Ok(None);
        };
        if !self.may_step(record) || !self.may_start::<R>(index, grant) {
            return Ok(None);
        }
        let grant = grant.clone();
        let dispatch = Dispatch {
            operation: self.fresh_operation()?,
            grant,
        };
        R::of_mut(self)[index].put(Next::Running(dispatch.clone()));
        self.dispatched += 1;
        let parent = self.caller::<R>(index);
        self.event(EventKind::ToolIntent {
            operation: dispatch.operation.clone(),
            round: dispatch.grant.round,
            call: dispatch.grant.call.id.clone(),
            parent,
        });
        Ok(Some(OperationEffect::Execute(dispatch)))
    }

    /// Reserve exactly one external effect after all earlier barriers. This is
    /// the same transition used by advance, not a second scheduler for tests.
    ///
    /// The answer is `None` while a nested call with an exclusive grant runs
    /// or has an unknown result: no call of the model starts beside it.
    pub fn reserve_call(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<Effect>, Error> {
        self.reserve_call_effect(owner, index)
            .map(|effect| effect.map(Effect::from))
    }

    /// Reserve one tool execution dispatch as a typed [`OperationEffect`].
    pub fn reserve_call_effect(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<OperationEffect>, Error> {
        self.reserve_effect::<ToolRecord>(owner, index)
    }

    /// The authorization-intent transition for the nested call at `index` of
    /// [`Checkpoint::nested`]. It has the checks of [`Self::authorize_call`],
    /// and the parent call must run.
    pub fn authorize_nested_call(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<Effect>, Error> {
        self.authorize_effect::<NestedRecord>(owner, index)
            .map(|effect| effect.map(Effect::from))
    }

    /// The dispatch reservation for the nested call at `index` of
    /// [`Checkpoint::nested`]. The order rule and the parallel rule apply
    /// between the nested calls of one parent call. The parent call must run.
    ///
    /// The exclusive rule of the round applies between calls with different
    /// parents, so the answer can be `None` for a call with a grant. No
    /// nested call starts while a nested call of a different parent runs or
    /// has an unknown result with an exclusive grant. A call with an
    /// exclusive grant starts only if no nested call of a different parent
    /// runs, no exclusive nested call of a different parent has an unknown
    /// result, and each other call of the model that runs has a nested call
    /// with an exclusive grant and no dispatch. See "An exclusive call runs
    /// alone" in `specs/nested-tool-calls.md`.
    pub fn reserve_nested_call(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<Effect>, Error> {
        self.reserve_effect::<NestedRecord>(owner, index)
            .map(|effect| effect.map(Effect::from))
    }

    /// Pair a completely settled batch before another model request.
    pub fn pair_tools(&mut self, owner: &OwnerToken) -> Result<bool, Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if self.phase != Phase::Tools {
            return Ok(false);
        }
        let mut has_any = false;
        let mut all_terminate = true;
        for tool in self.tools.iter().filter(|t| t.round == self.rounds) {
            has_any = true;
            match &tool.state {
                ToolState::Done(ToolOutcome::Completed { terminate, .. }) => {
                    if !*terminate {
                        all_terminate = false;
                    }
                }
                ToolState::Done(_) | ToolState::Suppressed(_) => {
                    all_terminate = false;
                }
                _ => return Ok(false),
            }
        }
        let terminate = has_any && all_terminate;
        self.append_tool_results();
        self.phase = if terminate {
            Phase::Finishing
        } else {
            Phase::Ready
        };
        Ok(true)
    }

    /// Select a model context only at a settled boundary, atomically with the
    /// application of its controls and the new model intent.
    pub fn request_model(&mut self, owner: &OwnerToken) -> Result<Effect, Error> {
        self.request_model_action(owner).map(Effect::from)
    }

    /// Select a model context or terminal action as a typed [`NextAction`].
    pub fn request_model_action(&mut self, owner: &OwnerToken) -> Result<NextAction, Error> {
        self.request_model_with_pacing(owner, false, &BTreeSet::new(), &BTreeSet::new())
    }

    fn request_model_with_pacing(
        &mut self,
        owner: &OwnerToken,
        one_follow_up: bool,
        released_follow_ups: &BTreeSet<Id>,
        child_receipts: &BTreeSet<Id>,
    ) -> Result<NextAction, Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if !matches!(self.phase, Phase::Ready | Phase::Finishing) {
            return Ok(NextAction::Wait);
        }
        if self
            .tools
            .iter()
            .any(|t| matches!(t.state, ToolState::Uncertain { .. } | ToolState::Running(_)))
        {
            return Ok(NextAction::Wait);
        }
        self.apply_suspension();
        let finishing = self.phase == Phase::Finishing || self.retry_context;
        let before = self.messages.len();
        if self.cancel_requested {
            return Ok(self.terminal(Terminal::Cancelled));
        }
        if self.paused {
            return Ok(NextAction::Wait);
        }
        let continuation_pending = self.controls.iter().any(|c| {
            c.run == self.run
                && !c.applied
                && !c.closed
                && self.continuation_input(c, child_receipts)
        });
        if finishing
            && before == self.messages.len()
            && !continuation_pending
            && !self.retry_context
        {
            return Ok(self.terminal(Terminal::Completed));
        }
        if self.rounds >= self.limits.rounds {
            return Ok(self.budget_exhausted(BudgetReason::ModelRounds));
        }
        if self.dispatched >= self.limits.tools {
            return Ok(self.budget_exhausted(BudgetReason::ToolDispatches));
        }
        let round = self
            .rounds
            .checked_add(1)
            .ok_or_else(|| Error::Operation("model rounds exhausted".into()))?;
        if self.model_attempts_exhausted(round) {
            return Ok(self.budget_exhausted(BudgetReason::ModelAttempts));
        }
        if self.context.as_ref().is_some_and(|c| !c.prepared) {
            return self.prepare_context_action(owner);
        }
        self.apply_controls(
            finishing,
            one_follow_up,
            released_follow_ups,
            child_receipts,
        );
        self.retry_context = false;
        if let Some(context) = &mut self.context {
            context.freeze(&self.messages);
        }
        self.rounds = round;
        let attempt = self.charge_model_attempt(round, false);
        let operation = self.fresh_operation()?;
        self.phase = Phase::Model {
            operation: operation.clone(),
            round: self.rounds,
            epoch: self.epoch,
            attempt,
        };
        self.event(EventKind::ModelIntent {
            operation: operation.clone(),
            round: self.rounds,
            attempt,
        });
        Ok(NextAction::Perform(OperationEffect::Model {
            operation,
            run: self.run,
            round: self.rounds,
            epoch: self.epoch,
            attempt,
        }))
    }

    pub fn model_result(
        &mut self,
        operation: &OperationId,
        result: ModelResult,
    ) -> Result<(), Error> {
        let (round, epoch) = match &self.phase {
            Phase::Model {
                operation: expected,
                round,
                epoch,
                ..
            } if self.current_operation(operation) && operation == expected => (*round, *epoch),
            _ => return Ok(()),
        };
        if result.message.role != Role::Assistant {
            return Err(Error::Operation("model result identity/role".into()));
        }
        let mut ids = BTreeSet::new();
        let calls: Vec<_> = result
            .message
            .content
            .iter()
            .filter_map(|c| match c {
                Content::ToolCall(call) => Some(call.clone()),
                _ => None,
            })
            .collect();
        // Invalid identities cannot be paired safely; reject the entire response.
        if calls
            .iter()
            .any(|c| c.id.0.is_empty() || !ids.insert(c.id.clone()))
        {
            return Err(Error::Operation("missing or duplicate tool call ID".into()));
        }
        if let Some(context) = &mut self.context {
            context.accepted_model(self.messages.len());
        }
        self.pending_interruption = None;
        self.messages.push(result.message);
        self.model_budget = None;
        self.event(EventKind::ModelResult {
            operation: operation.clone(),
            round,
            usage: result.usage,
        });
        self.phase = if calls.is_empty() {
            Phase::Finishing
        } else {
            Phase::Tools
        };
        for call in calls {
            let defect = if result.truncated {
                Some(SuppressionCause::Truncated)
            } else if let Arguments::Invalid { reason, .. } = &call.arguments {
                Some(SuppressionCause::InvalidArguments(reason.clone()))
            } else {
                None
            };
            self.tools.push(ToolRecord {
                round,
                epoch,
                call,
                state: ToolState::Pending,
                authorization: None,
                execution: None,
                paired: false,
                held: None,
            });
            if let Some(cause) = defect {
                self.suppress::<ToolRecord>(self.tools.len() - 1, cause);
            }
        }
        Ok(())
    }

    pub fn model_failure(
        &mut self,
        operation: &OperationId,
        failure: ModelFailure,
    ) -> Result<Option<Effect>, Error> {
        self.model_failure_action(operation, failure)
            .map(|action| action.map(Effect::from))
    }

    /// Record a model failure and return the next action, if any.
    pub fn model_failure_action(
        &mut self,
        operation: &OperationId,
        failure: ModelFailure,
    ) -> Result<Option<NextAction>, Error> {
        let (round, epoch, attempt) = match &self.phase {
            Phase::Model {
                operation: expected,
                round,
                epoch,
                attempt,
            } if self.current_operation(operation) && operation == expected => {
                (*round, *epoch, *attempt)
            }
            _ => return Ok(None),
        };
        if failure
            .partial
            .as_ref()
            .is_some_and(|m| m.role != Role::Assistant)
        {
            return Err(Error::Operation(
                "partial model response must be assistant content".into(),
            ));
        }
        self.phase = Phase::ModelFailed {
            model: operation.clone(),
            round,
            epoch,
            attempt,
            failure: failure.into(),
            resolved: false,
            chosen_resolution: None,
            resolving: None,
        };
        self.settle_model_failure()
    }

    fn settle_model_failure(&mut self) -> Result<Option<NextAction>, Error> {
        enum Decision {
            Wait,
            Resolve {
                model: OperationId,
                resolution: StreamResolution,
                partial: Option<Message>,
            },
            Fail(String),
            ReturnToReady,
            Retry {
                round: u64,
                epoch: u64,
                retry_after_ms: u64,
                message: String,
            },
        }
        let decision = {
            let Phase::ModelFailed {
                model,
                round,
                epoch,
                attempt,
                failure,
                resolved,
                chosen_resolution,
                resolving,
            } = &self.phase
            else {
                return Ok(None);
            };
            if resolving.is_some() {
                Decision::Wait
            } else if failure.output_started && !*resolved {
                let resolution = if let Some(chosen) = chosen_resolution {
                    Some(chosen.clone())
                } else if failure.partial.is_some()
                    && (self.cancel_requested
                        || self.controls.iter().any(|c| {
                            c.run == self.run
                                && !c.applied
                                && !c.closed
                                && matches!(c.kind, ControlKind::Steer(_))
                        }))
                {
                    // Steering can refer to the text already shown. Keep it before
                    // replanning; ordinary follow-ups/mail retain failover Reset.
                    // A resolution chosen before this control remains immutable.
                    Some(StreamResolution::Keep)
                } else if failure.reset_supported {
                    Some(StreamResolution::Reset)
                } else if failure.partial.is_some() {
                    Some(StreamResolution::Keep)
                } else {
                    None
                };
                match resolution {
                    Some(resolution) => Decision::Resolve {
                        model: model.clone(),
                        resolution,
                        partial: failure.partial.clone(),
                    },
                    None => Decision::Fail(failure.message.clone()),
                }
            } else if *epoch != self.epoch
                || self.paused
                || self.cancel_requested
                || self
                    .context
                    .as_ref()
                    .is_some_and(|c| c.needs_overflow || !c.prepared)
            {
                // Resolve visible output before allowing a control or retry to launch
                // another model. Reset/preservation is acknowledged by the real host.
                Decision::ReturnToReady
            } else if failure.transient && *attempt < self.limits.model_retries {
                Decision::Retry {
                    round: *round,
                    epoch: *epoch,
                    retry_after_ms: failure.retry_after_ms,
                    message: failure.message.clone(),
                }
            } else {
                Decision::Fail(failure.message.clone())
            }
        };
        match decision {
            Decision::Wait => Ok(Some(NextAction::Wait)),
            Decision::Resolve {
                model,
                resolution,
                partial,
            } => {
                let operation = self.fresh_operation()?;
                if let Phase::ModelFailed {
                    chosen_resolution,
                    resolving,
                    ..
                } = &mut self.phase
                {
                    *chosen_resolution = Some(resolution.clone());
                    *resolving = Some((operation.clone(), resolution.clone()));
                }
                self.event(EventKind::StreamResolutionIntent {
                    operation: operation.clone(),
                    model: model.clone(),
                    resolution: resolution.clone(),
                });
                Ok(Some(NextAction::Perform(OperationEffect::ResolveStream {
                    operation,
                    model,
                    resolution,
                    partial,
                })))
            }
            Decision::ReturnToReady => {
                self.phase = Phase::Ready;
                self.rounds = self.rounds.saturating_sub(1);
                Ok(None)
            }
            Decision::Retry {
                round,
                epoch,
                retry_after_ms,
                message,
            } => {
                if self.model_attempts_exhausted(round) {
                    return Ok(Some(self.budget_exhausted(BudgetReason::ModelAttempts)));
                }
                let attempt = self.charge_model_attempt(round, true);
                let delay_ms = self
                    .execution_policy
                    .backoff
                    .delay_ms(attempt, retry_after_ms);
                let operation = self.fresh_operation()?;
                self.phase = Phase::Model {
                    operation: operation.clone(),
                    round,
                    epoch,
                    attempt,
                };
                self.event(EventKind::ModelRetry {
                    operation: operation.clone(),
                    round,
                    delay_ms,
                    reset_partial: false,
                    message,
                });
                Ok(Some(NextAction::Perform(OperationEffect::Model {
                    operation,
                    run: self.run,
                    round,
                    epoch,
                    attempt,
                })))
            }
            Decision::Fail(message) => Ok(Some(self.terminal(Terminal::Failed(message)))),
        }
    }

    /// The host completed the presentation boundary identified by this ticket.
    /// A repeated or old-owner answer cannot resolve a replacement boundary.
    pub fn stream_resolved(&mut self, operation: &OperationId) -> Result<bool, Error> {
        let (model, resolution, partial) = match &self.phase {
            Phase::ModelFailed {
                model,
                failure,
                resolving: Some((expected, resolution)),
                ..
            } if self.current_operation(operation) && operation == expected => {
                let partial =
                    if *resolution == StreamResolution::Keep {
                        Some(failure.partial.clone().ok_or_else(|| {
                            Error::Operation("missing interrupted content".into())
                        })?)
                    } else {
                        None
                    };
                (model.clone(), resolution.clone(), partial)
            }
            _ => return Ok(false),
        };
        if let Some(message) = partial {
            self.pending_interruption = Some(
                PendingInterruption {
                    operation: model.clone(),
                    message: crate::interrupted::projection(&model, &message)?,
                }
                .into(),
            );
            self.interrupted.push(InterruptedModel {
                operation: model.clone(),
                message_count: self.messages.len(),
                message,
            });
        }
        if let Phase::ModelFailed {
            resolved,
            resolving,
            ..
        } = &mut self.phase
        {
            *resolved = true;
            *resolving = None;
        }
        self.event(EventKind::StreamResolved {
            operation: operation.clone(),
            model,
            resolution,
        });
        Ok(true)
    }

    /// The call of one kind that still waits for the answer to this
    /// authorization.
    fn authorization_index<R: CallRecord>(
        &self,
        operation: &OperationId,
        policy_revision: &str,
    ) -> Option<usize> {
        if !self.current_operation(operation) || policy_revision != self.policy_revision {
            return None;
        }
        R::of(self).iter().position(|record| {
            record.authorization() == Some(operation)
                && matches!(record.step(), Step::Authorizing | Step::WaitingApproval)
                && self.may_step(record)
        })
    }

    /// The call that still waits for the answer to this authorization: a
    /// call of the model, or a nested call.
    fn awaiting(&self, operation: &OperationId, policy_revision: &str) -> Option<Awaiting> {
        self.authorization_index::<ToolRecord>(operation, policy_revision)
            .map(Awaiting::Tool)
            .or_else(|| {
                self.authorization_index::<NestedRecord>(operation, policy_revision)
                    .map(Awaiting::Nested)
            })
    }

    /// Whether an answer to this authorization can still change a call.
    pub(crate) fn authorization_live(
        &self,
        operation: &OperationId,
        policy_revision: &str,
    ) -> bool {
        self.awaiting(operation, policy_revision).is_some()
    }

    /// Hosts must commit this transition before making any decision using the
    /// new policy. A policy change unknown to the kernel cannot fence a grant.
    pub fn change_policy_revision(&mut self, revision: String) -> Result<bool, Error> {
        self.validate()?;
        if revision.is_empty() {
            return Err(Error::Operation("empty policy revision".into()));
        }
        if revision == self.policy_revision {
            return Ok(false);
        }
        self.policy_revision = revision.clone();
        self.forget_authorizations::<ToolRecord>();
        self.forget_authorizations::<NestedRecord>();
        self.event(EventKind::PolicyChanged { revision });
        Ok(true)
    }

    /// An authorization answer from before this commit does not bind a call.
    /// Each call with no dispatch reservation asks again.
    fn forget_authorizations<R: CallRecord>(&mut self) {
        for record in R::of_mut(self).select_mut(|record| {
            matches!(
                record.step(),
                Step::Authorizing | Step::WaitingApproval | Step::Prepared(_)
            )
        }) {
            record.put(Next::Pending);
        }
    }

    pub fn authorize(&mut self, grant: Grant) -> Result<bool, Error> {
        match self.awaiting(&grant.authorization, &grant.policy_revision) {
            Some(Awaiting::Tool(index)) => self.grant::<ToolRecord>(index, grant),
            Some(Awaiting::Nested(index)) => self.grant::<NestedRecord>(index, grant),
            None => Ok(false),
        }
    }

    fn grant<R: CallRecord>(&mut self, index: usize, grant: Grant) -> Result<bool, Error> {
        let record = &R::of(self)[index];
        if grant.run != self.run
            || grant.round != record.round()
            || grant.epoch != record.epoch()
            || grant.scope != self.scope
            || grant.call != *record.call()
        {
            return Err(Error::Operation(
                "authorization does not bind this operation".into(),
            ));
        }
        // An exclusive nested call of a parallel parent gets its grant, as
        // each call does. Its dispatch waits for the other calls of the
        // round: see `round_allows`.
        self.event(EventKind::AuthorizationAnswered {
            operation: grant.authorization.clone(),
            policy_revision: grant.policy_revision.clone(),
            answer: AuthorizationAnswer::Granted,
        });
        R::of_mut(self)[index].put(Next::Prepared(grant));
        Ok(true)
    }

    pub fn deny(
        &mut self,
        operation: &OperationId,
        policy_revision: &str,
        reason: String,
    ) -> Result<bool, Error> {
        self.refuse(
            operation,
            policy_revision,
            SuppressionCause::PolicyDenied(reason),
        )
    }

    /// Settle a current authorization without granting execution authority.
    pub fn refuse(
        &mut self,
        operation: &OperationId,
        policy_revision: &str,
        reason: SuppressionCause,
    ) -> Result<bool, Error> {
        let Some(awaiting) = self.awaiting(operation, policy_revision) else {
            return Ok(false);
        };
        let answer = match &reason {
            SuppressionCause::PolicyDenied(_) => AuthorizationAnswer::Denied,
            SuppressionCause::UnknownTool(_)
            | SuppressionCause::ToolWithheld(_)
            | SuppressionCause::InvalidParameters(_)
            | SuppressionCause::CheckFailed(_)
            | SuppressionCause::AuthorizationUnavailable => AuthorizationAnswer::Refused,
            _ => {
                return Err(Error::Operation(
                    "invalid authorization refusal cause".into(),
                ))
            }
        };
        self.event(EventKind::AuthorizationAnswered {
            operation: operation.clone(),
            policy_revision: policy_revision.into(),
            answer,
        });
        match awaiting {
            Awaiting::Tool(index) => self.suppress::<ToolRecord>(index, reason),
            Awaiting::Nested(index) => self.suppress::<NestedRecord>(index, reason),
        }
        Ok(true)
    }

    pub fn wait_approval(
        &mut self,
        operation: &OperationId,
        policy_revision: &str,
    ) -> Result<bool, Error> {
        let waits = match self.awaiting(operation, policy_revision) {
            Some(Awaiting::Tool(index)) => self.wait::<ToolRecord>(index),
            Some(Awaiting::Nested(index)) => self.wait::<NestedRecord>(index),
            None => None,
        };
        let Some((call, parent)) = waits else {
            return Ok(false);
        };
        self.event(EventKind::AuthorizationAnswered {
            operation: operation.clone(),
            policy_revision: policy_revision.into(),
            answer: AuthorizationAnswer::Waiting,
        });
        self.event(EventKind::ApprovalWaiting { call, parent });
        Ok(true)
    }

    /// The call at `index` waits for a person. The answer is the identity
    /// of the call and of the call that made it, or nothing if the call
    /// waits already.
    fn wait<R: CallRecord>(&mut self, index: usize) -> Option<(Id, Option<Id>)> {
        if matches!(R::of(self)[index].step(), Step::WaitingApproval) {
            return None;
        }
        let record = &mut R::of_mut(self)[index];
        record.put(Next::WaitingApproval);
        let call = record.call().id.clone();
        Some((call, self.caller::<R>(index)))
    }

    pub fn tool_result(
        &mut self,
        dispatch: &Dispatch,
        outcome: ToolOutcome,
    ) -> Result<bool, Error> {
        self.tool_result_with_reply(dispatch, outcome)
            .map(|(applied, _)| applied)
    }

    /// Return the value that a nested receipt does not store. Only the caller gets this value.
    pub(crate) fn tool_result_with_reply(
        &mut self,
        dispatch: &Dispatch,
        outcome: ToolOutcome,
    ) -> Result<(bool, Option<Value>), Error> {
        if !self.current_operation(&dispatch.operation) {
            return Ok((false, None));
        }
        let Some(index) = self.running_index::<ToolRecord>(dispatch) else {
            return self.nested_result(dispatch, outcome);
        };
        // The end of a call is the end of its nested calls. One that runs has
        // no receipt yet, so a known result of the parent cannot commit.
        if outcome.is_known() && self.has_running_nested(&dispatch.operation) {
            return Err(Error::Operation(
                "tool result while a nested call runs".into(),
            ));
        }
        self.suppress_unstarted_nested(&dispatch.operation, &SuppressionCause::ParentEnded);
        // The result of a call is not known if the result of one of its
        // nested calls is not known. The call ran to its own end, so this is
        // the first commit in which no stream of the call runs.
        //
        // The kernel holds the known result that the tool gave. The host
        // reconciles the nested call, and then this call: that
        // reconciliation uses the held result, so the host invents no value.
        let (outcome, held) = match (outcome, self.nested_unknown_reason(&dispatch.operation)) {
            (given, Some(reason)) if given.is_known() => {
                (ToolOutcome::Uncertain { reason }, Some(given))
            }
            (outcome, _) => (outcome, None),
        };
        self.tools[index].held = held;
        self.end::<ToolRecord>(index, dispatch, outcome);
        Ok((true, None))
    }

    /// The call of one kind that runs with this dispatch.
    fn running_index<R: CallRecord>(&self, dispatch: &Dispatch) -> Option<usize> {
        R::of(self).iter().position(
            |record| matches!(record.step(), Step::Running(current) if current == dispatch),
        )
    }

    /// The call of one kind that has an unknown result for this dispatch.
    fn uncertain_index<R: CallRecord>(&self, dispatch: &Dispatch) -> Option<usize> {
        R::of(self).iter().position(
            |record| matches!(record.step(), Step::Uncertain(original, _) if original == dispatch),
        )
    }

    /// The end of the dispatch of the call at `index`: the state and the
    /// events. Each unknown result has a recovery event, so a reader of the
    /// events sees the end of each call.
    fn end<R: CallRecord>(&mut self, index: usize, dispatch: &Dispatch, outcome: ToolOutcome) {
        let parent = self.caller::<R>(index);
        let record = &mut R::of_mut(self)[index];
        match outcome {
            ToolOutcome::Uncertain { reason } => {
                record.put(Next::Uncertain(dispatch.clone(), reason.clone()));
                self.record_uncertainty(dispatch.clone(), reason, parent.clone());
            }
            known => record.put(Next::Known(known)),
        }
        self.result_event(dispatch, parent);
    }

    fn result_event(&mut self, dispatch: &Dispatch, parent: Option<Id>) {
        self.event(EventKind::ToolResult {
            operation: dispatch.operation.clone(),
            round: dispatch.grant.round,
            call: dispatch.grant.call.id.clone(),
            parent,
        });
    }

    /// The receipt of a nested call. The record does not keep the result
    /// value: the parent call gets it from the host, and the model sees only
    /// the result of the parent call.
    ///
    /// An unknown result of a nested call ends the nested calls of its
    /// parent: each one with no dispatch reservation is suppressed, and the
    /// kernel refuses a later one. The parent call continues to run, because
    /// its tool still executes. Its own result commits as an unknown result.
    /// See [`Self::tool_result`].
    fn nested_result(
        &mut self,
        dispatch: &Dispatch,
        outcome: ToolOutcome,
    ) -> Result<(bool, Option<Value>), Error> {
        let Some(index) = self.running_index::<NestedRecord>(dispatch) else {
            return Ok((false, None));
        };
        let parent = self.nested[index].parent.clone();
        match outcome {
            ToolOutcome::Completed { value, error, .. } => {
                self.nested[index].state = nested_receipt(error);
                self.result_event(dispatch, self.parent_call(&parent));
                return Ok((true, Some(value)));
            }
            ToolOutcome::NotRun { value, code } => {
                self.nested[index].state = NestedState::NotRun(code);
                self.result_event(dispatch, self.parent_call(&parent));
                return Ok((true, Some(value)));
            }
            ToolOutcome::Uncertain { .. } => {}
        }
        self.end::<NestedRecord>(index, dispatch, outcome);
        self.suppress_unstarted_nested(&parent, &SuppressionCause::NestedUnknown);
        Ok((true, None))
    }

    /// Record one call that a running call makes. The kernel makes the
    /// identity of the nested call: `<parent call id>.<number>`, with numbers
    /// from 1 in the order of the calls.
    ///
    /// The nested call then goes through the same transitions as a call of
    /// the model: authorization, a committed grant, a dispatch reservation,
    /// and a result.
    ///
    /// The kernel refuses the call, and records nothing, in these cases:
    /// - `parent` is not the current dispatch of a call that runs
    ///   (`ParentEnded`).
    /// - `parent` is the dispatch of a nested call (`NestedInNested`).
    /// - That call is behind a steer or cancel barrier (the cause of the
    ///   control).
    /// - An earlier nested call of that call has an unknown result
    ///   (`NestedUnknown`).
    /// - That call has `Limits::nested` nested calls (`Budget`).
    ///
    /// Thus a tool that continues to make calls adds no record.
    pub fn nest_call(
        &mut self,
        parent: &Dispatch,
        name: String,
        arguments: Arguments,
    ) -> Result<NestedAdmission, Error> {
        let ended = NestedAdmission::Refused(SuppressionCause::ParentEnded);
        if !self.current_operation(&parent.operation) || self.phase != Phase::Tools {
            return Ok(ended);
        }
        let Some(tool) = self.model_call(&parent.operation) else {
            // The caller is a nested call. It runs, so "the parent ended" is
            // not the cause. A nested call makes no nested call.
            let nested = self.nested.iter().any(|nested| {
                matches!(&nested.state, NestedState::Running(current) if current == parent)
            });
            return Ok(if nested {
                NestedAdmission::Refused(SuppressionCause::NestedInNested)
            } else {
                ended
            });
        };
        if tool.round != self.rounds
            || !matches!(&tool.state, ToolState::Running(current) if current == parent)
        {
            return Ok(ended);
        }
        if tool.epoch != self.epoch {
            return Ok(NestedAdmission::Refused(self.barrier_cause(tool.epoch)));
        }
        if self.nested_unknown_reason(&parent.operation).is_some() {
            return Ok(NestedAdmission::Refused(SuppressionCause::NestedUnknown));
        }
        let made = self.siblings(&parent.operation).count();
        if u64::try_from(made).unwrap_or(u64::MAX) >= self.limits.nested {
            return Ok(NestedAdmission::Refused(SuppressionCause::Budget));
        }
        // The number is the position, unless that identity is in use. A model
        // can give a call the identity `a.1` beside a call `a`.
        let mut number = self.siblings(&parent.operation).count();
        let id = loop {
            number = number
                .checked_add(1)
                .ok_or_else(|| Error::Operation("nested call identity exhausted".into()))?;
            let id = Id(format!("{}.{number}", tool.call.id.0));
            if !self.tools.iter().any(|used| used.call.id == id)
                && !self.nested.iter().any(|used| used.call.id == id)
            {
                break id;
            }
        };
        let defect = match &arguments {
            Arguments::Invalid { reason, .. } => {
                Some(SuppressionCause::InvalidArguments(reason.clone()))
            }
            _ => None,
        };
        let (round, epoch, parent_id) = (tool.round, tool.epoch, tool.call.id.clone());
        self.nested.push(NestedRecord {
            parent: parent.operation.clone(),
            round,
            epoch,
            call: Call {
                id: id.clone(),
                name,
                arguments,
                metadata: Default::default(),
            },
            state: NestedState::Pending,
            authorization: None,
            execution: None,
        });
        self.event(EventKind::NestedCall {
            parent: parent_id,
            call: id.clone(),
        });
        if let Some(cause) = defect {
            self.suppress::<NestedRecord>(self.nested.len() - 1, cause);
        }
        Ok(NestedAdmission::Recorded(id))
    }

    /// The call that runs makes no more nested calls. Each nested call with
    /// no dispatch reservation is suppressed. The answer is true when each
    /// nested call has a known end, and then the result of `parent` can commit.
    ///
    /// The kernel keeps no record of the close. [`Self::nest_call`] accepts a
    /// later call of `parent`, because `parent` still runs. The runner owns
    /// the rule that a close is final: it takes no nested frame from an
    /// operation after its close frame. A stored flag would add nothing: a
    /// restart ends the operation, and recovery gives the call an unknown
    /// result, so no call comes after a close that the checkpoint forgot.
    pub fn close_nested(&mut self, parent: &Dispatch) -> Result<bool, Error> {
        if !self.runs_with(parent) {
            return Ok(false);
        }
        self.suppress_unstarted_nested(&parent.operation, &SuppressionCause::ParentEnded);
        Ok(!self.has_running_nested(&parent.operation))
    }

    /// The call of the model runs with this dispatch, and the owner that
    /// made the dispatch is the owner now.
    fn runs_with(&self, parent: &Dispatch) -> bool {
        self.current_operation(&parent.operation)
            && self.model_call(&parent.operation).is_some_and(
                |tool| matches!(&tool.state, ToolState::Running(current) if current == parent),
            )
    }

    /// The list of the nested calls of the call that runs with this
    /// dispatch, when each one has an end. The result message of the call
    /// keeps the same calls in the same order. An end in the message is
    /// different only if a host reconciles a call with an unknown result
    /// before the kernel writes the message.
    ///
    /// `None`: a nested call of the call can still start or it runs, or the
    /// call does not run with this dispatch. The function reads the records.
    /// It stores nothing.
    pub fn closed_nested(&self, parent: &Dispatch) -> Option<Vec<NestedSummary>> {
        (self.runs_with(parent) && self.nested_closed(&parent.operation))
            .then(|| nested_list(&self.nested, &parent.operation))
    }

    /// The event for an unknown result. `parent` is the call that made
    /// this call, for a nested call.
    fn record_uncertainty(&mut self, dispatch: Dispatch, reason: String, parent: Option<Id>) {
        self.event(EventKind::RecoveryRequired {
            call: dispatch.grant.call.id.clone(),
            dispatch: Box::new(dispatch),
            reason,
            parent,
        });
    }

    fn append_tool_results(&mut self) {
        self.append_results(false);
    }

    fn append_results(&mut self, project_unknown: bool) {
        for tool in self.tools.select_mut(|t| {
            t.round == self.rounds
                && !t.paired
                && (matches!(t.state, ToolState::Done(_) | ToolState::Suppressed(_))
                    || (project_unknown && matches!(t.state, ToolState::Uncertain { .. })))
        }) {
            let mut metadata = MessageMetadata::from([(
                "tool_name".into(),
                Value::String(tool.call.name.clone()),
            )]);
            let (value, error) = match &tool.state {
                ToolState::Done(ToolOutcome::Completed { value, error, .. }) => {
                    (value.clone(), *error)
                }
                ToolState::Done(ToolOutcome::NotRun { value, .. }) => (value.clone(), true),
                ToolState::Suppressed(cause) => {
                    let (code, text, error) = cause.projection();
                    metadata.insert(SUPPRESSION_METADATA.into(), serde_json::json!(code));
                    (Value::String(text.to_owned()), error)
                }
                ToolState::Uncertain { .. } if project_unknown => (
                    Value::String(
                        include_str!("../prompts/unknown-tool-result.md")
                            .trim_end()
                            .into(),
                    ),
                    true,
                ),
                _ => continue,
            };
            // The list of the nested calls of this call. This is the only
            // commit that writes the message, so the list is written one
            // time, and it stays when the records of the round go.
            let nested = tool
                .execution
                .as_ref()
                .map(|parent| nested_list(&self.nested, parent))
                .unwrap_or_default();
            if !nested.is_empty() {
                metadata.insert(NESTED_METADATA.into(), serde_json::json!(nested));
            }
            let id = Id(format!(
                "{}:{}:{}:result",
                self.run, tool.round, tool.call.id.0
            ));
            tool.paired = true;
            self.messages.push(Message {
                id,
                role: Role::Tool,
                content: vec![Content::ToolResult {
                    call: tool.call.id.clone(),
                    value,
                    error,
                }],
                metadata,
            });
        }
    }

    /// Whether recovery changes a validated checkpoint. Read-only hosts may
    /// inspect a closed checkpoint without opening a Runtime when this is false.
    /// Keep this predicate beside recovery so hosts do not copy its state rules.
    pub fn needs_recovery(&self) -> bool {
        self.owner_active
            || matches!(
                self.phase,
                Phase::Model { .. }
                    | Phase::ModelFailed {
                        resolving: Some(_),
                        ..
                    }
            )
            || self
                .context
                .as_ref()
                .is_some_and(|context| context.needs_recovery())
            || self.tools.iter().any(|tool| {
                matches!(
                    tool.state,
                    ToolState::Running(_)
                        | ToolState::Prepared(_)
                        | ToolState::Authorizing
                        | ToolState::WaitingApproval
                )
            })
            || self
                .nested
                .iter()
                .any(|nested| nested.state.is_unstarted() || nested.state.is_running())
    }

    /// Called once after acquiring exclusive execution ownership on restart.
    /// Never infer that an interrupted external write did not happen.
    pub fn recover(&mut self) -> Result<(), Error> {
        self.validate()?;
        self.owner_active = false;
        if let Some(context) = &mut self.context {
            context.recover();
        }
        if matches!(self.phase, Phase::Model { .. }) {
            // The model has no tool side effects; a new request uses current controls.
            self.phase = Phase::Ready;
            self.rounds = self.rounds.saturating_sub(1);
        }
        if let Phase::ModelFailed { resolving, .. } = &mut self.phase {
            *resolving = None;
        }
        // A nested call is not replayed. One that ran has an unknown result.
        // One with no dispatch reservation ended with its parent call: a call
        // that ran gets an unknown result below, and no restart continues it.
        for index in 0..self.nested.len() {
            if self.nested[index].state.is_unstarted() {
                self.suppress::<NestedRecord>(index, SuppressionCause::ParentEnded);
            }
        }
        // The event stream closes each nested call that ran.
        self.lose_running::<NestedRecord>();
        for tool in self.tools.select_mut(|tool| {
            matches!(
                tool.state,
                ToolState::Authorizing | ToolState::WaitingApproval | ToolState::Prepared(_)
            )
        }) {
            tool.put(Next::Pending);
        }
        self.lose_running::<ToolRecord>();
        Ok(())
    }

    /// A restart does not replay a dispatch. Each call of one kind that ran
    /// has an unknown result.
    fn lose_running<R: CallRecord>(&mut self) {
        let reason = "restart after dispatch intent without durable result";
        for index in 0..R::of(self).len() {
            let Step::Running(dispatch) = R::of(self)[index].step() else {
                continue;
            };
            let dispatch = dispatch.clone();
            let parent = self.caller::<R>(index);
            R::of_mut(self)[index].put(Next::Uncertain(dispatch.clone(), reason.into()));
            self.record_uncertainty(dispatch, reason.into(), parent);
        }
    }

    /// Reconciliation supplies a known result, never silently schedules a replay.
    /// Hosts must authenticate explicit recovery or use the executor's status API.
    ///
    /// `dispatch` is the dispatch of a call of the model, or of a nested call.
    /// The host reconciles a nested call before its parent. If the tool of
    /// the parent gave a known result, the record holds it
    /// ([`ToolRecord::held`]), and the parent gets that result: `outcome` is
    /// used only for a call whose tool gave no result.
    pub fn reconcile(&mut self, dispatch: &Dispatch, outcome: ToolOutcome) -> Result<(), Error> {
        // A nested call that runs has no receipt yet.
        if self.has_running_nested(&dispatch.operation) {
            return Err(Error::Operation(
                "recovery waits for the receipt of a nested call".into(),
            ));
        }
        // The host reconciles a nested call before its parent. Thus a
        // nested call with an unknown result always has a parent with no
        // known result, and each rule that keeps the identity of an unknown
        // call of the model keeps the nested call too: the round stays, a
        // successor archives it, and an edit audits it.
        // The error names each such nested call, so that a host knows what
        // to reconcile first.
        let unknown: Vec<_> = self
            .nested
            .iter()
            .filter(|nested| {
                nested.parent == dispatch.operation
                    && matches!(nested.state, NestedState::Uncertain { .. })
            })
            .map(|nested| nested.call.id.0.as_str())
            .collect();
        if !unknown.is_empty() {
            return Err(Error::Operation(format!(
                "recovery of a call needs the recovery of its nested call with an unknown result first: {}",
                unknown.join(", ")
            )));
        }
        // A nested call is reconciled after the end of its parent. While the
        // parent runs, an unknown nested result must stay an unknown result:
        // if not, the parent makes new nested calls, and its own result
        // commits as a known result.
        let nested = self.uncertain_index::<NestedRecord>(dispatch);
        if nested.is_some_and(|index| self.parent_runs(&self.nested[index].parent)) {
            return Err(Error::Operation(
                "recovery of a nested call is not possible while its parent call runs".into(),
            ));
        }
        let original = dispatch.operation.run == self.run
            && dispatch.operation.lane == self.lane
            && outcome.is_known();
        let tool = match nested {
            Some(_) => None,
            None => {
                if self.model_call(&dispatch.operation).is_none() {
                    return Err(Error::Operation("unknown recovery".into()));
                }
                self.uncertain_index::<ToolRecord>(dispatch)
            }
        };
        if !original || (nested.is_none() && tool.is_none()) {
            return Err(Error::Operation(
                "recovery requires a known outcome for the original intent".into(),
            ));
        }
        if let Some(index) = nested {
            self.nested[index].put(Next::Known(outcome));
        } else if let Some(index) = tool {
            // The result that the tool of the call gave wins. The outcome of
            // the host is for a call whose tool gave no result: a restart,
            // or a lost receipt.
            let tool = &mut self.tools[index];
            let outcome = tool.held.take().unwrap_or(outcome);
            tool.put(Next::Known(outcome));
        }
        Ok(())
    }

    /// The host authenticates this policy/operator decision. It is durable and
    /// deduplicated; accepting a new control alone never refreshes a budget.
    pub fn renew_budget(&mut self, renewal: BudgetRenewal) -> Result<bool, Error> {
        if renewal.id.0.is_empty()
            || renewal.principal.is_empty()
            || renewal.reason.is_empty()
            || renewal.limits.parallel == 0
        {
            return Err(Error::Admission);
        }
        if let Some(principal) = self.events.iter().find_map(|event| match &event.kind {
            EventKind::ErasedBudgetRenewal { id, principal } if *id == renewal.id => {
                Some(principal)
            }
            _ => None,
        }) {
            return if *principal == renewal.principal {
                Ok(false)
            } else {
                Err(Error::Conflict)
            };
        }
        if let Some(old) = self.events.iter().find_map(|event| match &event.kind {
            EventKind::BudgetRenewed(old) if old.id == renewal.id => Some(old),
            _ => None,
        }) {
            return if *old == renewal {
                Ok(false)
            } else {
                Err(Error::Conflict)
            };
        }
        if !self.budget_blocked || self.phase != Phase::Terminal(Terminal::Budget) {
            return Err(Error::Operation("no exhausted budget to renew".into()));
        }
        self.limits = renewal.limits.clone();
        self.budget_blocked = false;
        self.model_budget = None;
        if let Some(context) = &mut self.context {
            context.reset_budget();
        }
        self.event(EventKind::BudgetRenewed(renewal));
        Ok(true)
    }

    /// Why a closed lane cannot start its next run at this snapshot. Hosts
    /// display this data; only start_successor changes the run identity.
    pub fn successor_blocker(&self) -> Option<SuccessorBlock> {
        self.successor_blocker_with_children(&BTreeSet::new())
    }

    fn continuation_input(&self, control: &ControlRecord, child_receipts: &BTreeSet<Id>) -> bool {
        self.execution_policy.continuation_input(&control.kind)
            || (matches!(control.kind, ControlKind::Observation(_))
                && child_receipts.contains(&control.id))
    }

    pub(crate) fn successor_blocker_with_children(
        &self,
        child_receipts: &BTreeSet<Id>,
    ) -> Option<SuccessorBlock> {
        if self.budget_blocked
            && (!self.execution_policy.successor.fresh_budget
                || !self.message_funds_budget(child_receipts))
        {
            Some(SuccessorBlock::Budget)
        } else if self
            .tools
            .iter()
            .any(|t| matches!(t.state, ToolState::Running(_)))
            || (self
                .tools
                .iter()
                .any(|t| matches!(t.state, ToolState::Uncertain { .. }))
                && (self.execution_policy.successor.unknown_outcome
                    != crate::policy::UnknownOutcomePolicy::RequireNewMessage
                    || !self.message_admitted_after_close()))
        {
            Some(SuccessorBlock::UnresolvedTools)
        } else if !self.controls.iter().any(|c| {
            c.run == self.run + 1
                && !c.applied
                && !c.closed
                && self.continuation_input(c, child_receipts)
        }) {
            Some(SuccessorBlock::NoPendingMessage)
        } else {
            None
        }
    }

    /// One newly admitted message can fund one fresh successor budget. An
    /// unapplied message transferred from an earlier run cannot fund it again.
    /// Unlike unknown-outcome continuation, admission during the run suffices.
    fn message_funds_budget(&self, child_receipts: &BTreeSet<Id>) -> bool {
        self.controls.iter().any(|control| {
            control.admission_run == self.run
                && control.run == self.run + 1
                && !control.applied
                && !control.closed
                && self.continuation_input(control, child_receipts)
        })
    }

    /// Compare admission and closure in the durable event order. Repeated IDs
    /// return their original receipt and cannot create a later Accepted event.
    pub(crate) fn message_admitted_after_close(&self) -> bool {
        let Some(closed) = self.events.iter().rposition(|event| {
            event.run == self.run && matches!(event.kind, EventKind::Finished(_))
        }) else {
            return false;
        };
        self.events.records()[closed + 1..].iter().any(|event| {
            let EventKind::Accepted { id, .. } = &event.kind else {
                return false;
            };
            self.controls.iter().any(|control| {
                control.id == *id
                    && control.run == self.run + 1
                    && !control.applied
                    && !control.closed
                    && self.execution_policy.continuation_input(&control.kind)
            })
        })
    }

    pub fn start_successor(&mut self, owner: &mut OwnerToken) -> Result<bool, Error> {
        self.start_successor_with_children(owner, &BTreeSet::new())
    }

    pub(crate) fn start_successor_with_children(
        &mut self,
        owner: &mut OwnerToken,
        child_receipts: &BTreeSet<Id>,
    ) -> Result<bool, Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if !matches!(self.phase, Phase::Terminal(_)) {
            return Err(Error::Busy);
        }
        if self
            .successor_blocker_with_children(child_receipts)
            .is_some()
        {
            return Ok(false);
        }
        self.append_results(true);
        if self
            .tools
            .iter()
            .any(|tool| tool.round == self.rounds && !tool.paired)
        {
            return Err(Error::Operation(
                "closed round contains an unpaired tool call".into(),
            ));
        }
        // A nested call has an effect of its own. The archive keeps the
        // identity of each one with an unknown result, after its parent.
        let unknown: Vec<_> = self.unknown_calls().collect();
        self.unknown_archive.extend(unknown);
        if self.execution_policy.successor.fresh_budget {
            self.budget_blocked = false;
        }
        self.run += 1;
        owner.run = self.run;
        self.epoch += 1;
        self.rounds = 0;
        self.model_budget = None;
        self.budget_reason = None;
        if let Some(context) = &mut self.context {
            context.recover();
            context.reset_budget();
        }
        self.dispatched = 0;
        self.tools.clear();
        self.nested.clear();
        self.retry_context = false;
        for index in 0..self.controls.len() {
            let control = &self.controls[index];
            if control.run == self.run
                && !control.applied
                && !control.closed
                && matches!(control.kind, ControlKind::Retry(_))
            {
                let id = control.id.clone();
                let sequence = control.sequence;
                self.controls[index].applied = true;
                self.retry_context = true;
                self.event(EventKind::Applied { id, sequence });
            }
        }
        // retry_context supplies the message-free continuation in request_model;
        // every successor can use the same phase.
        self.phase = Phase::Finishing;
        self.paused = false;
        self.cancel_requested = false;
        Ok(true)
    }
}

#[cfg(test)]
mod has_ready_effect_tests {
    use super::*;
    use serde_json::json;

    fn assert_matches_advance(cp: &Checkpoint, owner: &OwnerToken, label: &str) {
        let ready = cp.has_ready_effect(owner).expect(label);
        let mut probe = cp.clone();
        let action = probe.advance_action(owner).expect(label);
        assert_eq!(ready, !matches!(action, NextAction::Wait), "{label}");
    }

    fn base_checkpoint() -> (Checkpoint, OwnerToken) {
        let mut cp = Checkpoint::new(
            Id("ready-check".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                ..Default::default()
            },
        );
        let owner = cp.claim_owner().expect("claim");
        (cp, owner)
    }

    fn two_call_model_result() -> ModelResult {
        ModelResult {
            message: Message {
                id: Id("1:1:assistant".into()),
                role: Role::Assistant,
                content: vec![
                    Content::ToolCall(Call {
                        id: Id("c1".into()),
                        name: "tool".into(),
                        arguments: Arguments::Complete(json!({})),
                        metadata: Default::default(),
                    }),
                    Content::ToolCall(Call {
                        id: Id("c2".into()),
                        name: "tool".into(),
                        arguments: Arguments::Complete(json!({})),
                        metadata: Default::default(),
                    }),
                ],
                metadata: Default::default(),
            },
            usage: serde_json::Value::Null,
            truncated: false,
        }
    }

    #[test]
    fn matches_advance_across_phases_and_tool_states() {
        let (mut cp, owner) = base_checkpoint();
        assert_matches_advance(&cp, &owner, "ready initial");

        // Pause prevents ready work; cancel overrides pause.
        cp.paused = true;
        assert_matches_advance(&cp, &owner, "ready paused");
        cp.cancel_requested = true;
        assert_matches_advance(&cp, &owner, "ready paused and cancelled");
        cp.paused = false;
        cp.cancel_requested = false;

        // Model active waits.
        let NextAction::Perform(OperationEffect::Model { operation, .. }) =
            cp.advance_action(&owner).expect("model")
        else {
            panic!("expected model");
        };
        assert_matches_advance(&cp, &owner, "model in flight");

        // Tools pending -> ready to authorize.
        cp.model_result(&operation, two_call_model_result())
            .expect("model_result");
        assert_matches_advance(&cp, &owner, "tools pending");

        // Authorize both calls.
        let NextAction::Perform(OperationEffect::Authorize {
            operation: a1,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call: call1,
        }) = cp.advance_action(&owner).expect("auth1")
        else {
            panic!("expected auth1");
        };
        assert_matches_advance(&cp, &owner, "one authorizing one pending");

        let NextAction::Perform(OperationEffect::Authorize {
            operation: a2,
            call: call2,
            ..
        }) = cp.advance_action(&owner).expect("auth2")
        else {
            panic!("expected auth2");
        };
        assert_matches_advance(&cp, &owner, "both authorizing");

        // Grant second call while first is still authorizing -> blocked.
        cp.authorize(Grant {
            authorization: a2,
            policy_revision: policy_revision.clone(),
            run,
            round,
            epoch,
            scope: scope.clone(),
            call: call2,
            effect: EffectClass::NonIdempotent,
            parallel: true,
            host: serde_json::Value::Null,
        })
        .expect("grant2");
        assert_matches_advance(&cp, &owner, "second prepared blocked by first authorizing");

        // Budget exhausted with first still authorizing -> still waits.
        let saved_limit = cp.limits.tools;
        cp.limits.tools = 0;
        assert_matches_advance(&cp, &owner, "budget exhausted with authorizing");
        cp.limits.tools = saved_limit;

        // Grant first call -> ready to execute.
        cp.authorize(Grant {
            authorization: a1,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call: call1,
            effect: EffectClass::NonIdempotent,
            parallel: true,
            host: serde_json::Value::Null,
        })
        .expect("grant1");
        assert_matches_advance(&cp, &owner, "both prepared");

        // Budget exhausted with both prepared -> suppresses both, pairs, hits budget.
        cp.limits.tools = 0;
        assert_matches_advance(&cp, &owner, "budget exhausted with all prepared");
        cp.limits.tools = saved_limit;

        // Execute first tool -> second parallel tool is still ready.
        let NextAction::Perform(OperationEffect::Execute(d1)) =
            cp.advance_action(&owner).expect("exec1")
        else {
            panic!("expected exec1");
        };
        assert_matches_advance(&cp, &owner, "one running one parallel prepared");

        // Execute second tool -> parallel capacity full, waits.
        let NextAction::Perform(OperationEffect::Execute(d2)) =
            cp.advance_action(&owner).expect("exec2")
        else {
            panic!("expected exec2");
        };
        assert_matches_advance(&cp, &owner, "parallel capacity full");

        // Mark one uncertain -> waits even after the other completes.
        cp.tool_result(
            &d1,
            ToolOutcome::Uncertain {
                reason: "lost".into(),
            },
        )
        .expect("uncertain");
        assert_matches_advance(&cp, &owner, "uncertain with running");
        cp.tool_result(
            &d2,
            ToolOutcome::Completed {
                value: json!("ok"),
                error: false,
                terminate: false,
            },
        )
        .expect("complete2");
        assert_matches_advance(&cp, &owner, "uncertain settled");
    }

    /// The grant that a host makes from an authorization effect.
    fn offer(cp: &mut Checkpoint, owner: &OwnerToken, parallel: bool) -> Grant {
        let NextAction::Perform(OperationEffect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        }) = cp.advance_action(owner).expect("authorize")
        else {
            panic!("expected an authorization");
        };
        Grant {
            authorization: operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
            effect: EffectClass::NonIdempotent,
            parallel,
            host: serde_json::Value::Null,
        }
    }

    fn execute(cp: &mut Checkpoint, owner: &OwnerToken) -> Dispatch {
        let NextAction::Perform(OperationEffect::Execute(dispatch)) =
            cp.advance_action(owner).expect("execute")
        else {
            panic!("expected a dispatch");
        };
        dispatch
    }

    fn pause(cp: &mut Checkpoint, id: &str, kind: ControlKind) {
        cp.admit(
            AdmittedControl {
                id: Id(id.into()),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "user".into(),
                kind,
            },
            Durability::Volatile,
        )
        .expect("control");
    }

    #[test]
    fn matches_advance_for_nested_calls() {
        let (mut cp, owner) = base_checkpoint();
        let NextAction::Perform(OperationEffect::Model { operation, .. }) =
            cp.advance_action(&owner).expect("model")
        else {
            panic!("expected model");
        };
        let mut result = two_call_model_result();
        result.message.content.truncate(1);
        cp.model_result(&operation, result).expect("model_result");
        let grant = offer(&mut cp, &owner, false);
        cp.authorize(grant).expect("grant");
        let parent = execute(&mut cp, &owner);
        // An exclusive parent that runs has no effect of its own.
        assert_matches_advance(&cp, &owner, "exclusive parent runs");

        let nest = |cp: &mut Checkpoint| {
            let made = cp
                .nest_call(&parent, "tool".into(), Arguments::Complete(json!({})))
                .expect("nest");
            assert!(matches!(made, NestedAdmission::Recorded(_)), "{made:?}");
        };
        nest(&mut cp);
        assert_matches_advance(&cp, &owner, "nested pending");
        pause(&mut cp, "pause", ControlKind::Pause);
        assert_matches_advance(&cp, &owner, "nested pending and paused");
        pause(&mut cp, "resume", ControlKind::Resume);
        let first = offer(&mut cp, &owner, true);
        assert_matches_advance(&cp, &owner, "nested authorizing");
        cp.wait_approval(&first.authorization, &first.policy_revision)
            .expect("wait");
        assert_matches_advance(&cp, &owner, "nested waits for approval");

        // A later call cannot pass the one that waits.
        nest(&mut cp);
        let second = offer(&mut cp, &owner, true);
        cp.authorize(second).expect("grant second");
        assert_matches_advance(&cp, &owner, "nested prepared behind a waiting call");
        cp.authorize(first).expect("grant first");
        assert_matches_advance(&cp, &owner, "nested prepared");
        let saved = cp.limits.tools;
        cp.limits.tools = cp.dispatched;
        assert_matches_advance(&cp, &owner, "nested prepared with no budget");
        nest(&mut cp);
        assert_matches_advance(&cp, &owner, "nested pending with no budget");
        cp.limits.tools = saved;

        let first = execute(&mut cp, &owner);
        assert_matches_advance(&cp, &owner, "one nested runs and one is prepared");
        let second = execute(&mut cp, &owner);
        assert_matches_advance(&cp, &owner, "two nested run and one is pending");
        let third = offer(&mut cp, &owner, false);
        cp.authorize(third).expect("grant third");
        assert_matches_advance(&cp, &owner, "nested capacity is full");
        cp.tool_result(
            &first,
            ToolOutcome::Completed {
                value: json!("ok"),
                error: false,
                terminate: false,
            },
        )
        .expect("first result");
        assert_matches_advance(&cp, &owner, "exclusive nested waits for a running call");

        // A stale nested call gives a suppression, not an effect.
        let mut steered = cp.clone();
        pause(
            &mut steered,
            "steer",
            ControlKind::Steer(Message {
                id: Id("steer".into()),
                role: Role::User,
                content: vec![],
                metadata: Default::default(),
            }),
        );
        assert_matches_advance(&steered, &owner, "nested behind a steer barrier");
        let mut cancelled = cp.clone();
        pause(&mut cancelled, "cancel", ControlKind::Cancel);
        assert_matches_advance(&cancelled, &owner, "nested behind a cancel request");

        // An unknown nested result stops the batch. A cancel request then
        // waits for the nested call that still runs.
        let mut unknown = cp.clone();
        unknown
            .tool_result(
                &parent,
                ToolOutcome::Uncertain {
                    reason: "lost".into(),
                },
            )
            .expect("unknown parent");
        assert_matches_advance(&unknown, &owner, "unknown parent and a running nested call");
        pause(&mut unknown, "cancel", ControlKind::Cancel);
        assert_matches_advance(&unknown, &owner, "cancel waits for a nested receipt");
        unknown
            .tool_result(
                &second,
                ToolOutcome::Uncertain {
                    reason: "lost".into(),
                },
            )
            .expect("unknown nested");
        assert_matches_advance(&unknown, &owner, "cancel with no running call");

        cp.tool_result(
            &second,
            ToolOutcome::Completed {
                value: json!("ok"),
                error: false,
                terminate: false,
            },
        )
        .expect("second result");
        assert_matches_advance(&cp, &owner, "exclusive nested can start");
        let third = execute(&mut cp, &owner);
        nest(&mut cp);
        let fourth = offer(&mut cp, &owner, true);
        cp.authorize(fourth).expect("grant fourth");
        assert_matches_advance(&cp, &owner, "nested prepared beside an exclusive call");
        cp.tool_result(
            &third,
            ToolOutcome::Uncertain {
                reason: "lost".into(),
            },
        )
        .expect("unknown third");
        // The parent still runs. The call that waited is suppressed.
        assert_matches_advance(&cp, &owner, "unknown nested result");
        assert!(matches!(cp.tools[0].state, ToolState::Running(_)));
        assert_eq!(
            cp.nested.last().map(|nested| &nested.state),
            Some(&NestedState::Suppressed(SuppressionCause::NestedUnknown))
        );
        cp.tool_result(
            &parent,
            ToolOutcome::Completed {
                value: json!("ok"),
                error: false,
                terminate: false,
            },
        )
        .expect("parent result");
        assert!(matches!(cp.tools[0].state, ToolState::Uncertain { .. }));
        assert_matches_advance(&cp, &owner, "unknown parent result");
    }

    #[test]
    fn matches_advance_for_nested_calls_beside_an_unknown_model_call() {
        let (mut cp, owner) = base_checkpoint();
        let NextAction::Perform(OperationEffect::Model { operation, .. }) =
            cp.advance_action(&owner).expect("model")
        else {
            panic!("expected model");
        };
        cp.model_result(&operation, two_call_model_result())
            .expect("model_result");
        let first = offer(&mut cp, &owner, true);
        let second = offer(&mut cp, &owner, true);
        cp.authorize(first).expect("grant first");
        cp.authorize(second).expect("grant second");
        let healthy = execute(&mut cp, &owner);
        let lost = execute(&mut cp, &owner);
        cp.tool_result(
            &lost,
            ToolOutcome::Uncertain {
                reason: "lost".into(),
            },
        )
        .expect("unknown model call");
        assert_matches_advance(&cp, &owner, "one unknown call and one running call");

        // The call that runs makes a nested call. The scheduler does not
        // wait for the recovery of the other call.
        let made = cp
            .nest_call(&healthy, "tool".into(), Arguments::Complete(json!({})))
            .expect("nest");
        assert!(matches!(made, NestedAdmission::Recorded(_)), "{made:?}");
        assert_matches_advance(&cp, &owner, "nested pending beside an unknown call");
        let grant = offer(&mut cp, &owner, true);
        assert_matches_advance(&cp, &owner, "nested authorizing beside an unknown call");
        cp.authorize(grant).expect("grant nested");
        assert_matches_advance(&cp, &owner, "nested prepared beside an unknown call");
        let nested = execute(&mut cp, &owner);
        assert_matches_advance(&cp, &owner, "nested running beside an unknown call");
        let done = ToolOutcome::Completed {
            value: json!("ok"),
            error: false,
            terminate: false,
        };
        cp.tool_result(&nested, done.clone())
            .expect("nested result");
        cp.tool_result(&healthy, done).expect("healthy result");
        // The run then waits for the recovery of the unknown call.
        assert_matches_advance(&cp, &owner, "only the unknown call is left");
        assert!(matches!(
            cp.advance_action(&owner).expect("advance"),
            NextAction::Wait
        ));
    }

    #[test]
    fn matches_advance_for_exclusive_nested_calls_of_parallel_parents() {
        let (mut cp, owner) = base_checkpoint();
        let NextAction::Perform(OperationEffect::Model { operation, .. }) =
            cp.advance_action(&owner).expect("model")
        else {
            panic!("expected model");
        };
        cp.model_result(&operation, two_call_model_result())
            .expect("model_result");
        let nest = |cp: &mut Checkpoint, parent: &Dispatch| {
            let made = cp
                .nest_call(parent, "tool".into(), Arguments::Complete(json!({})))
                .expect("nest");
            assert!(matches!(made, NestedAdmission::Recorded(_)), "{made:?}");
            let grant = offer(cp, &owner, false);
            cp.authorize(grant).expect("grant nested");
        };
        let done = ToolOutcome::Completed {
            value: json!("ok"),
            error: false,
            terminate: false,
        };
        let waits = |cp: &Checkpoint, label: &str| {
            assert_matches_advance(cp, &owner, label);
            assert!(!cp.has_ready_effect(&owner).expect("ready"), "{label}");
        };

        // The first call of the model runs. The second one has no dispatch.
        let grant = offer(&mut cp, &owner, true);
        cp.authorize(grant).expect("grant first");
        let first = execute(&mut cp, &owner);
        nest(&mut cp, &first);
        assert_matches_advance(&cp, &owner, "exclusive nested call and no other call runs");
        let alone = execute(&mut cp, &owner);
        assert_eq!(alone.grant.call.id, Id("c1.1".into()));
        // No call of the model starts while an exclusive nested call runs.
        waits(
            &cp,
            "a model call is pending beside an exclusive nested call",
        );
        cp.tool_result(&alone, done.clone()).expect("nested result");
        let grant = offer(&mut cp, &owner, true);
        assert_eq!(grant.call.id, Id("c2".into()));
        cp.authorize(grant).expect("grant second");
        let second = execute(&mut cp, &owner);

        // The second call works, so the exclusive nested call waits.
        nest(&mut cp, &first);
        waits(&cp, "exclusive nested call beside a call that works");
        // The second call waits for an exclusive nested call of its own.
        nest(&mut cp, &second);
        assert_matches_advance(&cp, &owner, "two parents wait");
        let earlier = execute(&mut cp, &owner);
        assert_eq!(earlier.grant.call.id, Id("c1.2".into()));
        waits(&cp, "exclusive nested call runs beside a parent that waits");
        cp.tool_result(&earlier, done).expect("nested result");
        // The first call works again, so the call of the second one waits.
        waits(&cp, "exclusive nested call of the second parent waits");
    }

    #[test]
    fn matches_advance_for_model_failed_and_pending_controls() {
        let (mut cp, owner) = base_checkpoint();
        let NextAction::Perform(OperationEffect::Model { operation, .. }) =
            cp.advance_action(&owner).expect("model")
        else {
            panic!("expected model");
        };
        // Transient failure with output_started -> needs ResolveStream.
        let _ = cp
            .model_failure_action(
                &operation,
                ModelFailure {
                    message: "boom".into(),
                    transient: true,
                    output_started: true,
                    partial: Some(Message {
                        id: Id("partial".into()),
                        role: Role::Assistant,
                        content: vec![],
                        metadata: Default::default(),
                    }),
                    reset_supported: false,
                    retry_after_ms: 0,
                },
            )
            .expect("failure");
        // Resolving is now set in ModelFailed -> waits.
        assert_matches_advance(&cp, &owner, "model failed resolving");

        // Pending Pause control takes effect in has_ready_effect.
        let (mut cp, owner) = base_checkpoint();
        cp.admit(
            AdmittedControl {
                id: Id("pause-1".into()),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "user".into(),
                kind: ControlKind::Pause,
            },
            Durability::Volatile,
        )
        .expect("pause");
        assert_matches_advance(&cp, &owner, "ready with unapplied pause control");
    }
}
