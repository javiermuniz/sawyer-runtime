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

    fn validate_barriers(&self) -> Result<(), Error> {
        let mut referenced = BTreeSet::new();
        for tool in &self.tools {
            let ToolState::Suppressed(cause) = &tool.state else {
                continue;
            };
            if tool.execution.is_some() {
                return Err(Error::Operation(
                    "suppressed tool has a dispatch reservation".into(),
                ));
            }
            let (id, steer) = match cause {
                SuppressionCause::Steer(id) => (id, true),
                SuppressionCause::Cancel(id) => (id, false),
                _ => continue,
            };
            let epoch = tool
                .epoch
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
                self.tools.retain(|tool| keep.contains(&tool.round));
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
                        ToolState::Done(ToolOutcome::Completed { .. }) | ToolState::Suppressed(_)
                    )
            })
            .map(|tool| tool.round)
            .collect();
        self.tools
            .iter()
            .any(|tool| !retained.contains(&tool.round))
            .then_some(retained)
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
            let message = match &c.kind {
                ControlKind::Retry(_) if finishing => None,
                ControlKind::Steer(message) => Some(message.clone()),
                ControlKind::FollowUp(message) if released_follow_ups.contains(&c.id) => {
                    Some(message.clone())
                }
                ControlKind::FollowUp(message)
                    if finishing && !steering_pending && follow_ups < follow_up_limit =>
                {
                    follow_ups += 1;
                    Some(message.clone())
                }
                ControlKind::Observation(observation)
                    if observations_allowed && (!finishing || message_pending) =>
                {
                    Some(observation.clone())
                }
                _ => continue,
            };
            let id = c.id.clone();
            let sequence = c.sequence;
            if let Some(message) = message {
                self.input_turns.push(self.messages.len());
                self.messages.push(message);
            }
            self.controls[index].applied = true;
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
        for i in 0..self.tools.len() {
            let tool = &self.tools[i];
            if tool.round != self.rounds || !self.is_stale_suppressible(tool) {
                continue;
            }
            let epoch = tool.epoch;
            let (seen, cause) = cached.get_or_insert_with(|| (epoch, self.barrier_cause(epoch)));
            if *seen != epoch {
                *seen = epoch;
                *cause = self.barrier_cause(epoch);
            }
            self.suppress(i, cause.clone());
        }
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

    fn suppress(&mut self, index: usize, reason: SuppressionCause) {
        let tool = &mut self.tools[index];
        let call = tool.call.id.clone();
        tool.state = ToolState::Suppressed(reason.clone());
        self.event(EventKind::Suppressed { call, reason });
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

    fn is_stale_suppressible(&self, tool: &ToolRecord) -> bool {
        tool.epoch != self.epoch
            && matches!(
                tool.state,
                ToolState::Pending
                    | ToolState::Authorizing
                    | ToolState::WaitingApproval
                    | ToolState::Prepared(_)
            )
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
                if cancel_requested && running == 0 {
                    return Ok(true);
                }
                if has_uncertain {
                    return Ok(false);
                }
                if all_settled {
                    return Ok(self.has_ready_model_step(paused, cancel_requested, true));
                }
                if paused || cancel_requested || has_exclusive || running >= self.limits.parallel {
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
                                && !self.is_stale_suppressible(t)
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
                    if self.cancel_requested && running == 0 {
                        // Keep the batch in call order. Unknown earlier results
                        // must be reconciled before later results enter context.
                        if !has_uncertain {
                            self.append_tool_results();
                        }
                        return Ok(self.terminal(Terminal::Cancelled));
                    }
                    if has_uncertain {
                        return Ok(NextAction::Wait);
                    }
                    if self.pair_tools(owner)? {
                        continue;
                    }
                    let exclusive = self.tools.iter().any(|t| {
                        t.round == self.rounds
                            && matches!(&t.state, ToolState::Running(d) if !d.grant.parallel)
                    });
                    if self.paused
                        || self.cancel_requested
                        || exclusive
                        || running >= self.limits.parallel
                    {
                        return Ok(NextAction::Wait);
                    }
                    for index in 0..self.tools.len() {
                        if self.tools[index].round != self.rounds {
                            continue;
                        }
                        if let Some(effect) = self.authorize_call_effect(owner, index)? {
                            return Ok(NextAction::Perform(effect));
                        }
                        if matches!(self.tools[index].state, ToolState::Prepared(_))
                            && self.dispatched >= self.limits.tools
                        {
                            self.suppress(index, SuppressionCause::Budget);
                            continue 'schedule;
                        }
                        if let Some(effect) = self.reserve_call_effect(owner, index)? {
                            return Ok(NextAction::Perform(effect));
                        }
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
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if self.phase != Phase::Tools || self.paused || self.cancel_requested {
            return Ok(None);
        }
        let Some(tool) = self.tools.get(index) else {
            return Ok(None);
        };
        if tool.round != self.rounds || tool.epoch != self.epoch || tool.state != ToolState::Pending
        {
            return Ok(None);
        }
        let (round, epoch, call) = (tool.round, tool.epoch, tool.call.clone());
        let operation = self.fresh_operation()?;
        self.tools[index].authorization = Some(operation.clone());
        self.tools[index].state = ToolState::Authorizing;
        self.event(EventKind::AuthorizationIntent {
            operation: operation.clone(),
            call: call.id.clone(),
            policy_revision: self.policy_revision.clone(),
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

    /// Reserve exactly one external effect after all earlier barriers. This is
    /// the same transition used by advance, not a second scheduler for tests.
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
        let Some(tool) = self.tools.get(index) else {
            return Ok(None);
        };
        let ToolState::Prepared(grant) = &tool.state else {
            return Ok(None);
        };
        if tool.round != self.rounds
            || tool.epoch != self.epoch
            || grant.policy_revision != self.policy_revision
        {
            return Ok(None);
        }
        let mut running_count = 0usize;
        let mut has_exclusive = false;
        for active in self.tools.iter().filter(|t| t.round == self.rounds) {
            if let ToolState::Running(dispatch) = &active.state {
                running_count += 1;
                if !dispatch.grant.parallel {
                    has_exclusive = true;
                }
            }
        }
        if running_count >= self.limits.parallel
            || has_exclusive
            || (!grant.parallel && running_count > 0)
        {
            return Ok(None);
        }
        if self.tools.records()[..index]
            .iter()
            .filter(|t| t.round == self.rounds)
            .any(|t| {
                !matches!(t.state, ToolState::Done(_) | ToolState::Suppressed(_))
                    && !matches!(&t.state, ToolState::Running(d) if d.grant.parallel && grant.parallel)
            })
        {
            return Ok(None);
        }
        let grant = grant.clone();
        let dispatch = Dispatch {
            operation: self.fresh_operation()?,
            grant,
        };
        self.tools[index].execution = Some(dispatch.operation.clone());
        self.tools[index].state = ToolState::Running(dispatch.clone());
        self.dispatched += 1;
        self.event(EventKind::ToolIntent {
            operation: dispatch.operation.clone(),
            round: dispatch.grant.round,
            call: dispatch.grant.call.id.clone(),
        });
        Ok(Some(OperationEffect::Execute(dispatch)))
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
            });
            if let Some(cause) = defect {
                self.suppress(self.tools.len() - 1, cause);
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

    pub(crate) fn authorization_index(
        &self,
        operation: &OperationId,
        policy_revision: &str,
    ) -> Option<usize> {
        if !self.current_operation(operation) || policy_revision != self.policy_revision {
            return None;
        }
        self.tools.iter().position(|tool| {
            tool.authorization.as_ref() == Some(operation)
                && tool.epoch == self.epoch
                && tool.round == self.rounds
                && matches!(
                    tool.state,
                    ToolState::Authorizing | ToolState::WaitingApproval
                )
        })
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
        for tool in self.tools.select_mut(|tool| {
            matches!(
                tool.state,
                ToolState::Authorizing | ToolState::WaitingApproval | ToolState::Prepared(_)
            )
        }) {
            tool.state = ToolState::Pending;
            tool.authorization = None;
        }
        self.event(EventKind::PolicyChanged { revision });
        Ok(true)
    }

    pub fn authorize(&mut self, grant: Grant) -> Result<bool, Error> {
        let Some(index) = self.authorization_index(&grant.authorization, &grant.policy_revision)
        else {
            return Ok(false);
        };
        let tool = &self.tools[index];
        if grant.run != self.run
            || grant.round != tool.round
            || grant.epoch != tool.epoch
            || grant.scope != self.scope
            || grant.call != tool.call
        {
            return Err(Error::Operation(
                "authorization does not bind this operation".into(),
            ));
        }
        self.event(EventKind::AuthorizationAnswered {
            operation: grant.authorization.clone(),
            policy_revision: grant.policy_revision.clone(),
            answer: AuthorizationAnswer::Granted,
        });
        self.tools[index].state = ToolState::Prepared(grant);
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
        let Some(index) = self.authorization_index(operation, policy_revision) else {
            return Ok(false);
        };
        let answer = match &reason {
            SuppressionCause::PolicyDenied(_) => AuthorizationAnswer::Denied,
            SuppressionCause::UnknownTool(_)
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
        self.suppress(index, reason);
        Ok(true)
    }

    pub fn wait_approval(
        &mut self,
        operation: &OperationId,
        policy_revision: &str,
    ) -> Result<bool, Error> {
        let Some(index) = self.authorization_index(operation, policy_revision) else {
            return Ok(false);
        };
        if self.tools[index].state == ToolState::WaitingApproval {
            return Ok(false);
        }
        self.tools[index].state = ToolState::WaitingApproval;
        self.event(EventKind::AuthorizationAnswered {
            operation: operation.clone(),
            policy_revision: policy_revision.into(),
            answer: AuthorizationAnswer::Waiting,
        });
        self.event(EventKind::ApprovalWaiting {
            call: self.tools[index].call.id.clone(),
        });
        Ok(true)
    }

    pub fn tool_result(
        &mut self,
        dispatch: &Dispatch,
        outcome: ToolOutcome,
    ) -> Result<bool, Error> {
        if !self.current_operation(&dispatch.operation) {
            return Ok(false);
        }
        let Some(tool) = self
            .tools
            .select_mut(|t| t.execution.as_ref() == Some(&dispatch.operation))
            .next()
        else {
            return Ok(false);
        };
        if !matches!(&tool.state, ToolState::Running(current) if current == dispatch) {
            return Ok(false);
        }
        let unknown_reason = match &outcome {
            ToolOutcome::Uncertain { reason } => Some(reason.clone()),
            _ => None,
        };
        tool.state = match outcome {
            ToolOutcome::Uncertain { reason } => ToolState::Uncertain {
                dispatch: dispatch.clone(),
                reason,
            },
            done => ToolState::Done(done),
        };
        if let Some(reason) = unknown_reason {
            self.record_uncertainty(dispatch.clone(), reason);
        }
        self.event(EventKind::ToolResult {
            operation: dispatch.operation.clone(),
            round: dispatch.grant.round,
            call: dispatch.grant.call.id.clone(),
        });
        Ok(true)
    }

    fn record_uncertainty(&mut self, dispatch: Dispatch, reason: String) {
        self.event(EventKind::RecoveryRequired {
            call: dispatch.grant.call.id.clone(),
            dispatch: Box::new(dispatch),
            reason,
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
            let mut metadata = std::collections::BTreeMap::from([(
                "tool_name".into(),
                Value::String(tool.call.name.clone()),
            )]);
            let (value, error) = match &tool.state {
                ToolState::Done(ToolOutcome::Completed { value, error, .. }) => {
                    (value.clone(), *error)
                }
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
        let mut uncertain = Vec::new();
        for tool in self.tools.select_mut(|t| {
            matches!(
                t.state,
                ToolState::Authorizing
                    | ToolState::WaitingApproval
                    | ToolState::Prepared(_)
                    | ToolState::Running(_)
            )
        }) {
            match &tool.state {
                ToolState::Running(dispatch) => {
                    let reason = "restart after dispatch intent without durable result".to_string();
                    uncertain.push((dispatch.clone(), reason.clone()));
                    tool.state = ToolState::Uncertain {
                        dispatch: dispatch.clone(),
                        reason,
                    };
                }
                ToolState::Prepared(_) | ToolState::Authorizing | ToolState::WaitingApproval => {
                    tool.state = ToolState::Pending;
                    tool.authorization = None;
                }
                _ => {}
            }
        }
        for (dispatch, reason) in uncertain {
            self.record_uncertainty(dispatch, reason);
        }
        Ok(())
    }

    /// Reconciliation supplies a known result, never silently schedules a replay.
    /// Hosts must authenticate explicit recovery or use the executor's status API.
    pub fn reconcile(&mut self, dispatch: &Dispatch, outcome: ToolOutcome) -> Result<(), Error> {
        let tool = self
            .tools
            .select_mut(|t| t.execution.as_ref() == Some(&dispatch.operation))
            .next()
            .ok_or_else(|| Error::Operation("unknown recovery".into()))?;
        if dispatch.operation.run != self.run
            || dispatch.operation.lane != self.lane
            || !matches!(&tool.state, ToolState::Uncertain { dispatch: original, .. } if original == dispatch)
            || matches!(outcome, ToolOutcome::Uncertain { .. })
        {
            return Err(Error::Operation(
                "recovery requires a known outcome for the original intent".into(),
            ));
        }
        tool.state = ToolState::Done(outcome);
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
        for tool in &self.tools {
            if let ToolState::Uncertain { dispatch, reason } = &tool.state {
                self.unknown_archive.push(UnknownRecord {
                    dispatch: dispatch.clone(),
                    reason: reason.clone(),
                });
            }
        }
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
