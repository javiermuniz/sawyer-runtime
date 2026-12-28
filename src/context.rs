//! Prefix views over an append-only transcript. Hosts produce summaries, but
//! cannot replace kept messages or apply controls through a preparation answer.
use crate::{
    checkpoint::{Checkpoint, Effect, NextAction, OperationEffect, Phase},
    protocol::*,
    records::Records,
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ViewKind {
    Unchanged,
    Compacted,
    RequestOnly,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContextView {
    pub cut: usize,
    pub summary: Records<Message>,
    pub kind: ViewKind,
    pub stamp: usize,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContextRequest {
    pub operation: OperationId,
    pub length: usize,
    /// Highest permitted cut; hosts also preserve complete tool groups.
    pub frontier: usize,
    pub overflow: bool,
    pub finishing: bool,
    /// Summarize the prior summary plus messages[start..cut], never just the
    /// current request-only view. Positions are lane-local, not Message IDs.
    pub start: usize,
    pub summary: Records<Message>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[non_exhaustive]
pub enum ContextAnswer {
    Unchanged,
    Compacted {
        start: usize,
        cut: usize,
        summary: Vec<Message>,
    },
    RequestOnly {
        cut: usize,
    },
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ContextState {
    pub pinned: Records<Message>,
    pub frontier: usize,
    pub view: ContextView,
    pub durable: ContextView,
    pub active: Option<ContextRequest>,
    pub prepared: bool,
    pub preparations_started: u64,
    pub overflow_retries: u32,
    pub overflow_used: u32,
    pub needs_overflow: bool,
    /// Frozen at model intent; request-only trimming is consumed at that commit.
    pub model_request: Records<Message>,
}

impl ContextState {
    fn cut_allowed(&self, messages: &Records<Message>, cut: usize) -> bool {
        cut >= self.view.cut
            && cut <= self.frontier
            && cut <= messages.len()
            && group_boundary(messages, cut)
    }

    fn accepts(&self, request: &ContextRequest, length: usize) -> bool {
        request.length == length && self.active.as_ref() == Some(request)
    }

    pub(crate) fn validate(&self, messages: &Records<Message>) -> Result<(), Error> {
        if self.frontier > messages.len()
            || self.durable.cut > self.view.cut
            || self.view.cut > self.frontier
            || !group_boundary(messages, self.view.cut)
            || !group_boundary(messages, self.durable.cut)
            || (self.active.is_some() && self.prepared)
            || self.active.as_ref().is_some_and(|r| {
                r.length != messages.len()
                    || r.start != self.durable.cut
                    || r.summary != self.durable.summary
            })
        {
            return Err(Error::Operation("invalid context checkpoint".into()));
        }
        Ok(())
    }
    fn new(messages: &Records<Message>, pinned: Vec<Message>, overflow_retries: u32) -> Self {
        let view = ContextView {
            cut: 0,
            summary: Records::new(),
            kind: ViewKind::Unchanged,
            stamp: messages.len(),
        };
        Self {
            pinned: pinned.into(),
            frontier: messages
                .iter()
                .rposition(|m| m.role == Role::Assistant)
                .unwrap_or(0),
            view: view.clone(),
            durable: view,
            active: None,
            prepared: false,
            preparations_started: 0,
            overflow_retries,
            overflow_used: 0,
            needs_overflow: false,
            model_request: Records::new(),
        }
    }
    pub(crate) fn needs_recovery(&self) -> bool {
        self.active.is_some()
            || self.prepared
            || self.view != self.durable
            || !self.model_request.is_empty()
    }
    pub(crate) fn recover(&mut self) {
        self.active = None;
        self.prepared = false;
        self.view = self.durable.clone();
        self.model_request.clear();
    }
    pub(crate) fn reset_budget(&mut self) {
        self.preparations_started = 0;
        self.overflow_used = 0;
        self.needs_overflow = false;
    }
    pub(crate) fn accepted_model(&mut self, position: usize) {
        self.frontier = position;
        self.prepared = false;
        self.model_request.clear();
        self.view = self.durable.clone();
        self.reset_budget();
    }
    pub(crate) fn freeze(&mut self, messages: &Records<Message>) {
        self.model_request = self.pinned.clone();
        self.model_request
            .extend_shared(self.view.summary.records());
        self.model_request
            .extend_shared(&messages.records()[self.view.cut..]);
        self.view = self.durable.clone();
    }
}

// Reject cuts across a group even when imported messages have multiple calls
// or results per message. Reused wire IDs after a completed group are allowed.
fn group_boundary(messages: &Records<Message>, cut: usize) -> bool {
    let mut pending = BTreeSet::new();
    for message in &messages.records()[..cut] {
        for content in &message.content {
            match content {
                Content::ToolCall(call) => {
                    pending.insert(&call.id);
                }
                Content::ToolResult { call, .. } => {
                    pending.remove(call);
                }
                _ => {}
            }
        }
    }
    pending.is_empty()
}

impl Limits {
    fn attempt_allowance(&self, overflow_retries: u32) -> u64 {
        1 + u64::from(self.model_retries) + u64::from(overflow_retries)
    }
}

impl Checkpoint {
    /// Configure a new lane before opening it; this cannot change an active
    /// lane's budgets or pinned authority. Hosts retain their own system rules.
    pub fn configure_context(
        &mut self,
        pinned: Vec<Message>,
        overflow_retries: u32,
    ) -> Result<(), Error> {
        if self.owner_active || self.next_operation != 0 || self.context.is_some() {
            return Err(Error::Operation(
                "context must be configured on a new lane".into(),
            ));
        }
        self.context = Some(ContextState::new(&self.messages, pinned, overflow_retries));
        Ok(())
    }

    /// Read-only host cut validation; context_result remains the commit authority.
    pub fn context_cut_allowed(&self, cut: usize) -> bool {
        self.context
            .as_ref()
            .is_some_and(|context| context.cut_allowed(&self.messages, cut))
    }

    pub fn model_context(&self) -> &Records<Message> {
        self.context
            .as_ref()
            .map_or(&self.messages, |c| &c.model_request)
    }

    pub(crate) fn total_attempt_allowance(&self) -> u64 {
        self.limits
            .attempt_allowance(self.context.as_ref().map_or(0, |c| c.overflow_retries))
    }

    pub fn prepare_context(&mut self, owner: &OwnerToken) -> Result<Effect, Error> {
        self.prepare_context_action(owner).map(Effect::from)
    }

    /// Reserve a context preparation operation as a typed [`NextAction`].
    pub fn prepare_context_action(&mut self, owner: &OwnerToken) -> Result<NextAction, Error> {
        if !self.owns(owner) {
            return Err(Error::StaleOwner);
        }
        if !matches!(self.phase, Phase::Ready | Phase::Finishing) {
            return Ok(NextAction::Wait);
        }
        let Some(context) = &mut self.context else {
            return Err(Error::Operation("context not configured".into()));
        };
        if context.active.is_some() || context.prepared || self.paused || self.cancel_requested {
            return Ok(NextAction::Wait);
        }
        if context.preparations_started >= self.limits.attempt_allowance(context.overflow_retries) {
            return Ok(self.budget_exhausted(BudgetReason::ContextPreparations));
        }
        if context.needs_overflow && context.overflow_used >= context.overflow_retries {
            return Ok(self.budget_exhausted(BudgetReason::ContextOverflow));
        }
        let request = ContextRequest {
            operation: owner.allocate(&mut self.next_operation)?,
            length: self.messages.len(),
            frontier: context.frontier,
            overflow: context.needs_overflow,
            finishing: self.phase == Phase::Finishing,
            start: context.durable.cut,
            summary: context.durable.summary.clone(),
        };
        context.preparations_started += 1;
        if request.overflow {
            context.overflow_used += 1;
        }
        context.active = Some(request.clone());
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::ContextIntent {
                request: request.clone(),
            });
        Ok(NextAction::Perform(OperationEffect::PrepareContext(
            request,
        )))
    }

    /// False means stale or invalid; it changes no checkpoint field. The runner
    /// treats a rejected current answer as a host error, not as permission to
    /// invent a summary or repeatedly call the compactor.
    pub fn context_result(
        &mut self,
        request: &ContextRequest,
        answer: ContextAnswer,
    ) -> Result<bool, Error> {
        if !self.current_operation(&request.operation) {
            return Ok(false);
        }
        let Some(context) = self
            .context
            .as_mut()
            .filter(|c| c.accepts(request, self.messages.len()))
        else {
            return Ok(false);
        };
        let cut = match &answer {
            ContextAnswer::Unchanged => context.view.cut,
            ContextAnswer::Compacted { cut, .. } | ContextAnswer::RequestOnly { cut } => *cut,
        };
        if !context.cut_allowed(&self.messages, cut) {
            return Ok(false);
        }
        if let ContextAnswer::Compacted { start, summary, .. } = &answer {
            if *start != request.start
                || *start > cut
                || summary.is_empty()
                || summary
                    .iter()
                    .flat_map(|m| &m.content)
                    .any(|c| matches!(c, Content::ToolCall(_) | Content::ToolResult { .. }))
            {
                return Ok(false);
            }
        }
        let view = &mut context.view;
        view.stamp = self.messages.len();
        match &answer {
            ContextAnswer::Unchanged => {}
            ContextAnswer::Compacted { summary, .. } => {
                view.cut = cut;
                view.summary = summary.clone().into();
                view.kind = ViewKind::Compacted;
                context.durable = view.clone();
            }
            ContextAnswer::RequestOnly { .. } => {
                view.cut = cut;
                view.summary.clear();
                view.kind = ViewKind::RequestOnly;
            }
        }
        context.active = None;
        context.prepared = true;
        context.needs_overflow = false;
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::ContextResult {
                request: request.clone(),
                answer,
            });
        Ok(true)
    }

    pub fn context_failure(
        &mut self,
        request: &ContextRequest,
        reason: String,
        continue_on_failure: bool,
    ) -> Result<bool, Error> {
        if !self.current_operation(&request.operation) {
            return Ok(false);
        }
        let Some(context) = self
            .context
            .as_mut()
            .filter(|c| c.accepts(request, self.messages.len()))
        else {
            return Ok(false);
        };
        context.active = None;
        context.view = context.durable.clone();
        context.prepared = continue_on_failure && !self.cancel_requested;
        context.needs_overflow = false;
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::ContextFailed {
                request: request.clone(),
                reason: reason.clone(),
                continue_on_failure,
            });
        if !continue_on_failure && !self.cancel_requested {
            self.terminal(Terminal::Failed(reason));
        }
        Ok(true)
    }

    /// Provider overflow is distinct from transient failure. Visible partial
    /// output still goes through the existing resolution protocol before any
    /// harder preparation is scheduled.
    pub fn model_overflow(
        &mut self,
        operation: &OperationId,
        failure: ModelFailure,
    ) -> Result<Option<Effect>, Error> {
        self.model_overflow_action(operation, failure)
            .map(|action| action.map(Effect::from))
    }

    /// Record a provider overflow and return the next action, if any.
    pub fn model_overflow_action(
        &mut self,
        operation: &OperationId,
        failure: ModelFailure,
    ) -> Result<Option<NextAction>, Error> {
        if !self.current_operation(operation)
            || !matches!(&self.phase, Phase::Model { operation: active, .. } if active == operation)
        {
            return Ok(None);
        }
        let context = self
            .context
            .as_mut()
            .ok_or_else(|| Error::Operation("overflow without context policy".into()))?;
        context.needs_overflow = true;
        context.prepared = false;
        context.view = context.durable.clone();
        context.model_request.clear();
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::ModelOverflow {
                operation: operation.clone(),
                round: self.rounds,
                message: failure.message.clone(),
            });
        self.model_failure_action(operation, failure)
    }
}
