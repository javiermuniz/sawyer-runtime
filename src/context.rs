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
        self.context.as_ref().is_some_and(|context| {
            cut >= context.view.cut
                && cut <= context.frontier
                && cut <= self.messages.len()
                && group_boundary(&self.messages, cut)
        })
    }

    pub fn model_context(&self) -> &Records<Message> {
        self.context
            .as_ref()
            .map_or(&self.messages, |c| &c.model_request)
    }

    pub(crate) fn total_attempt_allowance(&self) -> u64 {
        1 + u64::from(self.limits.model_retries)
            + self
                .context
                .as_ref()
                .map_or(0, |c| u64::from(c.overflow_retries))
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
        let Some(context) = &self.context else {
            return Err(Error::Operation("context not configured".into()));
        };
        if context.active.is_some() || context.prepared || self.paused || self.cancel_requested {
            return Ok(NextAction::Wait);
        }
        if context.preparations_started >= self.total_attempt_allowance() {
            return Ok(self.budget_exhausted(BudgetReason::ContextPreparations));
        }
        if context.needs_overflow && context.overflow_used >= context.overflow_retries {
            return Ok(self.budget_exhausted(BudgetReason::ContextOverflow));
        }
        let operation = self.fresh_operation()?;
        let context = self
            .context
            .as_mut()
            .ok_or_else(|| Error::Operation("context not configured".into()))?;
        let request = ContextRequest {
            operation,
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
        self.event(EventKind::ContextIntent {
            request: request.clone(),
        });
        Ok(NextAction::Perform(OperationEffect::PrepareContext(
            request,
        )))
    }

    fn current_context_request(&self, request: &ContextRequest) -> bool {
        self.current_operation(&request.operation)
            && request.length == self.messages.len()
            && self
                .context
                .as_ref()
                .is_some_and(|c| c.active.as_ref() == Some(request))
    }

    /// False means stale or invalid; it changes no checkpoint field. The runner
    /// treats a rejected current answer as a host error, not as permission to
    /// invent a summary or repeatedly call the compactor.
    pub fn context_result(
        &mut self,
        request: &ContextRequest,
        answer: ContextAnswer,
    ) -> Result<bool, Error> {
        if !self.current_context_request(request) {
            return Ok(false);
        }
        let Some(context) = &self.context else {
            return Ok(false);
        };
        let cut = match &answer {
            ContextAnswer::Unchanged => context.view.cut,
            ContextAnswer::Compacted { cut, .. } | ContextAnswer::RequestOnly { cut } => *cut,
        };
        if !self.context_cut_allowed(cut) {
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
        let context = self
            .context
            .as_mut()
            .ok_or_else(|| Error::Operation("context not configured".into()))?;
        let mut view = context.view.clone();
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
        context.view = view;
        context.active = None;
        context.prepared = true;
        context.needs_overflow = false;
        self.event(EventKind::ContextResult {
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
        if !self.current_context_request(request) {
            return Ok(false);
        }
        let context = self
            .context
            .as_mut()
            .ok_or_else(|| Error::Operation("context not configured".into()))?;
        context.active = None;
        context.view = context.durable.clone();
        context.prepared = continue_on_failure && !self.cancel_requested;
        context.needs_overflow = false;
        self.event(EventKind::ContextFailed {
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
        self.event(EventKind::ModelOverflow {
            operation: operation.clone(),
            round: self.rounds,
            message: failure.message.clone(),
        });
        self.model_failure_action(operation, failure)
    }
}
