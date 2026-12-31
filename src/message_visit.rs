//! Host validation visits for the kernel's message-bearing record inventory.
use crate::{
    checkpoint::{Checkpoint, Phase},
    context::{ContextRequest, ContextState, ContextView},
    protocol::{
        ControlKind, ControlRecord, InterruptedModel, Message, ModelFailure, PendingInterruption,
    },
    records::{Record, Records},
};

impl Checkpoint {
    /// Visit messages whose containing record differs from a validated prior
    /// image. Reuse requires pointer identity at the same list position; value
    /// equality alone is not evidence of prior validation. With no prior image,
    /// visit every message. Opaque host/extension values remain the host's job.
    /// This pure visitor neither validates kernel state nor changes either image.
    pub fn visit_changed_messages<E>(
        &self,
        before: Option<&Self>,
        mut visit: impl FnMut(&Message) -> Result<(), E>,
    ) -> Result<(), E> {
        // No `..`: a new checkpoint field requires an inventory decision here.
        let Self {
            version: _,
            lane: _,
            scope: _,
            run: _,
            owner_generation: _,
            owner_active: _,
            next_operation: _,
            next_control: _,
            next_event: _,
            policy_revision: _,
            epoch: _,
            phase,
            limits: _,
            execution_policy: _,
            rounds: _,
            dispatched: _,
            retry_context: _,
            paused: _,
            cancel_requested: _,
            budget_blocked: _,
            budget_reason: _,
            model_budget: _,
            messages,
            input_turns: _,
            context,
            controls,
            tools: _,
            nested: _,
            jobs: _,
            unknown_archive: _,
            erased_unknown: _,
            interrupted,
            pending_interruption,
            events: _,
            host: _,
        } = self;
        changed(before.map(|b| &b.messages), messages, &mut visit)?;
        changed(before.map(|b| &b.controls), controls, |control| {
            let ControlRecord {
                barrier_epoch: _,
                run_bound: _,
                id: _,
                admission_run: _,
                closed: _,
                run: _,
                sequence: _,
                principal: _,
                scope: _,
                kind,
                applied: _,
            } = control;
            match kind {
                ControlKind::Steer(message)
                | ControlKind::FollowUp(message)
                | ControlKind::Observation(message) => visit(message),
                ControlKind::Retry(_)
                | ControlKind::Erased(_)
                | ControlKind::Pause
                | ControlKind::Resume
                | ControlKind::Cancel => Ok(()),
            }
        })?;
        changed(before.map(|b| &b.interrupted), interrupted, |record| {
            let InterruptedModel {
                operation: _,
                message_count: _,
                message,
            } = record;
            visit(message)
        })?;
        if let Some(pending) = pending_interruption {
            if !before
                .and_then(|b| b.pending_interruption.as_ref())
                .is_some_and(|old| old.ptr_eq(pending))
            {
                let PendingInterruption {
                    operation: _,
                    message,
                } = &**pending;
                if let Some(message) = message {
                    visit(message)?;
                }
            }
        }
        if let Some(failure) = failed(phase) {
            if !before
                .and_then(|b| failed(&b.phase))
                .is_some_and(|old| old.ptr_eq(failure))
            {
                let ModelFailure {
                    message: _,
                    transient: _,
                    output_started: _,
                    partial,
                    reset_supported: _,
                    retry_after_ms: _,
                } = &**failure;
                if let Some(message) = partial {
                    visit(message)?;
                }
            }
        }
        if let Some(context) = context {
            let ContextState {
                pinned,
                frontier: _,
                view,
                durable,
                active,
                prepared: _,
                preparations_started: _,
                overflow_retries: _,
                overflow_used: _,
                needs_overflow: _,
                model_request,
            } = context;
            let prior = before.and_then(|b| b.context.as_ref());
            changed(prior.map(|c| &c.pinned), pinned, &mut visit)?;
            changed(
                prior.map(|c| summary(&c.durable)),
                summary(durable),
                &mut visit,
            )?;
            changed(prior.map(|c| summary(&c.view)), summary(view), &mut visit)?;
            changed(prior.map(|c| &c.model_request), model_request, &mut visit)?;
            if let Some(request) = active {
                changed(
                    prior.and_then(|c| c.active.as_ref()).map(request_summary),
                    request_summary(request),
                    &mut visit,
                )?;
            }
        }
        Ok(())
    }
}

fn failed(phase: &Phase) -> Option<&Record<ModelFailure>> {
    match phase {
        Phase::ModelFailed {
            model: _,
            round: _,
            epoch: _,
            attempt: _,
            failure,
            resolved: _,
            chosen_resolution: _,
            resolving: _,
        } => Some(failure),
        Phase::Model {
            operation: _,
            round: _,
            epoch: _,
            attempt: _,
        }
        | Phase::Ready
        | Phase::Tools
        | Phase::Finishing
        | Phase::Terminal(_) => None,
    }
}
fn summary(view: &ContextView) -> &Records<Message> {
    let ContextView {
        cut: _,
        summary,
        kind: _,
        stamp: _,
    } = view;
    summary
}
fn request_summary(request: &ContextRequest) -> &Records<Message> {
    let ContextRequest {
        operation: _,
        length: _,
        frontier: _,
        overflow: _,
        finishing: _,
        start: _,
        summary,
    } = request;
    summary
}
fn changed<T, E>(
    before: Option<&Records<T>>,
    after: &Records<T>,
    mut visit: impl FnMut(&T) -> Result<(), E>,
) -> Result<(), E> {
    for (index, record) in after.records().iter().enumerate() {
        if !before
            .and_then(|b| b.records().get(index))
            .is_some_and(|old| old.ptr_eq(record))
        {
            visit(record)?;
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "message_visit_tests.rs"]
mod tests;
