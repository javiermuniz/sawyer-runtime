//! Pure conversion of an observed checkpoint into a resting, independent lane.
//! No source transaction, executor or store is opened by this operation.
use crate::{checkpoint::*, protocol::*};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ForkError {
    #[error("invalid fork source: {0}")]
    InvalidSource(Error),
    #[error("fork requires a fresh nonempty lane identity")]
    InvalidIdentity,
    #[error("fork cancellation requires a fresh control id and a principal")]
    InvalidCancellation,
    #[error("fork cannot preserve an erasure audit")]
    UnsupportedErasureAudit,
    #[error("fork closure failed: {0}")]
    Closure(Error),
    #[error("fork closure produced an unsupported effect: {0}")]
    UnsupportedEffect(&'static str),
    #[error("fork closure left executable work")]
    ExecutableWork,
    #[error("invalid fork result: {0}")]
    InvalidResult(Error),
}

impl Checkpoint {
    /// Preserve history under a fresh lane in the same scope. The caller supplies
    /// a fresh cancellation id using its normal control-id source. Historical
    /// events remain audit data; a host must start live delivery after them, as
    /// on any reopen. Host namespaces are unchanged and need host validation.
    pub fn fork(&self, lane: Id, cancel_id: Id, principal: &str) -> Result<Self, ForkError> {
        self.validate().map_err(ForkError::InvalidSource)?;
        if lane.0.trim().is_empty() || lane == self.lane {
            return Err(ForkError::InvalidIdentity);
        }
        if cancel_id.0.is_empty()
            || principal.trim().is_empty()
            || self.controls.iter().any(|c| c.id == cancel_id)
        {
            return Err(ForkError::InvalidCancellation);
        }
        if !self.erased_unknown.is_empty() {
            return Err(ForkError::UnsupportedErasureAudit);
        }
        let mut next = self.clone();
        next.recover().map_err(ForkError::Closure)?;
        let owner = next.claim_owner().map_err(ForkError::Closure)?;
        if !matches!(next.phase, Phase::Terminal(_)) {
            next.admit(
                AdmittedControl {
                    id: cancel_id,
                    lane: next.lane.clone(),
                    scope: next.scope.clone(),
                    principal: principal.into(),
                    kind: ControlKind::Cancel,
                },
                Durability::Volatile,
            )
            .map_err(ForkError::Closure)?;
            close(&mut next, &owner)?;
        }
        next.release_owner(&owner).map_err(ForkError::Closure)?;

        // Exhaustive field inventory: a new checkpoint field requires a fork
        // decision. Keep the resting values produced by the normal transitions.
        let Checkpoint {
            version,
            lane: _,
            scope,
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget,
            messages,
            input_turns,
            context,
            mut controls,
            mut tools,
            mut nested,
            jobs: _,
            mut unknown_archive,
            erased_unknown,
            interrupted,
            pending_interruption,
            events,
            host,
        } = next;
        for control in controls.select_mut(|c| !c.closed && !c.applied) {
            // Only the fork changes this receipt shape. Normal Cancel retains
            // pending inputs in the source; no queued body enters the fork.
            match &control.kind {
                ControlKind::Steer(_)
                | ControlKind::FollowUp(_)
                | ControlKind::Observation(_)
                | ControlKind::Retry(_) => {
                    control.kind = ControlKind::Erased(control.kind.class());
                    control.closed = true;
                }
                ControlKind::Pause
                | ControlKind::Resume
                | ControlKind::Cancel
                | ControlKind::Erased(_) => return Err(ForkError::ExecutableWork),
            }
        }
        // A nested record names the dispatch of its parent. That name moves
        // to the fork with the dispatch of an unknown execution.
        let moved = move_calls(&mut tools, &lane)?;
        for record in nested.select_mut(|record| moved.contains(&record.parent)) {
            record.parent.lane = lane.clone();
        }
        move_calls(&mut nested, &lane)?;
        for record in unknown_archive.select_mut(|_| true) {
            record.dispatch.operation.lane = lane.clone();
        }
        let result = Checkpoint {
            version,
            lane,
            scope,
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget,
            messages,
            input_turns,
            context,
            controls,
            tools,
            nested,
            jobs: crate::records::Records::new(),
            unknown_archive,
            erased_unknown,
            interrupted,
            pending_interruption,
            events,
            host,
        };
        result.validate().map_err(ForkError::InvalidResult)?;
        Ok(result)
    }
}

fn close(cp: &mut Checkpoint, owner: &OwnerToken) -> Result<(), ForkError> {
    let mut resolved = false;
    loop {
        match cp.advance(owner).map_err(ForkError::Closure)? {
            Effect::Finished(_) => return Ok(()),
            Effect::ResolveStream { operation, .. } => {
                if resolved {
                    return Err(ForkError::UnsupportedEffect("repeated stream resolution"));
                }
                if !cp.stream_resolved(&operation).map_err(ForkError::Closure)? {
                    return Err(ForkError::UnsupportedEffect("stale stream resolution"));
                }
                resolved = true;
            }
            Effect::PrepareContext(_) => return Err(ForkError::UnsupportedEffect("context")),
            Effect::Model { .. } => return Err(ForkError::UnsupportedEffect("model")),
            Effect::Authorize { .. } => return Err(ForkError::UnsupportedEffect("authorization")),
            Effect::Execute(_) => return Err(ForkError::UnsupportedEffect("execution")),
            Effect::Wait => return Err(ForkError::UnsupportedEffect("wait")),
        }
    }
}

/// Move the calls of one kind to the lane of the fork. Only the dispatch of
/// an unknown result moves: work that can still execute cannot be copied.
/// The answer has the old name of each dispatch that moved.
fn move_calls<R: CallRecord>(
    records: &mut crate::records::Records<R>,
    lane: &Id,
) -> Result<std::collections::BTreeSet<OperationId>, ForkError> {
    let mut moved = std::collections::BTreeSet::new();
    for record in records.select_mut(|_| true) {
        match record.step() {
            Step::Uncertain(dispatch, _) => {
                moved.insert(dispatch.operation.clone());
                record.move_to(lane);
            }
            Step::Settled => {}
            _ => return Err(ForkError::ExecutableWork),
        }
    }
    Ok(moved)
}

#[cfg(test)]
#[path = "fork_tests.rs"]
mod tests;
