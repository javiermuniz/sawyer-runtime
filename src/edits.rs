//! Authenticated, atomic history edits at an unowned closed lane.
//! Hosts supply a rebased presentation/authority image in the same transaction.
use crate::{
    checkpoint::{Checkpoint, Phase, ToolState},
    protocol::*,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EditTarget {
    pub run: u64,
    pub epoch: u64,
    pub control: u64,
    pub event: u64,
}
#[derive(Clone, Debug)]
pub enum EditKind {
    Clear {
        disposition: HistoryDisposition,
        /// Pending message-control IDs sealed by the host, in sequence order.
        /// Erase supplies no attestation. This is not authority to execute them.
        sealed_inputs: Vec<Id>,
        /// Pending observations the admitting host certifies belong to the
        /// ending branch. Other pending observations transfer across the edit.
        branch_observations: BTreeSet<Id>,
    },
    Retract {
        settings: Value,
    },
}
impl EditKind {
    pub fn erase() -> Self {
        Self::Clear {
            disposition: HistoryDisposition::Erase,
            sealed_inputs: Vec::new(),
            branch_observations: BTreeSet::new(),
        }
    }
}
/// No Deserialize: the host authenticates the lane and validates settings before
/// constructing this request. `host` must preserve security restrictions and
/// rebase the presentation seed. Erase must not retain conversation payload;
/// Preserve seals complete inactive history without granting execution authority.
#[derive(Clone, Debug)]
pub struct AdmittedEdit {
    pub lane: Id,
    pub scope: String,
    pub principal: String,
    pub target: EditTarget,
    pub kind: EditKind,
    pub host: crate::host_value::HostValue,
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Edited {
    pub changed: bool,
    pub retained: usize,
    pub retry: Option<Id>,
}
/// An unknown outcome remains unknown after its arguments and reason are erased.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnknownAudit {
    pub operation: OperationId,
    pub call: Id,
    pub tool: String,
}
impl UnknownAudit {
    fn from_dispatch(dispatch: &Dispatch) -> Self {
        Self {
            operation: dispatch.operation.clone(),
            call: dispatch.grant.call.id.clone(),
            tool: dispatch.grant.call.name.clone(),
        }
    }
}

impl Checkpoint {
    pub fn edit_target(&self) -> EditTarget {
        EditTarget {
            run: self.run,
            epoch: self.epoch,
            control: self.next_control,
            event: self.next_event,
        }
    }

    /// Edits and owner claims serialize through Runtime::transaction. Even a
    /// no-op Retract requires the exact target and an unowned closed lane.
    pub fn edit(&mut self, request: AdmittedEdit, durability: Durability) -> Result<Edited, Error> {
        self.validate()?;
        if request.lane != self.lane
            || request.scope != self.scope
            || request.principal.trim().is_empty()
        {
            return Err(Error::Admission);
        }
        if self.owner_active
            || !matches!(self.phase, Phase::Terminal(_))
            || self.context.as_ref().is_some_and(|c| c.active.is_some())
            || self
                .tools
                .iter()
                .any(|t| matches!(t.state, ToolState::Running(_)))
        {
            return Err(Error::Busy);
        }
        let branch_observations = if let EditKind::Clear {
            disposition,
            sealed_inputs,
            branch_observations,
        } = &request.kind
        {
            let mut observations_found = 0;
            let valid = match disposition {
                HistoryDisposition::Erase => {
                    sealed_inputs.is_empty() && branch_observations.is_empty()
                }
                HistoryDisposition::Preserve => {
                    let pending = self.controls.iter().filter(|c| !c.applied && !c.closed);
                    let archived = pending.filter_map(|control| {
                        let seal = match &control.kind {
                            ControlKind::Steer(_) | ControlKind::FollowUp(_) => true,
                            ControlKind::Observation(_)
                                if branch_observations.contains(&control.id) =>
                            {
                                observations_found += 1;
                                true
                            }
                            ControlKind::Observation(_)
                            | ControlKind::Retry(_)
                            | ControlKind::Erased(_)
                            | ControlKind::Pause
                            | ControlKind::Resume
                            | ControlKind::Cancel => false,
                        };
                        seal.then_some(&control.id)
                    });
                    sealed_inputs.iter().eq(archived)
                        && observations_found == branch_observations.len()
                }
            };
            if !valid {
                if request.target != self.edit_target() {
                    return Err(Error::Conflict);
                }
                return Err(Error::Operation(
                    "sealed inputs do not match pending user controls".into(),
                ));
            }
            Some(branch_observations)
        } else {
            None
        };
        let history = match &request.kind {
            EditKind::Clear { disposition, .. } => HistoryEdit::Clear(*disposition),
            EditKind::Retract { .. } => HistoryEdit::Retract,
        };
        let clear = matches!(history, HistoryEdit::Clear(_));
        if !clear && request.target != self.edit_target() {
            return Err(Error::Conflict);
        }
        let pending = self.controls.iter().any(|c| {
            !c.applied
                && !c.closed
                && matches!(
                    c.kind,
                    ControlKind::Steer(_) | ControlKind::FollowUp(_) | ControlKind::Retry(_)
                )
        });
        let unknown = self
            .tools
            .iter()
            .any(|t| matches!(t.state, ToolState::Uncertain { .. }));
        if !clear && pending {
            if unknown && !self.message_admitted_after_close() {
                return Err(Error::Operation(
                    "unknown tail requires a new message".into(),
                ));
            }
            return Ok(Edited {
                changed: false,
                retained: self.messages.len(),
                retry: None,
            });
        }
        let retained = if clear {
            0
        } else {
            let cut = self
                .input_turns
                .last()
                .map(|index| index + 1)
                .ok_or_else(|| Error::Operation("no input turn to regenerate".into()))?;
            if unknown {
                return Err(Error::Operation(
                    "unknown tail cannot be regenerated".into(),
                ));
            }
            if self
                .context
                .as_ref()
                .is_some_and(|c| c.view.cut > cut || c.durable.cut > cut)
            {
                return Err(Error::Operation(
                    "summary overlaps the removed reply".into(),
                ));
            }
            // An archive without a retained result must not be silently erased
            // or used to enrich a different call with the same provider ID.
            for record in &self.unknown_archive {
                let d = &record.dispatch;
                // A nested call has no result message. The result message
                // of its parent call stands for it.
                let call = record.parent.as_ref().unwrap_or(&d.grant.call.id);
                let result = format!("{}:{}:{}:result", d.grant.run, d.grant.round, call.0);
                if !self.messages.records()[..cut]
                    .iter()
                    .any(|m| m.id.0 == result)
                {
                    return Err(Error::Operation(
                        "unknown result is not in the retained prefix".into(),
                    ));
                }
            }
            cut
        };
        let mut next = self.clone();
        next.messages.truncate(retained);
        next.input_turns.retain(|index| *index < retained);
        next.host = request.host;
        next.pending_interruption = None;
        next.interrupted
            .retain(|partial| !clear && partial.message_count < retained);
        if clear {
            next.erased_unknown.extend(
                next.unknown_archive
                    .iter()
                    .map(|record| UnknownAudit::from_dispatch(&record.dispatch)),
            );
            // A nested call has an effect of its own. Its identity stays too.
            let unknown: Vec<_> = next
                .open_dispatches()
                .filter(|open| open.unknown.is_some())
                .map(|open| UnknownAudit::from_dispatch(open.dispatch))
                .collect();
            next.erased_unknown.extend(unknown);
            next.unknown_archive.clear();
        }
        next.tools.clear();
        next.nested.clear();
        next.retry_context = false;
        next.paused = false;
        next.cancel_requested = false;
        // A strict host's exhausted budget is not renewed by clearing history.
        next.phase = Phase::Terminal(if next.budget_blocked {
            Terminal::Budget
        } else {
            Terminal::Completed
        });
        if let Some(context) = &mut next.context {
            context.recover();
            context.frontier = context.frontier.min(retained);
            context.view.stamp = retained;
            context.durable.stamp = retained;
            if clear {
                context.pinned.clear();
                context.view.cut = 0;
                context.view.summary.clear();
                context.view.kind = crate::context::ViewKind::Unchanged;
                context.durable = context.view.clone();
            }
        }
        for control in next.controls.select_mut(|control| {
            let keep = match &control.kind {
                ControlKind::Erased(_) => true,
                ControlKind::Observation(_) if !control.applied && !control.closed => {
                    !branch_observations.is_some_and(|ids| ids.contains(&control.id))
                }
                ControlKind::Steer(m) | ControlKind::FollowUp(m) | ControlKind::Observation(m)
                    if !clear =>
                {
                    next.messages.iter().any(|kept| kept == m)
                }
                _ => false,
            };
            !keep
        }) {
            control.kind = ControlKind::Erased(control.kind.class());
            control.closed |= !control.applied;
        }
        // Keep only payload-free dedup/audit events. The host seed preserves
        // retained display facts, including usage, before this pruning occurs.
        next.events.retain(|event| {
            matches!(
                event.kind,
                EventKind::BudgetRenewed(_)
                    | EventKind::ControlDismissed(_)
                    | EventKind::Accepted { .. }
                    | EventKind::Applied { .. }
                    | EventKind::Transferred { .. }
                    | EventKind::ControlClosed { .. }
                    | EventKind::ErasedBudgetRenewal { .. }
                    | EventKind::ErasedDismissal(_)
                    | EventKind::HistoryEdited { .. }
            )
        });
        for index in 0..next.events.len() {
            let replacement = match &next.events[index].kind {
                EventKind::BudgetRenewed(renewal) => Some(EventKind::ErasedBudgetRenewal {
                    id: renewal.id.clone(),
                    principal: renewal.principal.clone(),
                }),
                EventKind::ControlDismissed(record) => {
                    let mut audit = record.clone();
                    audit.reason.clear();
                    Some(EventKind::ErasedDismissal(audit))
                }
                _ => None,
            };
            if let Some(kind) = replacement {
                next.events[index].kind = kind;
            }
        }
        if clear && next == *self {
            return Ok(Edited {
                changed: false,
                retained,
                retry: None,
            });
        }
        if request.target != self.edit_target() {
            return Err(Error::Conflict);
        }
        next.epoch = next
            .epoch
            .checked_add(1)
            .ok_or_else(|| Error::Operation("edit epoch exhausted".into()))?;
        let retry = if let EditKind::Retract { settings } = request.kind {
            let mut candidate = next.next_control;
            let id = loop {
                candidate = candidate
                    .checked_add(1)
                    .ok_or_else(|| Error::Operation("retry identity exhausted".into()))?;
                let id = Id(format!("{}:retry:{candidate}", next.lane.0));
                if !next.controls.iter().any(|c| c.id == id) {
                    break id;
                }
            };
            next.admit_inner(
                AdmittedControl {
                    id: id.clone(),
                    lane: next.lane.clone(),
                    scope: next.scope.clone(),
                    principal: request.principal,
                    kind: ControlKind::Retry(settings),
                },
                durability,
                false,
            )?;
            Some(id)
        } else {
            None
        };
        next.event(EventKind::HistoryEdited {
            kind: history,
            retained,
        });
        next.validate()?;
        *self = next;
        Ok(Edited {
            changed: true,
            retained,
            retry,
        })
    }
}
