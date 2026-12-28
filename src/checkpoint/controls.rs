use super::*;
use std::collections::BTreeMap;

impl ControlRecord {
    pub(super) fn pending_in(&self, run: u64) -> bool {
        self.run == run && !self.applied && !self.closed
    }
}

impl Checkpoint {
    pub(super) fn apply_suspension(&mut self) {
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        for control in self.controls.records_mut() {
            if !control.pending_in(self.run) {
                continue;
            }
            match control.kind {
                ControlKind::Pause => self.paused = true,
                ControlKind::Resume => self.paused = false,
                ControlKind::Cancel => self.cancel_requested = true,
                _ => continue,
            }
            log.apply(control);
        }
    }

    // Logical JSON and older native images contain both bodies. IDs can repeat.
    // Prefer existing links, then compare the full message at each input turn.
    pub(crate) fn share_applied_inputs(&mut self) {
        let inputs = self
            .controls
            .iter()
            .filter(|c| c.applied)
            .filter_map(|c| c.kind.message());
        let mut linked: BTreeMap<_, _> = inputs
            .clone()
            .map(|input| (std::ptr::from_ref(&**input), false))
            .collect();
        if linked.is_empty() {
            return;
        }
        let mut turns = BTreeMap::<_, Vec<usize>>::new();
        for &index in &self.input_turns {
            let Some(message) = self.messages.get(index) else {
                continue;
            };
            if let Some(found) = linked.get_mut(&std::ptr::from_ref(message)) {
                *found = true;
            } else {
                turns.entry(message.id.clone()).or_default().push(index);
            }
        }
        if turns.is_empty() {
            return;
        }
        // An imported row can equal a later linked input. Do not move its link.
        for input in inputs {
            if linked.get(&std::ptr::from_ref(&**input)) == Some(&true) {
                continue;
            }
            let Some(indices) = turns.get_mut(&input.id) else {
                continue;
            };
            if let Some(pos) = indices
                .iter()
                .position(|&i| self.messages.records()[i] == *input)
            {
                self.messages
                    .replace_shared(indices.swap_remove(pos), input.clone());
            }
        }
    }

    /// The model request has checked suspension and all budgets before this step.
    pub(super) fn apply_controls(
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
        let steering_pending = self
            .controls
            .iter()
            .any(|c| c.pending_in(self.run) && matches!(c.kind, ControlKind::Steer(_)));
        let message_pending = steering_pending
            || self.controls.iter().any(|c| {
                c.pending_in(self.run)
                    && match c.kind {
                        ControlKind::FollowUp(_) => finishing,
                        ControlKind::Observation(_) => {
                            self.execution_policy.observation_continuation
                                || child_receipts.contains(&c.id)
                        }
                        _ => false,
                    }
            });
        // A kept partial must precede the selected input. A strict observation
        // alone cannot consume the slot. Retries keep their frozen request.
        let observations_allowed = message_pending || self.pending_interruption.is_none();
        if message_pending {
            self.append_pending_interruption();
        }
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        for control in self.controls.records_mut() {
            if !control.pending_in(self.run) {
                continue;
            }
            match &control.kind {
                ControlKind::Retry(_) if finishing => {}
                ControlKind::Steer(_) => {}
                ControlKind::FollowUp(_) if released_follow_ups.contains(&control.id) => {}
                ControlKind::FollowUp(_)
                    if finishing && !steering_pending && follow_ups < follow_up_limit =>
                {
                    follow_ups += 1;
                }
                ControlKind::Observation(_)
                    if observations_allowed && (!finishing || message_pending) => {}
                _ => continue,
            }
            if let Some(message) = control.kind.message() {
                self.input_turns.push(self.messages.len());
                self.messages.extend_shared(std::slice::from_ref(message));
            }
            log.apply(control);
        }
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
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        // The event order is all transfers, then all closures, then Finished.
        for control in self.controls.select_mut(|c| {
            c.pending_in(self.run)
                && !c.run_bound
                && (c.kind.message().is_some() || matches!(c.kind, ControlKind::Retry(_)))
        }) {
            control.run = self.run + 1;
            log.push(EventKind::Transferred {
                id: control.id.clone(),
                from: self.run,
                to: control.run,
            });
        }
        for control in self.controls.select_mut(|c| c.pending_in(self.run)) {
            control.closed = true;
            log.push(EventKind::ControlClosed {
                id: control.id.clone(),
            });
        }
        if outcome == Terminal::Budget {
            self.budget_blocked = true;
        }
        self.retry_context = false;
        self.phase = Phase::Terminal(outcome.clone());
        log.push(EventKind::Finished(outcome.clone()));
        NextAction::Finished(outcome)
    }
}
