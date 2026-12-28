use super::*;

/// A transition can append events while it holds a mutable call or control.
pub(crate) struct EventLog<'a> {
    events: &'a mut Records<Event>,
    next: &'a mut u64,
    run: u64,
    pub(super) epoch: u64,
}

impl Records<Event> {
    pub(crate) fn log<'a>(&'a mut self, next: &'a mut u64, run: u64, epoch: u64) -> EventLog<'a> {
        EventLog {
            events: self,
            next,
            run,
            epoch,
        }
    }
}

impl EventLog<'_> {
    pub(crate) fn push(&mut self, kind: EventKind) {
        *self.next = self.next.saturating_add(1);
        self.events.push(Event {
            sequence: *self.next,
            run: self.run,
            epoch: self.epoch,
            kind,
        });
    }

    pub(super) fn apply(&mut self, control: &mut ControlRecord) {
        control.applied = true;
        self.push(EventKind::Applied {
            id: control.id.clone(),
            sequence: control.sequence,
        });
    }

    pub(super) fn suppress(
        &mut self,
        record: &mut impl CallRecord,
        reason: SuppressionCause,
        parent: Option<Id>,
    ) {
        record.put(Next::Suppressed(reason.clone()));
        self.push(EventKind::Suppressed {
            call: record.call().id.clone(),
            reason,
            parent,
        });
    }

    pub(super) fn uncertain(
        &mut self,
        record: &mut impl CallRecord,
        reason: String,
        parent: Option<Id>,
    ) {
        let Some(dispatch) = record.mark_uncertain(&reason) else {
            return;
        };
        self.push(EventKind::RecoveryRequired {
            call: dispatch.grant.call.id.clone(),
            dispatch: Box::new(dispatch),
            reason,
            parent,
        });
    }

    pub(super) fn end(
        &mut self,
        record: &mut impl CallRecord,
        dispatch: &Dispatch,
        outcome: ToolOutcome,
        parent: Option<Id>,
    ) {
        match outcome {
            ToolOutcome::Uncertain { reason } => {
                self.uncertain(record, reason, parent.clone());
            }
            known => record.put(Next::Known(known)),
        }
        self.result_event(dispatch, parent);
    }

    pub(super) fn result_event(&mut self, dispatch: &Dispatch, parent: Option<Id>) {
        self.push(EventKind::ToolResult {
            operation: dispatch.operation.clone(),
            round: dispatch.grant.round,
            call: dispatch.grant.call.id.clone(),
            parent,
        });
    }
}

impl OperationId {
    pub(super) fn allocate(next: &mut u64, lane: &Id, owner: u64, run: u64) -> Result<Self, Error> {
        *next = next
            .checked_add(1)
            .ok_or_else(|| Error::Operation("operation identity exhausted".into()))?;
        Ok(Self {
            lane: lane.clone(),
            owner,
            run,
            sequence: *next,
        })
    }
}

impl OwnerToken {
    /// The caller must check ownership before it reserves an operation.
    pub(crate) fn allocate(&self, next: &mut u64) -> Result<OperationId, Error> {
        OperationId::allocate(next, &self.lane, self.generation, self.run)
    }
}
