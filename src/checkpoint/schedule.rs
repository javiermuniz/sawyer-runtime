use super::*;

/// Select a call only after the read-only checks on both lists. A nested
/// call needs the other list to identify the parent in its events.
pub(super) trait Scheduled: CallRecord {
    fn select<'a>(
        tools: &'a mut Records<ToolRecord>,
        nested: &'a mut Records<NestedRecord>,
        index: usize,
    ) -> (&'a mut Self, Option<Id>);
}

impl Scheduled for ToolRecord {
    fn select<'a>(
        tools: &'a mut Records<Self>,
        _: &'a mut Records<NestedRecord>,
        index: usize,
    ) -> (&'a mut Self, Option<Id>) {
        (&mut tools[index], None)
    }
}

impl Scheduled for NestedRecord {
    fn select<'a>(
        tools: &'a mut Records<ToolRecord>,
        nested: &'a mut Records<Self>,
        index: usize,
    ) -> (&'a mut Self, Option<Id>) {
        let record = &mut nested[index];
        let parent = tools.parent_call(&record.parent);
        (record, parent)
    }
}

impl Checkpoint {
    /// The scheduler and direct requests use the same eligibility checks.
    fn eligible<R: CallRecord>(&self, index: usize, record: &R) -> bool {
        match record.step() {
            Step::Pending => self.may_step(record),
            Step::Prepared(grant) => {
                self.dispatched < self.limits.tools
                    && self.may_step(record)
                    && self.may_start::<R>(index, grant)
            }
            _ => false,
        }
    }

    /// The caller has checked the owner and the tools phase.
    pub(super) fn schedule<R: Scheduled>(&mut self, owner: &OwnerToken) -> Result<Pass, Error> {
        if self.paused || self.cancel_requested {
            return Ok(Pass::Idle);
        }
        for (index, record) in R::of(self).iter().enumerate() {
            if record.round() != self.rounds {
                continue;
            }
            if self.dispatched >= self.limits.tools && matches!(record.step(), Step::Prepared(_)) {
                let (record, parent) = R::select(&mut self.tools, &mut self.nested, index);
                self.events
                    .log(&mut self.next_event, self.run, self.epoch)
                    .suppress(record, SuppressionCause::Budget, parent);
                return Ok(Pass::Again);
            }
            if self.eligible(index, record) {
                return self
                    .commit_intent::<R>(owner, index)
                    .map(|effect| Pass::Perform(Box::new(effect)));
            }
        }
        Ok(Pass::Idle)
    }

    pub(super) fn authorize_effect<R: Scheduled>(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<OperationEffect>, Error> {
        self.request_effect::<R>(owner, index, |step| matches!(step, Step::Pending))
    }

    pub(super) fn reserve_effect<R: Scheduled>(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<Option<OperationEffect>, Error> {
        self.request_effect::<R>(owner, index, |step| matches!(step, Step::Prepared(_)))
    }

    fn request_effect<R: Scheduled>(
        &mut self,
        owner: &OwnerToken,
        index: usize,
        requested: impl FnOnce(Step<'_>) -> bool,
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
        if !requested(record.step()) || !self.eligible(index, record) {
            return Ok(None);
        }
        self.commit_intent::<R>(owner, index).map(Some)
    }

    fn commit_intent<R: Scheduled>(
        &mut self,
        owner: &OwnerToken,
        index: usize,
    ) -> Result<OperationEffect, Error> {
        let (record, parent) = R::select(&mut self.tools, &mut self.nested, index);
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        match record.step() {
            Step::Pending => {
                let operation = owner.allocate(&mut self.next_operation)?;
                record.put(Next::Authorizing(operation.clone()));
                log.push(EventKind::AuthorizationIntent {
                    operation: operation.clone(),
                    call: record.call().id.clone(),
                    policy_revision: self.policy_revision.clone(),
                    parent,
                });
                Ok(OperationEffect::Authorize {
                    operation,
                    policy_revision: self.policy_revision.clone(),
                    run: self.run,
                    round: record.round(),
                    epoch: record.epoch(),
                    scope: self.scope.clone(),
                    call: record.call().clone(),
                })
            }
            Step::Prepared(grant) => {
                let dispatch = Dispatch {
                    operation: owner.allocate(&mut self.next_operation)?,
                    grant: grant.clone(),
                };
                record.put(Next::Running(dispatch.clone()));
                self.dispatched += 1;
                log.push(EventKind::ToolIntent {
                    operation: dispatch.operation.clone(),
                    round: dispatch.grant.round,
                    call: dispatch.grant.call.id.clone(),
                    parent,
                });
                Ok(OperationEffect::Execute(dispatch))
            }
            _ => Err(Error::Operation("call is not ready for an intent".into())),
        }
    }
}
