use super::*;

impl Checkpoint {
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
        Self::forget_authorizations(&mut self.tools);
        Self::forget_authorizations(&mut self.nested);
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::PolicyChanged { revision });
        Ok(true)
    }

    /// An authorization answer from before this commit does not bind a call.
    /// Each call with no dispatch reservation asks again.
    pub(super) fn forget_authorizations<R: CallRecord>(records: &mut Records<R>) {
        for record in records.select_mut(|record| {
            matches!(
                record.step(),
                Step::Authorizing | Step::WaitingApproval | Step::Prepared(_)
            )
        }) {
            record.put(Next::Pending);
        }
    }

    pub fn authorize(&mut self, grant: Grant) -> Result<bool, Error> {
        let Some(awaiting) = self.awaiting(&grant.authorization, &grant.policy_revision) else {
            return Ok(false);
        };
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        match awaiting {
            Awaiting::Tool(i) => Self::grant(
                &mut self.tools.records_mut()[i],
                grant,
                &self.scope,
                &mut log,
            ),
            Awaiting::Nested(i) => Self::grant(
                &mut self.nested.records_mut()[i],
                grant,
                &self.scope,
                &mut log,
            ),
        }
    }

    fn grant<R: CallRecord>(
        record: &mut Record<R>,
        grant: Grant,
        scope: &str,
        log: &mut EventLog<'_>,
    ) -> Result<bool, Error> {
        if grant.run != grant.authorization.run
            || grant.round != record.round()
            || grant.epoch != record.epoch()
            || grant.scope != scope
            || grant.call != *record.call()
        {
            return Err(Error::Operation(
                "authorization does not bind this operation".into(),
            ));
        }
        // An exclusive nested call of a parallel parent gets its grant, as
        // each call does. Its dispatch waits for the other calls of the
        // round: see `round_allows`.
        log.push(EventKind::AuthorizationAnswered {
            operation: grant.authorization.clone(),
            policy_revision: grant.policy_revision.clone(),
            answer: AuthorizationAnswer::Granted,
        });
        record.put(Next::Prepared(grant));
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
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        log.push(EventKind::AuthorizationAnswered {
            operation: operation.clone(),
            policy_revision: policy_revision.into(),
            answer,
        });
        match awaiting {
            Awaiting::Tool(i) => log.suppress(&mut self.tools[i], reason, None),
            Awaiting::Nested(i) => {
                let nested = &mut self.nested[i];
                let parent = self.tools.parent_call(&nested.parent);
                log.suppress(nested, reason, parent);
            }
        }
        Ok(true)
    }

    pub fn wait_approval(
        &mut self,
        operation: &OperationId,
        policy_revision: &str,
    ) -> Result<bool, Error> {
        let waits = match self.awaiting(operation, policy_revision) {
            Some(Awaiting::Tool(i)) => {
                Self::wait(&mut self.tools.records_mut()[i]).map(|call| (call, None))
            }
            Some(Awaiting::Nested(i)) => {
                let nested = &mut self.nested.records_mut()[i];
                Self::wait(nested).map(|call| (call, self.tools.parent_call(&nested.parent)))
            }
            None => None,
        };
        let Some((call, parent)) = waits else {
            return Ok(false);
        };
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        log.push(EventKind::AuthorizationAnswered {
            operation: operation.clone(),
            policy_revision: policy_revision.into(),
            answer: AuthorizationAnswer::Waiting,
        });
        log.push(EventKind::ApprovalWaiting { call, parent });
        Ok(true)
    }

    /// A repeated wait does not detach the record or emit a second event.
    fn wait<R: CallRecord>(record: &mut Record<R>) -> Option<Id> {
        if matches!(record.step(), Step::WaitingApproval) {
            return None;
        }
        record.put(Next::WaitingApproval);
        Some(record.call().id.clone())
    }
}
