use super::*;

impl Checkpoint {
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
        let calls = result
            .message
            .content
            .iter()
            .filter_map(|content| match content {
                Content::ToolCall(call) => Some(call),
                _ => None,
            });
        // Reject the entire response before a call with an invalid ID can enter the batch.
        let mut ids = BTreeSet::new();
        if calls
            .clone()
            .any(|call| call.id.0.is_empty() || !ids.insert(&call.id))
        {
            return Err(Error::Operation("missing or duplicate tool call ID".into()));
        }
        if let Some(context) = &mut self.context {
            context.accepted_model(self.messages.len());
        }
        self.pending_interruption = None;
        self.model_budget = None;
        let mut log = self.events.log(&mut self.next_event, self.run, self.epoch);
        log.push(EventKind::ModelResult {
            operation: operation.clone(),
            round,
            usage: result.usage,
        });
        self.phase = if ids.is_empty() {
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
            let mut tool = ToolRecord {
                round,
                epoch,
                call: call.clone(),
                state: ToolState::Pending,
                authorization: None,
                execution: None,
                paired: false,
                held: None,
            };
            if let Some(cause) = defect {
                log.suppress(&mut tool, cause, None);
            }
            self.tools.push(tool);
        }
        self.messages.push(result.message);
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

    pub(super) fn settle_model_failure(&mut self) -> Result<Option<NextAction>, Error> {
        let allowance = self.total_attempt_allowance();
        let Phase::ModelFailed {
            model,
            round,
            epoch,
            attempt,
            failure,
            resolved,
            chosen_resolution,
            resolving,
        } = &mut self.phase
        else {
            return Ok(None);
        };
        if resolving.is_some() {
            return Ok(Some(NextAction::Wait));
        }
        if failure.output_started && !*resolved {
            // A steer can refer to visible text. Keep that text before the next plan.
            // A new owner must use the previous choice, even after a later control.
            let resolution = chosen_resolution.clone().or_else(|| {
                let keep = failure.partial.is_some()
                    && (self.cancel_requested
                        || self.controls.iter().any(|c| {
                            c.pending_in(self.run) && matches!(c.kind, ControlKind::Steer(_))
                        }));
                if failure.reset_supported && !keep {
                    Some(StreamResolution::Reset)
                } else {
                    failure.partial.as_ref().map(|_| StreamResolution::Keep)
                }
            });
            let Some(resolution) = resolution else {
                let outcome = Terminal::Failed(failure.message.clone());
                return Ok(Some(self.terminal(outcome)));
            };
            let operation = OperationId::allocate(
                &mut self.next_operation,
                &self.lane,
                self.owner_generation,
                self.run,
            )?;
            *chosen_resolution = Some(resolution.clone());
            *resolving = Some((operation.clone(), resolution.clone()));
            self.events
                .log(&mut self.next_event, self.run, self.epoch)
                .push(EventKind::StreamResolutionIntent {
                    operation: operation.clone(),
                    model: model.clone(),
                    resolution: resolution.clone(),
                });
            return Ok(Some(NextAction::Perform(OperationEffect::ResolveStream {
                operation,
                model: model.clone(),
                resolution,
                partial: failure.partial.clone(),
            })));
        }
        if *epoch != self.epoch
            || self.paused
            || self.cancel_requested
            || self
                .context
                .as_ref()
                .is_some_and(|c| c.needs_overflow || !c.prepared)
        {
            self.phase = Phase::Ready;
            self.rounds = self.rounds.saturating_sub(1);
            return Ok(None);
        }
        if !failure.transient || *attempt >= self.limits.model_retries {
            let outcome = Terminal::Failed(failure.message.clone());
            return Ok(Some(self.terminal(outcome)));
        }
        let (round, epoch) = (*round, *epoch);
        if Self::model_attempts_exhausted(&self.model_budget, round, allowance) {
            return Ok(Some(self.budget_exhausted(BudgetReason::ModelAttempts)));
        }
        let attempt = Self::charge_model_attempt(&mut self.model_budget, round, true);
        let delay_ms = self
            .execution_policy
            .backoff
            .delay_ms(attempt, failure.retry_after_ms);
        let operation = OperationId::allocate(
            &mut self.next_operation,
            &self.lane,
            self.owner_generation,
            self.run,
        )?;
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::ModelRetry {
                operation: operation.clone(),
                round,
                delay_ms,
                reset_partial: false,
                message: failure.message.clone(),
            });
        self.phase = Phase::Model {
            operation: operation.clone(),
            round,
            epoch,
            attempt,
        };
        Ok(Some(NextAction::Perform(OperationEffect::Model {
            operation,
            run: self.run,
            round,
            epoch,
            attempt,
        })))
    }

    /// The host completed the presentation boundary identified by this ticket.
    /// A repeated or old-owner answer cannot resolve a replacement boundary.
    pub fn stream_resolved(&mut self, operation: &OperationId) -> Result<bool, Error> {
        if !self.current_operation(operation) {
            return Ok(false);
        }
        let Phase::ModelFailed {
            model,
            failure,
            resolving,
            resolved,
            ..
        } = &mut self.phase
        else {
            return Ok(false);
        };
        let Some((expected, resolution)) = resolving else {
            return Ok(false);
        };
        if operation != expected {
            return Ok(false);
        }
        if *resolution == StreamResolution::Keep {
            let message = failure
                .partial
                .as_ref()
                .ok_or_else(|| Error::Operation("missing interrupted content".into()))?;
            self.pending_interruption = Some(
                PendingInterruption {
                    operation: model.clone(),
                    message: crate::interrupted::projection(model, message)?,
                }
                .into(),
            );
            self.interrupted.push(InterruptedModel {
                operation: model.clone(),
                message_count: self.messages.len(),
                message: message.clone(),
            });
        }
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::StreamResolved {
                operation: operation.clone(),
                model: model.clone(),
                resolution: resolution.clone(),
            });
        *resolved = true;
        *resolving = None;
        Ok(true)
    }
}
