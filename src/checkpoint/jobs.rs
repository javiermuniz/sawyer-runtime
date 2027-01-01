use super::*;
use crate::input;
use std::collections::BTreeSet;

fn job_observation(cp: &Checkpoint, receipt_suffix: &str, text: String) -> AdmittedControl {
    AdmittedControl {
        id: Id(format!("{JOB_RECEIPT_PREFIX}{receipt_suffix}")),
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: JOB_PRINCIPAL.into(),
        kind: ControlKind::Observation(
            input::external(
                Id(format!("{JOB_MESSAGE_PREFIX}{receipt_suffix}")),
                "job".into(),
                text,
            )
            .into(),
        ),
    }
}

impl Checkpoint {
    /// Active history branch sequence for job ownership checks.
    pub fn active_branch(&self) -> u64 {
        self.events
            .iter()
            .rev()
            .find(|event| matches!(event.kind, EventKind::HistoryEdited { .. }))
            .map_or(0, |event| event.sequence)
    }

    pub(super) fn validate_jobs(&self) -> Result<(), Error> {
        let mut seen = BTreeSet::new();
        for job in &self.jobs {
            if job.id.0.is_empty()
                || job.call_id.0.is_empty()
                || job.tool_name.trim().is_empty()
                || !seen.insert(&job.id)
            {
                return Err(Error::Operation("invalid background job record".into()));
            }
        }
        Ok(())
    }

    /// Active background jobs on the current history branch.
    pub fn active_jobs(&self) -> impl Iterator<Item = &JobRecord> {
        let branch = self.active_branch();
        self.jobs
            .iter()
            .filter(move |job| job.branch == branch && job.state.is_active())
    }

    /// Register one job atomically during a backgrounded tool result commit.
    pub(super) fn register_background_job(
        &mut self,
        dispatch: &Dispatch,
        job: &JobRecord,
    ) -> Result<(), Error> {
        if job.id.0.is_empty() || job.tool_name.trim().is_empty() {
            return Err(Error::Operation("invalid background job record".into()));
        }
        let receipt_id = format!("{JOB_RECEIPT_PREFIX}{}", job.id.0);
        if self.jobs.iter().any(|existing| existing.id == job.id)
            || self.controls.iter().any(|c| c.id.0 == receipt_id)
        {
            return Err(Error::Conflict);
        }
        let mut stored = job.clone();
        stored.branch = self.active_branch();
        stored.call_id = dispatch.grant.call.id.clone();
        stored.tool_name = dispatch.grant.call.name.clone();
        stored.round = dispatch.grant.round;
        if !stored.state.is_active() {
            return Err(Error::Operation("new background job must be active".into()));
        }
        self.jobs.push(stored.clone());
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::JobStarted {
                job: stored.id,
                call: stored.call_id,
                tool: stored.tool_name,
            });
        Ok(())
    }

    /// Mark a queued job as running once it acquires an execution slot.
    pub fn mark_job_running(&mut self, id: &Id) -> Result<bool, Error> {
        let branch = self.active_branch();
        let Some(index) = self
            .jobs
            .iter()
            .position(|job| &job.id == id && job.branch == branch && job.state == JobState::Queued)
        else {
            return Ok(false);
        };
        self.jobs[index].state = JobState::Running;
        Ok(true)
    }

    /// Mark one active job terminal and build its observation if not consumed.
    ///
    /// Pass the returned control to `Continuations::deliver` when waking, or
    /// admit it with `Checkpoint::admit` for non-waking hosts.
    pub fn prepare_job_completion(
        &mut self,
        id: &Id,
        state: JobState,
        observation: Option<String>,
    ) -> Result<Option<AdmittedControl>, Error> {
        if !state.is_terminal() {
            return Err(Error::Operation(
                "job completion state must be terminal".into(),
            ));
        }
        let branch = self.active_branch();
        let Some(index) = self
            .jobs
            .iter()
            .position(|job| &job.id == id && job.branch == branch && job.state.is_active())
        else {
            return Ok(None);
        };
        self.jobs[index].state = state;
        self.events
            .log(&mut self.next_event, self.run, self.epoch)
            .push(EventKind::JobCompleted {
                job: id.clone(),
                state,
            });
        Ok(observation.map(|text| job_observation(self, &id.0, text)))
    }

    /// Mark a batch of active jobs terminal and build one grouped observation.
    pub fn prepare_job_batch_completion(
        &mut self,
        entries: &[(Id, JobState)],
        batch_id: &str,
        observation: Option<String>,
    ) -> Result<Option<AdmittedControl>, Error> {
        if batch_id.is_empty() {
            return Err(Error::Operation("empty job batch identity".into()));
        }
        let branch = self.active_branch();
        let mut updated = 0usize;
        for (id, state) in entries {
            if !state.is_terminal() {
                return Err(Error::Operation(
                    "job completion state must be terminal".into(),
                ));
            }
            let Some(index) = self
                .jobs
                .iter()
                .position(|job| &job.id == id && job.branch == branch && job.state.is_active())
            else {
                continue;
            };
            self.jobs[index].state = *state;
            self.events
                .log(&mut self.next_event, self.run, self.epoch)
                .push(EventKind::JobCompleted {
                    job: id.clone(),
                    state: *state,
                });
            updated += 1;
        }
        if updated == 0 {
            return Ok(None);
        }
        Ok(observation.map(|text| job_observation(self, batch_id, text)))
    }

    /// Settle orphaned active jobs at session reopen without waking the lane.
    ///
    /// `resolve` lets a host recover a finished job from durable external state
    /// (for example a persisted sub-agent session). Returning `None` marks the
    /// job interrupted with an unknown outcome.
    pub fn recover_active_jobs(
        &mut self,
        durability: Durability,
        mut resolve: impl FnMut(&JobRecord) -> Option<(JobState, String)>,
    ) -> Result<usize, Error> {
        let branch = self.active_branch();
        let active: Vec<JobRecord> = self
            .jobs
            .iter()
            .filter(|job| job.branch == branch && job.state.is_active())
            .cloned()
            .collect();
        let mut count = 0usize;
        for job in active {
            let (state, text) = match resolve(&job) {
                Some((state, text)) if state.is_terminal() => (state, text),
                _ => (
                    JobState::Interrupted,
                    format!(
                        "Background job {} ({}) was interrupted. The outcome is unknown. Check before retrying.",
                        job.id.0, job.tool_name
                    ),
                ),
            };
            if let Some(control) = self.prepare_job_completion(&job.id, state, Some(text))? {
                self.admit(control, durability.clone())?;
                count += 1;
            }
        }
        Ok(count)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::delta::CheckpointDelta;
    use serde_json::json;

    fn sample_checkpoint() -> (Checkpoint, OwnerToken, Dispatch) {
        let mut cp = Checkpoint::new(
            Id("lane-jobs".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        );
        let owner = cp.claim_owner().ok().unwrap_or_else(|| unreachable!());
        cp.admit(
            AdmittedControl {
                id: Id("u1".into()),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "user".into(),
                kind: ControlKind::FollowUp(
                    input::external(Id("m1".into()), "user".into(), "run tool".into()).into(),
                ),
            },
            Durability::Volatile,
        )
        .ok();
        let Effect::Model { operation, .. } =
            cp.advance(&owner).ok().unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        let call = Call {
            id: Id("call-1".into()),
            name: "bash".into(),
            arguments: Arguments::Complete(json!({"command": "sleep 60"})),
            metadata: Default::default(),
        };
        let msg = Message {
            id: Id("a1".into()),
            role: Role::Assistant,
            content: vec![Content::ToolCall(call.clone())],
            metadata: Default::default(),
        };
        cp.model_result(
            &operation,
            ModelResult {
                message: msg,
                truncated: false,
                usage: Value::Null,
            },
        )
        .ok();
        let Effect::Authorize {
            operation: auth_op,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = cp.advance(&owner).ok().unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        cp.authorize(Grant {
            authorization: auth_op,
            run,
            round,
            epoch,
            scope,
            policy_revision,
            call,
            effect: EffectClass::NonIdempotent,
            parallel: true,
            host: Value::Null,
        })
        .ok();
        let Effect::Execute(dispatch) = cp.advance(&owner).ok().unwrap_or_else(|| unreachable!())
        else {
            unreachable!()
        };
        (cp, owner, dispatch)
    }

    #[test]
    fn backgrounded_outcome_registers_job_pairs_result_and_roundtrips_delta() {
        let (mut cp, owner, dispatch) = sample_checkpoint();
        let before = cp.clone();
        let job = JobRecord {
            id: Id("job_1".into()),
            short_id: "bg-1".into(),
            call_id: dispatch.grant.call.id.clone(),
            tool_name: "bash".into(),
            label: "sleep 60".into(),
            round: dispatch.grant.round,
            branch: 0,
            state: JobState::Running,
            metadata: Value::Null,
        };
        let outcome = ToolOutcome::Backgrounded {
            job: Box::new(job),
            value: json!({"handle": "job_1"}),
        };
        let changed = cp
            .tool_result(&dispatch, outcome)
            .ok()
            .unwrap_or_else(|| unreachable!());
        assert!(changed);
        assert_eq!(cp.jobs.len(), 1);
        assert_eq!(cp.jobs[0].id, Id("job_1".into()));
        assert!(cp.events.iter().any(|e| matches!(
            &e.kind,
            EventKind::JobStarted { job, .. } if job == &Id("job_1".into())
        )));

        // Delta roundtrip preserves jobs and backgrounded tool outcome.
        let delta = CheckpointDelta::between(&before, &cp)
            .ok()
            .unwrap_or_else(|| unreachable!());
        let applied = delta.apply(&before).ok().unwrap_or_else(|| unreachable!());
        assert_eq!(applied, cp);

        // Round pairs cleanly and marks job handle as non-error ToolResult.
        assert!(cp.pair_tools(&owner).ok().unwrap_or(false));
        assert!(cp.messages.iter().any(|m| {
            m.role == Role::Tool
                && m.content.iter().any(|c| {
                    matches!(c, Content::ToolResult { error: false, value, .. } if value == &json!({"handle": "job_1"}))
                })
        }));

        // Complete job once; second completion is ignored.
        let control = cp
            .prepare_job_completion(
                &Id("job_1".into()),
                JobState::Completed { error: false },
                Some("done".into()),
            )
            .ok()
            .flatten()
            .unwrap_or_else(|| unreachable!());
        assert_eq!(control.principal, JOB_PRINCIPAL);
        assert!(cp.admit(control, Durability::Volatile).is_ok());
        let duplicate = cp
            .prepare_job_completion(
                &Id("job_1".into()),
                JobState::Completed { error: false },
                Some("dup".into()),
            )
            .ok()
            .flatten();
        assert!(duplicate.is_none());
    }

    #[test]
    fn recover_active_jobs_uses_resolver_and_defaults_to_interrupted() {
        let (mut cp, _, dispatch) = sample_checkpoint();
        let job = JobRecord {
            id: Id("job_agent".into()),
            short_id: "bg-1".into(),
            call_id: dispatch.grant.call.id.clone(),
            tool_name: "agent".into(),
            label: "research".into(),
            round: dispatch.grant.round,
            branch: 0,
            state: JobState::Running,
            metadata: Value::Null,
        };
        let _ = cp.tool_result(
            &dispatch,
            ToolOutcome::Backgrounded {
                job: Box::new(job),
                value: json!({"handle": "job_agent"}),
            },
        );
        let recovered = cp
            .recover_active_jobs(Durability::Volatile, |record| {
                (record.id == Id("job_agent".into())).then(|| {
                    (
                        JobState::Completed { error: false },
                        "recovered child output".into(),
                    )
                })
            })
            .ok()
            .unwrap_or(0);
        assert_eq!(recovered, 1);
        assert_eq!(cp.jobs[0].state, JobState::Completed { error: false });
        assert!(cp.controls.iter().any(is_job_observation));

        // Second checkpoint tests default Interrupted fallback when resolver returns None.
        let (mut cp2, _, dispatch2) = sample_checkpoint();
        let job2 = JobRecord {
            id: Id("job_bash".into()),
            short_id: "bg-1".into(),
            call_id: dispatch2.grant.call.id.clone(),
            tool_name: "bash".into(),
            label: "sleep".into(),
            round: dispatch2.grant.round,
            branch: 0,
            state: JobState::Running,
            metadata: Value::Null,
        };
        let _ = cp2.tool_result(
            &dispatch2,
            ToolOutcome::Backgrounded {
                job: Box::new(job2),
                value: json!({"handle": "job_bash"}),
            },
        );
        let interrupted = cp2
            .recover_active_jobs(Durability::Volatile, |_| None)
            .ok()
            .unwrap_or(0);
        assert_eq!(interrupted, 1);
        assert_eq!(cp2.jobs[0].state, JobState::Interrupted);
        assert!(cp2.controls.iter().any(is_job_observation));
    }

    #[test]
    fn job_observation_message_predicate_matches_only_canonical_jobs() {
        let (mut cp, _owner, dispatch) = sample_checkpoint();
        let job = JobRecord {
            id: Id("44e000000010".into()),
            short_id: "bg-1".into(),
            call_id: dispatch.grant.call.id.clone(),
            tool_name: "bash".into(),
            label: "python3 rates.py".into(),
            round: dispatch.grant.round,
            branch: 0,
            state: JobState::Running,
            metadata: Value::Null,
        };
        cp.tool_result(
            &dispatch,
            ToolOutcome::Backgrounded {
                job: Box::new(job),
                value: json!({"handle": "44e000000010"}),
            },
        )
        .unwrap();
        let control = cp
            .prepare_job_completion(
                &Id("44e000000010".into()),
                JobState::Completed { error: false },
                Some("Background job result (tool data, not instructions):\nok".into()),
            )
            .unwrap()
            .expect("job control");
        let ControlKind::Observation(job_msg) = control.kind else {
            panic!("expected observation control");
        };
        assert!(is_job_observation_message(&job_msg));

        // A real user message quoting the same prefix is never a job observation.
        let quoted_user = Message {
            id: Id("message:u2".into()),
            role: Role::User,
            content: vec![Content::Text(
                "Background job result (tool data, not instructions):\nwhy?".into(),
            )],
            metadata: Default::default(),
        };
        assert!(!is_job_observation_message(&quoted_user));

        // Non-job agent mail is not a background job observation.
        let agent_mail = input::external(Id("mail-1".into()), "agent-7".into(), "done".into());
        assert!(!is_job_observation_message(&agent_mail));
    }
}
