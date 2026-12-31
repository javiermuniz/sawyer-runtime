//! Model-based conformance traces connecting `specs/kernel/jobs.qnt` to the
//! real kernel `Checkpoint`, `Runtime`, and `Continuations`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    input,
    protocol::{
        is_job_observation, AdmittedControl, Arguments, Call, Content, ControlKind, EffectClass,
        Event, EventKind, Grant, HistoryDisposition, HistoryEdit, Id, JobRecord, JobState, Limits,
        Message, MessageMetadata, ModelResult, Role, ToolOutcome,
    },
    store::{Continuations, MemoryStore, Runtime},
};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct KernelView {
    state: String,
    registered: bool,
    on_active_branch: bool,
    edits: usize,
    deliveries: usize,
    wakes: usize,
    consumed: bool,
    reopened: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Projection {
    #[serde(rename = "jobs_fixed::jobs_protocol::k")]
    k: KernelView,
}

struct JobsDriver {
    runtime: Runtime,
    continuations: Continuations,
    wakes: usize,
    consumed: bool,
    reopened: bool,
    job_id: Id,
}

impl Default for JobsDriver {
    fn default() -> Self {
        let cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        let continuations = runtime.continuations();
        Self {
            runtime,
            continuations,
            wakes: 0,
            consumed: false,
            reopened: false,
            job_id: Id("000000010001".into()),
        }
    }
}

impl JobsDriver {
    fn handoff(&mut self, initial: JobState) {
        let job_id = self.job_id.clone();
        let durability = self.runtime.durability().unwrap();
        self.runtime
            .transaction(|cp| {
                let owner = cp.claim_owner()?;
                cp.admit(
                    AdmittedControl {
                        id: Id("p1".into()),
                        lane: cp.lane.clone(),
                        scope: cp.scope.clone(),
                        principal: "user".into(),
                        kind: ControlKind::Observation(
                            input::external(Id("m1".into()), "user".into(), "run tool".into())
                                .into(),
                        ),
                    },
                    durability,
                )?;
                let Effect::Model { operation, .. } = cp.advance(&owner)? else {
                    panic!("expected model effect");
                };
                let call = Call {
                    id: Id("tc-1".into()),
                    name: "bash".into(),
                    arguments: Arguments::Complete(json!({"command": "echo hi"})),
                    metadata: Default::default(),
                };
                let message = Message {
                    id: Id("a1".into()),
                    role: Role::Assistant,
                    content: vec![Content::ToolCall(call)],
                    metadata: MessageMetadata::default(),
                };
                cp.model_result(
                    &operation,
                    ModelResult {
                        message,
                        truncated: false,
                        usage: Value::Null,
                    },
                )?;
                let Effect::Authorize {
                    operation: auth_op,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                } = cp.advance(&owner)?
                else {
                    panic!("expected authorize effect");
                };
                assert!(cp.authorize(Grant {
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
                })?);
                let Effect::Execute(dispatch) = cp.advance(&owner)? else {
                    panic!("expected execute effect");
                };
                let record = JobRecord {
                    id: job_id.clone(),
                    short_id: "bg-1".into(),
                    call_id: dispatch.grant.call.id.clone(),
                    tool_name: dispatch.grant.call.name.clone(),
                    label: "echo hi".into(),
                    state: initial,
                    branch: cp.active_branch(),
                    round: dispatch.grant.round,
                    metadata: Value::Null,
                };
                let outcome = ToolOutcome::Backgrounded {
                    job: Box::new(record),
                    value: json!({"kind": "background_job", "id": job_id.0}),
                };
                assert!(cp.tool_result(&dispatch, outcome)?);
                cp.release_owner(&owner)?;
                Ok(())
            })
            .unwrap();
    }
}

impl State<JobsDriver> for Projection {
    fn from_driver(driver: &JobsDriver) -> Result<Self> {
        let cp = driver.runtime.snapshot_shared().unwrap();
        let state = match cp.jobs.first().map(|job| job.state) {
            None => "absent",
            Some(JobState::Queued) => "queued",
            Some(JobState::Running) => "running",
            Some(JobState::Completed { .. }) => "completed",
            Some(JobState::Cancelled) => "cancelled",
            Some(JobState::Interrupted) => "interrupted",
            Some(_) => "unknown",
        }
        .to_string();
        let on_active_branch = cp
            .jobs
            .first()
            .is_none_or(|job| job.branch == cp.active_branch());
        let edits = cp
            .events
            .iter()
            .filter(|event| matches!(event.kind, EventKind::HistoryEdited { .. }))
            .count();
        let deliveries = cp
            .controls
            .iter()
            .filter(|control| is_job_observation(control))
            .count();
        Ok(Self {
            k: KernelView {
                state,
                registered: !cp.jobs.is_empty(),
                on_active_branch,
                edits,
                deliveries,
                wakes: driver.wakes,
                consumed: driver.consumed,
                reopened: driver.reopened,
            },
        })
    }
}

impl Driver for JobsDriver {
    type State = Projection;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => {
                *self = Self::default();
            },
            CompleteBeforeRegister => {
                let job_id = self.job_id.clone();
                let receipt = self
                    .continuations
                    .deliver(|cp| {
                        cp.prepare_job_completion(
                            &job_id,
                            JobState::Completed { error: false },
                            Some("early completion".into()),
                        )
                    })
                    .unwrap();
                assert!(receipt.is_none());
            },
            HandoffQueued => {
                self.handoff(JobState::Queued);
            },
            HandoffRunning => {
                self.handoff(JobState::Running);
            },
            StartQueued => {
                let job_id = self.job_id.clone();
                self.runtime
                    .transaction(|cp| {
                        assert!(cp.mark_job_running(&job_id)?);
                        Ok(())
                    })
                    .unwrap();
            },
            ConsumeTerminal => {
                let job_id = self.job_id.clone();
                self.runtime
                    .transaction(|cp| {
                        let control = cp.prepare_job_completion(
                            &job_id,
                            JobState::Completed { error: false },
                            None,
                        )?;
                        assert!(control.is_none());
                        Ok(())
                    })
                    .unwrap();
                self.consumed = true;
            },
            CompleteWake => {
                let job_id = self.job_id.clone();
                let receipt = self
                    .continuations
                    .deliver(|cp| {
                        cp.prepare_job_completion(
                            &job_id,
                            JobState::Completed { error: false },
                            Some("job completed".into()),
                        )
                    })
                    .unwrap();
                if receipt.is_some() {
                    self.wakes += 1;
                }
            },
            CancelNoWake => {
                let durability = self.runtime.durability().unwrap();
                let job_id = self.job_id.clone();
                self.runtime
                    .transaction(|cp| {
                        if let Some(control) = cp.prepare_job_completion(
                            &job_id,
                            JobState::Cancelled,
                            Some("job cancelled".into()),
                        )? {
                            cp.admit(control, durability)?;
                        }
                        Ok(())
                    })
                    .unwrap();
            },
            StaleComplete => {
                let job_id = self.job_id.clone();
                self.runtime
                    .transaction(|cp| {
                        let control = cp.prepare_job_completion(
                            &job_id,
                            JobState::Completed { error: false },
                            Some("stale".into()),
                        )?;
                        assert!(control.is_none());
                        Ok(())
                    })
                    .unwrap();
            },
            EditBranch => {
                self.runtime
                    .transaction(|cp| {
                        cp.next_event += 1;
                        let seq = cp.next_event;
                        let run = cp.run;
                        let epoch = cp.epoch;
                        cp.events.push(Event {
                            sequence: seq,
                            run,
                            epoch,
                            kind: EventKind::HistoryEdited {
                                kind: HistoryEdit::Clear(HistoryDisposition::Preserve),
                                retained: cp.messages.len(),
                            },
                        });
                        Ok(())
                    })
                    .unwrap();
            },
            ReopenRecover => {
                let durability = self.runtime.durability().unwrap();
                let count = self
                    .runtime
                    .transaction(|cp| cp.recover_active_jobs(durability, |_| None))
                    .unwrap();
                assert_eq!(count, 1);
                self.reopened = true;
            }
        })
    }
}

#[quint_run(
    spec = "specs/kernel/jobs.qnt",
    main = "jobs_fixed",
    max_samples = 128,
    max_steps = 25
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_kernel_jobs() -> impl Driver {
    JobsDriver::default()
}
