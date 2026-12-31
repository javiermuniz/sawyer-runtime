//! Model-based conformance traces connecting `specs/host/async_dispatch.qnt`
//! to the real `dispatch::perform`, `JobSupervisor`, `Continuations`, and `manage_job`.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use super::{
    api::Delay,
    catalog::{ToolCatalog, ToolRegistration},
    dispatch,
    jobs::{JobLimits, JobSupervisor, Spawner},
    lists::Lists,
};
use futures::{
    channel::oneshot, executor::LocalPool, future::BoxFuture, stream, task::LocalSpawnExt,
    FutureExt, StreamExt,
};
use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    protocol::{
        is_job_observation, AdmittedControl, Arguments, Call, Content, ControlKind, Dispatch,
        Durability, EffectClass, Error as KernelError, Grant, Id, Limits, Message, MessageMetadata,
        ModelResult, Role, ToolOutcome,
    },
    runner::{Completion, Frame},
    store::{Owner, Runtime, Store},
};
use sawyer_runtime_interfaces::{
    AbortSignal, Tool, ToolBehavior, ToolCompletion, ToolDefinition, ToolEvent, ToolEventStream,
    ToolExecutionMode, ToolInvocation, ToolOutput,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DispatchView {
    fg_phase: String,
    fg_drop_safe: bool,
    bg_slotted: usize,
    bg_overflow: usize,
    q0: String,
    q1: String,
    bg_finished: usize,
    uncommitted: String,
    bg_orphan_slotted: usize,
    bg_orphan_overflow: usize,
    bg_orphan_finished: usize,
    bg_deferred: usize,
    bg_delivered: usize,
    bg_consumed: usize,
    bg_discarded: usize,
    bg_lost: usize,
    bg_cancelled_by_run_abort: usize,
    total_started: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Projection {
    #[serde(rename = "async_dispatch_fixed::async_dispatch_protocol::k")]
    k: DispatchView,
}

/// In-memory store that remembers the last committed checkpoint and can inject
/// a one-shot commit failure for `DeliverJobsFails`.
#[derive(Clone)]
struct FaultyStore {
    last: Arc<Mutex<Checkpoint>>,
    fail_next: Arc<AtomicBool>,
}

impl Store for FaultyStore {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }

    fn commit(&mut self, checkpoint: &Checkpoint) -> std::result::Result<(), KernelError> {
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(KernelError::Storage("injected delivery failure".into()));
        }
        *self.last.lock().unwrap() = checkpoint.clone();
        Ok(())
    }

    fn commit_shared(
        &mut self,
        checkpoint: &Arc<Checkpoint>,
    ) -> std::result::Result<(), KernelError> {
        if self.fail_next.swap(false, Ordering::SeqCst) {
            return Err(KernelError::Storage("injected delivery failure".into()));
        }
        *self.last.lock().unwrap() = (**checkpoint).clone();
        Ok(())
    }
}

struct Gate {
    finish: oneshot::Sender<()>,
    signal: AbortSignal,
    job_id: Option<String>,
}

struct GatedTool {
    name: &'static str,
    behavior: ToolBehavior,
    drop_safe: bool,
    ignore_abort: bool,
    gates: Arc<Mutex<VecDeque<Gate>>>,
}

impl Tool for GatedTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.into(),
            label: self.name.into(),
            description: format!("gated {}", self.name),
            parameters: json!({
                "type": "object",
                "properties": {},
                "additionalProperties": false
            }),
        }
    }

    fn behavior(&self) -> ToolBehavior {
        self.behavior
    }

    fn abort_by_drop(&self) -> bool {
        self.drop_safe
    }

    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        let (tx, rx) = oneshot::channel();
        self.gates.lock().unwrap().push_back(Gate {
            finish: tx,
            signal: signal.clone(),
            job_id: invocation.job_id,
        });
        let ignore_abort = self.ignore_abort;
        let name = self.name;
        let fut = async move {
            if ignore_abort {
                let _ = rx.await;
                ToolEvent::Complete(ToolCompletion::Known {
                    output: ToolOutput::text(format!("{name} ok")),
                    error: false,
                })
            } else {
                futures::select_biased! {
                    _ = signal.wait().fuse() => ToolEvent::Complete(ToolCompletion::Known {
                        output: ToolOutput::text(format!("{name} aborted")),
                        error: true,
                    }),
                    _ = rx.fuse() => ToolEvent::Complete(ToolCompletion::Known {
                        output: ToolOutput::text(format!("{name} ok")),
                        error: false,
                    }),
                }
            }
        };
        Box::pin(stream::once(fut))
    }
}

struct ActiveDispatch {
    owner: Owner,
    dispatch: Dispatch,
    signal: AbortSignal,
    outcome: Arc<Mutex<Option<ToolOutcome>>>,
}

struct PendingBgCommit {
    owner: Owner,
    dispatch: Dispatch,
    outcome: ToolOutcome,
    job_id: String,
    gate: Option<Gate>,
    slotted: bool,
}

struct DispatchDriver {
    pool: LocalPool,
    pending_spawns: Arc<Mutex<VecDeque<BoxFuture<'static, ()>>>>,
    store_last: Arc<Mutex<Checkpoint>>,
    store_fail_next: Arc<AtomicBool>,
    runtime: Runtime,
    jobs: JobSupervisor,
    delays: Arc<Mutex<VecDeque<oneshot::Sender<()>>>>,
    fg_gates: Arc<Mutex<VecDeque<Gate>>>,
    bg_spawn_gates: Arc<Mutex<VecDeque<Gate>>>,
    slotted_gates: VecDeque<Gate>,
    overflow_gates: VecDeque<Gate>,
    orphan_slotted_gates: VecDeque<Gate>,
    orphan_overflow_gates: VecDeque<Gate>,
    queued_kinds: VecDeque<String>,
    detached_signals: Vec<AbortSignal>,
    committed_finished_ids: VecDeque<String>,
    orphan_finished_ids: VecDeque<String>,
    active_dispatch: Option<ActiveDispatch>,
    pending_bg: Option<PendingBgCommit>,
    fg_phase: String,
    fg_drop_safe: bool,
    uncommitted: String,
    bg_consumed: usize,
    bg_discarded: usize,
    bg_cancelled_by_run_abort: usize,
    total_started: usize,
    next_call: usize,
    sync_safe: Arc<GatedTool>,
    sync_unsafe: Arc<GatedTool>,
    async_tool: Arc<GatedTool>,
    always_async: Arc<GatedTool>,
}

impl Default for DispatchDriver {
    fn default() -> Self {
        let pool = LocalPool::new();
        let pending_spawns: Arc<Mutex<VecDeque<BoxFuture<'static, ()>>>> = Default::default();
        let spawn_queue = Arc::clone(&pending_spawns);
        let spawner: Spawner = Arc::new(move |fut| {
            spawn_queue.lock().unwrap().push_back(fut);
        });
        let delays: Arc<Mutex<VecDeque<oneshot::Sender<()>>>> = Default::default();
        let delay_queue = Arc::clone(&delays);
        let delay: Delay = Arc::new(move |_| {
            let (tx, rx) = oneshot::channel();
            delay_queue.lock().unwrap().push_back(tx);
            async move {
                let _ = rx.await;
            }
            .boxed()
        });
        let cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
        let store_last = Arc::new(Mutex::new(cp.clone()));
        let store_fail_next = Arc::new(AtomicBool::new(false));
        let store = FaultyStore {
            last: Arc::clone(&store_last),
            fail_next: Arc::clone(&store_fail_next),
        };
        let runtime = Runtime::open(cp, Box::new(store)).unwrap();
        let continuations = runtime.continuations();
        let jobs = JobSupervisor::new(
            runtime.clone(),
            continuations,
            spawner,
            Arc::clone(&delay),
            JobLimits {
                max_running: 1,
                max_queued: 2,
                max_retained: 32,
                group_join_timeout: Duration::ZERO,
                expose_manage_job: true,
            },
        );
        let fg_gates: Arc<Mutex<VecDeque<Gate>>> = Default::default();
        let bg_spawn_gates: Arc<Mutex<VecDeque<Gate>>> = Default::default();
        let sync_safe = Arc::new(GatedTool {
            name: "sync_safe",
            behavior: ToolBehavior::Sync,
            drop_safe: true,
            ignore_abort: true,
            gates: Arc::clone(&fg_gates),
        });
        let sync_unsafe = Arc::new(GatedTool {
            name: "sync_unsafe",
            behavior: ToolBehavior::Sync,
            drop_safe: false,
            ignore_abort: true,
            gates: Arc::clone(&fg_gates),
        });
        let async_tool = Arc::new(GatedTool {
            name: "async_tool",
            behavior: ToolBehavior::Async,
            drop_safe: false,
            ignore_abort: false,
            gates: Arc::clone(&fg_gates),
        });
        let always_async = Arc::new(GatedTool {
            name: "always_async",
            behavior: ToolBehavior::AlwaysAsync,
            drop_safe: false,
            ignore_abort: false,
            gates: Arc::clone(&bg_spawn_gates),
        });
        Self {
            pool,
            pending_spawns,
            store_last,
            store_fail_next,
            runtime,
            jobs,
            delays,
            fg_gates,
            bg_spawn_gates,
            slotted_gates: VecDeque::new(),
            overflow_gates: VecDeque::new(),
            orphan_slotted_gates: VecDeque::new(),
            orphan_overflow_gates: VecDeque::new(),
            queued_kinds: VecDeque::new(),
            detached_signals: Vec::new(),
            committed_finished_ids: VecDeque::new(),
            orphan_finished_ids: VecDeque::new(),
            active_dispatch: None,
            pending_bg: None,
            fg_phase: "idle".into(),
            fg_drop_safe: true,
            uncommitted: "none".into(),
            bg_consumed: 0,
            bg_discarded: 0,
            bg_cancelled_by_run_abort: 0,
            total_started: 0,
            next_call: 0,
            sync_safe,
            sync_unsafe,
            async_tool,
            always_async,
        }
    }
}

impl DispatchDriver {
    fn delay_fn(&self) -> Delay {
        let queue = Arc::clone(&self.delays);
        Arc::new(move |_| {
            let (tx, rx) = oneshot::channel();
            queue.lock().unwrap().push_back(tx);
            async move {
                let _ = rx.await;
            }
            .boxed()
        })
    }

    fn drain_spawns(&mut self) {
        let spawner = self.pool.spawner();
        while let Some(fut) = self.pending_spawns.lock().unwrap().pop_front() {
            spawner.spawn_local(fut).unwrap();
        }
    }

    fn pump(&mut self) {
        for _ in 0..8 {
            self.drain_spawns();
            self.pool.run_until_stalled();
            if self.pending_spawns.lock().unwrap().is_empty() {
                break;
            }
        }
    }

    /// Pull any newly promoted queued job gates into their matching queue.
    fn absorb_promoted_gates(&mut self) {
        while let Some(gate) = self.bg_spawn_gates.lock().unwrap().pop_front() {
            let kind = self
                .queued_kinds
                .pop_front()
                .expect("promoted job must match a queued entry");
            match kind.as_str() {
                "committed" => self.slotted_gates.push_back(gate),
                "orphan" => self.orphan_slotted_gates.push_back(gate),
                "uncommitted" => {
                    let pending = self
                        .pending_bg
                        .as_mut()
                        .expect("uncommitted queued job promoted before commit");
                    pending.gate = Some(gate);
                    pending.slotted = true;
                    self.uncommitted = "running_slotted".into();
                }
                other => panic!("unexpected queued kind: {other}"),
            }
        }
    }

    fn build_inputs(&self, policy_revision: &str, signal: AbortSignal) -> Arc<dispatch::Inputs> {
        let catalog = Arc::new(
            ToolCatalog::from_registrations([
                ToolRegistration::new(self.sync_safe.clone()),
                ToolRegistration::new(self.sync_unsafe.clone()),
                ToolRegistration::new(self.async_tool.clone()),
                ToolRegistration::new(self.always_async.clone()),
            ])
            .unwrap(),
        );
        Arc::new(dispatch::Inputs {
            lists: Lists::bound(policy_revision, catalog),
            mode: ToolExecutionMode::Parallel,
            verify: Arc::new(|_| true),
            signal,
            clock: Arc::new(|| 1_700_000_000_000),
            delay: self.delay_fn(),
            job_timeout: Some(Duration::from_secs(10)),
            sync_grace: Duration::from_secs(3),
            jobs: Some(self.jobs.clone()),
            diagnostics: Arc::new(dispatch::Diagnostics::default()),
            families: Default::default(),
        })
    }

    fn start_dispatch(&mut self, tool_name: &'static str) {
        self.next_call += 1;
        let seq = self.next_call;
        let call_id = format!("call-{seq}");
        let msg = Message {
            id: Id(format!("msg-{seq}")),
            role: Role::User,
            content: vec![Content::Text(format!("turn-{seq}"))],
            metadata: MessageMetadata::default(),
        };
        self.runtime
            .admit(AdmittedControl {
                id: Id(format!("prompt-{seq}")),
                lane: Id("lane".into()),
                scope: "scope".into(),
                principal: "user".into(),
                kind: ControlKind::Steer(msg.into()),
            })
            .unwrap();
        let mut owner = self.runtime.claim().unwrap();
        if matches!(
            self.runtime.snapshot_shared().unwrap().phase,
            sawyer_runtime::checkpoint::Phase::Terminal(_)
        ) {
            assert!(owner.start_successor().unwrap());
        }
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("expected Model effect");
        };
        let call = Call {
            id: Id(call_id),
            name: tool_name.into(),
            arguments: Arguments::Complete(json!({})),
            metadata: Default::default(),
        };
        self.runtime
            .transaction(|cp| {
                cp.model_result(
                    &operation,
                    ModelResult {
                        message: Message {
                            id: Id(format!("a-{seq}")),
                            role: Role::Assistant,
                            content: vec![Content::ToolCall(call)],
                            metadata: MessageMetadata::default(),
                        },
                        truncated: false,
                        usage: Value::Null,
                    },
                )
            })
            .unwrap();
        let Effect::Authorize {
            operation: auth,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = owner.advance().unwrap()
        else {
            panic!("expected Authorize effect");
        };
        let effect = if tool_name == "sync_unsafe" {
            EffectClass::NonIdempotent
        } else {
            EffectClass::ReadOnly
        };
        self.runtime
            .transaction(|cp| {
                cp.authorize(Grant {
                    authorization: auth,
                    run,
                    round,
                    epoch,
                    scope,
                    policy_revision: policy_revision.clone(),
                    call,
                    effect,
                    parallel: true,
                    host: Value::Null,
                })
            })
            .unwrap();
        let Effect::Execute(dispatch) = owner.advance().unwrap() else {
            panic!("expected Execute effect");
        };
        let snap = self.runtime.snapshot_shared().unwrap();
        let signal = AbortSignal::new();
        let inputs = self.build_inputs(&policy_revision, signal.clone());
        let outcome: Arc<Mutex<Option<ToolOutcome>>> = Default::default();
        let sink = Arc::clone(&outcome);
        let mut stream = dispatch::perform(inputs, dispatch.clone(), snap);
        self.pending_spawns.lock().unwrap().push_back(
            async move {
                while let Some(frame) = stream.next().await {
                    if let Frame::Complete(c) = frame {
                        if let Completion::Tool(out) = *c {
                            *sink.lock().unwrap() = Some(out);
                        }
                    }
                }
            }
            .boxed(),
        );
        self.active_dispatch = Some(ActiveDispatch {
            owner,
            dispatch,
            signal,
            outcome,
        });
        self.pump();
    }

    fn settle_to_idle(&mut self, owner: Owner) {
        let mut seq = self.next_call;
        for _ in 0..4 {
            match owner.advance().unwrap() {
                Effect::Model { operation, .. } => {
                    seq += 1;
                    self.runtime
                        .transaction(|cp| {
                            cp.model_result(
                                &operation,
                                ModelResult {
                                    message: Message {
                                        id: Id(format!("final-{seq}")),
                                        role: Role::Assistant,
                                        content: vec![Content::Text("done".into())],
                                        metadata: MessageMetadata::default(),
                                    },
                                    truncated: false,
                                    usage: Value::Null,
                                },
                            )
                        })
                        .unwrap();
                }
                Effect::Finished(_) | Effect::Wait => break,
                other => panic!("unexpected effect while settling to idle: {other:?}"),
            }
        }
        drop(owner);
    }

    fn finish_active_non_bg(&mut self) -> ToolOutcome {
        let active = self.active_dispatch.take().unwrap();
        let outcome = active
            .outcome
            .lock()
            .unwrap()
            .take()
            .expect("expected completed tool outcome");
        self.runtime
            .transaction(|cp| {
                cp.tool_result(&active.dispatch, outcome.clone())
                    .map(|_| ())
            })
            .unwrap();
        self.settle_to_idle(active.owner);
        outcome
    }

    fn fire_next_delay(&mut self) {
        let mut fired = false;
        while let Some(tx) = self.delays.lock().unwrap().pop_front() {
            if tx.send(()).is_ok() {
                fired = true;
                break;
            }
        }
        assert!(fired, "expected a live delay timer");
        self.pump();
    }
}

impl State<DispatchDriver> for Projection {
    fn from_driver(driver: &DispatchDriver) -> Result<Self> {
        let bg_slotted = driver.jobs.slotted_count();
        let bg_running = driver.jobs.running_count();
        let bg_overflow = bg_running.saturating_sub(bg_slotted);
        let bg_queued = driver.jobs.queued_count();
        assert_eq!(
            driver.queued_kinds.len(),
            bg_queued,
            "driver queue kinds must match supervisor queued_count"
        );
        let q0 = driver
            .queued_kinds
            .front()
            .cloned()
            .unwrap_or_else(|| "none".into());
        let q1 = driver
            .queued_kinds
            .get(1)
            .cloned()
            .unwrap_or_else(|| "none".into());
        let bg_finished = driver.jobs.unreported_terminal_count();
        let bg_deferred = driver.jobs.deferred_count();
        let cp = driver.runtime.snapshot_shared().unwrap();
        let bg_delivered = cp.controls.iter().filter(|c| is_job_observation(c)).count();
        Ok(Self {
            k: DispatchView {
                fg_phase: driver.fg_phase.clone(),
                fg_drop_safe: driver.fg_drop_safe,
                bg_slotted,
                bg_overflow,
                q0,
                q1,
                bg_finished,
                uncommitted: driver.uncommitted.clone(),
                bg_orphan_slotted: driver.orphan_slotted_gates.len(),
                bg_orphan_overflow: driver.orphan_overflow_gates.len(),
                bg_orphan_finished: driver.orphan_finished_ids.len(),
                bg_deferred,
                bg_delivered,
                bg_consumed: driver.bg_consumed,
                bg_discarded: driver.bg_discarded,
                bg_lost: 0,
                bg_cancelled_by_run_abort: driver.bg_cancelled_by_run_abort,
                total_started: driver.total_started,
            },
        })
    }
}

impl Driver for DispatchDriver {
    type State = Projection;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => {
                *self = Self::default();
            },
            StartSync(drop_safe: bool) => {
                self.fg_drop_safe = drop_safe;
                self.fg_phase = "sync_running".into();
                self.start_dispatch(if drop_safe { "sync_safe" } else { "sync_unsafe" });
                assert!(!self.fg_gates.lock().unwrap().is_empty());
            },
            FinishSyncFg => {
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                let outcome = self.finish_active_non_bg();
                assert!(matches!(outcome, ToolOutcome::Completed { error: false, .. }));
                self.fg_phase = "done_ok".into();
            },
            TimeoutSync => {
                self.fire_next_delay();
                self.fg_phase = "sync_grace".into();
            },
            FinishSyncGrace => {
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                let outcome = self.finish_active_non_bg();
                assert!(matches!(outcome, ToolOutcome::Completed { error: false, .. }));
                self.fg_phase = "done_ok".into();
            },
            ExpireSyncGrace => {
                self.fire_next_delay();
                if let Some(gate) = self.fg_gates.lock().unwrap().pop_front() {
                    let _ = gate.finish.send(());
                }
                self.pump();
                let outcome = self.finish_active_non_bg();
                if self.fg_drop_safe {
                    assert!(matches!(outcome, ToolOutcome::Completed { error: true, .. }));
                    self.fg_phase = "done_error".into();
                } else {
                    assert!(matches!(outcome, ToolOutcome::Uncertain { .. }));
                    self.fg_phase = "done_uncertain".into();
                }
            },
            StartAsyncFg => {
                self.fg_drop_safe = true;
                self.fg_phase = "async_running".into();
                self.start_dispatch("async_tool");
                assert!(!self.fg_gates.lock().unwrap().is_empty());
            },
            FinishAsyncFg => {
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                let outcome = self.finish_active_non_bg();
                assert!(matches!(outcome, ToolOutcome::Completed { error: false, .. }));
                self.fg_phase = "done_ok".into();
            },
            DetachAsyncFg => {
                let slotted_before = self.jobs.slotted_count();
                self.fire_next_delay();
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                self.detached_signals.push(gate.signal.clone());
                let active = self.active_dispatch.take().unwrap();
                let outcome = active
                    .outcome
                    .lock()
                    .unwrap()
                    .take()
                    .expect("expected Backgrounded outcome on detach");
                let job_id = match &outcome {
                    ToolOutcome::Backgrounded { job, .. } => job.id.0.clone(),
                    other => panic!("expected Backgrounded, got {other:?}"),
                };
                let slotted = self.jobs.slotted_count() > slotted_before;
                self.pending_bg = Some(PendingBgCommit {
                    owner: active.owner,
                    dispatch: active.dispatch,
                    outcome,
                    job_id,
                    gate: Some(gate),
                    slotted,
                });
                self.uncommitted = if slotted {
                    "running_slotted".into()
                } else {
                    "running_overflow".into()
                };
                self.fg_phase = "bg_uncommitted".into();
                self.total_started += 1;
            },
            StartAlwaysAsync => {
                self.fg_drop_safe = true;
                self.start_dispatch("always_async");
                let active = self.active_dispatch.take().unwrap();
                let outcome = active
                    .outcome
                    .lock()
                    .unwrap()
                    .take()
                    .expect("expected Backgrounded outcome for AlwaysAsync");
                let (job_id, is_queued) = match &outcome {
                    ToolOutcome::Backgrounded { job, .. } => (
                        job.id.0.clone(),
                        job.state == sawyer_runtime::protocol::JobState::Queued,
                    ),
                    other => panic!("expected Backgrounded, got {other:?}"),
                };
                let gate = if is_queued {
                    None
                } else {
                    Some(self.bg_spawn_gates.lock().unwrap().pop_front().unwrap())
                };
                self.pending_bg = Some(PendingBgCommit {
                    owner: active.owner,
                    dispatch: active.dispatch,
                    outcome,
                    job_id,
                    gate,
                    slotted: !is_queued,
                });
                self.uncommitted = if is_queued {
                    self.queued_kinds.push_back("uncommitted".into());
                    "queued".into()
                } else {
                    "running_slotted".into()
                };
                self.fg_phase = "bg_uncommitted".into();
                self.total_started += 1;
            },
            FinishUncommitted => {
                let pending = self.pending_bg.as_mut().unwrap();
                let gate = pending.gate.take().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                self.absorb_promoted_gates();
                self.uncommitted = "finished".into();
            },
            CommitBackgrounded => {
                let pending = self.pending_bg.take().unwrap();
                self.runtime
                    .transaction(|cp| cp.tool_result(&pending.dispatch, pending.outcome).map(|_| ()))
                    .unwrap();
                self.jobs.on_backgrounded_committed(&pending.job_id);
                self.settle_to_idle(pending.owner);
                for kind in &mut self.queued_kinds {
                    if kind == "uncommitted" {
                        *kind = "committed".into();
                    }
                }
                if let Some(gate) = pending.gate {
                    if pending.slotted {
                        self.slotted_gates.push_back(gate);
                    } else {
                        self.overflow_gates.push_back(gate);
                    }
                } else if self.uncommitted == "finished" {
                    self.committed_finished_ids.push_back(pending.job_id);
                }
                self.uncommitted = "none".into();
                self.fg_phase = "done_backgrounded".into();
            },
            RefuseCommit => {
                let pending = self.pending_bg.take().unwrap();
                // Drop owner without committing `ToolOutcome::Backgrounded` (simulates aborted run).
                // Then reconcile the aborted tool dispatch so future turns can start cleanly.
                drop(pending.owner);
                self.jobs.clear_deferred();
                self.runtime
                    .transaction(|cp| {
                        let open: Vec<_> =
                            cp.open_dispatches().map(|d| d.dispatch.clone()).collect();
                        for dispatch in open {
                            let value = json!({
                                "toolCallId": dispatch.grant.call.id.0,
                                "toolName": dispatch.grant.call.name,
                                "content": [{"type": "text", "text": "aborted"}],
                                "details": null,
                                "isError": true,
                                "timestamp": 123
                            });
                            cp.reconcile(
                                &dispatch,
                                ToolOutcome::Completed {
                                    value,
                                    error: true,
                                    terminate: false,
                                },
                            )?;
                        }
                        Ok(())
                    })
                    .unwrap();
                let owner = self.runtime.claim().unwrap();
                self.settle_to_idle(owner);
                for kind in &mut self.queued_kinds {
                    if kind == "uncommitted" {
                        *kind = "orphan".into();
                    }
                }
                if let Some(gate) = pending.gate {
                    if pending.slotted {
                        self.orphan_slotted_gates.push_back(gate);
                    } else {
                        self.orphan_overflow_gates.push_back(gate);
                    }
                } else if self.uncommitted == "finished" {
                    self.orphan_finished_ids.push_back(pending.job_id);
                }
                self.uncommitted = "none".into();
                self.fg_phase = "done_refused".into();
            },
            AbortFgRun => {
                let aborted_before = self
                    .detached_signals
                    .iter()
                    .filter(|sig| sig.aborted())
                    .count();
                if let Some(active) = &self.active_dispatch {
                    active.signal.abort();
                }
                if self.fg_phase == "async_running" {
                    let _ = self.fg_gates.lock().unwrap().pop_front();
                    self.pump();
                    let outcome = self.finish_active_non_bg();
                    assert!(matches!(outcome, ToolOutcome::Completed { error: true, .. }));
                    self.fg_phase = "done_error".into();
                } else {
                    self.pump();
                }
                let aborted_after = self
                    .detached_signals
                    .iter()
                    .filter(|sig| sig.aborted())
                    .count();
                self.bg_cancelled_by_run_abort += aborted_after.saturating_sub(aborted_before);
            },
            FinishSlottedBg => {
                let gate = self.slotted_gates.pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                self.absorb_promoted_gates();
                self.committed_finished_ids.push_back(id);
            },
            FinishOverflowBg => {
                let gate = self.overflow_gates.pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                self.committed_finished_ids.push_back(id);
            },
            FinishOrphanSlotted => {
                let gate = self.orphan_slotted_gates.pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                self.absorb_promoted_gates();
                self.orphan_finished_ids.push_back(id);
            },
            FinishOrphanOverflow => {
                let gate = self.orphan_overflow_gates.pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                self.orphan_finished_ids.push_back(id);
            },
            ManageJobConsume => {
                let id = self.committed_finished_ids.pop_front().unwrap();
                let manage = self.jobs.manage_job_tool();
                let mut stream = manage.execute(
                    ToolInvocation {
                        call_id: "mj-read".into(),
                        job_id: None,
                        arguments: json!({"action": "output", "job_id": id}),
                    },
                    AbortSignal::new(),
                );
                let mut done = false;
                while let Some(ev) = self.pool.run_until(stream.next()) {
                    if let ToolEvent::Complete(ToolCompletion::Known { error: false, .. }) = ev {
                        done = true;
                    }
                }
                assert!(done, "manage_job output read must succeed");
                self.bg_consumed += 1;
            },
            ManageJobCancel => {
                let gate = self.slotted_gates.pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                let manage = self.jobs.manage_job_tool();
                let mut stream = manage.execute(
                    ToolInvocation {
                        call_id: "mj-cancel".into(),
                        job_id: None,
                        arguments: json!({"action": "cancel", "job_id": id}),
                    },
                    AbortSignal::new(),
                );
                while self.pool.run_until(stream.next()).is_some() {}
                self.pump();
                self.absorb_promoted_gates();
                self.bg_consumed += 1;
            },
            HostCancel => {
                let gate = self.slotted_gates.pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                self.jobs.cancel(&id).unwrap();
                self.pump();
                self.absorb_promoted_gates();
                self.committed_finished_ids.push_back(id);
            },
            DeliverJobs => {
                let orphans = self.orphan_finished_ids.len();
                let _report = self.jobs.deliver_pending(true).unwrap();
                self.committed_finished_ids.clear();
                self.orphan_finished_ids.clear();
                self.bg_discarded += orphans;
                self.pump();
            },
            DeliverJobsFails => {
                self.store_fail_next.store(true, Ordering::SeqCst);
                let err = self.jobs.deliver_pending(true);
                assert!(err.is_err(), "DeliverJobsFails must fail the transaction");
                // Reopen the runtime from the last committed checkpoint and rebind the supervisor.
                let last_cp = self.store_last.lock().unwrap().clone();
                let store = FaultyStore {
                    last: Arc::clone(&self.store_last),
                    fail_next: Arc::clone(&self.store_fail_next),
                };
                let reopened = Runtime::open(last_cp, Box::new(store)).unwrap();
                let continuations = reopened.continuations();
                self.jobs.bind(reopened.clone(), continuations);
                self.runtime = reopened;
            },
            ResetFg => {
                while let Some(gate) = self.fg_gates.lock().unwrap().pop_front() {
                    let _ = gate.finish.send(());
                }
                while let Some(tx) = self.delays.lock().unwrap().pop_front() {
                    let _ = tx.send(());
                }
                if self.fg_phase == "done_uncertain" {
                    self.runtime
                        .transaction(|cp| {
                            let open: Vec<_> =
                                cp.open_dispatches().map(|d| d.dispatch.clone()).collect();
                            for dispatch in open {
                                let value = json!({
                                    "toolCallId": dispatch.grant.call.id.0,
                                    "toolName": dispatch.grant.call.name,
                                    "content": [{"type": "text", "text": "reconciled"}],
                                    "details": null,
                                    "isError": true,
                                    "timestamp": 123
                                });
                                cp.reconcile(
                                    &dispatch,
                                    ToolOutcome::Completed {
                                        value,
                                        error: true,
                                        terminate: false,
                                    },
                                )?;
                            }
                            Ok(())
                        })
                        .unwrap();
                    let owner = self.runtime.claim().unwrap();
                    self.settle_to_idle(owner);
                }
                self.pump();
                assert!(self.active_dispatch.is_none());
                assert!(self.pending_bg.is_none());
                self.fg_phase = "idle".into();
                self.fg_drop_safe = true;
            }
        })
    }
}

#[quint_run(
    spec = "../../specs/host/async_dispatch.qnt",
    main = "async_dispatch_fixed",
    max_samples = 128,
    max_steps = 25
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_host_async_dispatch() -> impl Driver {
    DispatchDriver::default()
}
