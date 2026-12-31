//! Model-based conformance traces connecting `specs/host/async_dispatch.qnt`
//! to the real `Controller`, `JobSupervisor`, and built-in `manage_job` tool.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::{
    channel::oneshot,
    executor::LocalPool,
    future::BoxFuture,
    stream::{self, BoxStream},
    task::LocalSpawnExt,
    FutureExt, StreamExt,
};
use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{is_job_observation, AdmittedControl, ControlKind, EffectClass, Id, Limits},
    store::{MemoryStore, Runtime},
};
use sawyer_runtime_host::{
    controller::{
        AuthorizationConfiguration, AuthorizationDecision, AuthorizationRequest, Authorizer,
        Configuration, ContextConfiguration, Controller, Delay, FailureKind, JobLimits,
        JobSupervisor, ModelConfiguration, Spawner, SummaryPrompts, ToolConfiguration, ToolList,
        ToolLists, ToolRegistration, TruncatedCalls,
    },
    AgentEvent,
};
use sawyer_runtime_interfaces::{
    AbortSignal, ApiProvider, SimpleStreamOptions, StreamOptions, Tool, ToolBehavior,
    ToolCompletion, ToolDefinition, ToolEvent, ToolEventStream, ToolExecutionMode, ToolInvocation,
    ToolOutput,
};
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    Context, Model, ModelCost, StopReason, ToolCall,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct DispatchView {
    fg_phase: String,
    fg_drop_safe: bool,
    bg_running: usize,
    bg_queued: usize,
    bg_finished: usize,
    bg_delivered: usize,
    bg_consumed: usize,
    bg_cancelled_by_run_abort: usize,
    total_started: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Projection {
    #[serde(rename = "async_dispatch_fixed::async_dispatch_protocol::k")]
    k: DispatchView,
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

#[derive(Default)]
struct ScriptedProvider {
    replies: Mutex<VecDeque<AssistantMessage>>,
}

impl ScriptedProvider {
    fn push(&self, message: AssistantMessage) {
        self.replies.lock().unwrap().push_back(message);
    }
}

impl ApiProvider for ScriptedProvider {
    fn api(&self) -> &str {
        "fixture"
    }

    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        panic!("simple only")
    }

    fn stream_simple(
        &self,
        _: &Model,
        _: &Context,
        _: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        let message = self
            .replies
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| assistant_text("done"));
        let event = AssistantMessageEvent::Done {
            reason: message.stop_reason,
            message,
        };
        AssistantMessageEventStream::new(stream::iter([event]))
    }
}

struct AllowPolicy;

impl Authorizer for AllowPolicy {
    fn decide<'a>(
        &'a self,
        request: AuthorizationRequest<'a>,
    ) -> BoxFuture<'a, AuthorizationDecision> {
        let effect = if request.identity.call.name == "sync_unsafe" {
            EffectClass::NonIdempotent
        } else {
            EffectClass::ReadOnly
        };
        async move {
            AuthorizationDecision::Allow {
                effect,
                parallel: true,
                host: Value::Null,
            }
        }
        .boxed()
    }
}

fn assistant_tool(call_id: &str, name: &str) -> AssistantMessage {
    AssistantMessage {
        content: vec![AssistantContent::ToolCall(ToolCall {
            id: call_id.into(),
            name: name.into(),
            arguments: json!({}),
            thought_signature: None,
        })],
        api: "fixture".into(),
        provider: "fixture".into(),
        model: "fixture".into(),
        stop_reason: StopReason::ToolUse,
        ..Default::default()
    }
}

fn assistant_text(text: &str) -> AssistantMessage {
    AssistantMessage {
        content: vec![AssistantContent::Text(
            sawyer_runtime_messages::TextContent {
                text: text.into(),
                text_signature: None,
            },
        )],
        api: "fixture".into(),
        provider: "fixture".into(),
        model: "fixture".into(),
        stop_reason: StopReason::Stop,
        ..Default::default()
    }
}

fn test_model() -> Model {
    Model {
        id: "fixture".into(),
        name: "fixture".into(),
        api: "fixture".into(),
        provider: "fixture".into(),
        base_url: "http://fixture".into(),
        reasoning: false,
        thinking_level_map: None,
        input: vec![],
        cost: ModelCost::default(),
        context_window: 8192,
        max_tokens: 1024,
        headers: None,
        compat: None,
    }
}

struct ActiveRun {
    events: Arc<Mutex<VecDeque<Option<AgentEvent>>>>,
    signal: AbortSignal,
    call_id: String,
}

struct DispatchDriver {
    pool: LocalPool,
    pending_spawns: Arc<Mutex<VecDeque<BoxFuture<'static, ()>>>>,
    runtime: Runtime,
    jobs: JobSupervisor,
    delays: Arc<Mutex<VecDeque<oneshot::Sender<()>>>>,
    fg_gates: Arc<Mutex<VecDeque<Gate>>>,
    bg_gates: Arc<Mutex<VecDeque<Gate>>>,
    detached_signals: Vec<AbortSignal>,
    finished_ids: VecDeque<String>,
    active_run: Option<ActiveRun>,
    fg_phase: String,
    fg_drop_safe: bool,
    bg_consumed: usize,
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
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        let continuations = runtime.continuations();
        let jobs = JobSupervisor::new(
            runtime.clone(),
            continuations,
            spawner,
            Arc::clone(&delay),
            JobLimits {
                max_running: 1,
                max_queued: 2,
                max_retained: 16,
                group_join_timeout: Duration::ZERO,
                expose_manage_job: true,
            },
        );
        let fg_gates: Arc<Mutex<VecDeque<Gate>>> = Default::default();
        let bg_gates: Arc<Mutex<VecDeque<Gate>>> = Default::default();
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
            gates: Arc::clone(&bg_gates),
        });
        Self {
            pool,
            pending_spawns,
            runtime,
            jobs,
            delays,
            fg_gates,
            bg_gates,
            detached_signals: Vec::new(),
            finished_ids: VecDeque::new(),
            active_run: None,
            fg_phase: "idle".into(),
            fg_drop_safe: true,
            bg_consumed: 0,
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

    fn start_tool_run(&mut self, tool_name: &'static str) {
        self.next_call += 1;
        let call_id = format!("tc-{}", self.next_call);
        let provider = Arc::new(ScriptedProvider::default());
        provider.push(assistant_tool(&call_id, tool_name));
        provider.push(assistant_text("ok"));
        let first = ToolList {
            label: None,
            tools: vec![
                ToolRegistration::new(self.sync_safe.clone()),
                ToolRegistration::new(self.sync_unsafe.clone()),
                ToolRegistration::new(self.async_tool.clone()),
                ToolRegistration::new(self.always_async.clone()),
            ],
            withheld: Vec::new(),
            system: None,
        };
        let lists = ToolLists::new("initial", first).unwrap();
        let signal = AbortSignal::new();
        let config = Configuration {
            model: ModelConfiguration {
                provider,
                model: test_model(),
                system: Arc::from("system"),
                options: SimpleStreamOptions::default(),
                truncated_calls: TruncatedCalls::Allow,
                classify_failure: |_| FailureKind {
                    transient: false,
                    overflow: false,
                },
            },
            tools: ToolConfiguration {
                lists,
                mode: ToolExecutionMode::Parallel,
                signal: signal.clone(),
                job_timeout: Some(Duration::from_secs(10)),
                sync_grace: Duration::from_secs(3),
                jobs: Some(self.jobs.clone()),
            },
            authorization: AuthorizationConfiguration {
                authorizer: Arc::new(AllowPolicy),
                verify: Arc::new(|_| true),
            },
            context: ContextConfiguration {
                settings: None,
                options: StreamOptions::default(),
                reasoning: None,
                prompts: Arc::new(SummaryPrompts {
                    system: Arc::from(""),
                    summarize: Arc::from(""),
                    update: Arc::from(""),
                    retry: Arc::from(""),
                    omitted: Arc::from(""),
                    summary_prefix: Arc::from(""),
                    summary_suffix: Arc::from(""),
                }),
                extract_file_operations: |_, _| {},
            },
            skills: None,
            clock: Arc::new(|| 1_700_000_000_000),
            delay: self.delay_fn(),
        };
        let controller = Controller::new(config).unwrap();
        let seq = self.next_call;
        let msg = sawyer_runtime_host::codec::encode(
            Id(format!("msg-{seq}")),
            &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
                content: sawyer_runtime_messages::UserContent::Text(format!("turn-{seq}")),
                timestamp: 123,
            }),
        )
        .unwrap();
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
        if seq > 1 {
            assert!(owner.start_successor().unwrap());
        }
        let events: Arc<Mutex<VecDeque<Option<AgentEvent>>>> = Default::default();
        let sink = Arc::clone(&events);
        let mut stream: BoxStream<'static, AgentEvent> = Box::pin(controller.run_owned(owner));
        self.pending_spawns.lock().unwrap().push_back(
            async move {
                while let Some(ev) = stream.next().await {
                    sink.lock().unwrap().push_back(Some(ev));
                }
                sink.lock().unwrap().push_back(None);
            }
            .boxed(),
        );
        self.active_run = Some(ActiveRun {
            events,
            signal,
            call_id,
        });
        self.pump();
    }

    fn pump(&mut self) {
        for _ in 0..8 {
            self.drain_spawns();
            self.pool.run_until_stalled();
            let mut progressed = false;
            if let Some(active) = self.active_run.take() {
                let mut finished = false;
                while let Some(ev) = active.events.lock().unwrap().pop_front() {
                    progressed = true;
                    match ev {
                        Some(AgentEvent::ToolExecutionEnd {
                            tool_call_id,
                            is_error,
                            result,
                            ..
                        }) if tool_call_id == active.call_id => {
                            if result.details.get("kind").and_then(Value::as_str)
                                == Some("background_job")
                            {
                                self.fg_phase = "done_backgrounded".into();
                            } else if is_error {
                                self.fg_phase = "done_error".into();
                            } else {
                                self.fg_phase = "done_ok".into();
                            }
                        }
                        Some(AgentEvent::ToolRecoveryRequired { tool_call_id, .. })
                            if tool_call_id == active.call_id =>
                        {
                            self.fg_phase = "done_uncertain".into();
                        }
                        Some(AgentEvent::RunError { error }) => {
                            panic!("unexpected RunError in quint_async_dispatch: {error}");
                        }
                        Some(_) => {}
                        None => {
                            finished = true;
                            break;
                        }
                    }
                }
                if !finished {
                    self.active_run = Some(active);
                }
            }
            if !progressed && self.pending_spawns.lock().unwrap().is_empty() {
                break;
            }
        }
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
        let snapshots = driver.jobs.running_snapshots();
        let bg_running = snapshots.iter().filter(|s| s.status == "running").count();
        let bg_queued = snapshots.iter().filter(|s| s.status == "queued").count();
        let cp = driver.runtime.snapshot_shared().unwrap();
        let bg_delivered = cp.controls.iter().filter(|c| is_job_observation(c)).count();
        let bg_finished = driver.finished_ids.len();
        Ok(Self {
            k: DispatchView {
                fg_phase: driver.fg_phase.clone(),
                fg_drop_safe: driver.fg_drop_safe,
                bg_running,
                bg_queued,
                bg_finished,
                bg_delivered,
                bg_consumed: driver.bg_consumed,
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
                self.start_tool_run(if drop_safe { "sync_safe" } else { "sync_unsafe" });
                assert!(!self.fg_gates.lock().unwrap().is_empty());
            },
            FinishSyncFg => {
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                assert_eq!(self.fg_phase, "done_ok");
            },
            TimeoutSync => {
                self.fire_next_delay();
                self.fg_phase = "sync_grace".into();
            },
            FinishSyncGrace => {
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                assert_eq!(self.fg_phase, "done_ok");
            },
            ExpireSyncGrace => {
                self.fire_next_delay();
                if let Some(gate) = self.fg_gates.lock().unwrap().pop_front() {
                    let _ = gate.finish.send(());
                }
                self.pump();
                if self.fg_drop_safe {
                    assert_eq!(self.fg_phase, "done_error");
                } else {
                    assert_eq!(self.fg_phase, "done_uncertain");
                }
            },
            StartAsyncFg => {
                self.fg_drop_safe = true;
                self.fg_phase = "async_running".into();
                self.start_tool_run("async_tool");
                assert!(!self.fg_gates.lock().unwrap().is_empty());
            },
            FinishAsyncFg => {
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                assert_eq!(self.fg_phase, "done_ok");
            },
            DetachAsyncFg => {
                self.fire_next_delay();
                let gate = self.fg_gates.lock().unwrap().pop_front().unwrap();
                self.detached_signals.push(gate.signal.clone());
                self.bg_gates.lock().unwrap().push_back(gate);
                self.total_started += 1;
                assert_eq!(self.fg_phase, "done_backgrounded");
            },
            StartAlwaysAsync => {
                self.fg_drop_safe = true;
                self.start_tool_run("always_async");
                self.total_started += 1;
                assert_eq!(self.fg_phase, "done_backgrounded");
            },
            AbortFgRun => {
                let aborted_before = self
                    .detached_signals
                    .iter()
                    .filter(|sig| sig.aborted())
                    .count();
                if let Some(active) = &self.active_run {
                    active.signal.abort();
                }
                if self.fg_phase == "async_running" {
                    let _ = self.fg_gates.lock().unwrap().pop_front();
                }
                self.pump();
                let aborted_after = self
                    .detached_signals
                    .iter()
                    .filter(|sig| sig.aborted())
                    .count();
                self.bg_cancelled_by_run_abort += aborted_after.saturating_sub(aborted_before);
            },
            FinishBgJob => {
                let gate = self.bg_gates.lock().unwrap().pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                let _ = gate.finish.send(());
                self.pump();
                self.finished_ids.push_back(id);
            },
            ManageJobConsume => {
                let id = self.finished_ids.pop_front().unwrap();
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
                let gate = self.bg_gates.lock().unwrap().pop_front().unwrap();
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
                self.bg_consumed += 1;
            },
            HostCancel => {
                let gate = self.bg_gates.lock().unwrap().pop_front().unwrap();
                let id = gate.job_id.clone().unwrap();
                self.jobs.cancel(&id).unwrap();
                self.pump();
                self.finished_ids.push_back(id);
            },
            DeliverJobs => {
                let _report = self.jobs.deliver_pending(true).unwrap();
                self.finished_ids.clear();
                self.pump();
            },
            ResetFg => {
                // Drain any remaining foreground gates/delays so the finished run drops its owner.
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
                                    sawyer_runtime::protocol::ToolOutcome::Completed {
                                        value,
                                        error: true,
                                        terminate: false,
                                    },
                                )?;
                            }
                            Ok(())
                        })
                        .unwrap();
                }
                self.pump();
                let cp_phase = self.runtime.snapshot_shared().unwrap().phase.clone();
                assert!(
                    self.active_run.is_none(),
                    "active run should have released owner before ResetFg (phase={}, cp_phase={cp_phase:?})",
                    self.fg_phase
                );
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
