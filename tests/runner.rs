#![allow(clippy::unwrap_used, clippy::expect_used)]
use futures::{
    future::BoxFuture,
    stream::{self, BoxStream},
    StreamExt,
};
use sawyer_runtime::{checkpoint::*, protocol::*, runner::*, store::*};
use serde_json::json;
use std::sync::{Arc, Mutex};

#[derive(Default)]
struct TextProgress(String);
impl ModelProgress<String> for TextProgress {
    fn observe(&mut self, event: &String) {
        self.0.push_str(event);
    }
    fn interrupted(self) -> InterruptedOutput {
        InterruptedOutput {
            output_started: !self.0.is_empty(),
            partial: (!self.0.is_empty()).then(|| Message {
                id: Id("partial".into()),
                role: Role::Assistant,
                content: vec![Content::Text(self.0)],
                metadata: Default::default(),
            }),
            reset_supported: false,
        }
    }
}

struct Script {
    runtime: Runtime,
    executed: Mutex<Vec<String>>,
    steer_on_authorize: bool,
}
impl Host for Script {
    type Event = String;
    type Progress = TextProgress;
    fn model_progress(&self, _: &OperationId) -> Self::Progress {
        TextProgress::default()
    }
    type Operation = BoxStream<'static, Frame<String>>;
    type Delay = BoxFuture<'static, ()>;
    fn delay(&self, _: u64) -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }
    fn perform(
        &self,
        effect: Effect,
        snapshot: Arc<Checkpoint>,
    ) -> BoxStream<'static, Frame<String>> {
        let completion = match effect {
            Effect::Model { round, .. } => {
                let content = if round == 1 {
                    vec![Content::ToolCall(Call {
                        id: Id("write".into()),
                        name: "write".into(),
                        arguments: Arguments::Complete(json!({})),
                        metadata: Default::default(),
                    })]
                } else {
                    assert!(snapshot.messages.iter().any(|m| m.role == Role::Tool));
                    vec![Content::Text("done".into())]
                };
                Completion::Model(Ok(ModelResult {
                    message: Message {
                        id: Id(format!("a{round}")),
                        role: Role::Assistant,
                        content,
                        metadata: Default::default(),
                    },
                    truncated: false,
                    usage: json!({}),
                }))
            }
            Effect::Authorize {
                run,
                round,
                epoch,
                scope,
                call,
                operation,
                policy_revision,
            } => {
                if self.steer_on_authorize {
                    self.runtime
                        .admit(AdmittedControl {
                            id: Id("steer".into()),
                            lane: Id("lane".into()),
                            principal: "operator".into(),
                            scope: scope.clone(),
                            kind: ControlKind::Steer(
                                Message {
                                    id: Id("s".into()),
                                    role: Role::User,
                                    content: vec![Content::Text("change".into())],
                                    metadata: Default::default(),
                                }
                                .into(),
                            ),
                        })
                        .unwrap();
                }
                Completion::Authorization(Authorization::Granted(Box::new(Grant {
                    host: Default::default(),
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    authorization: operation,
                    policy_revision,
                    effect: EffectClass::NonIdempotent,
                    parallel: false,
                })))
            }
            Effect::Execute(grant) => {
                self.executed.lock().unwrap().push(grant.grant.call.id.0);
                Completion::Tool(ToolOutcome::Completed {
                    value: json!("ok"),
                    error: false,
                    terminate: false,
                })
            }
            _ => panic!(),
        };
        Box::pin(stream::iter([
            Frame::Output("delta".into()),
            Frame::complete(completion),
        ]))
    }
}

#[test]
fn shared_runner_drives_model_authorization_tool_and_completion() {
    for steer in [false, true] {
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(MemoryStore),
        )
        .unwrap();
        let host = Arc::new(Script {
            runtime: runtime.clone(),
            executed: Mutex::new(vec![]),
            steer_on_authorize: steer,
        });
        let events =
            futures::executor::block_on(run(runtime.clone(), host.clone()).collect::<Vec<_>>());
        assert!(
            matches!(events.last(), Some(Output::Finished(Terminal::Completed))),
            "{events:?}"
        );
        assert_eq!(host.executed.lock().unwrap().len(), usize::from(!steer));
        assert_eq!(runtime.snapshot().unwrap().rounds, 2);
    }
}

#[test]
fn paused_lane_has_an_entry_boundary_before_waiting() {
    use futures::FutureExt;
    let mut checkpoint =
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    checkpoint.paused = true;
    let runtime = Runtime::open(checkpoint, Box::new(MemoryStore)).unwrap();
    let host = Arc::new(Script {
        runtime: runtime.clone(),
        executed: Mutex::new(vec![]),
        steer_on_authorize: false,
    });
    let mut stream = Box::pin(run(runtime.clone(), host));
    assert!(
        stream.next().now_or_never().is_some(),
        "host must reconcile committed presentation before a recovered lane waits"
    );
    assert!(stream.next().now_or_never().is_none());
    assert_eq!(runtime.snapshot().unwrap().next_operation, 0);
}

#[test]
fn retry_before_streaming_retains_its_committed_error_text() {
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    runtime
        .transaction(|s| {
            s.model_failure(
                &operation,
                ModelFailure {
                    message: "503 before first token".into(),
                    transient: true,
                    output_started: false,
                    partial: None,
                    reset_supported: false,
                    retry_after_ms: 0,
                },
            )
        })
        .unwrap();
    let checkpoint = runtime.snapshot().unwrap();
    assert!(checkpoint.interrupted.is_empty());
    let event = serde_json::to_value(&checkpoint.events.last().unwrap().kind).unwrap();
    assert_eq!(
        event["ModelRetry"]["message"],
        json!("503 before first token")
    );
}

#[test]
fn entry_boundary_is_once_and_absent_on_a_failed_claim() {
    let mut checkpoint =
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    checkpoint.phase = Phase::Terminal(Terminal::Completed);
    let runtime = Runtime::open(checkpoint, Box::new(MemoryStore)).unwrap();
    let host = Arc::new(Script {
        runtime: runtime.clone(),
        executed: Mutex::new(vec![]),
        steer_on_authorize: false,
    });
    let events =
        futures::executor::block_on(run(runtime.clone(), host.clone()).collect::<Vec<_>>());
    assert!(matches!(
        events.as_slice(),
        [
            Output::Started {
                owner_generation: 1,
                run: 1
            },
            Output::NoWork(SuccessorBlock::NoPendingMessage)
        ]
    ));
    let owner = runtime.claim().unwrap();
    let events = futures::executor::block_on(run(runtime.clone(), host).collect::<Vec<_>>());
    assert!(matches!(events.as_slice(), [Output::Error(Error::Busy)]));
    drop(owner);
    struct FailClaim;
    impl Store for FailClaim {
        fn durability(&self) -> Durability {
            Durability::RestartSafe
        }
        fn commit(&mut self, s: &Checkpoint) -> Result<(), Error> {
            if s.owner_active {
                Err(Error::Storage("claim answer lost".into()))
            } else {
                Ok(())
            }
        }
    }
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(FailClaim),
    )
    .unwrap();
    let host = Arc::new(Script {
        runtime: runtime.clone(),
        executed: Mutex::new(vec![]),
        steer_on_authorize: false,
    });
    let events = futures::executor::block_on(run(runtime, host).collect::<Vec<_>>());
    assert!(matches!(
        events.as_slice(),
        [Output::Error(Error::Storage(_))]
    ));
}

#[test]
fn dropping_runner_after_dispatch_fences_uncertain_side_effects() {
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let host = Arc::new(Script {
        runtime: runtime.clone(),
        executed: Mutex::new(vec![]),
        steer_on_authorize: false,
    });
    futures::executor::block_on(async {
        let mut stream = Box::pin(run(runtime.clone(), host));
        while let Some(event) = stream.next().await {
            if matches!(
                event,
                Output::Runtime(Event {
                    kind: EventKind::ToolIntent { .. },
                    ..
                })
            ) {
                break;
            }
        }
        drop(stream);
    });
    let s = runtime.snapshot().unwrap();
    assert!(matches!(s.tools[0].state, ToolState::Uncertain { .. }));
    assert_eq!(runtime.claim().unwrap().advance().unwrap(), Effect::Wait);
}

struct PartialScript {
    runtime: Runtime,
    calls: Mutex<Vec<&'static str>>,
}
impl Host for PartialScript {
    type Event = String;
    type Progress = TextProgress;
    fn model_progress(&self, _: &OperationId) -> Self::Progress {
        TextProgress::default()
    }
    type Operation = BoxStream<'static, Frame<String>>;
    type Delay = BoxFuture<'static, ()>;
    fn delay(&self, _: u64) -> Self::Delay {
        Box::pin(async {})
    }
    fn perform(&self, effect: Effect, snapshot: Arc<Checkpoint>) -> Self::Operation {
        let completion = match effect {
            Effect::Model { .. } if snapshot.interrupted.is_empty() => {
                assert!(Arc::ptr_eq(
                    &snapshot,
                    &self.runtime.snapshot_shared().unwrap()
                ));
                self.calls.lock().unwrap().push("partial model");
                let partial = Message {
                    id: Id("partial".into()),
                    role: Role::Assistant,
                    content: vec![Content::Text("already visible".into())],
                    metadata: Default::default(),
                };
                self.runtime
                    .admit(AdmittedControl {
                        id: Id("steer".into()),
                        lane: snapshot.lane.clone(),
                        scope: snapshot.scope.clone(),
                        principal: "operator".into(),
                        kind: ControlKind::Steer(
                            Message {
                                id: Id("redirect".into()),
                                role: Role::User,
                                content: vec![Content::Text("redirect".into())],
                                metadata: Default::default(),
                            }
                            .into(),
                        ),
                    })
                    .unwrap();
                Completion::Model(Err(ModelFailure {
                    message: "stream failed".into(),
                    transient: false,
                    output_started: true,
                    partial: Some(partial),
                    reset_supported: false,
                    retry_after_ms: 0,
                }))
            }
            Effect::ResolveStream {
                resolution: StreamResolution::Keep,
                partial: Some(partial),
                ..
            } => {
                assert_eq!(
                    partial.content,
                    vec![Content::Text("already visible".into())]
                );
                self.calls.lock().unwrap().push("preserve output");
                Completion::StreamResolved
            }
            Effect::Model { .. } => {
                assert_eq!(snapshot.interrupted.len(), 1);
                assert!(snapshot
                    .messages
                    .iter()
                    .any(|m| m.id == Id("redirect".into())));
                self.calls.lock().unwrap().push("redirected model");
                Completion::Model(Ok(ModelResult {
                    message: Message {
                        id: Id("done".into()),
                        role: Role::Assistant,
                        content: vec![Content::Text("done".into())],
                        metadata: Default::default(),
                    },
                    truncated: false,
                    usage: json!({}),
                }))
            }
            _ => panic!("unexpected effect {effect:?}"),
        };
        Box::pin(stream::iter([Frame::complete(completion)]))
    }
}
#[test]
fn runner_resolves_partial_output_before_redirected_model() {
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let host = Arc::new(PartialScript {
        runtime: runtime.clone(),
        calls: Mutex::new(vec![]),
    });
    let events = futures::executor::block_on(run(runtime, host.clone()).collect::<Vec<_>>());
    assert!(
        matches!(events.last(), Some(Output::Finished(Terminal::Completed))),
        "{events:?}"
    );
    assert_eq!(
        *host.calls.lock().unwrap(),
        vec!["partial model", "preserve output", "redirected model"]
    );
}

struct HangingModel;
impl Host for HangingModel {
    type Event = String;
    type Progress = TextProgress;
    fn model_progress(&self, _: &OperationId) -> Self::Progress {
        TextProgress::default()
    }
    type Operation = BoxStream<'static, Frame<String>>;
    type Delay = BoxFuture<'static, ()>;
    fn delay(&self, _: u64) -> Self::Delay {
        Box::pin(async {})
    }
    fn perform(&self, effect: Effect, _: Arc<Checkpoint>) -> Self::Operation {
        assert!(matches!(
            effect,
            Effect::Model { .. } | Effect::PrepareContext(_)
        ));
        Box::pin(stream::pending())
    }
}

#[test]
fn preparation_finishes_on_cancel_but_keeps_steering_pending() {
    use futures::Stream;
    use std::task::{Context, Poll};
    let mut initial = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    initial.configure_context(vec![], 1).unwrap();
    let runtime = Runtime::open(initial, Box::new(MemoryStore)).unwrap();
    let mut output = Box::pin(run(runtime.clone(), Arc::new(HangingModel)));
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    while matches!(output.as_mut().poll_next(&mut cx), Poll::Ready(Some(_))) {}
    let request = runtime.snapshot().unwrap().context.unwrap().active.unwrap();
    for (id, kind) in [
        (
            "steer",
            ControlKind::Steer(
                Message {
                    id: Id("steer".into()),
                    role: Role::User,
                    content: vec![Content::Text("redirect".into())],
                    metadata: Default::default(),
                }
                .into(),
            ),
        ),
        ("pause", ControlKind::Pause),
    ] {
        runtime
            .admit(AdmittedControl {
                id: Id(id.into()),
                lane: Id("lane".into()),
                scope: "scope".into(),
                principal: "operator".into(),
                kind,
            })
            .unwrap();
        while matches!(output.as_mut().poll_next(&mut cx), Poll::Ready(Some(_))) {}
        assert_eq!(
            runtime.snapshot().unwrap().context.unwrap().active,
            Some(request.clone())
        );
    }
    runtime
        .admit(AdmittedControl {
            id: Id("cancel".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
    let mut closed = false;
    for _ in 0..16 {
        if matches!(
            output.as_mut().poll_next(&mut cx),
            Poll::Ready(Some(Output::Finished(Terminal::Cancelled)))
        ) {
            closed = true;
            break;
        }
    }
    assert!(closed, "hung compaction must not keep Cancel waiting");
    let s = runtime.snapshot().unwrap();
    let steer = s.controls.iter().find(|c| c.id.0 == "steer").unwrap();
    assert!(!steer.applied);
    assert_eq!(steer.run, s.run + 1);
    assert!(s.context.unwrap().active.is_none());
}
#[test]
fn cancel_does_not_wait_for_a_hung_provider() {
    use futures::Stream;
    use std::{
        pin::Pin,
        task::{Context, Poll},
    };
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let mut output = Box::pin(run(runtime.clone(), Arc::new(HangingModel)));
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    while matches!(
        Pin::as_mut(&mut output).poll_next(&mut cx),
        Poll::Ready(Some(_))
    ) {}
    assert!(matches!(
        runtime.snapshot().unwrap().phase,
        Phase::Model { .. }
    ));
    runtime
        .admit(AdmittedControl {
            id: Id("cancel".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
    let mut cancelled = false;
    for _ in 0..16 {
        if matches!(
            output.as_mut().poll_next(&mut cx),
            Poll::Ready(Some(Output::Finished(Terminal::Cancelled)))
        ) {
            cancelled = true;
            break;
        }
    }
    assert!(
        cancelled,
        "a hung model must not hold cancellation indefinitely"
    );
}

struct Interruptible {
    dropped: Arc<Mutex<usize>>,
    calls: Arc<Mutex<usize>>,
    partial: bool,
    retry: bool,
}
struct Dropped(Arc<Mutex<usize>>);
impl Drop for Dropped {
    fn drop(&mut self) {
        *self.0.lock().unwrap() += 1;
    }
}
impl Host for Interruptible {
    type Event = String;
    type Progress = TextProgress;
    type Operation = BoxStream<'static, Frame<String>>;
    type Delay = BoxFuture<'static, ()>;
    fn model_progress(&self, _: &OperationId) -> Self::Progress {
        TextProgress::default()
    }
    fn delay(&self, _: u64) -> Self::Delay {
        Box::pin(futures::future::pending())
    }
    fn perform(&self, effect: Effect, _: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            Effect::Model { .. } => {
                *self.calls.lock().unwrap() += 1;
                let dropped = self.dropped.clone();
                let partial = self.partial;
                let retry = self.retry;
                Box::pin(async_stream::stream! {
                    let _guard = Dropped(dropped);
                    if retry {
                        yield Frame::complete(Completion::Model(Err(ModelFailure {
                            message: "retry".into(), transient: true, output_started: false,
                            partial: None, reset_supported: false, retry_after_ms: 1000,
                        })));
                    } else {
                        if partial {
                            yield Frame::Output("first".into());
                            yield Frame::Output(" second".into());
                        }
                        futures::future::pending::<()>().await;
                    }
                })
            }
            Effect::ResolveStream {
                resolution: StreamResolution::Keep,
                partial: Some(partial),
                ..
            } => {
                assert_eq!(
                    *self.dropped.lock().unwrap(),
                    1,
                    "provider must be dropped before preservation"
                );
                assert_eq!(partial.content, vec![Content::Text("first second".into())]);
                Box::pin(stream::iter([Frame::complete(Completion::StreamResolved)]))
            }
            effect => panic!("unexpected effect {effect:?}"),
        }
    }
}
#[test]
fn cancel_preserves_observed_partial_and_cancels_retry_backoff() {
    use futures::Stream;
    use std::task::{Context, Poll};
    for retry in [false, true] {
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(MemoryStore),
        )
        .unwrap();
        let dropped = Arc::new(Mutex::new(0));
        let calls = Arc::new(Mutex::new(0));
        let host = Arc::new(Interruptible {
            dropped: dropped.clone(),
            calls: calls.clone(),
            partial: !retry,
            retry,
        });
        let mut output = Box::pin(run(runtime.clone(), host));
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut visible = String::new();
        while let Poll::Ready(Some(event)) = output.as_mut().poll_next(&mut cx) {
            if let Output::Host(text) = event {
                visible.push_str(&text);
            }
        }
        assert_eq!(visible, if retry { "" } else { "first second" });
        runtime
            .admit(AdmittedControl {
                id: Id("cancel".into()),
                lane: Id("lane".into()),
                scope: "scope".into(),
                principal: "operator".into(),
                kind: ControlKind::Cancel,
            })
            .unwrap();
        let mut finished = false;
        for _ in 0..32 {
            match output.as_mut().poll_next(&mut cx) {
                Poll::Ready(Some(Output::Finished(Terminal::Cancelled))) => {
                    finished = true;
                    break;
                }
                Poll::Ready(Some(Output::Error(e))) => panic!("{e}"),
                _ => {}
            }
        }
        assert!(
            finished,
            "cancel must finish without polling provider/backoff to completion"
        );
        assert_eq!(
            *calls.lock().unwrap(),
            1,
            "cancelled retry must not call the provider"
        );
        assert_eq!(*dropped.lock().unwrap(), 1);
        let s = runtime.snapshot().unwrap();
        assert_eq!(s.interrupted.len(), usize::from(!retry));
        assert!(s.tools.is_empty());
        assert_eq!(
            s.messages
                .iter()
                .filter(|m| sawyer_runtime::interrupted::is_interrupted(m))
                .count(),
            usize::from(!retry)
        );
        assert!(
            !s.events
                .iter()
                .any(|e| matches!(e.kind, EventKind::ModelResult { .. })),
            "preserved presentation is not a successful model result"
        );
        assert!(s.messages.iter().all(|m| m
            .content
            .iter()
            .all(|c| !matches!(c, Content::ToolCall(_) | Content::ToolResult { .. }))));
    }
}

#[test]
fn cancel_after_intent_before_poll_does_not_start_provider() {
    use futures::Stream;
    use std::task::{Context, Poll};
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let calls = Arc::new(Mutex::new(0));
    let host = Arc::new(Interruptible {
        dropped: Arc::new(Mutex::new(0)),
        calls: calls.clone(),
        partial: false,
        retry: false,
    });
    let mut output = Box::pin(run(runtime.clone(), host));
    let waker = futures::task::noop_waker();
    let mut cx = Context::from_waker(&waker);
    assert!(matches!(
        output.as_mut().poll_next(&mut cx),
        Poll::Ready(Some(Output::Started { .. }))
    ));
    assert!(matches!(
        output.as_mut().poll_next(&mut cx),
        Poll::Ready(Some(Output::Runtime(Event {
            kind: EventKind::ModelIntent { .. },
            ..
        })))
    ));
    runtime
        .admit(AdmittedControl {
            id: Id("cancel".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
    let mut finished = false;
    for _ in 0..32 {
        if matches!(
            output.as_mut().poll_next(&mut cx),
            Poll::Ready(Some(Output::Finished(Terminal::Cancelled)))
        ) {
            finished = true;
            break;
        }
    }
    assert!(finished);
    assert_eq!(
        *calls.lock().unwrap(),
        0,
        "the cancelled intent must not enter the provider"
    );
}

struct Controlled {
    model: Mutex<Option<futures::channel::oneshot::Receiver<ModelResult>>>,
    tool: Mutex<Option<futures::channel::oneshot::Receiver<ToolOutcome>>>,
    tool_dropped: Arc<Mutex<usize>>,
}
impl Host for Controlled {
    type Event = String;
    type Progress = TextProgress;
    type Operation = BoxStream<'static, Frame<String>>;
    type Delay = BoxFuture<'static, ()>;
    fn model_progress(&self, _: &OperationId) -> Self::Progress {
        TextProgress::default()
    }
    fn delay(&self, _: u64) -> Self::Delay {
        Box::pin(async {})
    }
    fn perform(&self, effect: Effect, _: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            Effect::Model { .. } => match self.model.lock().unwrap().take() {
                Some(receiver) => Box::pin(stream::once(async move {
                    Frame::complete(Completion::Model(Ok(receiver.await.unwrap())))
                })),
                None => Box::pin(stream::pending()),
            },
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => Box::pin(stream::iter([Frame::complete(Completion::Authorization(
                Authorization::Granted(Box::new(Grant {
                    host: Default::default(),
                    authorization: operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    effect: EffectClass::NonIdempotent,
                    parallel: false,
                })),
            ))])),
            Effect::Execute(_) => {
                let receiver = self.tool.lock().unwrap().take().unwrap();
                let dropped = self.tool_dropped.clone();
                Box::pin(
                    async_stream::stream! {let _guard=Dropped(dropped);yield Frame::complete(Completion::Tool(receiver.await.unwrap()));},
                )
            }
            effect => panic!("unexpected effect {effect:?}"),
        }
    }
}
fn drain_ready<S: futures::Stream + Unpin>(stream: &mut S) -> Vec<S::Item> {
    let waker = futures::task::noop_waker();
    let mut cx = std::task::Context::from_waker(&waker);
    let mut values = vec![];
    while let std::task::Poll::Ready(Some(value)) =
        std::pin::Pin::new(&mut *stream).poll_next(&mut cx)
    {
        values.push(value);
    }
    values
}
fn controlled_result(tool: bool) -> ModelResult {
    ModelResult {
        message: Message {
            id: Id("answer".into()),
            role: Role::Assistant,
            content: if tool {
                vec![Content::ToolCall(Call {
                    id: Id("call".into()),
                    name: "write".into(),
                    arguments: Arguments::Complete(json!({})),
                    metadata: Default::default(),
                })]
            } else {
                vec![Content::Text("done".into())]
            },
            metadata: Default::default(),
        },
        truncated: false,
        usage: json!({"tokens":3}),
    }
}
#[test]
fn steer_and_pause_do_not_abort_a_pending_model() {
    for pause in [false, true] {
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(MemoryStore),
        )
        .unwrap();
        let (sender, receiver) = futures::channel::oneshot::channel();
        let host = Arc::new(Controlled {
            model: Mutex::new(Some(receiver)),
            tool: Mutex::new(None),
            tool_dropped: Arc::new(Mutex::new(0)),
        });
        let mut output = Box::pin(run(runtime.clone(), host));
        drain_ready(&mut output);
        let phase = runtime.snapshot().unwrap().phase;
        runtime
            .admit(AdmittedControl {
                id: Id("control".into()),
                lane: Id("lane".into()),
                scope: "scope".into(),
                principal: "operator".into(),
                kind: if pause {
                    ControlKind::Pause
                } else {
                    ControlKind::Steer(
                        Message {
                            id: Id("steer".into()),
                            role: Role::User,
                            content: vec![],
                            metadata: Default::default(),
                        }
                        .into(),
                    )
                },
            })
            .unwrap();
        drain_ready(&mut output);
        assert_eq!(runtime.snapshot().unwrap().phase, phase);
        sender.send(controlled_result(false)).unwrap();
        drain_ready(&mut output);
        assert!(runtime
            .snapshot()
            .unwrap()
            .messages
            .iter()
            .any(|m| m.id.0 == "answer"));
    }
}
#[test]
fn cancel_waits_for_running_tool_and_preserves_its_known_result() {
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let (model, model_rx) = futures::channel::oneshot::channel();
    let (tool, tool_rx) = futures::channel::oneshot::channel();
    let dropped = Arc::new(Mutex::new(0));
    let host = Arc::new(Controlled {
        model: Mutex::new(Some(model_rx)),
        tool: Mutex::new(Some(tool_rx)),
        tool_dropped: dropped.clone(),
    });
    let mut output = Box::pin(run(runtime.clone(), host));
    drain_ready(&mut output);
    model.send(controlled_result(true)).unwrap();
    drain_ready(&mut output);
    assert!(matches!(
        runtime.snapshot().unwrap().tools[0].state,
        ToolState::Running(_)
    ));
    runtime
        .admit(AdmittedControl {
            id: Id("cancel".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
    assert!(!drain_ready(&mut output)
        .iter()
        .any(|e| matches!(e, Output::Finished(_))));
    assert_eq!(*dropped.lock().unwrap(), 0);
    tool.send(ToolOutcome::Completed {
        value: json!("wrote"),
        error: false,
        terminate: false,
    })
    .unwrap();
    assert!(drain_ready(&mut output)
        .iter()
        .any(|e| matches!(e, Output::Finished(Terminal::Cancelled))));
    let ended = runtime.snapshot().unwrap();
    assert!(ended.tools.is_empty());
    assert!(ended.messages.iter().any(|message| message.content.iter().any(
        |content| matches!(content, Content::ToolResult { value, error: false, .. } if value == &json!("wrote"))
    )));
}
#[test]
fn model_completion_before_cancel_keeps_result_and_usage() {
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let (model, model_rx) = futures::channel::oneshot::channel();
    let host = Arc::new(Controlled {
        model: Mutex::new(Some(model_rx)),
        tool: Mutex::new(None),
        tool_dropped: Arc::new(Mutex::new(0)),
    });
    let mut output = Box::pin(run(runtime.clone(), host));
    drain_ready(&mut output);
    model.send(controlled_result(false)).unwrap();
    assert!(drain_ready(&mut output)
        .iter()
        .any(|e| matches!(e, Output::Finished(Terminal::Completed))));
    let receipt = runtime
        .admit(AdmittedControl {
            id: Id("cancel".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
    assert!(receipt.closed);
    let s = runtime.snapshot().unwrap();
    assert!(s.messages.iter().any(|m| m.id.0 == "answer"));
    assert!(s.events.iter().any(
        |e| matches!(&e.kind,EventKind::ModelResult {usage,..} if *usage==json!({"tokens":3}))
    ));
    assert_eq!(s.phase, Phase::Terminal(Terminal::Completed));
}

#[test]
fn a_late_accepted_message_starts_one_serialized_successor() {
    let mut checkpoint =
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    checkpoint.phase = Phase::Terminal(Terminal::Completed);
    let runtime = Runtime::open(checkpoint, Box::new(MemoryStore)).unwrap();
    runtime
        .admit(AdmittedControl {
            id: Id("late".into()),
            lane: Id("lane".into()),
            principal: "operator".into(),
            scope: "scope".into(),
            kind: ControlKind::Steer(
                Message {
                    id: Id("instruction".into()),
                    role: Role::User,
                    content: vec![Content::Text("continue".into())],
                    metadata: Default::default(),
                }
                .into(),
            ),
        })
        .unwrap();
    let host = Arc::new(Script {
        runtime: runtime.clone(),
        executed: Mutex::new(vec![]),
        steer_on_authorize: false,
    });
    futures::executor::block_on(run(runtime.clone(), host).collect::<Vec<_>>());
    let state = runtime.snapshot().unwrap();
    assert_eq!(state.run, 2);
    assert!(state.controls[0].applied);
    assert_eq!(
        state
            .messages
            .iter()
            .filter(|m| m.id.0 == "instruction")
            .count(),
        1
    );
}

#[test]
fn steer_after_dispatch_reservation_does_not_cancel_the_tool() {
    use futures::FutureExt;
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let host = script(&runtime);
    let mut output = Box::pin(run(runtime.clone(), host.clone()));
    while let Some(event) = output.next().now_or_never().expect("run must not wait") {
        match event {
            Output::Runtime(Event {
                kind: EventKind::ToolIntent { .. },
                ..
            }) => {
                assert!(host.executed.lock().unwrap().is_empty());
                runtime.admit(late_control("after-reservation")).unwrap();
            }
            Output::Error(error) => panic!("{error}"),
            _ => (),
        }
    }
    assert_eq!(host.executed.lock().unwrap().as_slice(), ["write"]);
    assert!(runtime
        .snapshot()
        .unwrap()
        .controls
        .iter()
        .any(|c| c.id.0 == "after-reservation" && c.applied));
}

struct ApprovalGate {
    script: Arc<Script>,
    calls: Mutex<
        Vec<(
            OperationId,
            futures::channel::oneshot::Sender<Authorization>,
        )>,
    >,
    dropped: Arc<Mutex<usize>>,
}

impl Host for ApprovalGate {
    type Event = String;
    type Progress = TextProgress;
    type Operation = BoxStream<'static, Frame<String>>;
    type Delay = BoxFuture<'static, ()>;

    fn model_progress(&self, operation: &OperationId) -> Self::Progress {
        self.script.model_progress(operation)
    }
    fn delay(&self, milliseconds: u64) -> Self::Delay {
        self.script.delay(milliseconds)
    }
    fn perform(&self, effect: Effect, snapshot: Arc<Checkpoint>) -> Self::Operation {
        if let Effect::Authorize { operation, .. } = effect {
            let (send, receive) = futures::channel::oneshot::channel();
            self.calls.lock().unwrap().push((operation, send));
            let guard = Dropped(self.dropped.clone());
            return Box::pin(async_stream::stream! {
                let _guard = guard;
                if let Ok(answer) = receive.await {
                    yield Frame::complete(Completion::Authorization(answer));
                }
            });
        }
        self.script.perform(effect, snapshot)
    }
}

#[test]
fn external_wait_keeps_the_live_host_decision() {
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let host = Arc::new(ApprovalGate {
        script: script(&runtime),
        calls: Mutex::new(vec![]),
        dropped: Default::default(),
    });
    let mut output = Box::pin(run(runtime.clone(), host.clone()));
    drain_ready(&mut output);
    let (operation, answer) = host.calls.lock().unwrap().pop().unwrap();
    assert!(runtime
        .transaction(|cp| cp.wait_approval(&operation, &cp.policy_revision.clone()))
        .unwrap());
    drain_ready(&mut output);
    assert_eq!(*host.dropped.lock().unwrap(), 0);
    assert!(answer
        .send(Authorization::Denied("actual decision".into()))
        .is_ok());
    let observed = drain_ready(&mut output);
    assert!(observed
        .iter()
        .any(|v| matches!(v, Output::Finished(Terminal::Completed))));
    assert!(runtime.snapshot().unwrap().events.iter().any(|e| matches!(&e.kind, EventKind::Suppressed { reason: SuppressionCause::PolicyDenied(reason), .. } if reason == "actual decision")));
    assert_eq!(*host.dropped.lock().unwrap(), 1);
}

#[test]
fn stale_authorization_is_retired_before_entry_and_while_pending() {
    use futures::FutureExt;
    for before_entry in [true, false] {
        for change in ["steer", "cancel", "policy"] {
            let runtime = Runtime::open(
                Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
                Box::new(MemoryStore),
            )
            .unwrap();
            let host = Arc::new(ApprovalGate {
                script: script(&runtime),
                calls: Mutex::new(vec![]),
                dropped: Default::default(),
            });
            let mut output = Box::pin(run(runtime.clone(), host.clone()));
            let reserved = loop {
                match output.next().now_or_never().flatten() {
                    Some(Output::Runtime(Event {
                        kind: EventKind::AuthorizationIntent { operation, .. },
                        ..
                    })) => break operation,
                    Some(Output::Started { .. } | Output::Runtime(_) | Output::Host(_)) => (),
                    other => panic!("expected authorization intent, got {other:?}"),
                }
            };
            if !before_entry {
                drain_ready(&mut output);
                assert_eq!(host.calls.lock().unwrap().len(), 1);
                let mut pause = late_control("pause");
                pause.kind = ControlKind::Pause;
                runtime.admit(pause).unwrap();
                drain_ready(&mut output);
                assert_eq!(*host.dropped.lock().unwrap(), 0);
            }
            if change == "policy" {
                runtime
                    .transaction(|cp| cp.change_policy_revision("replacement".into()))
                    .unwrap();
            } else {
                let mut control = late_control(change);
                if change == "cancel" {
                    control.kind = ControlKind::Cancel;
                }
                runtime.admit(control).unwrap();
            }
            let observed = drain_ready(&mut output);
            assert!(!observed.iter().any(|v| matches!(v, Output::Error(_))));
            assert_eq!(*host.dropped.lock().unwrap(), usize::from(!before_entry));
            let mut calls = host.calls.lock().unwrap();
            if let Some(index) = calls.iter().position(|(id, _)| *id == reserved) {
                assert!(!before_entry);
                let (_, late) = calls.remove(index);
                assert!(late.send(Authorization::Denied("late".into())).is_err());
            } else {
                assert!(before_entry);
            }
            assert!(host.script.executed.lock().unwrap().is_empty());
            let cp = runtime.snapshot().unwrap();
            assert!(!cp.events.iter().any(|e| matches!(&e.kind, EventKind::AuthorizationAnswered {operation,..} if *operation == reserved)));
            if change == "policy" && before_entry {
                assert_eq!(calls.len(), 1);
                assert_ne!(calls[0].0, reserved);
                calls.clear(); // End the live stream without a decision.
                drop(calls);
                drain_ready(&mut output);
                assert!(runtime.snapshot().unwrap().events.iter().any(|e| matches!(
                    &e.kind,
                    EventKind::Suppressed {
                        reason: SuppressionCause::AuthorizationUnavailable,
                        ..
                    }
                )));
            }
        }
    }
}

fn late_control(id: &str) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        principal: "operator".into(),
        scope: "scope".into(),
        kind: ControlKind::Steer(
            Message {
                id: Id(id.into()),
                role: Role::User,
                content: vec![Content::Text(id.into())],
                metadata: Default::default(),
            }
            .into(),
        ),
    }
}
fn script(runtime: &Runtime) -> Arc<Script> {
    Arc::new(Script {
        runtime: runtime.clone(),
        executed: Mutex::new(vec![]),
        steer_on_authorize: false,
    })
}

#[test]
fn preclaimed_runner_retains_generation_and_uses_the_same_loop() {
    futures::executor::block_on(async {
        let make = || {
            Runtime::open(
                Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
                Box::new(MemoryStore),
            )
            .unwrap()
        };
        let lazy = make();
        let owned = make();
        let lazy_events = run(lazy.clone(), script(&lazy)).collect::<Vec<_>>().await;
        let owner = owned.claim().unwrap();
        let generation = owner.token().generation();
        let mut stream = Box::pin(run_owned(owner, script(&owned)));
        assert!(matches!(owned.claim(), Err(Error::Busy)));
        let first = stream.next().await.unwrap();
        assert!(
            matches!(first, Output::Started {owner_generation, run: 1} if owner_generation == generation)
        );
        let mut owned_events = vec![first];
        owned_events.extend(stream.collect::<Vec<_>>().await);
        assert_eq!(format!("{owned_events:?}"), format!("{lazy_events:?}"));
        assert_eq!(owned.snapshot().unwrap(), lazy.snapshot().unwrap());
    });
}

#[test]
fn unpolled_owned_stream_drop_commits_release_or_fences_until_reopen() {
    struct Journal {
        image: Arc<Mutex<Option<Checkpoint>>>,
        fail_release: bool,
        save_failed_release: bool,
    }
    impl Store for Journal {
        fn durability(&self) -> Durability {
            Durability::RestartSafe
        }
        fn commit(&mut self, state: &Checkpoint) -> Result<(), Error> {
            let fail = self.fail_release && state.owner_generation > 0 && !state.owner_active;
            if !fail || self.save_failed_release {
                *self.image.lock().unwrap() = Some(state.clone());
            }
            if fail {
                Err(Error::Storage("lost release answer".into()))
            } else {
                Ok(())
            }
        }
    }
    for (fail_release, save_failed_release) in [(false, false), (true, false), (true, true)] {
        let image = Arc::new(Mutex::new(None));
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(Journal {
                image: image.clone(),
                fail_release,
                save_failed_release,
            }),
        )
        .unwrap();
        let owner = runtime.claim().unwrap();
        let generation = owner.token().generation();
        let stream = run_owned(owner, script(&runtime));
        assert!(runtime.snapshot().unwrap().owner_active);
        drop(stream);
        if fail_release {
            assert!(matches!(runtime.snapshot(), Err(Error::Storage(_))));
            assert!(matches!(runtime.claim(), Err(Error::Storage(_))));
        } else {
            assert!(!runtime.snapshot().unwrap().owner_active);
        }
        let saved = image.lock().unwrap().clone().unwrap();
        assert_eq!(saved.owner_active, fail_release && !save_failed_release);
        assert!(saved.events.iter().all(|event| !matches!(
            event.kind,
            EventKind::ModelIntent { .. } | EventKind::ToolIntent { .. }
        )));
        drop(runtime);
        let reopened = Runtime::open(saved, Box::new(MemoryStore)).unwrap();
        let next = reopened.claim().unwrap();
        assert!(next.token().generation() > generation);
    }
}

#[test]
fn successor_claim_race_and_late_admission_do_not_compete_or_lose_work() {
    futures::executor::block_on(async {
        let mut state =
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
        state.phase = Phase::Terminal(Terminal::Failed("old failure".into()));
        let runtime = Runtime::open(state, Box::new(MemoryStore)).unwrap();
        let host = script(&runtime);
        let mut idle = Box::pin(run(runtime.clone(), host.clone()));
        assert!(matches!(
            idle.next().await,
            Some(Output::Started { run: 1, .. })
        ));
        // Arrives after the entry decision: NoWork describes that decision,
        // not the current queue. The host must recheck revision before sleep.
        let revision = runtime.revision();
        runtime.admit(late_control("after-entry")).unwrap();
        assert!(matches!(
            idle.next().await,
            Some(Output::NoWork(SuccessorBlock::NoPendingMessage))
        ));
        assert!(idle.next().await.is_none());
        assert_ne!(runtime.revision(), revision);
        assert!(runtime.snapshot().unwrap().has_runnable_continuation());
        let mut first = Box::pin(run(runtime.clone(), host.clone()));
        assert!(matches!(
            first.next().await,
            Some(Output::Started { run: 2, .. })
        ));
        let competing = run(runtime.clone(), host.clone()).collect::<Vec<_>>().await;
        assert!(matches!(competing.as_slice(), [Output::Error(Error::Busy)]));
        let events = first.collect::<Vec<_>>().await;
        assert!(matches!(
            events.last(),
            Some(Output::Finished(Terminal::Completed))
        ));
        assert_eq!(runtime.snapshot().unwrap().run, 2);
        assert_eq!(host.executed.lock().unwrap().len(), 1);
    });
}

#[test]
fn acknowledged_control_survives_crash_between_claim_and_successor_commit() {
    struct Journal {
        saved: Arc<Mutex<Option<Checkpoint>>>,
        fail_successor: bool,
        persist_before_error: bool,
    }
    impl Store for Journal {
        fn durability(&self) -> Durability {
            Durability::RestartSafe
        }
        fn commit(&mut self, state: &Checkpoint) -> Result<(), Error> {
            let fail = self.fail_successor && state.run == 2;
            if !fail || self.persist_before_error {
                *self.saved.lock().unwrap() = Some(state.clone());
            }
            if fail {
                return Err(Error::Storage("power loss at successor commit".into()));
            }
            Ok(())
        }
    }
    for persist_before_error in [false, true] {
        let saved = Arc::new(Mutex::new(None));
        let mut state =
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
        state.phase = Phase::Terminal(Terminal::Completed);
        let runtime = Runtime::open(
            state,
            Box::new(Journal {
                saved: saved.clone(),
                fail_successor: true,
                persist_before_error,
            }),
        )
        .unwrap();
        let receipt = runtime.admit(late_control("durably-accepted")).unwrap();
        assert_eq!(receipt.durability, Durability::RestartSafe);
        let events =
            futures::executor::block_on(run(runtime.clone(), script(&runtime)).collect::<Vec<_>>());
        assert!(matches!(
            events.as_slice(),
            [Output::Error(Error::Storage(_))]
        ));
        let saved_state = saved.lock().unwrap().clone().unwrap();
        assert!(
            saved_state.owner_active,
            "the claim commit must precede the crash"
        );
        assert_eq!(saved_state.run, if persist_before_error { 2 } else { 1 });
        drop(runtime);
        let reopened = Runtime::open(
            saved_state,
            Box::new(Journal {
                saved,
                fail_successor: false,
                persist_before_error: false,
            }),
        )
        .unwrap();
        // Dedup returns the original acknowledged receipt after recovery.
        assert_eq!(
            reopened.admit(late_control("durably-accepted")).unwrap(),
            receipt
        );
        let host = script(&reopened);
        let events =
            futures::executor::block_on(run(reopened.clone(), host.clone()).collect::<Vec<_>>());
        assert!(matches!(
            events.last(),
            Some(Output::Finished(Terminal::Completed))
        ));
        let state = reopened.snapshot().unwrap();
        assert_eq!(state.run, 2);
        assert_eq!(
            state
                .messages
                .iter()
                .filter(|m| m.id.0 == "durably-accepted")
                .count(),
            1
        );
        assert_eq!(host.executed.lock().unwrap().len(), 1);
    }
}

#[test]
fn exhausted_budget_requires_a_separate_renewal_before_successor_entry() {
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            vec![],
            Limits {
                rounds: 1,
                ..Default::default()
            },
        ),
        Box::new(MemoryStore),
    )
    .unwrap();
    futures::executor::block_on(run(runtime.clone(), script(&runtime)).collect::<Vec<_>>());
    assert_eq!(
        runtime.snapshot().unwrap().phase,
        Phase::Terminal(Terminal::Budget)
    );
    runtime.admit(late_control("waiting-for-renewal")).unwrap();
    let events =
        futures::executor::block_on(run(runtime.clone(), script(&runtime)).collect::<Vec<_>>());
    assert!(matches!(
        events.as_slice(),
        [
            Output::Started { run: 1, .. },
            Output::NoWork(SuccessorBlock::Budget)
        ]
    ));
    assert!(!runtime.snapshot().unwrap().has_runnable_continuation());
    runtime
        .transaction(|s| {
            s.renew_budget(BudgetRenewal {
                id: Id("renew".into()),
                principal: "operator".into(),
                reason: "approved continuation".into(),
                limits: Limits::default(),
            })
        })
        .unwrap();
    let events =
        futures::executor::block_on(run(runtime.clone(), script(&runtime)).collect::<Vec<_>>());
    assert!(matches!(
        events.last(),
        Some(Output::Finished(Terminal::Completed))
    ));
    assert_eq!(runtime.snapshot().unwrap().run, 2);
}

#[test]
fn cancelled_uncertain_tool_blocks_successor_until_known_reconciliation() {
    futures::executor::block_on(async {
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(MemoryStore),
        )
        .unwrap();
        let mut stream = Box::pin(run(runtime.clone(), script(&runtime)));
        while let Some(output) = stream.next().await {
            if matches!(
                output,
                Output::Runtime(Event {
                    kind: EventKind::ToolIntent { .. },
                    ..
                })
            ) {
                break;
            }
        }
        let state = runtime.snapshot().unwrap();
        drop(stream);
        drop(runtime);
        let runtime = Runtime::open(state, Box::new(MemoryStore)).unwrap();
        let mut cancel = late_control("cancel");
        cancel.kind = ControlKind::Cancel;
        runtime.admit(cancel).unwrap();
        let events = run(runtime.clone(), script(&runtime))
            .collect::<Vec<_>>()
            .await;
        assert!(matches!(
            events.last(),
            Some(Output::Finished(Terminal::Cancelled))
        ));
        runtime.admit(late_control("after-cancel")).unwrap();
        let events = run(runtime.clone(), script(&runtime))
            .collect::<Vec<_>>()
            .await;
        assert!(matches!(
            events.as_slice(),
            [
                Output::Started { run: 1, .. },
                Output::NoWork(SuccessorBlock::UnresolvedTools)
            ]
        ));
        let state = runtime.snapshot().unwrap();
        let operation = match &state.tools[0].state {
            ToolState::Uncertain { dispatch, .. } => dispatch.clone(),
            other => panic!("{other:?}"),
        };
        runtime
            .transaction(|s| {
                s.reconcile(
                    &operation,
                    ToolOutcome::Completed {
                        value: json!("reconciled"),
                        error: false,
                        terminate: false,
                    },
                )
            })
            .unwrap();
        let events = run(runtime.clone(), script(&runtime))
            .collect::<Vec<_>>()
            .await;
        assert!(matches!(
            events.last(),
            Some(Output::Finished(Terminal::Completed))
        ));
        assert_eq!(runtime.snapshot().unwrap().run, 2);
    });
}
