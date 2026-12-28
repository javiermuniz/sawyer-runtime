use super::*;
use crate::controller::{
    frame::Progress,
    model::{self, TruncatedCalls},
    tool_result,
};
use futures::{executor::block_on, stream, stream::BoxStream, StreamExt};
use sawyer_runtime::{
    checkpoint::Effect,
    runner::{Authorization, Completion, Frame},
    store::{MemoryStore, Runtime},
};
use sawyer_runtime_interfaces::{
    ApiProvider, SimpleStreamOptions, StreamOptions, ToolCompletion, ToolOutput,
};
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    Context, Message as TypedMessage, Model, ModelCost, StopReason, ToolCall, UserContent,
    UserMessage,
};
use serde_json::{json, Value};
use std::sync::Mutex;
#[path = "pump_context_tests.rs"]
mod context_order;
#[path = "pump_history_tests.rs"]
mod history_cost;
#[path = "pump_mixed_cancel_tests.rs"]
mod mixed_cancel;
#[path = "pump_properties.rs"]
mod properties;
#[path = "pump_wire_tests.rs"]
mod wire_oracles;
struct Provider {
    replies: Mutex<Vec<AssistantMessage>>,
}
impl ApiProvider for Provider {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        let message = self.replies.lock().unwrap().remove(0);
        AssistantMessageEventStream::new(stream::iter([
            AssistantMessageEvent::Start {
                partial: AssistantMessage {
                    api: "fixture".into(),
                    model: "m".into(),
                    timestamp: 123,
                    ..Default::default()
                },
            },
            AssistantMessageEvent::Done {
                reason: message.stop_reason,
                message,
            },
        ]))
    }
    fn stream_simple(
        &self,
        m: &Model,
        c: &Context,
        o: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.stream(m, c, o.base)
    }
}
struct Script {
    inputs: Arc<model::Inputs>,
    catalog: Arc<ToolCatalog>,
    parallel: bool,
    clock: i64,
    tool_text: Option<&'static str>,
    progress: bool,
}
impl Host for Script {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, operation: &OperationId) -> Progress {
        Progress::new(operation.clone())
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            Effect::Model {
                operation, round, ..
            } => model::perform(
                self.inputs.clone(),
                self.catalog.clone(),
                operation,
                round,
                cp,
            ),
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => stream::iter([Frame::complete(Completion::Authorization(
                Authorization::Granted(Box::new(Grant {
                    authorization: operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    effect: EffectClass::NonIdempotent,
                    parallel: self.parallel,
                    host: Default::default(),
                })),
            ))])
            .boxed(),
            Effect::Execute(dispatch) => {
                let result = tool_result::complete(
                    &dispatch.grant.call,
                    ToolCompletion::Known {
                        output: ToolOutput::text(
                            self.tool_text
                                .map(str::to_string)
                                .unwrap_or_else(|| format!("result {}", dispatch.grant.call.id.0)),
                        ),
                        error: false,
                    },
                    || self.clock,
                )
                .unwrap();
                let mut frames = vec![];
                if self.progress {
                    frames.push(Frame::Output(HostFrame::Tool {
                        operation: dispatch.operation,
                        output: ToolOutput::text("progress"),
                    }));
                }
                frames.push(Frame::complete(Completion::Tool(result)));
                stream::iter(frames).boxed()
            }
            Effect::ResolveStream {
                resolution: StreamResolution::Keep,
                ..
            } => stream::iter([Frame::complete(Completion::StreamResolved)]).boxed(),
            _ => panic!("unexpected effect"),
        }
    }
}
fn answer(calls: bool, reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        api: "fixture".into(),
        model: "m".into(),
        timestamp: 123,
        stop_reason: reason,
        content: if calls {
            (0..2)
                .map(|i| {
                    AssistantContent::ToolCall(ToolCall {
                        id: format!("call:{i}"),
                        name: "fixture".into(),
                        arguments: json!({"index":i}),
                        thought_signature: None,
                    })
                })
                .collect()
        } else {
            vec![]
        },
        ..Default::default()
    }
}
fn inputs(replies: Vec<AssistantMessage>) -> Arc<model::Inputs> {
    let model = Model {
        api: "fixture".into(),
        id: "m".into(),
        name: "fixture".into(),
        provider: "fixture".into(),
        base_url: "http://unused.invalid".into(),
        reasoning: false,
        thinking_level_map: None,
        input: vec![],
        cost: ModelCost::default(),
        context_window: 4096,
        max_tokens: 512,
        headers: None,
        compat: None,
    };
    Arc::new(
        model::Inputs::new(
            Arc::new(Provider {
                replies: Mutex::new(replies),
            }),
            model,
            Arc::from(""),
            SimpleStreamOptions::default(),
            TruncatedCalls::Allow,
            |message| model::FailureKind {
                transient: message.error_message.as_deref() == Some("retry"),
                overflow: false,
            },
        )
        .unwrap(),
    )
}
fn prompt(runtime: &Runtime, id: &str) {
    let cp = runtime.snapshot_shared().unwrap();
    runtime
        .admit(AdmittedControl {
            id: Id(format!("control:{id}")),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind: ControlKind::Steer(
                crate::codec::encode(
                    Id(id.into()),
                    &TypedMessage::User(UserMessage {
                        content: UserContent::Text(id.into()),
                        timestamp: 123,
                    }),
                )
                .unwrap()
                .into(),
            ),
        })
        .unwrap();
}
fn fixture(
    replies: Vec<AssistantMessage>,
    parallel: bool,
) -> (Runtime, AgentEventStream, Arc<Diagnostics>) {
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("pump".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                ..Default::default()
            },
        ),
        Box::new(MemoryStore),
    )
    .unwrap();
    prompt(&runtime, "prompt");
    let (events, diagnostics) = start(&runtime, replies, parallel);
    (runtime, events, diagnostics)
}
fn start(
    runtime: &Runtime,
    replies: Vec<AssistantMessage>,
    parallel: bool,
) -> (AgentEventStream, Arc<Diagnostics>) {
    let catalog = Arc::new(ToolCatalog::new([]).unwrap());
    run(
        runtime.claim().unwrap(),
        Arc::new(Script {
            inputs: inputs(replies),
            catalog: catalog.clone(),
            parallel,
            clock: 123,
            tool_text: None,
            progress: true,
        }),
        Options {
            diagnostics: Arc::default(),
            lists: Lists::fixed(catalog),
            mode: if parallel {
                ToolExecutionMode::Parallel
            } else {
                ToolExecutionMode::Sequential
            },
            max_tokens: Some(512),
            compaction: None,
        },
    )
}
fn wire(events: &[AgentEvent]) -> Vec<Value> {
    events
        .iter()
        .map(|e| serde_json::to_value(e).unwrap())
        .collect()
}
fn verify_end(events: &[AgentEvent]) {
    let ended: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::MessageEnd { message } => Some(serde_json::to_value(message).unwrap()),
            _ => None,
        })
        .collect();
    let Some(AgentEvent::AgentEnd { messages }) = events.last() else {
        panic!(
            "missing end: {}",
            serde_json::to_string_pretty(&wire(events)).unwrap()
        )
    };
    assert_eq!(serde_json::to_value(messages).unwrap(), json!(ended));
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, AgentEvent::RunError { .. })),
        "{}",
        serde_json::to_string_pretty(&wire(events)).unwrap()
    );
}
#[test]
fn pump_owns_parallel_and_sequential_order_and_agent_end_without_test_drain() {
    for parallel in [false, true] {
        let (runtime, stream, diagnostics) = fixture(
            vec![
                answer(true, StopReason::ToolUse),
                answer(false, StopReason::Stop),
            ],
            parallel,
        );
        let events = block_on(stream.collect::<Vec<_>>());
        verify_end(&events);
        let types: Vec<_> = wire(&events)
            .iter()
            .map(|e| e["type"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            &types[..4],
            ["agent_start", "turn_start", "message_start", "message_end"]
        );
        assert_eq!(types.iter().filter(|s| *s == "turn_start").count(), 2);
        assert_eq!(types.iter().filter(|s| *s == "turn_end").count(), 2);
        let starts: Vec<_> = events
            .iter()
            .enumerate()
            .filter_map(|(i, e)| matches!(e, AgentEvent::ToolExecutionStart { .. }).then_some(i))
            .collect();
        let finals: Vec<_> = events
            .iter()
            .enumerate()
            .filter_map(|(i, e)| matches!(e, AgentEvent::ToolExecutionEnd { .. }).then_some(i))
            .collect();
        assert_eq!(starts.len(), 2);
        assert_eq!(finals.len(), 2);
        if parallel {
            assert!(starts[1] < finals[0]);
        } else {
            assert!(finals[0] < starts[1]);
        }
        assert_eq!(
            diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
            0
        );
        assert!(diagnostics.snapshot_reads.load(Ordering::Relaxed) > 0);
        assert!(runtime.snapshot_shared().unwrap().tools.is_empty());
    }
}
#[test]
fn pump_steer_during_tools_follows_old_finals_and_turn_end() {
    let (runtime, mut events, diagnostics) = fixture(
        vec![
            answer(true, StopReason::ToolUse),
            answer(false, StopReason::Stop),
        ],
        true,
    );
    let actual = block_on(async {
        let mut out = vec![];
        let mut admitted = false;
        while let Some(event) = events.next().await {
            if matches!(event, AgentEvent::ToolExecutionUpdate { .. }) && !admitted {
                prompt(&runtime, "steer");
                admitted = true;
            }
            out.push(event);
        }
        out
    });
    verify_end(&actual);
    let encoded = wire(&actual);
    let steer = encoded
        .iter()
        .position(|e| e["type"] == "message_start" && e["message"]["content"] == "steer")
        .unwrap();
    assert_eq!(encoded[steer - 1]["type"], "turn_start");
    assert_eq!(encoded[steer - 2]["type"], "turn_end");
    assert_eq!(
        encoded[..steer]
            .iter()
            .filter(|e| e["type"] == "tool_execution_end")
            .count(),
        2
    );
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
#[test]
fn pump_repeated_call_ids_across_rounds_and_runs_are_distinct() {
    let (runtime, stream, _) = fixture(
        vec![
            answer(true, StopReason::ToolUse),
            answer(true, StopReason::ToolUse),
            answer(false, StopReason::Stop),
        ],
        true,
    );
    let first = block_on(stream.collect::<Vec<_>>());
    verify_end(&first);
    assert_eq!(
        first
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. }))
            .count(),
        4
    );
    prompt(&runtime, "second");
    let (stream, diagnostics) = start(
        &runtime,
        vec![
            answer(true, StopReason::ToolUse),
            answer(false, StopReason::Stop),
        ],
        true,
    );
    let second = block_on(stream.collect::<Vec<_>>());
    verify_end(&second);
    assert_eq!(
        second
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. }))
            .count(),
        2
    );
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
    let (stream, _) = start(&runtime, vec![], true);
    assert!(block_on(stream.collect::<Vec<_>>()).is_empty());
}
#[test]
fn unpolled_and_partly_polled_pump_release_the_owner() {
    for poll in [false, true] {
        let (runtime, mut stream, _) = fixture(vec![answer(false, StopReason::Stop)], true);
        if poll {
            assert!(matches!(
                block_on(stream.next()),
                Some(AgentEvent::AgentStart)
            ));
        }
        drop(stream);
        assert!(runtime.claim().is_ok());
    }
}

#[test]
fn retried_partial_closes_on_wire_but_only_success_enters_agent_end() {
    let mut failed = answer(false, StopReason::Error);
    failed.error_message = Some("retry".into());
    let (_runtime, events, diagnostics) = fixture(
        vec![failed.clone(), failed, answer(false, StopReason::Stop)],
        true,
    );
    let events = block_on(events.collect::<Vec<_>>());
    assert!(
        !events
            .iter()
            .any(|e| matches!(e, AgentEvent::RunError { .. })),
        "{}",
        serde_json::to_string_pretty(&wire(&events)).unwrap()
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::Retry { .. }))
            .count(),
        2
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::TurnStart))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::TurnEnd { .. }))
            .count(),
        1
    );
    let Some(AgentEvent::AgentEnd { messages }) = events.last() else {
        panic!("AgentEnd")
    };
    assert_eq!(messages.len(), 2);
    assert!(matches!(&messages[1],TypedMessage::Assistant(m) if m.stop_reason==StopReason::Stop));
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}

struct LengthProvider {
    final_message: AssistantMessage,
    raw: String,
}
impl ApiProvider for LengthProvider {
    fn api(&self) -> &str {
        &self.final_message.api
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        let mut partial = self.final_message.clone();
        partial.content.clear();
        partial.stop_reason = StopReason::Stop;
        partial.usage.output = 0;
        partial.usage.total_tokens = partial.usage.input;
        let AssistantContent::ToolCall(call) = &self.final_message.content[0] else {
            panic!("tool")
        };
        AssistantMessageEventStream::new(stream::iter([
            AssistantMessageEvent::Start { partial },
            AssistantMessageEvent::ToolcallStart {
                content_index: 0,
                id: call.id.clone(),
                name: call.name.clone(),
            },
            AssistantMessageEvent::ToolcallDelta {
                content_index: 0,
                delta: self.raw.clone(),
            },
            AssistantMessageEvent::ToolcallEnd {
                content_index: 0,
                tool_call: call.clone(),
            },
            AssistantMessageEvent::Done {
                reason: StopReason::Length,
                message: self.final_message.clone(),
            },
        ]))
    }
    fn stream_simple(
        &self,
        m: &Model,
        c: &Context,
        o: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.stream(m, c, o.base)
    }
}
#[test]
fn known_length_calls_match_native_full_wire_through_the_pump() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/length_calls.json")).unwrap();
    for row in fixture["rows"].as_array().unwrap() {
        // This third native row is a schema refusal. Its authorizer path is a held
        // product decision, not an executable receipt manufactured by this fixture.
        if row["case"] == "cut_missing_required" {
            continue;
        }
        let final_message: AssistantMessage =
            serde_json::from_value(row["provider_final"].clone()).unwrap();
        let model = Model {
            api: final_message.api.clone(),
            id: final_message.model.clone(),
            name: "fixture".into(),
            provider: final_message.provider.clone(),
            base_url: "http://unused.invalid".into(),
            reasoning: false,
            thinking_level_map: None,
            input: vec![],
            cost: ModelCost::default(),
            context_window: 4096,
            max_tokens: 512,
            headers: None,
            compat: None,
        };
        let inputs = Arc::new(
            model::Inputs::new(
                Arc::new(LengthProvider {
                    final_message,
                    raw: row["raw_arguments"].as_str().unwrap().into(),
                }),
                model,
                Arc::from(""),
                SimpleStreamOptions::default(),
                TruncatedCalls::Allow,
                |_| model::FailureKind {
                    transient: false,
                    overflow: false,
                },
            )
            .unwrap(),
        );
        let runtime = Runtime::open(
            Checkpoint::new(
                Id("length".into()),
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
        let catalog = Arc::new(ToolCatalog::new([]).unwrap());
        let (events, diagnostics) = run(
            runtime.claim().unwrap(),
            Arc::new(Script {
                inputs,
                catalog: catalog.clone(),
                parallel: false,
                clock: fixture["clock_ms"].as_i64().unwrap(),
                tool_text: Some("executed local fixture"),
                progress: false,
            }),
            Options {
                diagnostics: Arc::default(),
                lists: Lists::fixed(catalog),
                mode: ToolExecutionMode::Sequential,
                max_tokens: None,
                compaction: None,
            },
        );
        let actual = block_on(events.collect::<Vec<_>>());
        let actual = wire(&actual);
        let expected = row["wire"].as_array().unwrap();
        assert_eq!(
            actual.len(),
            expected.len(),
            "{}: event count; actual {}",
            row["case"],
            json!(actual)
        );
        for (index, (a, b)) in actual.iter().zip(expected).enumerate() {
            assert_eq!(a, b, "{} event {index}", row["case"]);
        }
        assert_eq!(
            diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
            0
        );
    }
}

fn script(replies: Vec<AssistantMessage>, parallel: bool) -> Arc<Script> {
    Arc::new(Script {
        inputs: inputs(replies),
        catalog: Arc::new(ToolCatalog::new([]).unwrap()),
        parallel,
        clock: 123,
        tool_text: None,
        progress: true,
    })
}
fn options(host: &Script) -> Options {
    Options {
        diagnostics: Arc::default(),
        lists: Lists::fixed(host.catalog.clone()),
        mode: if host.parallel {
            ToolExecutionMode::Parallel
        } else {
            ToolExecutionMode::Sequential
        },
        max_tokens: None,
        compaction: None,
    }
}
struct FaultStore(Arc<std::sync::atomic::AtomicBool>);
impl sawyer_runtime::store::Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        if self.0.load(Ordering::SeqCst) {
            return Err(Error::Storage("receipt commit failed".into()));
        }
        cp.validate()
    }
}
#[test]
fn pump_failed_receipt_never_emits_its_success_or_later_pending_start() {
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("failure".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(FaultStore(fail.clone())),
    )
    .unwrap();
    prompt(&runtime, "input");
    let host = script(vec![answer(true, StopReason::ToolUse)], false);
    let (mut stream, diagnostics) = run(runtime.claim().unwrap(), host.clone(), options(&host));
    let events = block_on(async {
        let mut events = vec![];
        while let Some(event) = stream.next().await {
            if matches!(event, AgentEvent::ToolExecutionUpdate { .. }) {
                fail.store(true, Ordering::SeqCst);
            }
            events.push(event);
        }
        events
    });
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolExecutionStart { .. }))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. }))
            .count(),
        0
    );
    assert!(
        matches!(&events[events.len()-2],AgentEvent::RunError{error} if error.contains("receipt commit failed"))
    );
    let Some(AgentEvent::AgentEnd { messages }) = events.last() else {
        panic!("AgentEnd")
    };
    assert_eq!(messages.len(), 2);
    assert!(runtime.snapshot_shared().is_err());
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
#[test]
fn resumed_active_round_skips_old_result_and_uses_old_assistant_only_for_turn_context() {
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("resume".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(MemoryStore),
    )
    .unwrap();
    prompt(&runtime, "input");
    let inner = script(vec![answer(true, StopReason::ToolUse)], false);
    let (mut stream, _) = run(
        runtime.claim().unwrap(),
        Arc::new(SpecialHost {
            inner: inner.clone(),
            uncertain: false,
            wait_second: true,
        }),
        options(&inner),
    );
    block_on(async {
        while let Some(event) = stream.next().await {
            if matches!(
                event,
                AgentEvent::MessageEnd {
                    message: TypedMessage::ToolResult(_)
                }
            ) {
                break;
            }
        }
    });
    drop(stream);
    let old = runtime.snapshot_shared().unwrap();
    assert_eq!(old.tools.len(), 2);
    let (stream, diagnostics) = start(&runtime, vec![answer(false, StopReason::Stop)], false);
    let events = block_on(stream.collect::<Vec<_>>());
    verify_end(&events);
    let tool_ids: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::ToolExecutionEnd { tool_call_id, .. } => Some(tool_call_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(tool_ids, ["call:1"]);
    let turn = events
        .iter()
        .find_map(|e| match e {
            AgentEvent::TurnEnd {
                message,
                tool_results,
            } => Some((message, tool_results)),
            _ => None,
        })
        .unwrap();
    assert!(matches!(turn.0,TypedMessage::Assistant(m) if m.content.len()==2));
    assert_eq!(turn.1.len(), 1);
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
#[test]
fn terminal_provider_error_and_abort_keep_exact_receipt_without_second_error_event() {
    for reason in [StopReason::Error, StopReason::Aborted] {
        let mut receipt = answer(false, reason);
        receipt.error_message = Some("provider terminal".into());
        receipt.usage.input = 17;
        let (_runtime, stream, diagnostics) = fixture(vec![receipt.clone()], false);
        let events = block_on(stream.collect::<Vec<_>>());
        verify_end(&events);
        let Some(AgentEvent::AgentEnd { messages }) = events.last() else {
            panic!("AgentEnd")
        };
        assert_eq!(&messages[1], &TypedMessage::Assistant(receipt));
        assert_eq!(
            diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
            0
        );
    }
}
struct SpecialHost {
    inner: Arc<Script>,
    uncertain: bool,
    wait_second: bool,
}
impl Host for SpecialHost {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, op: &OperationId) -> Progress {
        self.inner.model_progress(op)
    }
    fn delay(&self, n: u64) -> Self::Delay {
        self.inner.delay(n)
    }
    fn perform(&self, effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            Effect::Authorize { ref call, .. } if self.wait_second && call.id.0 == "call:1" => {
                stream::iter([Frame::complete(Completion::Authorization(
                    Authorization::Waiting,
                ))])
                .boxed()
            }
            Effect::Execute(dispatch) if self.uncertain && dispatch.grant.call.id.0 == "call:1" => {
                stream::iter([Frame::complete(Completion::Tool(ToolOutcome::Uncertain {
                    reason: "lost receipt".into(),
                }))])
                .boxed()
            }
            Effect::PrepareContext(request) => {
                let mut summary = crate::codec::encode(
                    Id("summary".into()),
                    &TypedMessage::User(UserMessage {
                        content: UserContent::Text("<summary>committed</summary>".into()),
                        timestamp: 123,
                    }),
                )
                .unwrap();
                summary.metadata.insert(
                    crate::codec::COMPACTION.into(),
                    serde_json::to_value(crate::compaction::StoredCompaction {
                        tokens_before: 100,
                        tokens_after: 10,
                        omission: Default::default(),
                        read_files: vec![],
                        modified_files: vec![],
                    })
                    .unwrap(),
                );
                stream::iter([Frame::complete(Completion::Context(Ok(
                    sawyer_runtime::context::ContextAnswer::Compacted {
                        start: request.start,
                        cut: request.start + 1,
                        summary: vec![summary],
                    },
                )))])
                .boxed()
            }
            effect => self.inner.perform(effect, cp),
        }
    }
}
#[test]
fn done_and_uncertain_cancel_joins_only_the_result_that_was_presented() {
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("unknown".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                ..Default::default()
            },
        ),
        Box::new(MemoryStore),
    )
    .unwrap();
    prompt(&runtime, "input");
    let inner = script(vec![answer(true, StopReason::ToolUse)], true);
    let (mut stream, diagnostics) = run(
        runtime.claim().unwrap(),
        Arc::new(SpecialHost {
            inner: inner.clone(),
            uncertain: true,
            wait_second: false,
        }),
        options(&inner),
    );
    let events = block_on(async {
        let mut events = vec![];
        while let Some(event) = stream.next().await {
            if matches!(event, AgentEvent::ToolRecoveryRequired { .. }) {
                let cp = runtime.snapshot_shared().unwrap();
                runtime
                    .admit(AdmittedControl {
                        id: Id("cancel".into()),
                        lane: cp.lane.clone(),
                        scope: cp.scope.clone(),
                        principal: "fixture".into(),
                        kind: ControlKind::Cancel,
                    })
                    .unwrap();
            }
            events.push(event);
        }
        events
    });
    verify_end(&events);
    let ends: Vec<_> = events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::ToolExecutionEnd { tool_call_id, .. } => Some(tool_call_id.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(ends, ["call:0"]);
    let turn = events
        .iter()
        .find_map(|e| match e {
            AgentEvent::TurnEnd { tool_results, .. } => Some(tool_results),
            _ => None,
        })
        .unwrap();
    assert_eq!(turn.len(), 1);
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
#[test]
fn pump_compaction_is_projected_only_after_the_context_receipt_commits() {
    let history: Vec<_> = (0..2)
        .map(|n| {
            crate::codec::encode(
                Id(format!("old:{n}")),
                &if n == 0 {
                    TypedMessage::User(UserMessage {
                        content: UserContent::Text("old".into()),
                        timestamp: 123,
                    })
                } else {
                    TypedMessage::Assistant(answer(false, StopReason::Stop))
                },
            )
            .unwrap()
        })
        .collect();
    let mut cp = Checkpoint::new(
        Id("compact".into()),
        "scope".into(),
        history,
        Limits::default(),
    );
    cp.configure_context(vec![], 1).unwrap();
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    prompt(&runtime, "input");
    let inner = script(vec![answer(false, StopReason::Stop)], false);
    let mut opts = options(&inner);
    opts.compaction = Some(Arc::new(Prompts {
        system: Arc::from(""),
        summarize: Arc::from(""),
        update: Arc::from(""),
        retry: Arc::from("shorter"),
        omitted: Arc::from(""),
        summary_prefix: Arc::from("<summary>"),
        summary_suffix: Arc::from("</summary>"),
    }));
    let (mut stream, diagnostics) = run(
        runtime.claim().unwrap(),
        Arc::new(SpecialHost {
            inner,
            uncertain: false,
            wait_second: false,
        }),
        opts,
    );
    let events = block_on(async {
        let mut events = vec![];
        while let Some(event) = stream.next().await {
            if matches!(event, AgentEvent::Compaction { .. }) {
                assert!(runtime
                    .snapshot_shared()
                    .unwrap()
                    .events
                    .iter()
                    .any(|e| matches!(e.kind, EventKind::ContextResult { .. })));
            }
            events.push(event);
        }
        events
    });
    verify_end(&events);
    let wire = wire(&events);
    let compaction = wire.iter().position(|e| e["type"] == "compaction").unwrap();
    assert_eq!(wire[compaction - 1]["type"], "message_end");
    assert_eq!(wire.iter().filter(|e| e["type"] == "compaction").count(), 1);
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
