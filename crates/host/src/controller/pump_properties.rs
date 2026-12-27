use super::*;
use proptest::prelude::*;

struct FailureDuringFlush {
    inner: Arc<Script>,
    runtime: Runtime,
    fail: Arc<std::sync::atomic::AtomicBool>,
}
impl Host for FailureDuringFlush {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, operation: &OperationId) -> Progress {
        self.inner.model_progress(operation)
    }
    fn delay(&self, n: u64) -> Self::Delay {
        self.inner.delay(n)
    }
    fn perform(&self, effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        if let Effect::Execute(dispatch) = &effect {
            if dispatch.grant.call.id.0 == "call:0" {
                return stream::iter([Frame::complete(Completion::Tool(ToolOutcome::Completed {
                    value: json!({"toolCallId":"call:0","content":"invalid typed blocks"}),
                    error: false,
                    terminate: false,
                }))])
                .boxed();
            }
            if dispatch.grant.call.id.0 == "call:2" {
                let runtime = self.runtime.clone();
                let fail = self.fail.clone();
                return Box::pin(async_stream::stream! {
                    loop {
                        let revision = runtime.revision();
                        let cp = runtime.snapshot_shared().unwrap();
                        if cp.tools.iter().filter(|t| matches!(t.state, sawyer_runtime::checkpoint::ToolState::Done(_))).count() == 2 { break; }
                        drop(cp);
                        runtime.changed(revision).await;
                    }
                    fail.store(true, Ordering::SeqCst);
                    yield Frame::complete(Completion::Tool(ToolOutcome::Completed { value: json!("never committed"), error: false, terminate: false }));
                });
            }
        }
        self.inner.perform(effect, cp)
    }
}
#[test]
fn store_failure_with_malformed_final_in_flush_still_closes_agent_end() {
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("flush-failure".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 3,
                ..Default::default()
            },
        ),
        Box::new(FaultStore(fail.clone())),
    )
    .unwrap();
    prompt(&runtime, "input");
    let mut reply = answer(true, StopReason::ToolUse);
    reply.content.push(AssistantContent::ToolCall(ToolCall {
        id: "call:2".into(),
        name: "fixture".into(),
        arguments: json!({}),
        thought_signature: None,
    }));
    let inner = script(vec![reply], true);
    struct RecordingSink(Arc<std::sync::Mutex<Option<String>>>);
    impl ProjectionSink for RecordingSink {
        fn on_projection_error(&self, error: &str) {
            let mut slot = self.0.lock().unwrap_or_else(|e| e.into_inner());
            if slot.is_none() {
                *slot = Some(error.to_owned());
            }
        }
    }
    let projection_error = Arc::new(std::sync::Mutex::new(None));
    let (stream, _diagnostics) = run_with_sink(
        runtime.claim().unwrap(),
        Arc::new(FailureDuringFlush {
            inner: inner.clone(),
            runtime: runtime.clone(),
            fail,
        }),
        options(&inner),
        RecordingSink(projection_error.clone()),
    );
    let events = block_on(stream.collect::<Vec<_>>());
    let types = wire(&events)
        .into_iter()
        .map(|e| e["type"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(
        types,
        [
            "agent_start",
            "turn_start",
            "message_start",
            "message_end",
            "message_start",
            "message_end",
            "tool_execution_start",
            "tool_execution_start",
            "tool_execution_start",
            "tool_execution_update",
            "turn_end",
            "run_error",
            "agent_end"
        ]
    );
    let Some(AgentEvent::AgentEnd { messages }) = events.last() else {
        panic!(
            "AgentEnd absent: {:?}",
            wire(&events).iter().map(|e| &e["type"]).collect::<Vec<_>>()
        )
    };
    let emitted = events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::MessageEnd { message } => Some(message.clone()),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(messages, &emitted);
    assert!(
        matches!(&events[events.len()-2], AgentEvent::RunError { error } if error == &Error::Storage("receipt commit failed".into()).to_string())
    );
    assert!(projection_error
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|error| error.contains("invalid type")));
    assert!(runtime.snapshot_shared().is_err());
}

struct StaleFrames(Arc<Script>);
impl Host for StaleFrames {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, operation: &OperationId) -> Progress {
        self.0.model_progress(operation)
    }
    fn delay(&self, n: u64) -> Self::Delay {
        self.0.delay(n)
    }
    fn perform(&self, effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        let mut source = self.0.perform(effect, cp);
        Box::pin(async_stream::stream! {
            while let Some(frame) = source.next().await {
                if let Frame::Output(output) = &frame {
                    let stale = match output {
                        HostFrame::Fault(_) => panic!("scripted host has no internal fault"),
                        HostFrame::Model { operation, event } => {
                            let mut operation = operation.clone(); operation.sequence += 1000;
                            HostFrame::Model { operation, event: event.clone() }
                        },
                        HostFrame::Tool { operation, output } => {
                            let mut operation = operation.clone(); operation.sequence += 1000;
                            HostFrame::Tool { operation, output: output.clone() }
                        },
                        HostFrame::CompactionStart { operation, overflow } => {
                            let mut operation = operation.clone(); operation.sequence += 1000;
                            HostFrame::CompactionStart { operation, overflow: *overflow }
                        },
                    };
                    yield Frame::Output(stale);
                }
                yield frame;
            }
        })
    }
}
#[test]
fn rejected_frames_are_dropped_counted_and_add_no_snapshot_reads() {
    let replies = || {
        vec![
            answer(true, StopReason::ToolUse),
            answer(false, StopReason::Stop),
        ]
    };
    let (_runtime, stream, baseline_stats) = fixture(replies(), true);
    let baseline = block_on(stream.collect::<Vec<_>>());
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("stale".into()),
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
    let inner = script(replies(), true);
    let (stream, stats) = run(
        runtime.claim().unwrap(),
        Arc::new(StaleFrames(inner.clone())),
        options(&inner),
    );
    let view = crate::controller::RunDiagnostics(stats.counts.clone());
    assert_eq!(
        view.read(),
        crate::controller::DiagnosticSnapshot::default()
    );
    let actual = block_on(stream.collect::<Vec<_>>());
    assert_eq!(wire(&actual), wire(&baseline));
    assert_eq!(stats.counts.rejected_frames.load(Ordering::Relaxed), 4);
    assert_eq!(view.read().rejected_frames, 4);
    assert_eq!(view.read(), view.read());
    assert_eq!(
        stats.snapshot_reads.load(Ordering::Relaxed),
        baseline_stats.snapshot_reads.load(Ordering::Relaxed)
    );
}

#[test]
fn projection_failure_during_bind_closes_the_started_invocation() {
    let (runtime, owner, _, _) = crate::controller::render_tool::tests::tools();
    // A neutral kernel permits another adapter's message id. It cannot be
    // attributed by this typed adapter; fail closed without losing AgentEnd.
    runtime
        .transaction(|cp| {
            cp.messages[0].id = Id("other-adapter-assistant".into());
            Ok(())
        })
        .unwrap();
    drop(owner);
    let (stream, _) = start(&runtime, vec![], true);
    let events = block_on(stream.collect::<Vec<_>>());
    let types = wire(&events)
        .into_iter()
        .map(|e| e["type"].as_str().unwrap().to_string())
        .collect::<Vec<_>>();
    assert_eq!(types, ["agent_start", "run_error", "agent_end"]);
    assert!(matches!(&events[2], AgentEvent::AgentEnd { messages } if messages.is_empty()));
    assert!(runtime.claim().is_ok());
}

#[test]
fn no_work_has_no_invocation_and_exhausted_successor_emits_only_run_blocked() {
    let (runtime, stream, _) = fixture(vec![answer(false, StopReason::Stop)], true);
    verify_end(&block_on(stream.collect::<Vec<_>>()));
    let (stream, _) = start(&runtime, vec![], true);
    assert!(block_on(stream.collect::<Vec<_>>()).is_empty());
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("budget".into()),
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
    prompt(&runtime, "first");
    let (stream, _) = start(&runtime, vec![answer(true, StopReason::ToolUse)], true);
    verify_end(&block_on(stream.collect::<Vec<_>>()));
    prompt(&runtime, "next");
    let (stream, _) = start(&runtime, vec![], true);
    let events = block_on(stream.collect::<Vec<_>>());
    assert_eq!(events.len(), 1);
    assert!(
        matches!(&events[0], AgentEvent::RunBlocked { reason } if reason == include_str!("../../prompts/execution-budget-exhausted.md").trim_end())
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn repeated_ids_are_scoped_by_round_and_run_in_the_real_pump(
        rounds in 1usize..4, calls in 1usize..5, parallel in any::<bool>(), text in "[a-z]{0,40}"
    ) {
        let mut reply = answer(true, StopReason::ToolUse);
        reply.content = (0..calls).map(|i| AssistantContent::ToolCall(ToolCall {
            id: format!("same:{i}"), name: "fixture".into(), arguments: json!({"text":text}), thought_signature: None,
        })).collect();
        let replies = || (0..rounds).map(|_| reply.clone()).chain([answer(false, StopReason::Stop)]).collect();
        let (runtime, stream, diagnostics) = fixture(replies(), parallel);
        let first = block_on(stream.collect::<Vec<_>>());
        prompt(&runtime, "second invocation");
        let (stream, second_diagnostics) = start(&runtime, replies(), parallel);
        let second = block_on(stream.collect::<Vec<_>>());
        for events in [first, second] {
            verify_end(&events);
            let ends = events.iter().filter_map(|event| match event {
                AgentEvent::ToolExecutionEnd { tool_call_id, .. } => Some(tool_call_id.clone()), _ => None,
            }).collect::<Vec<_>>();
            let expected = (0..rounds).flat_map(|_| (0..calls).map(|i| format!("same:{i}"))).collect::<Vec<_>>();
            prop_assert_eq!(ends, expected);
            let turns = events.iter().filter_map(|event| match event {
                AgentEvent::TurnEnd { tool_results, .. } => Some(tool_results.len()), _ => None,
            }).collect::<Vec<_>>();
            prop_assert_eq!(turns, (0..rounds).map(|_| calls).chain([0]).collect::<Vec<_>>());
        }
        prop_assert_eq!(diagnostics.counts.rejected_frames.load(Ordering::Relaxed), 0);
        prop_assert_eq!(second_diagnostics.counts.rejected_frames.load(Ordering::Relaxed), 0);
    }
}

struct Deltas {
    count: usize,
}
impl ApiProvider for Deltas {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        let header = answer(false, StopReason::Stop);
        let mut final_message = header.clone();
        final_message.content = vec![AssistantContent::Text(
            sawyer_runtime_messages::TextContent {
                text: "x".repeat(128),
                text_signature: None,
            },
        )];
        let events = [
            AssistantMessageEvent::Start { partial: header },
            AssistantMessageEvent::TextStart { content_index: 0 },
        ]
        .into_iter()
        .chain((0..self.count).map(|_| AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: "x".repeat(128 / self.count),
        }))
        .chain([AssistantMessageEvent::Done {
            reason: StopReason::Stop,
            message: final_message,
        }]);
        AssistantMessageEventStream::new(stream::iter(events.collect::<Vec<_>>()))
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
fn host_frames_do_not_add_snapshot_reads() {
    let mut counts = vec![];
    for count in [1, 2, 128] {
        let runtime = Runtime::open(
            Checkpoint::new(
                Id("deltas".into()),
                "scope".into(),
                vec![],
                Limits::default(),
            ),
            Box::new(MemoryStore),
        )
        .unwrap();
        prompt(&runtime, "input");
        let input = model::Inputs::new(
            Arc::new(Deltas { count }),
            Model {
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
            },
            Arc::from(""),
            SimpleStreamOptions::default(),
            TruncatedCalls::Allow,
            |_| model::FailureKind {
                transient: false,
                overflow: false,
            },
        )
        .unwrap();
        let catalog = Arc::new(ToolCatalog::new([]).unwrap());
        let script = Script {
            inputs: Arc::new(input),
            catalog,
            parallel: true,
            clock: 123,
            tool_text: None,
            progress: false,
        };
        let (stream, diagnostics) = run(
            runtime.claim().unwrap(),
            Arc::new(script),
            Options {
                diagnostics: Arc::default(),
                lists: Lists::fixed(Arc::new(ToolCatalog::new([]).unwrap())),
                mode: ToolExecutionMode::Parallel,
                max_tokens: None,
                compaction: None,
            },
        );
        let events = block_on(stream.collect::<Vec<_>>());
        verify_end(&events);
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, AgentEvent::MessageUpdate { .. }))
                .count(),
            count + 1
        );
        counts.push(diagnostics.snapshot_reads.load(Ordering::Relaxed));
        assert_eq!(
            diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
            0
        );
    }
    assert!(counts[0] > 0);
    assert_eq!(counts, vec![counts[0]; 3]);
}
