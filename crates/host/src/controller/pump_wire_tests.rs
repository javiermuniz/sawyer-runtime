//! Full native-wire oracles. Providers supply only the original scripted inputs;
//! all presentation, turn boundaries, and AgentEnd assembly run in the pump.
use super::*;
use sawyer_runtime_messages::TextContent;
use std::collections::VecDeque;
use std::sync::atomic::AtomicBool;

struct SteerOnExecute {
    inner: Script,
    runtime: Runtime,
    admitted: AtomicBool,
}
impl Host for SteerOnExecute {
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
    fn perform(&self, effect: Effect, cp: Checkpoint) -> Self::Operation {
        // Same admission point as the native captured tool's execute method.
        // Announcing a start is earlier than execution and conveys no authority.
        if matches!(effect, Effect::Execute(_)) && !self.admitted.swap(true, Ordering::Relaxed) {
            admit(&self.runtime, "next input", 123);
        }
        self.inner.perform(effect, cp)
    }
}

struct Frames {
    api: String,
    replies: Mutex<VecDeque<Vec<AssistantMessageEvent>>>,
}
impl ApiProvider for Frames {
    fn api(&self) -> &str {
        &self.api
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        AssistantMessageEventStream::new(stream::iter(
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected model request"),
        ))
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.stream(model, context, options.base)
    }
}
fn scripted_inputs(
    header: &AssistantMessage,
    replies: Vec<Vec<AssistantMessageEvent>>,
) -> Arc<model::Inputs> {
    Arc::new(
        model::Inputs::new(
            Arc::new(Frames {
                api: header.api.clone(),
                replies: Mutex::new(replies.into()),
            }),
            Model {
                api: header.api.clone(),
                id: header.model.clone(),
                name: "fixture".into(),
                provider: header.provider.clone(),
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
            |message| model::FailureKind {
                transient: message.failure.is_some(),
                overflow: false,
            },
        )
        .unwrap(),
    )
}
fn admit(runtime: &Runtime, text: &str, timestamp: i64) {
    let cp = runtime.snapshot_shared().unwrap();
    runtime
        .admit(AdmittedControl {
            id: Id(format!("control:{text}")),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind: ControlKind::Steer(
                crate::codec::encode(
                    Id(format!("input:{text}")),
                    &TypedMessage::User(UserMessage {
                        content: UserContent::Text(text.into()),
                        timestamp,
                    }),
                )
                .unwrap(),
            ),
        })
        .unwrap();
}
fn assert_wire(actual: &[AgentEvent], expected: &Value, label: &str) {
    let actual = wire(actual);
    let expected = expected.as_array().unwrap();
    assert_eq!(
        actual.len(),
        expected.len(),
        "{label}: types {:?} != {:?}",
        actual.iter().map(|e| &e["type"]).collect::<Vec<_>>(),
        expected.iter().map(|e| &e["type"]).collect::<Vec<_>>()
    );
    for (i, (actual, expected)) in actual.iter().zip(expected).enumerate() {
        assert_eq!(actual, expected, "{label}, full event {i}");
    }
}
#[test]
fn failed_finals_and_retries_match_native_whole_runs() {
    let fixtures = [
        include_str!("../../tests/fixtures/model_runs.json"),
        include_str!("../../tests/fixtures/model_retry_two.json"),
    ];
    for encoded in fixtures {
        let fixture: Value = serde_json::from_str(encoded).unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let terminal: AssistantMessage =
                serde_json::from_value(row["provided_terminal"].clone()).unwrap();
            let header = AssistantMessage {
                api: terminal.api.clone(),
                provider: terminal.provider.clone(),
                model: terminal.model.clone(),
                timestamp: terminal.timestamp,
                ..Default::default()
            };
            let mut first = vec![];
            if row["case"] == "partial_terminal" {
                first.extend([
                    AssistantMessageEvent::Start {
                        partial: header.clone(),
                    },
                    AssistantMessageEvent::TextStart { content_index: 0 },
                    AssistantMessageEvent::TextDelta {
                        content_index: 0,
                        delta: "visible partial".into(),
                    },
                ]);
            }
            first.push(AssistantMessageEvent::Error {
                reason: StopReason::Error,
                error: terminal,
            });
            let success = AssistantMessage {
                content: vec![AssistantContent::Text(TextContent {
                    text: "answer".into(),
                    text_signature: None,
                })],
                ..header.clone()
            };
            let retries = row["max_retries"].as_u64().unwrap();
            let mut replies = vec![first; retries.max(1) as usize];
            replies.push(vec![AssistantMessageEvent::Done {
                reason: StopReason::Stop,
                message: success,
            }]);
            let inputs = scripted_inputs(&header, replies);
            let mut cp = Checkpoint::new(
                Id("wire".into()),
                "scope".into(),
                vec![],
                Limits {
                    model_retries: retries as u32,
                    ..Default::default()
                },
            );
            let mut policy = sawyer_runtime::policy::ExecutionPolicy::default();
            policy.backoff.base_ms = 0;
            cp.configure_execution_policy(policy).unwrap();
            let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
            admit(&runtime, "fixture", 1700000000123);
            let catalog = Arc::new(ToolCatalog::new([]).unwrap());
            let (events, diagnostics) = run(
                runtime.claim().unwrap(),
                Arc::new(Script {
                    inputs,
                    catalog: catalog.clone(),
                    parallel: true,
                    clock: 123,
                    tool_text: None,
                    progress: false,
                }),
                Options {
                    diagnostics: Arc::default(),
                    catalog,
                    mode: ToolExecutionMode::Parallel,
                    max_tokens: None,

                    policy_revision: None,

                    compaction: None,
                },
            );
            let actual = block_on(events.collect::<Vec<_>>());
            assert_wire(
                &actual,
                &row["wire"],
                &format!("{} retry={retries}", row["case"]),
            );
            assert_eq!(
                diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
                0
            );
        }
    }
}

#[test]
fn steer_during_tools_matches_native_whole_run() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/steer_tool_order.json")).unwrap();
    let first: AssistantMessage = serde_json::from_value(fixture["first"].clone()).unwrap();
    let last: AssistantMessage = serde_json::from_value(fixture["last"].clone()).unwrap();
    let inputs = scripted_inputs(
        &first,
        vec![
            vec![AssistantMessageEvent::Done {
                reason: first.stop_reason,
                message: first.clone(),
            }],
            vec![AssistantMessageEvent::Done {
                reason: last.stop_reason,
                message: last,
            }],
        ],
    );
    assert_eq!(fixture["tool_clocks"][0], fixture["tool_clocks"][1]);
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("steer-wire".into()),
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
    let catalog = Arc::new(ToolCatalog::new([]).unwrap());
    let (events, diagnostics) = run(
        runtime.claim().unwrap(),
        Arc::new(SteerOnExecute {
            runtime: runtime.clone(),
            admitted: AtomicBool::new(false),
            inner: Script {
                inputs,
                catalog: catalog.clone(),
                parallel: true,
                clock: fixture["tool_clocks"][0].as_i64().unwrap(),
                tool_text: Some("done"),
                progress: false,
            },
        }),
        Options {
            diagnostics: Arc::default(),
            catalog,
            mode: ToolExecutionMode::Parallel,
            max_tokens: None,

            policy_revision: None,

            compaction: None,
        },
    );
    let actual = block_on(events.collect::<Vec<_>>());
    assert_wire(&actual, &fixture["wire"], "steer during tools");
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
