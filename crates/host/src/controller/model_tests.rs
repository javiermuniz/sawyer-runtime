use super::*;
use crate::controller::{frame::Progress, owned::OwnedRunner};
use futures::{executor::block_on, stream, StreamExt};
use sawyer_runtime::{
    checkpoint::Effect,
    protocol::*,
    runner::{Host, Output},
    store::{Runtime, Store},
};
use sawyer_runtime_interfaces::StreamOptions;
use sawyer_runtime_messages::Message;
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessageEventStream, ModelCost, TextContent, UserContent, UserMessage,
};
use serde_json::json;
use std::{collections::VecDeque, sync::Mutex};

struct Request {
    model: Model,
    context: Context,
    options: SimpleStreamOptions,
}
struct Provider {
    replies: Mutex<VecDeque<Vec<AssistantMessageEvent>>>,
    requests: Arc<Mutex<Vec<Request>>>,
}
impl ApiProvider for Provider {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        panic!("simple path required")
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.requests.lock().unwrap().push(Request {
            model: model.clone(),
            context: context.clone(),
            options,
        });
        AssistantMessageEventStream::new(stream::iter(
            self.replies.lock().unwrap().pop_front().unwrap(),
        ))
    }
}
fn model() -> Model {
    Model {
        id: "model".into(),
        name: "fixture".into(),
        api: "fixture".into(),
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
    }
}
fn classifier(message: &AssistantMessage) -> FailureKind {
    FailureKind {
        transient: message.failure.is_some(),
        overflow: false,
    }
}
fn assistant(text: &str, stop_reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        api: "fixture".into(),
        provider: "fixture".into(),
        model: "model".into(),
        content: vec![AssistantContent::Text(TextContent {
            text: text.into(),
            text_signature: Some("opaque-signature".into()),
        })],
        timestamp: 123,
        stop_reason,
        ..Default::default()
    }
}
fn operation() -> OperationId {
    OperationId {
        lane: Id("model".into()),
        owner: 1,
        run: 1,
        sequence: 1,
    }
}
fn snapshot() -> Checkpoint {
    Checkpoint::new(
        Id("model".into()),
        "scope".into(),
        vec![crate::codec::encode(
            Id("user".into()),
            &Message::User(UserMessage {
                content: UserContent::Text("input".into()),
                timestamp: 12,
            }),
        )
        .unwrap()],
        Limits::default(),
    )
}
fn inputs(
    replies: Vec<Vec<AssistantMessageEvent>>,
    options: SimpleStreamOptions,
) -> (Arc<Inputs>, Arc<Mutex<Vec<Request>>>) {
    let requests = Arc::new(Mutex::new(vec![]));
    let provider = Arc::new(Provider {
        replies: Mutex::new(replies.into()),
        requests: requests.clone(),
    });
    (
        Arc::new(
            Inputs::new(
                provider,
                model(),
                Arc::from("system"),
                options,
                TruncatedCalls::Suppress,
                classifier,
            )
            .unwrap(),
        ),
        requests,
    )
}

#[test]
fn provider_mismatch_is_refused_before_a_request() {
    let requests = Arc::new(Mutex::new(vec![]));
    let provider = Arc::new(Provider {
        replies: Mutex::new(VecDeque::new()),
        requests: requests.clone(),
    });
    let mut wrong = model();
    wrong.api = "other".into();
    assert!(matches!(
        Inputs::new(
            provider,
            wrong,
            Arc::from(""),
            SimpleStreamOptions::default(),
            TruncatedCalls::Suppress,
            classifier
        ),
        Err(InputsError::ApiMismatch { .. })
    ));
    assert!(requests.lock().unwrap().is_empty());
}

#[test]
fn request_and_terminal_preserve_selected_context_options_and_full_message() {
    block_on(async {
        let final_message = assistant("full final", StopReason::Length);
        let options = SimpleStreamOptions {
            base: StreamOptions {
                temperature: Some(0.25),
                max_tokens: Some(99),
                api_key: Some("synthetic-key".into()),
                headers: Some([("synthetic-header".into(), "value".into())].into()),
                metadata: Some([("fixture".into(), json!(3))].into_iter().collect()),
                env: Some([("SYNTHETIC_ENV".into(), "fixture".into())].into()),
                session_id: Some("session".into()),
                parent_session_id: Some("parent".into()),
                timeout_ms: Some(42),
                websocket_connect_timeout_ms: Some(43),
                max_retries: Some(2),
                max_retry_delay_ms: Some(44),
                ..Default::default()
            },
            ..Default::default()
        };
        let (inputs, requests) = inputs(
            vec![vec![AssistantMessageEvent::Done {
                reason: StopReason::Length,
                message: final_message.clone(),
            }]],
            options,
        );
        let catalog = Arc::new(ToolCatalog::new([]).unwrap());
        let frames = perform(inputs, catalog, operation(), 1, Arc::new(snapshot()))
            .collect::<Vec<_>>()
            .await;
        assert_eq!(frames.len(), 2);
        let Frame::Output(HostFrame::Model { event, .. }) = &frames[0] else {
            panic!("start")
        };
        assert_eq!(
            event.as_ref(),
            &AssistantMessageEvent::Start {
                partial: final_message.clone()
            }
        );
        let Frame::Complete(completion) = &frames[1] else {
            panic!("commit candidate")
        };
        let Completion::Model(Ok(result)) = completion.as_ref() else {
            panic!("success")
        };
        assert!(result.truncated);
        assert_eq!(
            crate::projection::decode(&result.message).unwrap(),
            Message::Assistant(final_message)
        );
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let request = &requests[0];
        assert_eq!(request.model, model());
        assert_eq!(request.context.system_prompt.as_deref(), Some("system"));
        assert_eq!(
            request.context.messages,
            vec![Message::User(UserMessage {
                content: UserContent::Text("input".into()),
                timestamp: 12
            })]
        );
        assert!(request.context.tools.is_none());
        assert_eq!(request.options.base.temperature, Some(0.25));
        assert_eq!(request.options.base.max_tokens, Some(99));
        assert_eq!(
            request.options.base.api_key.as_deref(),
            Some("synthetic-key")
        );
        assert_eq!(
            request.options.base.headers.as_ref().unwrap()["synthetic-header"],
            "value"
        );
        assert_eq!(
            request.options.base.metadata.as_ref().unwrap()["fixture"],
            json!(3)
        );
        assert_eq!(
            request.options.base.env.as_ref().unwrap()["SYNTHETIC_ENV"],
            "fixture"
        );
        assert_eq!(request.options.base.session_id.as_deref(), Some("session"));
        assert_eq!(
            request.options.base.parent_session_id.as_deref(),
            Some("parent")
        );
        assert_eq!(request.options.base.timeout_ms, Some(42));
        assert_eq!(request.options.base.websocket_connect_timeout_ms, Some(43));
        assert_eq!(request.options.base.max_retries, Some(2));
        assert_eq!(request.options.base.max_retry_delay_ms, Some(44));
    });
}

struct Memory;
impl Store for Memory {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        cp.validate()
    }
}
struct ModelHost {
    inputs: Arc<Inputs>,
    catalog: Arc<ToolCatalog>,
}
impl Host for ModelHost {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, op: &OperationId) -> Progress {
        Progress::new(op.clone())
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, effect: Effect, snapshot: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            Effect::Model {
                operation, round, ..
            } => perform(
                self.inputs.clone(),
                self.catalog.clone(),
                operation,
                round,
                snapshot,
            ),
            Effect::ResolveStream {
                resolution: StreamResolution::Keep,
                ..
            } => stream::iter([Frame::complete(Completion::StreamResolved)]).boxed(),
            _ => panic!("unexpected effect"),
        }
    }
}

#[test]
fn real_runner_keeps_provider_final_error_with_and_without_output_before_retry() {
    block_on(async {
        for partial in [false, true] {
            for retries in [0, 1] {
                let mut failed = assistant("provider terminal text", StopReason::Error);
                failed.error_message = Some("service unavailable".into());
                failed.response_id = Some("terminal-id".into());
                failed.usage.input = 11;
                failed.usage.output = 7;
                failed.failure = Some(Box::new(sawyer_runtime_messages::ProviderFailure {
                    class: sawyer_runtime_messages::FailureClass::Service,
                    status: Some(503),
                    retry_after_ms: Some(1),
                }));
                let mut first = vec![];
                if partial {
                    first.extend([
                        AssistantMessageEvent::Start {
                            partial: assistant("", StopReason::Stop),
                        },
                        AssistantMessageEvent::TextDelta {
                            content_index: 0,
                            delta: "different streamed text".into(),
                        },
                    ]);
                }
                first.push(AssistantMessageEvent::Error {
                    reason: StopReason::Error,
                    error: failed.clone(),
                });
                let success = assistant("answer", StopReason::Stop);
                let (inputs, requests) = inputs(
                    vec![
                        first,
                        vec![AssistantMessageEvent::Done {
                            reason: StopReason::Stop,
                            message: success.clone(),
                        }],
                    ],
                    SimpleStreamOptions::default(),
                );
                let mut cp = snapshot();
                cp.limits.model_retries = retries;
                let runtime = Runtime::open(cp, Box::new(Memory)).unwrap();
                let host = Arc::new(ModelHost {
                    inputs,
                    catalog: Arc::new(ToolCatalog::new([]).unwrap()),
                });
                let mut stream = OwnedRunner::new(runtime.claim().unwrap(), host);
                let mut resolved = false;
                let mut retry_count = 0;
                while let Some(output) = stream.next().await {
                    match output {
                        Output::Runtime(event) => match event.kind {
                            EventKind::StreamResolved {
                                resolution: StreamResolution::Keep,
                                ..
                            } => {
                                let cp = stream.last_snapshot().unwrap();
                                let raw = cp.interrupted.last().unwrap();
                                assert_eq!(
                                    serde_json::to_value(
                                        crate::projection::decode(&raw.message).unwrap()
                                    )
                                    .unwrap(),
                                    serde_json::to_value(Message::Assistant(failed.clone()))
                                        .unwrap()
                                );
                                resolved = true;
                            }
                            EventKind::ModelRetry { .. } => {
                                assert!(resolved);
                                retry_count += 1;
                            }
                            _ => {}
                        },
                        Output::Error(e) => panic!("{e}"),
                        _ => {}
                    }
                }
                assert!(resolved);
                assert_eq!(retry_count, retries);
                assert_eq!(requests.lock().unwrap().len(), 1 + retries as usize);
                if retries == 1 {
                    let cp = runtime.snapshot_shared().unwrap();
                    assert_eq!(
                        crate::projection::decode(cp.messages.last().unwrap()).unwrap(),
                        Message::Assistant(success)
                    );
                }
            }
        }
    });
}

#[test]
fn two_retries_keep_distinct_raw_receipts_and_exact_wire_in_one_round() {
    block_on(async {
        for final_success in [false, true] {
            let failed_count = if final_success { 2 } else { 3 };
            let mut failed_messages = vec![];
            let mut replies = vec![];
            for attempt in 0..failed_count {
                let mut failed = assistant(&format!("failed final {attempt}"), StopReason::Error);
                failed.error_message = Some(format!("service failure {attempt}"));
                failed.response_id = Some(format!("response-{attempt}"));
                failed.usage.output = 7 + attempt;
                failed.failure = Some(Box::new(sawyer_runtime_messages::ProviderFailure {
                    class: sawyer_runtime_messages::FailureClass::Service,
                    status: Some(503),
                    retry_after_ms: Some(1),
                }));
                replies.push(vec![
                    AssistantMessageEvent::Start {
                        partial: assistant("", StopReason::Stop),
                    },
                    AssistantMessageEvent::TextStart { content_index: 0 },
                    AssistantMessageEvent::TextDelta {
                        content_index: 0,
                        delta: format!("streamed {attempt}"),
                    },
                    AssistantMessageEvent::Error {
                        reason: StopReason::Error,
                        error: failed.clone(),
                    },
                ]);
                failed_messages.push(Message::Assistant(failed));
            }
            let success = assistant("success", StopReason::Stop);
            if final_success {
                replies.push(vec![AssistantMessageEvent::Done {
                    reason: StopReason::Stop,
                    message: success.clone(),
                }]);
            }
            let (inputs, requests) = inputs(replies, SimpleStreamOptions::default());
            let mut cp = snapshot();
            cp.limits.model_retries = 2;
            let runtime = Runtime::open(cp, Box::new(Memory)).unwrap();
            let host = Arc::new(ModelHost {
                inputs,
                catalog: Arc::new(ToolCatalog::new([]).unwrap()),
            });
            let mut stream = OwnedRunner::new(runtime.claim().unwrap(), host);
            let mut wire = vec![];
            let mut retries = 0;
            while let Some(output) = stream.next().await {
                match output {
                    Output::Runtime(event) => match event.kind {
                        EventKind::StreamResolved {
                            model,
                            resolution: StreamResolution::Keep,
                            ..
                        } => {
                            let cp = stream.last_snapshot().unwrap();
                            cp.validate().unwrap();
                            let raw = cp
                                .interrupted
                                .iter()
                                .find(|raw| raw.operation == model)
                                .unwrap();
                            wire.push(
                                serde_json::to_value(
                                    crate::projection::decode(&raw.message).unwrap(),
                                )
                                .unwrap(),
                            );
                        }
                        EventKind::ModelRetry { .. } => retries += 1,
                        _ => {}
                    },
                    Output::Error(error) => panic!("{error}"),
                    _ => {}
                }
            }
            let cp = runtime.snapshot_shared().unwrap();
            cp.validate().unwrap();
            assert_eq!(cp.rounds, 1);
            assert_eq!(retries, 2);
            assert_eq!(requests.lock().unwrap().len(), 3);
            assert_eq!(
                serde_json::to_value(wire).unwrap(),
                serde_json::to_value(&failed_messages).unwrap()
            );
            assert_eq!(cp.interrupted.len(), failed_count as usize);
            for raw in &cp.interrupted {
                assert_eq!(
                    raw.message.id.0,
                    format!(
                        "{}:{}:{}:interrupted",
                        raw.operation.owner, raw.operation.run, raw.operation.sequence
                    )
                );
            }
            let ids: std::collections::BTreeSet<_> =
                cp.interrupted.iter().map(|raw| &raw.message.id).collect();
            assert_eq!(
                ids.len(),
                cp.interrupted.len(),
                "each operation owns a distinct raw receipt identity"
            );
            if final_success {
                assert_eq!(
                    crate::projection::decode(cp.messages.last().unwrap()).unwrap(),
                    Message::Assistant(success)
                );
                assert_eq!(
                    cp.phase,
                    sawyer_runtime::checkpoint::Phase::Terminal(Terminal::Completed)
                );
            } else {
                assert!(matches!(
                    cp.phase,
                    sawyer_runtime::checkpoint::Phase::Terminal(Terminal::Failed(_))
                ));
            }
        }
    });
}

fn assert_length_call_policy(policy: TruncatedCalls) -> serde_json::Value {
    use crate::controller::render_model::{FinalSource, ModelSurface};
    use sawyer_runtime::checkpoint::ToolState;
    use sawyer_runtime_messages::ToolCall;
    let mut cp = snapshot();
    cp.limits.rounds = 1;
    let owner = cp.claim_owner().unwrap();
    let Effect::Model {
        operation, round, ..
    } = cp.advance(&owner).unwrap()
    else {
        panic!("model")
    };
    let message = AssistantMessage {
        content: vec![AssistantContent::ToolCall(ToolCall {
            id: "call".into(),
            name: "fixture".into(),
            arguments: json!({"index":1}),
            thought_signature: None,
        })],
        ..assistant("", StopReason::Length)
    };
    let requests = Arc::new(Mutex::new(vec![]));
    let provider = Arc::new(Provider {
        requests,
        replies: Mutex::new(
            vec![vec![AssistantMessageEvent::Done {
                reason: StopReason::Length,
                message,
            }]]
            .into(),
        ),
    });
    let inputs = Arc::new(
        Inputs::new(
            provider,
            model(),
            Arc::from(""),
            SimpleStreamOptions::default(),
            policy,
            classifier,
        )
        .unwrap(),
    );
    let frames = block_on(
        perform(
            inputs,
            Arc::new(ToolCatalog::new([]).unwrap()),
            operation.clone(),
            round,
            Arc::new(cp.clone()),
        )
        .collect::<Vec<_>>(),
    );
    let result = frames
        .into_iter()
        .find_map(|f| match f {
            Frame::Complete(c) => match *c {
                Completion::Model(Ok(r)) => Some(r),
                _ => panic!("receipt"),
            },
            _ => None,
        })
        .unwrap();
    assert_eq!(result.truncated, policy == TruncatedCalls::Suppress);
    cp.model_result(&operation, result).unwrap();
    let receipt = cp
        .events
        .iter()
        .rposition(
            |e| matches!(&e.kind, EventKind::ModelResult { operation: op, .. } if op == &operation),
        )
        .unwrap();
    let mut surface = ModelSurface::default();
    let mut cursor = surface
        .committed(
            &cp,
            &operation,
            FinalSource::Message {
                index: 1,
                event: receipt,
            },
            Some(512),
        )
        .unwrap();
    let mut events = vec![];
    while let Some(e) = cursor.next().unwrap() {
        events.push(serde_json::to_value(e).unwrap());
    }
    assert_eq!(events[1]["message"]["stopReason"], "length");
    assert_eq!(
        events[2],
        json!({"type":"truncated","maxTokens":512,"hasText":false})
    );
    match policy {
        TruncatedCalls::Allow => {
            let Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } = cp.advance(&owner).unwrap()
            else {
                panic!("authorized")
            };
            cp.authorize(Grant {
                authorization: operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
                effect: EffectClass::NonIdempotent,
                parallel: true,
                host: serde_json::Value::Null,
            })
            .unwrap();
            let Effect::Execute(dispatch) = cp.advance(&owner).unwrap() else {
                panic!("executed")
            };
            assert_eq!(dispatch.grant.call.arguments.parsed().unwrap()["index"], 1);
            cp.tool_result(
                &dispatch,
                ToolOutcome::Completed {
                    value: json!("fixture ran"),
                    error: false,
                    terminate: false,
                },
            )
            .unwrap();
            assert!(matches!(cp.tools[0].state, ToolState::Done(_)));
        }
        TruncatedCalls::Suppress => {
            assert!(matches!(
                &cp.tools[0].state,
                ToolState::Suppressed(sawyer_runtime::protocol::SuppressionCause::Truncated)
            ));
            assert!(matches!(
                cp.advance(&owner).unwrap(),
                Effect::Finished(Terminal::Budget)
            ));
            assert_eq!(cp.dispatched, 0);
        }
    }
    cp.validate().unwrap();
    events.pop().unwrap()
}
#[test]
fn length_calls_allow_authorizes_and_executes_without_changing_truncated_event() {
    assert_eq!(
        assert_length_call_policy(TruncatedCalls::Allow),
        assert_length_call_policy(TruncatedCalls::Suppress)
    );
}
#[test]
fn length_calls_suppress_produces_kernel_suppression_without_execution() {
    assert_length_call_policy(TruncatedCalls::Suppress);
}

#[test]
fn nonresettable_host_acknowledges_keep_but_refuses_reset() {
    assert!(matches!(
        resolve(StreamResolution::Keep),
        Completion::StreamResolved
    ));
    assert!(
        matches!(resolve(StreamResolution::Reset), Completion::StreamResolutionFailed(reason)
        if reason == include_str!("../../prompts/model-reset-unsupported.md").trim_end())
    );
}
