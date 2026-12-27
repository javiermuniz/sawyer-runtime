use super::*;
use crate::controller::{
    catalog::ToolCatalog,
    frame::{HostFrame, Progress},
    model,
    owned::OwnedRunner,
};
use futures::{executor::block_on, stream, StreamExt};
use sawyer_runtime::{
    checkpoint::Effect,
    protocol::*,
    runner::{Completion, Frame, Host, Output},
    store::{Runtime, Store},
};
use sawyer_runtime_interfaces::{ApiProvider, SimpleStreamOptions, StreamOptions};
use sawyer_runtime_messages::{
    AssistantMessage, AssistantMessageEventStream, Context as ProviderContext, Message, Model,
    ModelCost, TextContent,
};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
struct Memory {
    fail_receipt: bool,
}
impl Store for Memory {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        if self.fail_receipt
            && (!cp.interrupted.is_empty() || cp.messages.iter().any(|m| m.role == Role::Assistant))
        {
            return Err(Error::Storage("receipt failure".into()));
        }
        cp.validate()
    }
}
struct Provider {
    api: String,
    replies: Mutex<VecDeque<Vec<AssistantMessageEvent>>>,
}
impl ApiProvider for Provider {
    fn api(&self) -> &str {
        &self.api
    }
    fn stream(
        &self,
        _: &Model,
        _: &ProviderContext,
        _: StreamOptions,
    ) -> AssistantMessageEventStream {
        AssistantMessageEventStream::new(stream::iter(
            self.replies.lock().unwrap().pop_front().unwrap(),
        ))
    }
    fn stream_simple(
        &self,
        m: &Model,
        c: &ProviderContext,
        o: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.stream(m, c, o.base)
    }
}
struct ModelHost {
    inputs: Arc<model::Inputs>,
    catalog: Arc<ToolCatalog>,
}
impl Host for ModelHost {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = stream::BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, op: &OperationId) -> Progress {
        Progress::new(op.clone())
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
            Effect::ResolveStream {
                resolution: StreamResolution::Keep,
                ..
            } => stream::iter([Frame::complete(Completion::StreamResolved)]).boxed(),
            _ => panic!("unexpected effect"),
        }
    }
}
fn host(
    final_message: &AssistantMessage,
    replies: Vec<Vec<AssistantMessageEvent>>,
) -> Arc<ModelHost> {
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
    Arc::new(ModelHost {
        inputs: Arc::new(
            model::Inputs::new(
                Arc::new(Provider {
                    api: model.api.clone(),
                    replies: Mutex::new(replies.into()),
                }),
                model,
                Arc::from(""),
                SimpleStreamOptions::default(),
                model::TruncatedCalls::Suppress,
                |message| model::FailureKind {
                    transient: message.failure.is_some(),
                    overflow: false,
                },
            )
            .unwrap(),
        ),
        catalog: Arc::new(ToolCatalog::new([]).unwrap()),
    })
}
fn replies(final_message: &AssistantMessage, partial: bool) -> Vec<Vec<AssistantMessageEvent>> {
    let header = AssistantMessage {
        api: final_message.api.clone(),
        provider: final_message.provider.clone(),
        model: final_message.model.clone(),
        timestamp: final_message.timestamp,
        ..Default::default()
    };
    let mut first = vec![];
    if partial {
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
        error: final_message.clone(),
    });
    vec![
        first,
        vec![AssistantMessageEvent::Done {
            reason: StopReason::Stop,
            message: AssistantMessage {
                content: vec![AssistantContent::Text(TextContent {
                    text: "answer".into(),
                    text_signature: None,
                })],
                ..header
            },
        }],
    ]
}
async fn span(
    final_message: &AssistantMessage,
    partial: bool,
    retries: u32,
    fail_receipt: bool,
) -> (Vec<Value>, usize, bool) {
    let mut cp = Checkpoint::new(
        Id("surface".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    cp.limits.model_retries = retries;
    let runtime = Runtime::open(cp, Box::new(Memory { fail_receipt })).unwrap();
    let mut runner = OwnedRunner::new(
        runtime.claim().unwrap(),
        host(final_message, replies(final_message, partial)),
    );
    let mut surface = ModelSurface::default();
    let mut events = vec![];
    let mut failed = false;
    while let Some(output) = runner.next().await {
        let cp = runner.last_snapshot().unwrap();
        match output {
            Output::Host(HostFrame::Model { operation, event }) => {
                if let Some(event) = surface.frame(cp, operation, event) {
                    events.push(serde_json::to_value(event).unwrap());
                }
            }
            Output::Runtime(event) => {
                let receipt = match &event.kind {
                    EventKind::ModelResult {
                        operation, round, ..
                    } => Some((
                        operation,
                        FinalSource::Message {
                            index: cp
                                .messages
                                .iter()
                                .position(|m| {
                                    m.id.0 == format!("{}:{round}:assistant", operation.run)
                                })
                                .unwrap(),
                            event: cp
                                .events
                                .iter()
                                .position(|e| e.sequence == event.sequence)
                                .unwrap(),
                        },
                    )),
                    EventKind::StreamResolved {
                        model,
                        resolution: StreamResolution::Keep,
                        ..
                    } => Some((
                        model,
                        FinalSource::Interruption(
                            cp.interrupted
                                .iter()
                                .position(|raw| &raw.operation == model)
                                .unwrap(),
                        ),
                    )),
                    _ => None,
                };
                if let Some((op, source)) = receipt {
                    let mut cursor = surface.committed(cp, op, source, None).unwrap();
                    while let Some(event) = cursor.next().unwrap() {
                        events.push(serde_json::to_value(event).unwrap());
                    }
                }
            }
            Output::Error(_) => {
                failed = true;
                break;
            }
            _ => {}
        }
    }
    (events, surface.rejected_frames(), failed)
}
#[test]
fn real_runner_model_spans_equal_fixed_clock_native_oracle() {
    block_on(async {
        let fixture: Value =
            serde_json::from_str(include_str!("../../tests/fixtures/model_spans.json")).unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let final_message: AssistantMessage =
                serde_json::from_value(row["provider_final"].clone()).unwrap();
            let (events, rejected, failed) = span(
                &final_message,
                row["case"] == "partial_terminal",
                row["max_retries"].as_u64().unwrap() as u32,
                false,
            )
            .await;
            assert!(!failed);
            assert_eq!(rejected, 0);
            assert_eq!(json!(events), row["native_span"], "{row}");
        }
    });
}
#[test]
fn failed_commit_never_closes_speculative_model_output() {
    block_on(async {
        let final_message = AssistantMessage {
            api: "fixture".into(),
            model: "fixture".into(),
            provider: "fixture".into(),
            stop_reason: StopReason::Error,
            error_message: Some("failed".into()),
            ..Default::default()
        };
        let (events, rejected, failed) = span(&final_message, true, 0, true).await;
        assert!(failed);
        assert_eq!(rejected, 0);
        assert_eq!(
            events
                .iter()
                .map(|e| e["type"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["message_start", "message_update", "message_update"]
        );
    });
}
#[test]
fn stale_and_terminal_frames_are_counted_without_a_public_event() {
    let mut cp = Checkpoint::new(
        Id("surface".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    let operation = OperationId {
        lane: cp.lane.clone(),
        run: cp.run,
        owner: 1,
        sequence: 1,
    };
    cp.phase = Phase::Model {
        operation: operation.clone(),
        round: 1,
        epoch: 0,
        attempt: 0,
    };
    let mut surface = ModelSurface::default();
    let mut foreign = operation.clone();
    foreign.sequence += 1;
    assert!(surface
        .frame(
            &cp,
            foreign,
            Box::new(AssistantMessageEvent::Start {
                partial: AssistantMessage::default()
            })
        )
        .is_none());
    assert!(surface
        .frame(
            &cp,
            operation,
            Box::new(AssistantMessageEvent::Done {
                reason: StopReason::Stop,
                message: AssistantMessage::default()
            })
        )
        .is_none());
    assert_eq!(surface.rejected_frames(), 2);
}

#[test]
fn committed_length_final_closes_before_truncation_and_rejects_wrong_receipt() {
    for text in ["", " \n ", "visible"] {
        let runtime = Runtime::open(
            Checkpoint::new(
                Id("length".into()),
                "scope".into(),
                vec![],
                Limits::default(),
            ),
            Box::new(Memory {
                fail_receipt: false,
            }),
        )
        .unwrap();
        let owner = runtime.claim().unwrap();
        let Effect::Model {
            operation,
            run,
            round,
            ..
        } = owner.advance().unwrap()
        else {
            panic!("model")
        };
        let mut surface = ModelSurface::default();
        let cp = runtime.snapshot_shared().unwrap();
        assert!(matches!(
            surface.frame(
                &cp,
                operation.clone(),
                Box::new(AssistantMessageEvent::Start {
                    partial: AssistantMessage::default()
                })
            ),
            Some(AgentEvent::MessageStart { .. })
        ));
        runtime
            .transaction(|cp| {
                cp.model_result(
                    &operation,
                    ModelResult {
                        message: crate::codec::encode(
                            Id(format!("{run}:{round}:assistant")),
                            &Message::Assistant(AssistantMessage {
                                content: vec![AssistantContent::Text(TextContent {
                                    text: text.into(),
                                    text_signature: None,
                                })],
                                stop_reason: StopReason::Length,
                                ..Default::default()
                            }),
                        )
                        .unwrap(),
                        usage: Value::Null,
                        truncated: true,
                    },
                )
            })
            .unwrap();
        let cp = runtime.snapshot_shared().unwrap();
        let event = cp
            .events
            .iter()
            .position(|e| matches!(e.kind, EventKind::ModelResult { .. }))
            .unwrap();
        let mut wrong = operation.clone();
        wrong.sequence += 1;
        assert!(surface
            .committed(
                &cp,
                &wrong,
                FinalSource::Message { index: 0, event },
                Some(7)
            )
            .is_err());
        let mut cursor = surface
            .committed(
                &cp,
                &operation,
                FinalSource::Message { index: 0, event },
                Some(7),
            )
            .unwrap();
        assert!(matches!(
            cursor.next().unwrap(),
            Some(AgentEvent::MessageEnd { .. })
        ));
        let Some(AgentEvent::Truncated {
            max_tokens,
            has_text,
        }) = cursor.next().unwrap()
        else {
            panic!("truncated")
        };
        assert_eq!(max_tokens, Some(7));
        assert_eq!(has_text, !text.trim().is_empty());
        assert!(cursor.next().unwrap().is_none());
        assert_eq!(surface.rejected_frames(), 0);
    }
}
