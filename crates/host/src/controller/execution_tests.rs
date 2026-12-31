use super::*;
use futures::{executor::block_on, StreamExt};
use sawyer_runtime::protocol::Id;
use sawyer_runtime_interfaces::{ToolCompletion, ToolDefinition, ToolEventStream, ToolOutput};
use sawyer_runtime_messages::ToolResultMessage;
use serde_json::json;
use std::sync::atomic::AtomicUsize;
use std::sync::Mutex;

struct Probe {
    invoked: AtomicUsize,
    dropped: Arc<AtomicUsize>,
    received: Mutex<Option<ToolInvocation>>,
    outcome: Mutex<Option<ToolCompletion>>,
    wait_for_abort: bool,
}
struct Dropped(Arc<AtomicUsize>);
impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
impl Tool for Probe {
    fn definition(&self) -> ToolDefinition {
        panic!("bridge uses the selected catalog definition, never re-reads it")
    }
    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        self.invoked.fetch_add(1, Ordering::Relaxed);
        *self.received.lock().unwrap() = Some(invocation);
        let guard = Dropped(self.dropped.clone());
        Box::pin(async_stream::stream! {
            let _guard = guard;
            yield ToolEvent::Progress(ToolOutput::text("progress"));
            if self.wait_for_abort { signal.wait().await; }
            let outcome = self.outcome.lock().unwrap().take();
            if let Some(outcome) = outcome {
                yield ToolEvent::Complete(outcome);
                panic!("bridge polled after the first terminal receipt");
            }
        })
    }
}
fn operation() -> OperationId {
    OperationId {
        lane: Id("lane".into()),
        owner: 2,
        run: 3,
        sequence: 4,
    }
}
fn probe(outcome: Option<ToolCompletion>, wait_for_abort: bool) -> Arc<Probe> {
    Arc::new(Probe {
        invoked: AtomicUsize::new(0),
        dropped: Arc::new(AtomicUsize::new(0)),
        received: Mutex::new(None),
        outcome: Mutex::new(outcome),
        wait_for_abort,
    })
}
fn bridge(
    tool: Arc<Probe>,
    signal: AbortSignal,
    samples: Arc<AtomicUsize>,
    diagnostics: Arc<Diagnostics>,
) -> BoxStream<'static, Frame<HostFrame>> {
    perform(
        tool,
        ToolInvocation {
            call_id: "same-id:with:colons".into(),
            arguments: json!({"coerced":42}),
            job_id: None,
        },
        operation(),
        "exact.remote_name".into(),
        signal,
        Arc::new(move || {
            samples.fetch_add(1, Ordering::Relaxed);
            123
        }),
        diagnostics,
        true,
        AtEnd::nothing(),
    )
}
fn known() -> ToolCompletion {
    let mut output = ToolOutput::text("result");
    output
        .content
        .extend(ToolOutput::image("aGVsbG8=", "image/png").content);
    output.details = json!({"detail":true});
    output.terminate = true;
    ToolCompletion::Known {
        output,
        error: true,
    }
}
#[test]
fn lazy_bridge_preserves_progress_and_full_receipt_then_drops_tool_stream() {
    let tool = probe(Some(known()), false);
    let samples = Arc::new(AtomicUsize::new(0));
    let diagnostics = Arc::new(Diagnostics::default());
    let mut stream = bridge(
        tool.clone(),
        AbortSignal::new(),
        samples.clone(),
        diagnostics.clone(),
    );
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 0);
    block_on(async {
        let Some(Frame::Output(HostFrame::Tool {
            operation: actual,
            output,
        })) = stream.next().await
        else {
            panic!("progress")
        };
        assert_eq!(actual, operation());
        assert_eq!(output.content, ToolOutput::text("progress").content);
        assert_eq!(
            tool.received.lock().unwrap().as_ref().unwrap().arguments,
            json!({"coerced":42})
        );
        let Some(Frame::Complete(completion)) = stream.next().await else {
            panic!("receipt")
        };
        assert_eq!(tool.dropped.load(Ordering::Relaxed), 1);
        let Completion::Tool(ToolOutcome::Completed {
            value,
            error,
            terminate,
        }) = *completion
        else {
            panic!("known")
        };
        let ToolCompletion::Known { output, .. } = known() else {
            unreachable!()
        };
        let expected = ToolResultMessage {
            tool_call_id: "same-id:with:colons".into(),
            tool_name: "exact.remote_name".into(),
            content: output.content,
            details: Some(output.details),
            is_error: true,
            timestamp: 123,
        };
        assert_eq!(value, serde_json::to_value(expected).unwrap());
        assert!(error && terminate);
        assert!(stream.next().await.is_none());
    });
    assert_eq!(samples.load(Ordering::Relaxed), 1);
    assert_eq!(diagnostics.receipt_errors(), 0);
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 1);
}
#[test]
fn unpolled_and_partial_drop_release_without_another_invocation() {
    let tool = probe(Some(known()), false);
    drop(bridge(
        tool.clone(),
        AbortSignal::new(),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Diagnostics::default()),
    ));
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 0);
    let mut stream = bridge(
        tool.clone(),
        AbortSignal::new(),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Diagnostics::default()),
    );
    block_on(stream.next());
    drop(stream);
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 1);
    assert_eq!(tool.dropped.load(Ordering::Relaxed), 1);
}
#[test]
fn cooperative_abort_still_delivers_the_tools_actual_known_receipt() {
    let tool = probe(Some(known()), true);
    let signal = AbortSignal::new();
    let mut stream = bridge(
        tool.clone(),
        signal.clone(),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Diagnostics::default()),
    );
    block_on(stream.next());
    signal.abort();
    assert!(
        matches!(block_on(stream.next()),Some(Frame::Complete(c)) if matches!(*c,Completion::Tool(ToolOutcome::Completed {..})))
    );
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 1);
}
#[test]
fn uncertain_and_eof_never_sample_a_receipt_clock_or_invent_success() {
    for outcome in [
        None,
        Some(ToolCompletion::Uncertain {
            reason: "lost".into(),
        }),
    ] {
        let eof = outcome.is_none();
        let samples = Arc::new(AtomicUsize::new(0));
        let tool = probe(outcome, false);
        let mut stream = bridge(
            tool.clone(),
            AbortSignal::new(),
            samples.clone(),
            Arc::new(Diagnostics::default()),
        );
        block_on(stream.next());
        let final_frame = block_on(stream.next());
        if eof {
            assert!(final_frame.is_none());
        } else {
            assert!(
                matches!(final_frame,Some(Frame::Complete(c)) if matches!(&*c,Completion::Tool(ToolOutcome::Uncertain {reason}) if reason=="lost"))
            );
            assert!(block_on(stream.next()).is_none());
        }
        assert_eq!(samples.load(Ordering::Relaxed), 0);
        assert_eq!(tool.dropped.load(Ordering::Relaxed), 1);
    }
}
struct FailingReceiptEncoder;
impl ReceiptEncoder for FailingReceiptEncoder {
    fn encode(
        &self,
        _: &str,
        _: &str,
        _: ToolCompletion,
        _: &dyn Fn() -> i64,
    ) -> Option<ToolOutcome> {
        None
    }
}

#[test]
fn receipt_encoding_failure_becomes_uncertain_and_is_counted_privately() {
    let tool = probe(Some(known()), false);
    let diagnostics = Arc::new(Diagnostics::default());
    let mut stream = perform_with_encoder(
        tool.clone(),
        ToolInvocation {
            call_id: "same-id:with:colons".into(),
            arguments: json!({"coerced":42}),
            job_id: None,
        },
        operation(),
        "exact.remote_name".into(),
        AbortSignal::new(),
        Arc::new(|| 123),
        diagnostics.clone(),
        true,
        AtEnd::nothing(),
        FailingReceiptEncoder,
    );
    block_on(stream.next());
    let Some(Frame::Complete(c)) = block_on(stream.next()) else {
        panic!("completion")
    };
    assert!(
        matches!(*c,Completion::Tool(ToolOutcome::Uncertain {reason}) if reason==include_str!("../../prompts/tool-receipt-unavailable.md").trim_end())
    );
    assert_eq!(diagnostics.receipt_errors(), 1);
    let view = crate::controller::RunDiagnostics(diagnostics.clone());
    assert_eq!(view.read().receipt_errors, 1);
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 1);
    assert!(block_on(stream.next()).is_none());
}

#[test]
fn real_pump_receipt_encoding_failure_requests_recovery_without_end_or_redispatch() {
    use crate::{
        controller::{catalog::ToolCatalog, frame::Progress, pump},
        AgentEvent,
    };
    use sawyer_runtime::{
        checkpoint::{Checkpoint, Effect},
        protocol::*,
        runner::{Authorization, Host},
        store::{MemoryStore, Runtime},
    };
    use sawyer_runtime_interfaces::ToolExecutionMode;
    use sawyer_runtime_messages::{
        AssistantContent, AssistantMessage, Message, StopReason, ToolCall,
    };
    struct HostFixture {
        tool: Arc<Probe>,
        diagnostics: Arc<Diagnostics>,
    }
    impl Host for HostFixture {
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
        fn perform(&self, effect: Effect, _: Arc<Checkpoint>) -> Self::Operation {
            let completion = match effect {
                Effect::Model { run, round, .. } => Completion::Model(Ok(ModelResult {
                    message: crate::codec::encode(
                        Id(format!("{run}:{round}:assistant")),
                        &Message::Assistant(AssistantMessage {
                            content: vec![AssistantContent::ToolCall(ToolCall {
                                id: "call".into(),
                                name: "tool".into(),
                                arguments: json!({}),
                                thought_signature: None,
                            })],
                            stop_reason: StopReason::ToolUse,
                            ..Default::default()
                        }),
                    )
                    .unwrap(),
                    usage: serde_json::Value::Null,
                    truncated: false,
                })),
                Effect::Authorize {
                    operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                } => Completion::Authorization(Authorization::Granted(Box::new(Grant {
                    authorization: operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    effect: EffectClass::NonIdempotent,
                    parallel: false,
                    host: serde_json::Value::Null,
                }))),
                Effect::Execute(dispatch) => {
                    let Arguments::Complete(arguments) = dispatch.grant.call.arguments else {
                        panic!("complete")
                    };
                    return perform_with_encoder(
                        self.tool.clone(),
                        ToolInvocation {
                            call_id: dispatch.grant.call.id.0,
                            arguments,
                            job_id: None,
                        },
                        dispatch.operation,
                        dispatch.grant.call.name,
                        AbortSignal::new(),
                        Arc::new(|| 123),
                        self.diagnostics.clone(),
                        true,
                        AtEnd::nothing(),
                        FailingReceiptEncoder,
                    );
                }
                other => panic!("unexpected effect {other:?}"),
            };
            futures::stream::iter([Frame::complete(completion)]).boxed()
        }
    }
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("receipt-fault".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(MemoryStore),
    )
    .unwrap();
    let tool = probe(Some(known()), false);
    let diagnostics = Arc::new(Diagnostics::default());
    let (mut stream, _) = pump::run(
        runtime.claim().unwrap(),
        Arc::new(HostFixture {
            tool: tool.clone(),
            diagnostics: diagnostics.clone(),
        }),
        pump::Options {
            diagnostics: Arc::default(),
            lists: crate::controller::lists::Lists::fixed(Arc::new(ToolCatalog::new([]).unwrap())),
            mode: ToolExecutionMode::Sequential,
            max_tokens: None,
            compaction: None,
        },
    );
    let events = block_on(async {
        let mut events = vec![];
        while let Some(event) = stream.next().await {
            if matches!(event, AgentEvent::ToolRecoveryRequired { .. }) {
                let cp = runtime.snapshot_shared().unwrap();
                runtime
                    .admit(AdmittedControl {
                        id: Id("stop-after-recovery-notice".into()),
                        lane: cp.lane.clone(),
                        scope: cp.scope.clone(),
                        principal: "test".into(),
                        kind: ControlKind::Cancel,
                    })
                    .unwrap();
            }
            events.push(event);
        }
        events
    });
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolRecoveryRequired { .. }))
            .count(),
        1
    );
    assert!(!events.iter().any(|e| matches!(
        e,
        AgentEvent::ToolExecutionEnd { .. }
            | AgentEvent::MessageEnd {
                message: Message::ToolResult(_)
            }
            | AgentEvent::RunError { .. }
    )));
    let Some(AgentEvent::AgentEnd { messages }) = events.last() else {
        panic!("AgentEnd")
    };
    assert_eq!(messages.len(), 1);
    assert!(matches!(messages[0], Message::Assistant(_)));
    assert_eq!(diagnostics.receipt_errors(), 1);
    let view = crate::controller::RunDiagnostics(diagnostics.clone());
    assert_eq!(view.read().receipt_errors, 1);
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 1);
    assert_eq!(tool.dropped.load(Ordering::Relaxed), 1);
}

#[test]
fn a_tool_with_no_nested_call_gets_no_wake_from_the_bridge() {
    // The tool waits for the abort signal. It keeps the default
    // `execute_nested`, so it drops its handle for nested calls at once.
    let tool = probe(
        Some(ToolCompletion::Known {
            output: ToolOutput::text("done"),
            error: false,
        }),
        true,
    );
    let signal = AbortSignal::new();
    let mut stream = bridge(
        tool.clone(),
        signal.clone(),
        Arc::new(AtomicUsize::new(0)),
        Arc::new(Diagnostics::default()),
    );
    // The counter has the wakes of the task that polls the bridge.
    let (wakes, waker) = sawyer_runtime::conformance::calls::WakeCount::waker();
    let mut cx = std::task::Context::from_waker(&waker);
    // The first poll starts the tool and gives its progress.
    assert!(matches!(
        stream.poll_next_unpin(&mut cx),
        std::task::Poll::Ready(Some(Frame::Output(_)))
    ));
    assert_eq!(tool.invoked.load(Ordering::Relaxed), 1);
    // The tool waits. The bridge must not wake its own task: a self-wake
    // makes the runner give its turn to a different task, and then a batch
    // of parallel tools does not start in one poll of the run.
    for _ in 0..3 {
        assert!(stream.poll_next_unpin(&mut cx).is_pending());
    }
    assert_eq!(wakes.wakes(), 0);
    // The abort wakes the tool, and the tool gives its receipt.
    signal.abort();
    assert_eq!(wakes.wakes(), 1);
    assert!(matches!(
        stream.poll_next_unpin(&mut cx),
        std::task::Poll::Ready(Some(Frame::Complete(_)))
    ));
}
