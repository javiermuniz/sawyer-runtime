use super::*;
use crate::controller::catalog::ToolCatalog;
use futures::{channel::oneshot, executor::block_on, FutureExt, StreamExt};
use sawyer_runtime::{
    checkpoint::{Effect, ToolState},
    conformance::calls,
    protocol::*,
};
use sawyer_runtime_interfaces::{
    NestedCalls, Tool, ToolCompletion, ToolDefinition, ToolEvent, ToolEventStream, ToolOutput,
};
use sawyer_runtime_messages::ToolResultMessage;
use serde_json::{json, Value};
use std::sync::atomic::AtomicUsize;
use std::sync::Mutex;

#[derive(Default)]
struct RecordingTool {
    invocations: Mutex<Vec<ToolInvocation>>,
    release: Mutex<Option<oneshot::Receiver<()>>>,
}
impl Tool for RecordingTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "exact.tool".into(),
            label: "Tool".into(),
            description: String::new(),
            parameters: json!({"type":"object","properties":{"n":{"type":"integer"}},"required":["n"]}),
        }
    }
    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        self.invocations.lock().unwrap().push(invocation);
        let release = self.release.lock().unwrap().take();
        Box::pin(async_stream::stream! {
            if let Some(release) = release {
                release.await.unwrap();
                assert!(!signal.aborted(), "the seal aborted a tool after entry");
            }
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text("ran"),
                error: false,
            });
        })
    }
}
fn fixture() -> (Checkpoint, Dispatch, Inputs, Arc<RecordingTool>) {
    fixture_arguments(json!({"n":"42"}))
}
fn fixture_arguments(arguments: Value) -> (Checkpoint, Dispatch, Inputs, Arc<RecordingTool>) {
    fixture_representation(Arguments::Complete(arguments))
}
fn fixture_representation(
    arguments: Arguments,
) -> (Checkpoint, Dispatch, Inputs, Arc<RecordingTool>) {
    let (cp, dispatch, inputs, tool, _) = owned_fixture(arguments);
    (cp, dispatch, inputs, tool)
}
/// The call that the scheduler offers runs with the grant that `verify` of
/// the fixture accepts.
fn run_checked(cp: &mut Checkpoint, owner: &sawyer_runtime::protocol::OwnerToken) -> Dispatch {
    calls::run_with(&mut (cp, owner), |effect| Grant {
        host: json!({"policy":"checked"}),
        ..calls::grant(effect, EffectClass::NonIdempotent, true)
    })
}
/// The fixture with the token of its owner, for one more call.
fn owned_fixture(
    arguments: Arguments,
) -> (
    Checkpoint,
    Dispatch,
    Inputs,
    Arc<RecordingTool>,
    sawyer_runtime::protocol::OwnerToken,
) {
    let tool = Arc::new(RecordingTool::default());
    let catalog = Arc::new(
        ToolCatalog::new([(tool.clone() as Arc<dyn Tool>, ToolExecutionMode::Parallel)]).unwrap(),
    );
    let mut cp = Checkpoint::new(
        Id("dispatch".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    let owner = cp.claim_owner().unwrap();
    let Effect::Model { operation, .. } = cp.request_model(&owner).unwrap() else {
        panic!("model")
    };
    cp.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id("assistant".into()),
                role: Role::Assistant,
                content: vec![Content::ToolCall(Call {
                    id: Id("call".into()),
                    name: "exact.tool".into(),
                    arguments,
                    metadata: Default::default(),
                })],
                metadata: Default::default(),
            },
            usage: Value::Null,
            truncated: false,
        },
    )
    .unwrap();
    let dispatch = run_checked(&mut cp, &owner);
    cp.validate().unwrap();
    let inputs = Inputs {
        lists: Lists::bound(&cp.policy_revision, catalog),
        mode: ToolExecutionMode::Parallel,
        verify: Arc::new(|grant| grant.host == json!({"policy":"checked"})),
        signal: AbortSignal::new(),
        delay: Arc::new(|_| futures::future::ready(()).boxed()),
        job_timeout: None,
        sync_grace: std::time::Duration::ZERO,
        jobs: None,
        clock: Arc::new(|| 123),
        diagnostics: Arc::new(Diagnostics::default()),
        families: Default::default(),
    };
    (cp, dispatch, inputs, tool, owner)
}
fn run(inputs: Arc<Inputs>, dispatch: Dispatch, cp: Checkpoint) -> ToolOutcome {
    finish(perform(inputs, dispatch, Arc::new(cp)))
}
fn finish(stream: BoxStream<'static, Frame<HostFrame>>) -> ToolOutcome {
    let frames = block_on(stream.collect::<Vec<_>>());
    assert_eq!(frames.len(), 1);
    let Frame::Complete(c) = frames.into_iter().next().unwrap() else {
        panic!("completion")
    };
    let Completion::Tool(outcome) = *c else {
        panic!("tool completion")
    };
    outcome
}
#[test]
fn real_reserved_dispatch_runs_once_with_coerced_args_and_unchanged_original() {
    let (cp, dispatch, inputs, tool) = fixture();
    let old = cp.clone();
    let inputs = Arc::new(inputs);
    let outcome = run(inputs.clone(), dispatch.clone(), cp.clone());
    assert!(matches!(
        outcome,
        ToolOutcome::Completed {
            error: false,
            terminate: false,
            ..
        }
    ));
    let seen = tool.invocations.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].call_id, "call");
    assert_eq!(seen[0].arguments, json!({"n":42}));
    assert_eq!(
        dispatch.grant.call.arguments,
        Arguments::Complete(json!({"n":"42"}))
    );
    assert_eq!(cp, old);
    assert_eq!(inputs.diagnostics.mismatches(), 0);
}
#[test]
fn complete_json_dispatch_matches_complete_and_keeps_original_representation() {
    let mut outcomes = vec![];
    for arguments in [
        Arguments::Complete(json!({"n":"42"})),
        Arguments::CompleteJson(JsonObjectText::new("{ \"n\" : \"42\" }".into()).unwrap()),
    ] {
        let (cp, dispatch, inputs, tool) = fixture_representation(arguments.clone());
        let old = cp.clone();
        let inputs = Arc::new(inputs);
        outcomes.push(run(inputs.clone(), dispatch.clone(), cp.clone()));
        let seen = tool.invocations.lock().unwrap();
        assert_eq!(seen.len(), 1, "a complete representation must execute");
        assert_eq!(seen[0].arguments, json!({"n":42}));
        assert_eq!(dispatch.grant.call.arguments, arguments);
        assert_eq!(cp, old);
        assert_eq!(inputs.diagnostics.mismatches(), 0);
    }
    assert_eq!(outcomes[0], outcomes[1]);
}

#[test]
fn each_internal_mismatch_is_known_not_run_and_never_invokes_tool() {
    for case in 0..25 {
        let (mut cp, mut dispatch, mut inputs, tool) = fixture();
        // First change exactly one external binding. Mirror the record below
        // so equality with Running(dispatch) cannot mask a missing guard term.
        match case {
            0 => cp.owner_active = false,
            1 => {
                cp.lane = Id("new-lane".into());
                dispatch.grant.authorization.lane = cp.lane.clone();
            }
            2 => dispatch.operation.run += 1,
            3 => {
                cp.owner_generation += 1;
                dispatch.grant.authorization.owner = cp.owner_generation;
            }
            4 => dispatch.grant.authorization.lane = Id("other".into()),
            5 => dispatch.grant.authorization.run += 1,
            6 => dispatch.grant.authorization.owner += 1,
            7 => {
                cp.run += 1;
                dispatch.operation.run = cp.run;
                dispatch.grant.authorization.run = cp.run;
            }
            8 => cp.rounds += 1,
            9 => cp.epoch += 1,
            10 => cp.scope = "changed-scope".into(),
            11 => cp.policy_revision = "changed-revision".into(),
            // The lists of the host do not have the revision of the grant.
            12 => {
                inputs.lists = Lists::bound(
                    "revoked-host-revision",
                    inputs.lists.current().unwrap().catalog.clone(),
                )
            }
            19 => inputs.mode = ToolExecutionMode::Sequential,
            20 => dispatch.grant.host = json!({"policy":"foreign"}),
            21 => {
                inputs.lists =
                    Lists::bound(&cp.policy_revision, Arc::new(ToolCatalog::new([]).unwrap()))
            }
            22 => {
                dispatch.grant.call.arguments = Arguments::Invalid {
                    raw: "bad".into(),
                    reason: "fixture".into(),
                }
            }
            23 => dispatch.grant.call.arguments = Arguments::Complete(json!({})),
            24 => dispatch.grant.call.name = "missing".into(),
            13..=18 => {}
            _ => unreachable!(),
        }
        cp.tools[0].round = dispatch.grant.round;
        cp.tools[0].epoch = dispatch.grant.epoch;
        cp.tools[0].call = dispatch.grant.call.clone();
        cp.tools[0].authorization = Some(dispatch.grant.authorization.clone());
        cp.tools[0].execution = Some(dispatch.operation.clone());
        cp.tools[0].state = ToolState::Running(dispatch.clone());
        // Record-only cases leave every scalar snapshot/dispatch binding equal.
        match case {
            13 => cp.tools[0].round += 1,
            14 => cp.tools[0].epoch += 1,
            15 => cp.tools[0].call.id = Id("other-record-call".into()),
            16 => cp.tools[0].authorization = None,
            17 => cp.tools[0].execution = None,
            18 => cp.tools[0].state = ToolState::Pending,
            _ => {}
        }
        let call = dispatch.grant.call.clone();
        let inputs = Arc::new(inputs);
        let outcome = run(inputs.clone(), dispatch, cp);
        let ToolOutcome::NotRun { value, code } = outcome else {
            panic!("case {case} must be not_run: {outcome:?}")
        };
        // A steer or a cancel, and a change of the list, are not internal
        // errors: each one has its own text, and no count.
        let cause = match case {
            9 => NotRun::Interrupted,
            11 => NotRun::ListChanged,
            _ => NotRun::Mismatch,
        };
        assert_eq!(code, cause.code(), "case {case}");
        let expected = ToolResultMessage {
            tool_call_id: call.id.0,
            tool_name: call.name,
            content: ToolOutput::text(cause.text()).content,
            details: Some(Value::Null),
            is_error: true,
            timestamp: 123,
        };
        assert_eq!(
            value,
            serde_json::to_value(expected).unwrap(),
            "case {case}"
        );
        assert!(tool.invocations.lock().unwrap().is_empty(), "case {case}");
        assert_eq!(
            inputs.diagnostics.mismatches(),
            usize::from(cause == NotRun::Mismatch),
            "case {case}"
        );
        assert_eq!(inputs.diagnostics.receipt_errors(), 0, "case {case}");
    }
}
/// The model reads the result of a call that did not start. Each text says
/// that the call did not run and that the model can make it again, and it
/// names its cause.
#[test]
fn the_result_of_a_call_that_did_not_start_names_its_cause() {
    let texts = [
        (NotRun::ListChanged, "the tool list changed"),
        (NotRun::Interrupted, "redirected or cancelled"),
    ];
    for (cause, names) in texts {
        let text = cause.text();
        assert!(text.starts_with("The tool did not run because"), "{text}");
        assert!(text.contains(names), "{text}");
        assert!(text.ends_with("You can make the call again."), "{text}");
        assert_ne!(text, NotRun::Mismatch.text());
    }
    // The parent of a nested call ended: the text of releases before v0.3.0.
    assert_eq!(NotRun::ParentEnded.text(), NotRun::Mismatch.text());
}
#[test]
fn unpolled_dispatch_neither_checks_policy_nor_invokes_tool() {
    let (cp, dispatch, mut inputs, tool) = fixture();
    let checks = Arc::new(AtomicUsize::new(0));
    let observed = checks.clone();
    inputs.verify = Arc::new(move |_| {
        observed.fetch_add(1, Ordering::Relaxed);
        true
    });
    let stream = perform(Arc::new(inputs), dispatch, Arc::new(cp));
    assert_eq!(checks.load(Ordering::Relaxed), 0);
    drop(stream);
    assert_eq!(checks.load(Ordering::Relaxed), 0);
    assert!(tool.invocations.lock().unwrap().is_empty());
}

struct HoldingTool(AtomicUsize);
impl Tool for HoldingTool {
    fn definition(&self) -> ToolDefinition {
        RecordingTool::default().definition()
    }
    fn execute(&self, invocation: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        self.0.store(
            invocation.arguments["payload"].as_str().unwrap().len(),
            Ordering::Relaxed,
        );
        Box::pin(async_stream::stream! {
            yield ToolEvent::Progress(ToolOutput::text("holding"));
            futures::future::pending::<()>().await;
            drop(invocation);
        })
    }
}
#[test]
fn executing_tool_keeps_one_coerced_payload_and_no_original_dispatch_copy() {
    use std::task::{Context, Poll};
    for size in [1 << 20, 10 << 20] {
        let (cp, dispatch, mut inputs, _) =
            fixture_arguments(json!({"n":"42","payload":"x".repeat(size)}));
        let tool = Arc::new(HoldingTool(AtomicUsize::new(0)));
        inputs.lists = Lists::bound(
            &cp.policy_revision,
            Arc::new(
                ToolCatalog::new([(tool.clone() as Arc<dyn Tool>, ToolExecutionMode::Parallel)])
                    .unwrap(),
            ),
        );
        let inputs = Arc::new(inputs);
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        // Construct the owned effect inside the window, so dropping its original
        // arguments cannot hide a retained coerced copy as a negative baseline.
        let (stream, memory) = crate::test_allocations::memory(|| {
            let mut stream = perform(inputs.clone(), dispatch.clone(), Arc::new(cp.clone()));
            assert!(matches!(
                stream.as_mut().poll_next(&mut cx),
                Poll::Ready(Some(Frame::Output(HostFrame::Tool { .. })))
            ));
            stream
        });
        assert_eq!(tool.0.load(Ordering::Relaxed), size);
        assert!(
            memory.live >= size as i64,
            "measured payload is live: {memory:?}"
        );
        assert!(
            memory.live <= size as i64 + 65536,
            "only one coerced payload: {memory:?}"
        );
        assert!(
            memory.peak <= 2 * size as i64 + 65536,
            "owned original plus coercion transient: {memory:?}"
        );
        println!(
            "execute payload={size}, peak={}, live while tool waits={}",
            memory.peak, memory.live
        );
        drop(stream);
    }
}

/// The fixture call runs, and it made one nested call that has its dispatch.
fn nested_fixture() -> (Checkpoint, Dispatch, Dispatch, Inputs, Arc<RecordingTool>) {
    let (mut cp, parent, inputs, tool, owner) =
        owned_fixture(Arguments::Complete(json!({"n":"42"})));
    cp.nest_call(
        &parent,
        "exact.tool".into(),
        Arguments::Complete(json!({"n":"7"})),
    )
    .unwrap();
    let nested = run_checked(&mut cp, &owner);
    cp.validate().unwrap();
    (cp, parent, nested, inputs, tool)
}

#[test]
fn a_seal_between_stream_creation_and_first_poll_blocks_entry() {
    let (cp, parent, nested, inputs, tool) = nested_fixture();
    let (calls, _requests) =
        NestedCalls::requests_with_gate(inputs.families.open(&parent.operation));
    let stream = perform(Arc::new(inputs), nested, Arc::new(cp));
    assert!(calls.seal_starts());
    let outcome = finish(stream);
    assert!(tool.invocations.lock().unwrap().is_empty());
    assert!(
        matches!(&outcome, ToolOutcome::NotRun { code: NotRunCode::ParentSealed, value }
        if value.to_string().contains(STARTS_SEALED.trim_end())),
        "{outcome:?}"
    );
}

#[test]
fn a_seal_after_first_poll_preserves_the_tool_until_its_end() {
    let (cp, parent, nested, inputs, tool) = nested_fixture();
    let (calls, _requests) =
        NestedCalls::requests_with_gate(inputs.families.open(&parent.operation));
    let (release, wait) = oneshot::channel();
    *tool.release.lock().unwrap() = Some(wait);
    let mut stream = perform(Arc::new(inputs), nested, Arc::new(cp));
    assert!(stream.next().now_or_never().is_none());
    assert_eq!(tool.invocations.lock().unwrap().len(), 1);
    assert!(calls.seal_starts());
    release.send(()).unwrap();
    assert!(matches!(
        finish(stream),
        ToolOutcome::Completed { error: false, .. }
    ));
}

#[test]
fn a_nested_call_runs_only_while_the_tool_of_its_parent_executes() {
    // nested.qnt: `NoStartWithoutFamily`. The old rule is the fault
    // `nested_abort_before_close`.
    let (cp, parent, nested, inputs, tool) = nested_fixture();
    let inputs = Arc::new(inputs);
    // The tool of the parent does not execute: the controller has no family
    // of abort signals for it. The nested tool must not run. No abort
    // request can reach it.
    let outcome = run(inputs.clone(), nested.clone(), cp.clone());
    assert!(
        matches!(
            outcome,
            ToolOutcome::NotRun {
                code: NotRunCode::ParentEnded,
                ..
            }
        ),
        "{outcome:?}"
    );
    assert!(tool.invocations.lock().unwrap().is_empty());
    assert_eq!(inputs.diagnostics.mismatches(), 0);
    // With the family of the parent, the nested tool runs.
    inputs.families.open(&parent.operation);
    let outcome = run(inputs.clone(), nested, cp);
    assert!(matches!(
        outcome,
        ToolOutcome::Completed { error: false, .. }
    ));
    let seen = tool.invocations.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].call_id, "call.1");
}
