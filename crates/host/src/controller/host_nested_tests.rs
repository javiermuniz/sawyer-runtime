//! Nested tool calls through the full controller host. A script tool makes
//! calls with its `NestedCalls` handle. Each call goes through the real
//! catalog, the schema validation, `Tool::check`, the injected `Authorizer`,
//! a committed grant, the grant verifier, and a committed receipt.
use super::*;
use sawyer_runtime::checkpoint::{NestedState, ToolState};

/// What the script does with its calls.
#[derive(Clone, Copy, PartialEq)]
enum Order {
    OneAtATime,
    Together,
}

/// The definition of each script tool of this file.
fn script_definition() -> ToolDefinition {
    ToolDefinition {
        name: "script".into(),
        label: "script".into(),
        description: String::new(),
        parameters: json!({"type":"object","properties":{"paths":{"type":"array"}},"required":["paths"]}),
    }
}

/// The call of the model for the script tool.
fn script_call(arguments: Value) -> ToolCall {
    ToolCall {
        id: "call".into(),
        name: "script".into(),
        arguments,
        thought_signature: None,
    }
}

/// One turn of the executor: the task gives its turn one time.
async fn one_turn() {
    let mut turned = false;
    futures::future::poll_fn(|cx| {
        if std::mem::replace(&mut turned, true) {
            std::task::Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

/// A tool that calls `read` for each of its `paths` arguments.
struct ScriptTool {
    order: Order,
    called: &'static str,
    /// One line for each start notice that the script got.
    trace: Arc<Mutex<Vec<String>>>,
}
impl Tool for ScriptTool {
    fn definition(&self) -> ToolDefinition {
        script_definition()
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("the controller calls execute_nested")
    }
    fn execute_nested(
        &self,
        input: ToolInvocation,
        _: AbortSignal,
        calls: NestedCalls,
    ) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            let paths = input.arguments["paths"].as_array().cloned().unwrap_or_default();
            yield ToolEvent::Progress(ToolOutput::text("script progress"));
            let one = |path: Value| {
                let calls = calls.clone();
                async move {
                    let name = path["path"].as_str().unwrap_or("none").to_owned();
                    let mut pending = calls.begin(self.called, path);
                    // The notice means dispatch. A seal can still block entry.
                    let started = pending.started().await;
                    self.trace.lock().unwrap().push(format!("{name} started={started}"));
                    describe(pending.outcome().await)
                }
            };
            let seen = match self.order {
                Order::OneAtATime => {
                    let mut seen = Vec::new();
                    for path in paths {
                        seen.push(one(path).await);
                    }
                    seen
                }
                Order::Together => futures::future::join_all(paths.into_iter().map(one)).await,
            };
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text(seen.join("|")),
                error: false,
            });
        })
    }
}

fn describe(outcome: NestedOutcome) -> String {
    match outcome {
        NestedOutcome::Completed { output, error } => {
            let text = match output.content.first() {
                Some(sawyer_runtime_messages::InputContent::Text(text)) => text.text.clone(),
                _ => String::new(),
            };
            format!("{text} error={error}")
        }
        NestedOutcome::NotRun { code, text } => format!("not_run {code}: {text}"),
        NestedOutcome::Skipped { code, text } => format!("{code}: {text}"),
        NestedOutcome::Unknown { reason } => format!("unknown: {reason}"),
    }
}

struct ReadTool {
    calls: Arc<Calls>,
}
impl Tool for ReadTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "read".into(),
            label: "read".into(),
            description: String::new(),
            parameters: json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}),
        }
    }
    fn check(&self, arguments: &Value) -> Result<ToolCheck, ToolError> {
        if arguments["path"] == "check.txt" {
            return Err(ToolError("fixture check failure".into()));
        }
        Ok(ToolCheck {
            effect: ToolEffect::ReadOnly,
        })
    }
    fn execute(&self, input: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            let path = input.arguments["path"].as_str().unwrap_or_default().to_owned();
            self.calls.invoked.lock().unwrap().push(input);
            let count = self.calls.active.fetch_add(1, Ordering::Relaxed) + 1;
            self.calls.peak.fetch_max(count, Ordering::Relaxed);
            let _active = Active(self.calls.clone());
            yield ToolEvent::Progress(ToolOutput::text("read progress"));
            // One turn of the executor, so that calls can overlap.
            one_turn().await;
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text(format!("text of {path}")),
                error: false,
            });
        })
    }
}

/// The policy of the host. It decides from the original arguments.
#[derive(Default)]
struct NestedPolicy {
    seen: Mutex<Vec<(String, String, u64, u64)>>,
    /// The parent call of each request, and its nested flag.
    parents: Mutex<Vec<(Option<String>, bool)>>,
    /// The open question for `ask.txt`. Send to allow the call.
    question: Mutex<Option<oneshot::Sender<()>>>,
    dismissed: Arc<AtomicUsize>,
}
struct Question(Arc<AtomicUsize>);
impl Drop for Question {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}
impl Authorizer for NestedPolicy {
    fn decide<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Decision> {
        let identity = request.identity;
        self.seen.lock().unwrap().push((
            identity.call.id.0.clone(),
            identity.call.name.clone(),
            identity.round,
            identity.epoch,
        ));
        self.parents.lock().unwrap().push((
            identity.parent.as_ref().map(|id| id.0.clone()),
            identity.is_nested(),
        ));
        let allow = |host: &str| Decision::Allow {
            effect: EffectClass::ReadOnly,
            parallel: true,
            host: json!(host),
        };
        let path = identity
            .call
            .arguments
            .parsed()
            .and_then(|arguments| arguments["path"].as_str().map(str::to_owned));
        match path.as_deref() {
            Some("denied.txt") => {
                futures::future::ready(Decision::Deny("fixture policy".into())).boxed()
            }
            // The verifier of the fixture refuses this host value.
            Some("forged.txt") => futures::future::ready(allow("forged")).boxed(),
            Some("ask.txt") => {
                let (answer, asked) = oneshot::channel();
                *self.question.lock().unwrap() = Some(answer);
                let open = Question(self.dismissed.clone());
                async move {
                    let answered = asked.await;
                    // An answered question is not a dismissed question.
                    std::mem::forget(open);
                    match answered {
                        Ok(()) => allow("checked"),
                        Err(_) => Decision::Deny("the question ended".into()),
                    }
                }
                .boxed()
            }
            _ => futures::future::ready(allow("checked")).boxed(),
        }
    }
}

struct Fixture {
    runtime: Runtime,
    host: Arc<ControllerHost>,
    policy: Arc<NestedPolicy>,
    reads: Arc<Calls>,
    trace: Arc<Mutex<Vec<String>>>,
}

fn fixture(
    paths: Value,
    order: Order,
    read_mode: ToolExecutionMode,
    called: &'static str,
) -> Fixture {
    fixture_with(paths, order, ToolExecutionMode::Parallel, read_mode, called)
}

fn fixture_with(
    paths: Value,
    order: Order,
    script_mode: ToolExecutionMode,
    read_mode: ToolExecutionMode,
    called: &'static str,
) -> Fixture {
    let reads = Arc::new(Calls::default());
    let trace = Arc::new(Mutex::new(Vec::new()));
    let script = ScriptTool {
        order,
        called,
        trace: trace.clone(),
    };
    Fixture {
        trace,
        ..fixture_of(
            vec![script_call(json!({ "paths": paths }))],
            vec![(Arc::new(script), script_mode)],
            read_mode,
            reads,
        )
    }
}

/// A run in which the model makes `calls`. The host has `tools`, and the
/// tool `read` with the mode `read_mode`.
fn fixture_of(
    calls: Vec<ToolCall>,
    mut tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>,
    read_mode: ToolExecutionMode,
    reads: Arc<Calls>,
) -> Fixture {
    let header = reply(vec![], StopReason::Stop);
    let first = reply(calls, StopReason::ToolUse);
    tools.push((
        Arc::new(ReadTool {
            calls: reads.clone(),
        }),
        read_mode,
    ));
    let (base, _, _) = make_host(
        &header,
        vec![done(first), done(header.clone())],
        tools,
        None,
        ToolExecutionMode::Parallel,
    );
    let policy = Arc::new(NestedPolicy::default());
    let host = Arc::new(ControllerHost {
        model: base.model.clone(),
        context: base.context.clone(),
        dispatch: base.dispatch.clone(),
        authorizer: policy.clone(),
        delay: base.delay.clone(),
    });
    Fixture {
        runtime: runtime(),
        host,
        policy,
        reads,
        trace: Default::default(),
    }
}

fn paths(names: &[&str]) -> Value {
    names.iter().map(|name| json!({ "path": name })).collect()
}

/// The events of a run that the test polls, in their wire form.
struct Run {
    events: crate::AgentEventStream,
    wire: Vec<Value>,
}
impl Run {
    /// Poll until the stream waits. A poll can wake the stream, so poll
    /// again until two polls in sequence give nothing. The answer is true
    /// if the stream ended.
    fn settle(&mut self) -> bool {
        let mut idle = 0;
        while idle < 2 {
            match self.events.next().now_or_never() {
                Some(Some(event)) => {
                    idle = 0;
                    self.wire.push(serde_json::to_value(event).unwrap());
                }
                Some(None) => return true,
                None => idle += 1,
            }
        }
        false
    }
    /// Run to the end of the stream.
    fn finish(mut self) -> Vec<Value> {
        while let Some(event) = block_on(self.events.next()) {
            self.wire.push(serde_json::to_value(event).unwrap());
        }
        self.wire
    }
}

impl Fixture {
    fn start(&self) -> Run {
        let (events, _) = run_owned(self.runtime.claim().unwrap(), self.host.clone(), None);
        Run {
            events,
            wire: Vec::new(),
        }
    }
    fn run(&self) -> Vec<Value> {
        self.start().finish()
    }
    fn starts(&self) -> Vec<String> {
        self.trace.lock().unwrap().clone()
    }
    fn seen(&self) -> Vec<String> {
        let seen = self.policy.seen.lock().unwrap();
        seen.iter().map(|(id, ..)| id.clone()).collect()
    }
    fn read_calls(&self) -> Vec<(String, String)> {
        let invoked = self.reads.invoked.lock().unwrap();
        invoked
            .iter()
            .map(|call| {
                (
                    call.call_id.clone(),
                    call.arguments["path"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }
}

/// The text of the tool result that the model gets for the script call.
fn script_result(wire: &[Value]) -> String {
    let results: Vec<_> = wire
        .iter()
        .filter(|event| event["type"] == "message_end" && event["message"]["role"] == "toolResult")
        .collect();
    assert_eq!(results.len(), 1, "the model gets one tool result");
    assert_eq!(results[0]["message"]["toolCallId"], "call");
    results[0]["message"]["content"][0]["text"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn each_nested_call_goes_through_the_policy_the_grant_and_the_verifier() {
    let f = fixture(
        paths(&["a.txt", "b.txt"]),
        Order::OneAtATime,
        ToolExecutionMode::Parallel,
        "read",
    );
    let wire = f.run();
    assert_eq!(
        script_result(&wire),
        "text of a.txt error=false|text of b.txt error=false"
    );
    // The policy decides the script, and then each call of the script.
    assert_eq!(f.seen(), ["call", "call.1", "call.2"]);
    let seen = f.policy.seen.lock().unwrap().clone();
    assert!(seen
        .iter()
        .all(|(_, _, round, epoch)| (*round, *epoch) == (1, 0)));
    assert_eq!(seen[1].1, "read");
    // The request says which call a running tool made, and it names the
    // call of that tool. A policy does not read this from the call id.
    assert_eq!(
        *f.policy.parents.lock().unwrap(),
        [
            (None, false),
            (Some("call".to_string()), true),
            (Some("call".to_string()), true)
        ]
    );
    // The tool gets the identity of the nested call and coerced arguments.
    assert_eq!(
        f.read_calls(),
        [
            ("call.1".to_string(), "a.txt".to_string()),
            ("call.2".to_string(), "b.txt".to_string())
        ]
    );
    assert_eq!(f.host.dispatch.diagnostics.mismatches(), 0);
    assert_eq!(f.starts(), ["a.txt started=true", "b.txt started=true"]);
    // The controller shows the script, and no event of a nested call.
    let text = serde_json::to_string(&wire).unwrap();
    assert!(text.contains("script progress"));
    assert!(!text.contains("call.1"), "{text}");
    assert!(!text.contains("read progress"), "{text}");
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    assert_eq!(cp.dispatched, 3);
}

#[test]
fn a_refused_nested_call_has_the_cause_of_the_controller_and_never_runs() {
    // In the order of the controller: catalog, arguments, check, policy.
    let f = fixture(
        json!([{"path": "a.txt"}, {}, {"path": "check.txt"}, {"path": "denied.txt"}]),
        Order::OneAtATime,
        ToolExecutionMode::Parallel,
        "read",
    );
    let wire = f.run();
    let result = script_result(&wire);
    let parts: Vec<_> = result.split('|').collect();
    assert_eq!(parts[0], "text of a.txt error=false");
    assert!(parts[1].starts_with("preflight_arguments: "), "{result}");
    assert_eq!(parts[2], "preflight_check: fixture check failure");
    assert_eq!(parts[3], "policy_denied: fixture policy");
    // The policy does not see a call that fails its preflight.
    assert_eq!(f.seen(), ["call", "call.1", "call.4"]);
    // A refused call ends with no dispatch, so it has no start.
    assert_eq!(
        f.starts(),
        [
            "a.txt started=true",
            "none started=false",
            "check.txt started=false",
            "denied.txt started=false"
        ]
    );
    assert_eq!(f.read_calls().len(), 1);
    let cp = f.runtime.snapshot_shared().unwrap();
    assert_eq!(cp.dispatched, 2);
    // The stored result message of the script has the list of its calls
    // with the end of each one, and the host reads that message.
    let result = cp
        .messages
        .iter()
        .find(|message| message.role == sawyer_runtime::protocol::Role::Tool)
        .expect("the result message of the script");
    let list: Vec<_> = sawyer_runtime::protocol::nested_calls(result)
        .unwrap()
        .into_iter()
        .map(|nested| (nested.call.id.0, nested.call.name, nested.end))
        .collect();
    use sawyer_runtime::protocol::{NestedEnd, SkipCauseCode};
    let read = |id: &str, end| (id.to_owned(), "read".to_owned(), end);
    assert_eq!(
        list,
        [
            read("call.1", NestedEnd::Completed { error: false }),
            read(
                "call.2",
                NestedEnd::Skipped(SkipCauseCode::PreflightArguments)
            ),
            read("call.3", NestedEnd::Skipped(SkipCauseCode::PreflightCheck)),
            read("call.4", NestedEnd::Skipped(SkipCauseCode::PolicyDenied)),
        ]
    );
    assert!(crate::projection::decode(result).is_ok());
    assert!(crate::codec::validate(result).is_ok());
    // A list that the kernel did not write is not a valid message. The
    // check of a checkpoint refuses it. A model request does not read the
    // list again.
    let mut wrong = result.clone();
    wrong
        .metadata
        .insert(sawyer_runtime::protocol::NESTED_METADATA.into(), json!([]));
    assert!(crate::codec::validate(&wrong).is_err());
}

/// A checkpoint of this version in the reader of tag v0.2.0. Both versions
/// have the checkpoint version 19. The one new part of the stored form is
/// the list of the nested calls in a result message.
/// `tests/compat/check-v0.2.0-reader.sh` gives the two checkpoints of this
/// test to the reader of tag v0.2.0. That reader reads the checkpoint of the
/// run with no nested call, and it refuses the other one.
#[test]
fn a_run_with_no_nested_call_has_the_stored_form_of_v0_2_0() {
    // The number of the messages with a list, in the checkpoint of one run.
    let stored = |name: &str, paths: Value| {
        let f = fixture(
            paths,
            Order::OneAtATime,
            ToolExecutionMode::Parallel,
            "read",
        );
        f.run();
        let cp = f.runtime.snapshot_shared().unwrap();
        crate::codec::validate_checkpoint(None, &cp).unwrap();
        if let Some(directory) = std::env::var_os("V021_SESSIONS") {
            let file = std::path::Path::new(&directory).join(name);
            std::fs::write(file, serde_json::to_vec(&*cp).unwrap()).unwrap();
        }
        let key = sawyer_runtime::protocol::NESTED_METADATA;
        let has_list =
            |message: &&sawyer_runtime::protocol::Message| message.metadata.contains_key(key);
        cp.messages.iter().filter(has_list).count()
    };
    assert_eq!(stored("plain.json", paths(&[])), 0);
    assert_eq!(stored("nested.json", paths(&["a.txt"])), 1);
}

/// `tests/compat/check-v0.5.1-reader.sh` gives the checkpoints and messages of
/// this test to the reader of tag v0.5.1. That reader reads the session with
/// no call that did not run, and it refuses each session that has one.
#[test]
fn a_run_with_no_not_run_call_has_the_stored_form_of_v0_5_1() {
    let write_file = |name: &str, bytes: Vec<u8>| {
        if let Some(directory) = std::env::var_os("V060_SESSIONS") {
            let file = std::path::Path::new(&directory).join(name);
            std::fs::write(file, bytes).unwrap();
        }
    };

    // 1. A real run with a model call and a nested call, and no not_run call.
    let f = fixture(
        paths(&["a.txt"]),
        Order::OneAtATime,
        ToolExecutionMode::Parallel,
        "read",
    );
    f.run();
    let plain = f.runtime.snapshot_shared().unwrap();
    crate::codec::validate_checkpoint(None, &plain).unwrap();
    write_file("plain.json", serde_json::to_vec(&*plain).unwrap());
    let plain_messages: Vec<_> = plain.messages.iter().collect();
    write_file(
        "messages-plain.json",
        serde_json::to_vec(&plain_messages).unwrap(),
    );

    // 2. A real run with a sealed nested call that did not run.
    let (f, _aborted, _release) = closing(Before::Seal, Ending::Stopped);
    let mut run = f.start();
    assert!(!run.settle());
    f.policy
        .question
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .send(())
        .unwrap();
    assert!(run.settle());
    let sealed_cp = f.runtime.snapshot_shared().unwrap();
    crate::codec::validate_checkpoint(None, &sealed_cp).unwrap();
    let sealed_messages: Vec<_> = sealed_cp.messages.iter().collect();
    assert!(sealed_messages.iter().any(|message| {
        sawyer_runtime::protocol::nested_calls(message)
            .unwrap()
            .iter()
            .any(|summary| {
                summary.end == sawyer_runtime::protocol::NestedEnd::NotRun(NotRunCode::ParentSealed)
            })
    }));
    write_file(
        "messages-not-run-nested.json",
        serde_json::to_vec(&sealed_messages).unwrap(),
    );

    // 3. A live checkpoint with NestedState::NotRun still in `nested`.
    let mut live_nested = Checkpoint::new(
        Id("v060-nested".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    let owner = live_nested.claim_owner().unwrap();
    let Effect::Model { operation, .. } = live_nested.request_model(&owner).unwrap() else {
        panic!("expected model effect");
    };
    live_nested
        .model_result(
            &operation,
            ModelResult {
                message: sawyer_runtime::protocol::Message {
                    id: Id("assistant".into()),
                    role: Role::Assistant,
                    content: vec![Content::ToolCall(Call {
                        id: Id("parent".into()),
                        name: "script".into(),
                        arguments: Arguments::Complete(json!({})),
                        metadata: Default::default(),
                    })],
                    metadata: Default::default(),
                },
                usage: Value::Null,
                truncated: false,
            },
        )
        .unwrap();
    let parent_dispatch = sawyer_runtime::conformance::calls::run_next(
        &mut (&mut live_nested, &owner),
        EffectClass::NonIdempotent,
        true,
    );
    live_nested
        .nest_call(
            &parent_dispatch,
            "read".into(),
            Arguments::Complete(json!({})),
        )
        .unwrap();
    let child_dispatch = sawyer_runtime::conformance::calls::run_next(
        &mut (&mut live_nested, &owner),
        EffectClass::NonIdempotent,
        true,
    );
    assert!(live_nested
        .tool_result(
            &child_dispatch,
            ToolOutcome::NotRun {
                value: json!("not run"),
                code: NotRunCode::ParentSealed,
            },
        )
        .unwrap());
    live_nested.validate().unwrap();
    assert!(matches!(
        live_nested.nested[0].state,
        NestedState::NotRun(NotRunCode::ParentSealed)
    ));
    write_file(
        "not-run-nested.json",
        serde_json::to_vec(&live_nested).unwrap(),
    );

    // 4. A live checkpoint with ToolOutcome::NotRun in `tools`.
    let mut live_model = Checkpoint::new(
        Id("v060-model".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    let owner = live_model.claim_owner().unwrap();
    let Effect::Model { operation, .. } = live_model.request_model(&owner).unwrap() else {
        panic!("expected model effect");
    };
    live_model
        .model_result(
            &operation,
            ModelResult {
                message: sawyer_runtime::protocol::Message {
                    id: Id("assistant".into()),
                    role: Role::Assistant,
                    content: vec![Content::ToolCall(Call {
                        id: Id("call".into()),
                        name: "write".into(),
                        arguments: Arguments::Complete(json!({})),
                        metadata: Default::default(),
                    })],
                    metadata: Default::default(),
                },
                usage: Value::Null,
                truncated: false,
            },
        )
        .unwrap();
    let dispatch = sawyer_runtime::conformance::calls::run_next(
        &mut (&mut live_model, &owner),
        EffectClass::NonIdempotent,
        true,
    );
    assert!(live_model
        .tool_result(
            &dispatch,
            ToolOutcome::NotRun {
                value: json!("The tool did not run because the tool list changed."),
                code: NotRunCode::ListChanged,
            },
        )
        .unwrap());
    live_model.validate().unwrap();
    assert!(matches!(
        live_model.tools[0].state,
        ToolState::Done(ToolOutcome::NotRun {
            code: NotRunCode::ListChanged,
            ..
        })
    ));
    write_file(
        "not-run-model.json",
        serde_json::to_vec(&live_model).unwrap(),
    );
}

#[test]
fn a_nested_call_of_an_unknown_tool_is_refused_before_the_policy() {
    let f = fixture(
        paths(&["a.txt"]),
        Order::OneAtATime,
        ToolExecutionMode::Parallel,
        "write",
    );
    let wire = f.run();
    assert!(
        script_result(&wire).starts_with("preflight_unknown_tool: "),
        "{wire:?}"
    );
    assert_eq!(f.seen(), ["call"]);
    assert!(f.read_calls().is_empty());
}

#[test]
fn a_nested_grant_that_the_verifier_refuses_does_not_run_the_tool() {
    let f = fixture(
        paths(&["forged.txt"]),
        Order::OneAtATime,
        ToolExecutionMode::Parallel,
        "read",
    );
    let wire = f.run();
    let result = script_result(&wire);
    assert!(result.starts_with("not_run mismatch: "), "{result}");
    assert!(f.read_calls().is_empty());
    assert_eq!(f.host.dispatch.diagnostics.mismatches(), 1);
}

#[test]
fn nested_calls_of_a_parallel_tool_overlap_and_those_of_a_sequential_tool_do_not() {
    // nested.qnt: `GrantModeIsToolMode`, `NoModeRefusal`. A nested call has
    // the mode of its own tool. The mode of the script changes nothing: the
    // parallel calls of a sequential script overlap, and the sequential
    // calls of a parallel script run one at a time.
    use ToolExecutionMode::{Parallel, Sequential};
    for (script_mode, read_mode) in [
        (Parallel, Parallel),
        (Sequential, Parallel),
        (Parallel, Sequential),
        (Sequential, Sequential),
    ] {
        let f = fixture_with(
            paths(&["a.txt", "b.txt", "c.txt"]),
            Order::Together,
            script_mode,
            read_mode,
            "read",
        );
        let wire = f.run();
        assert_eq!(
            script_result(&wire),
            "text of a.txt error=false|text of b.txt error=false|text of c.txt error=false"
        );
        let peak = f.reads.peak.load(Ordering::Relaxed);
        assert_eq!(peak > 1, read_mode == Parallel, "{script_mode:?}");
        assert_eq!(f.read_calls().len(), 3);
        let cp = f.runtime.snapshot_shared().unwrap();
        cp.validate().unwrap();
        // The script, and each of its three calls.
        assert_eq!(cp.dispatched, 4);
    }
}

/// A script that calls the sequential tool `read` for `a.txt`, and a second
/// call of the model with the id `other`, in one parallel round.
fn beside(other: ToolCall, tool: Option<Arc<dyn Tool>>) -> Fixture {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let script = ScriptTool {
        order: Order::OneAtATime,
        called: "read",
        trace: trace.clone(),
    };
    let mut tools: Vec<(Arc<dyn Tool>, _)> = vec![(Arc::new(script), ToolExecutionMode::Parallel)];
    tools.extend(tool.map(|tool| (tool, ToolExecutionMode::Parallel)));
    Fixture {
        trace,
        ..fixture_of(
            vec![
                script_call(json!({ "paths": paths(&["a.txt"]) })),
                ToolCall {
                    id: "other".into(),
                    ..other
                },
            ],
            tools,
            ToolExecutionMode::Sequential,
            Default::default(),
        )
    }
}

#[test]
fn a_sequential_tool_of_a_parallel_script_waits_for_a_call_that_works() {
    // nested.qnt: `ExclusiveAlone`, `refine_exclusiveTest`. The script holds
    // a parallel grant, so a different call of the model runs beside it. The
    // sequential tool has its grant, and it starts when that call ends.
    let work = Arc::new(Calls::default());
    let tool = TestTool {
        name: "work".into(),
        calls: work.clone(),
        wait: true,
    };
    let other = ToolCall {
        name: "work".into(),
        ..script_call(json!({ "index": 0 }))
    };
    let f = beside(other, Some(Arc::new(tool)));
    let mut run = f.start();
    assert!(!run.settle());
    let cp = f.runtime.snapshot_shared().unwrap();
    assert!(
        matches!(&cp.nested[0].state, NestedState::Prepared(grant) if !grant.parallel),
        "{:?}",
        cp.nested[0].state
    );
    assert!(matches!(cp.tools[1].state, ToolState::Running(_)));
    assert!(f.read_calls().is_empty());
    // The script has no start notice while its call waits.
    assert!(f.starts().is_empty());
    let end = work.waiting.lock().unwrap().pop_front().unwrap();
    end.send(()).unwrap();
    run.finish();
    assert_eq!(f.starts(), ["a.txt started=true"]);
    assert_eq!(f.read_calls().len(), 1);
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    // The two calls of the model, and the nested call.
    assert_eq!(cp.dispatched, 3);
}

#[test]
fn two_parallel_scripts_run_their_sequential_tools_one_at_a_time() {
    // nested.qnt: `writersTest`, and the fault WAIT_EXCLUSIVE. Each script
    // waits for its sequential tool. A script that waits does not hold the
    // call of the other script, so the run has no deadlock.
    let f = beside(script_call(json!({ "paths": paths(&["b.txt"]) })), None);
    f.run();
    let mut starts = f.starts();
    starts.sort();
    assert_eq!(starts, ["a.txt started=true", "b.txt started=true"]);
    assert_eq!(f.reads.peak.load(Ordering::Relaxed), 1);
    assert_eq!(f.read_calls().len(), 2);
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    // The two scripts, and one nested call of each script.
    assert_eq!(cp.dispatched, 4);
    assert!(!cp.events.iter().any(|event| matches!(
        &event.kind,
        EventKind::Suppressed {
            parent: Some(_),
            ..
        }
    )));
}

#[test]
fn a_question_for_a_nested_call_holds_the_script_and_an_allow_runs_the_call() {
    let f = fixture(
        paths(&["ask.txt"]),
        Order::OneAtATime,
        ToolExecutionMode::Parallel,
        "read",
    );
    let mut run = f.start();
    assert!(!run.settle());
    // The script waits. The nested call has a committed authorization intent
    // and no dispatch.
    let cp = f.runtime.snapshot_shared().unwrap();
    assert!(matches!(cp.tools[0].state, ToolState::Running(_)));
    assert_eq!(cp.nested[0].state, NestedState::Authorizing);
    assert!(f.read_calls().is_empty());
    // The script has no start notice while the question is open.
    assert!(f.starts().is_empty());
    let answer = f.policy.question.lock().unwrap().take().unwrap();
    answer.send(()).unwrap();
    assert_eq!(script_result(&run.finish()), "text of ask.txt error=false");
    assert_eq!(f.starts(), ["ask.txt started=true"]);
    assert_eq!(f.policy.dismissed.load(Ordering::Relaxed), 0);
    assert_eq!(f.read_calls().len(), 1);
}

#[test]
fn a_cancel_during_the_question_dismisses_it_and_the_script_starts_no_call() {
    let f = fixture(
        paths(&["ask.txt", "b.txt"]),
        Order::OneAtATime,
        ToolExecutionMode::Parallel,
        "read",
    );
    let mut run = f.start();
    assert!(!run.settle());
    assert_eq!(f.policy.dismissed.load(Ordering::Relaxed), 0);
    f.runtime
        .admit(sawyer_runtime::conformance::calls::control_on(
            "host",
            "stop",
            ControlKind::Cancel,
        ))
        .unwrap();
    let before = f.runtime.snapshot_shared().unwrap();
    run.finish();
    // The controller drops the question. The answer comes too late.
    assert_eq!(f.policy.dismissed.load(Ordering::Relaxed), 1);
    let late = f.policy.question.lock().unwrap().take().unwrap();
    assert!(late.send(()).is_err());
    // The script saw two skipped calls. The second call came after the
    // cancel request, so the policy got no question for it.
    assert_eq!(f.seen(), ["call", "call.1"]);
    assert_eq!(f.starts(), ["ask.txt started=false", "b.txt started=false"]);
    assert!(f.read_calls().is_empty());
    assert_eq!(before.dispatched, 1);
    let cp = f.runtime.snapshot_shared().unwrap();
    assert_eq!(cp.dispatched, 1);
    assert!(matches!(
        cp.phase,
        sawyer_runtime::checkpoint::Phase::Terminal(Terminal::Cancelled)
    ));
    let cancelled: Vec<_> = cp
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::Suppressed {
                call,
                reason: SuppressionCause::Cancel(_),
                parent,
            } => {
                // The event names the call of the script.
                assert_eq!(parent.as_ref().map(|id| id.0.as_str()), Some("call"));
                Some(call.0.as_str())
            }
            _ => None,
        })
        .collect();
    // The kernel refused the second call. It left no record and no event.
    assert_eq!(cancelled, ["call.1"]);
}

/// A tool that ends before its nested call ends: a script at its time limit.
/// It waits only for the start of the call.
struct EarlyScript {
    /// Wait for the result of the call. The run then needs a cancel.
    wait: bool,
}
impl Tool for EarlyScript {
    fn definition(&self) -> ToolDefinition {
        script_definition()
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("the controller calls execute_nested")
    }
    fn execute_nested(
        &self,
        _: ToolInvocation,
        _: AbortSignal,
        calls: NestedCalls,
    ) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            let mut pending = calls.begin("slow", json!({"path": "a.txt"}));
            let started = pending.started().await;
            let end = if self.wait {
                describe(pending.outcome().await)
            } else {
                "time limit".to_owned()
            };
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text(format!("{end}, started={started}")),
                error: true,
            });
        })
    }
}

/// What the slow tool does after its abort signal.
#[derive(Clone, Copy)]
enum Ending {
    /// It reports that it stopped. This is a known receipt.
    Stopped,
    /// It stopped in the middle of an effect, so it gives no outcome.
    Lost,
    /// It does not obey the abort request. It ends when the test sends
    /// the release.
    Held,
}

/// A tool that runs until its abort signal.
struct SlowTool {
    ending: Ending,
    aborted: Arc<AtomicUsize>,
    /// The release of a tool with the ending `Held`.
    release: Mutex<Option<oneshot::Receiver<()>>>,
}
impl Tool for SlowTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "slow".into(),
            label: "slow".into(),
            description: String::new(),
            parameters: json!({"type":"object","properties":{"path":{"type":"string"}},"required":["path"]}),
        }
    }
    fn execute(&self, _: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            if matches!(self.ending, Ending::Held) {
                let release = self.release.lock().unwrap().take();
                if let Some(release) = release {
                    let _ = release.await;
                }
                yield ToolEvent::Complete(ToolCompletion::Known {
                    output: ToolOutput::text("released"),
                    error: false,
                });
                return;
            }
            signal.wait().await;
            self.aborted.fetch_add(1, Ordering::Relaxed);
            if matches!(self.ending, Ending::Stopped) {
                yield ToolEvent::Complete(ToolCompletion::Known {
                    output: ToolOutput::text("stopped"),
                    error: true,
                });
            }
        })
    }
}

fn early(wait: bool, ending: Ending) -> (Fixture, Arc<AtomicUsize>) {
    let (fixture, aborted, _) = with_slow(Arc::new(EarlyScript { wait }), ending);
    (fixture, aborted)
}

/// A run in which the model calls `script`. The host has the tool `slow`
/// with this ending. The answer has the number of the abort requests that
/// `slow` got, and the release of a `slow` with the ending `Held`.
fn with_slow(
    script: Arc<dyn Tool>,
    ending: Ending,
) -> (Fixture, Arc<AtomicUsize>, oneshot::Sender<()>) {
    let aborted = Arc::new(AtomicUsize::new(0));
    let (release, held) = oneshot::channel();
    let slow = SlowTool {
        ending,
        aborted: aborted.clone(),
        release: Mutex::new(Some(held)),
    };
    let fixture = fixture_of(
        vec![script_call(json!({ "paths": [] }))],
        vec![
            (script, ToolExecutionMode::Parallel),
            (Arc::new(slow), ToolExecutionMode::Parallel),
        ],
        ToolExecutionMode::Parallel,
        Default::default(),
    );
    (fixture, aborted, release)
}

#[test]
fn a_parent_that_ends_early_aborts_its_nested_call_and_gets_its_result() {
    // nested.qnt: `EndedParentAborts`. The old rule is the fault CLOSE_WAITS:
    // the result of the parent waits for a nested call that nothing stops.
    let (f, aborted) = early(false, Ending::Stopped);
    let mut run = f.start();
    // The run ends. It has no cancel, and the run signal is not set.
    assert!(
        run.settle(),
        "the result of the parent waits for a nested call that nothing stops"
    );
    assert!(!f.host.dispatch.signal.aborted());
    assert_eq!(aborted.load(Ordering::Relaxed), 1);
    assert_eq!(script_result(&run.wire), "time limit, started=true");
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    // The nested tool gave its own receipt, as a tool does at a cancel.
    let events: Vec<_> = cp
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ToolResult { call, parent, .. } => Some((call.0.as_str(), parent.is_some())),
            _ => None,
        })
        .collect();
    assert_eq!(events, [("call.1", true), ("call", false)]);
    assert_eq!(f.host.dispatch.diagnostics.mismatches(), 0);
}

#[test]
fn an_aborted_nested_call_with_no_outcome_is_an_unknown_result() {
    // nested.qnt: `LostStaysUnknown`. The old rule is the fault
    // ABORT_IS_DONE. A tool that stops in the middle of an effect gives no
    // outcome. The abort request does not make that a known receipt.
    let (f, aborted) = early(false, Ending::Lost);
    f.start().settle();
    assert_eq!(aborted.load(Ordering::Relaxed), 1);
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    assert!(matches!(cp.nested[0].state, NestedState::Uncertain { .. }));
    // The tool of the parent gave a result. It is not a known result.
    assert!(
        matches!(&cp.tools[0].state, ToolState::Uncertain { reason, .. } if reason.contains("call.1")),
        "{:?}",
        cp.tools[0].state
    );
}

#[test]
fn the_run_signal_still_stops_a_nested_call_of_a_parent_that_waits() {
    // The parent waits for its nested call, so only the run signal stops it.
    let (f, aborted) = early(true, Ending::Stopped);
    let mut run = f.start();
    assert!(!run.settle());
    assert_eq!(aborted.load(Ordering::Relaxed), 0);
    f.host.dispatch.signal.abort();
    assert!(run.settle());
    assert_eq!(aborted.load(Ordering::Relaxed), 1);
    assert_eq!(script_result(&run.wire), "stopped error=true, started=true");
}

#[test]
fn the_result_of_a_script_does_not_wait_for_a_different_call_of_the_model() {
    // Two calls of the model run in parallel: a script with a nested call,
    // and a slow tool. The script ends first.
    let script = ScriptTool {
        order: Order::OneAtATime,
        called: "read",
        trace: Default::default(),
    };
    let slow = SlowTool {
        ending: Ending::Stopped,
        aborted: Default::default(),
        release: Mutex::new(None),
    };
    let other = ToolCall {
        id: "other".into(),
        name: "slow".into(),
        ..script_call(json!({ "path": "b.txt" }))
    };
    let f = fixture_of(
        vec![script_call(json!({ "paths": paths(&["a.txt"]) })), other],
        vec![
            (Arc::new(script), ToolExecutionMode::Parallel),
            (Arc::new(slow), ToolExecutionMode::Parallel),
        ],
        ToolExecutionMode::Parallel,
        Default::default(),
    );
    let mut run = f.start();
    assert!(!run.settle());
    let cp = f.runtime.snapshot_shared().unwrap();
    // The receipt of the script is committed while the slow tool runs.
    assert!(
        matches!(cp.tools[0].state, ToolState::Done(_)),
        "{:?}",
        cp.tools[0].state
    );
    assert!(matches!(cp.tools[1].state, ToolState::Running(_)));
    f.host.dispatch.signal.abort();
    assert!(run.settle());
}

/// The pending call that a script tool keeps for its test.
type Kept = Arc<Mutex<Option<sawyer_runtime_interfaces::NestedPending>>>;

/// A tool that makes a call and ends in the same turn. The test keeps the
/// pending call.
struct LateCall(Kept);
impl Tool for LateCall {
    fn definition(&self) -> ToolDefinition {
        script_definition()
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("the controller calls execute_nested")
    }
    fn execute_nested(
        &self,
        _: ToolInvocation,
        _: AbortSignal,
        calls: NestedCalls,
    ) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            *self.0.lock().unwrap() = Some(calls.begin("read", json!({"path": "a.txt"})));
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text("ended"),
                error: false,
            });
            // The handle still exists: a script engine can keep a copy.
            let _calls = calls;
        })
    }
}

/// The script makes one call and ends, and the called tool does not start.
/// The call is then skipped with the cause "the parent ended". "Unknown"
/// means that the called tool started, and this one did not.
fn skipped_at_the_end(script: impl FnOnce(Kept) -> Arc<dyn Tool>) {
    let pending = Kept::default();
    let f = fixture_of(
        vec![script_call(json!({ "paths": [] }))],
        vec![(script(pending.clone()), ToolExecutionMode::Parallel)],
        ToolExecutionMode::Parallel,
        Default::default(),
    );
    let mut run = f.start();
    assert!(run.settle());
    assert_eq!(script_result(&run.wire), "ended");
    assert!(f.read_calls().is_empty());
    let mut call = pending
        .lock()
        .unwrap()
        .take()
        .expect("the call of the tool");
    assert!(!block_on(call.started()));
    let text = include_str!("../../../../prompts/tool-skipped-parent-ended.md").trim_end();
    assert_eq!(
        describe(block_on(call.outcome())),
        format!("parent_ended: {text}")
    );
}

#[test]
fn a_call_that_the_tool_makes_as_it_ends_is_skipped_and_not_unknown() {
    // The kernel never saw the call, and no tool ran.
    skipped_at_the_end(|pending| Arc::new(LateCall(pending)));
}

/// A tool that makes a call and ends before the policy decides that call.
/// The test keeps the pending call.
struct EndsBeforeDecision(Kept);
impl Tool for EndsBeforeDecision {
    fn definition(&self) -> ToolDefinition {
        script_definition()
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("the controller calls execute_nested")
    }
    fn execute_nested(
        &self,
        _: ToolInvocation,
        _: AbortSignal,
        calls: NestedCalls,
    ) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            // The policy asks a person for this path, and no answer comes.
            *self.0.lock().unwrap() = Some(calls.begin("read", json!({"path": "ask.txt"})));
            // One turn of the executor: the bridge gives the call to the
            // runner, and the kernel records it.
            one_turn().await;
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text("ended"),
                error: false,
            });
        })
    }
}

#[test]
fn a_recorded_call_that_did_not_start_is_skipped_at_the_end_of_its_tool() {
    // The kernel recorded the call, and the end of the tool suppressed it.
    skipped_at_the_end(|pending| Arc::new(EndsBeforeDecision(pending)));
}

/// What a closing script does before its close.
#[derive(Clone, Copy, PartialEq)]
enum Before {
    /// It makes no call.
    Nothing,
    /// It makes one call of `slow`, and it waits for the start of the call.
    Slow,
    /// The call of `slow`, a call that the policy denies, and a call with
    /// a question that stays open.
    Mixed,
    /// The same calls, with a seal before the answer to the question.
    Seal,
}

/// A tool that closes its nested calls while it runs: a script that failed,
/// and that reports the end of each call. It closes two times, and then it
/// makes one more call.
struct ClosingScript {
    before: Before,
    trace: Arc<Mutex<Vec<String>>>,
}
impl ClosingScript {
    fn note(&self, line: String) {
        self.trace.lock().unwrap().push(line);
    }
}
impl Tool for ClosingScript {
    fn definition(&self) -> ToolDefinition {
        script_definition()
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("the controller calls execute_nested")
    }
    fn execute_nested(
        &self,
        _: ToolInvocation,
        signal: AbortSignal,
        calls: NestedCalls,
    ) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            // The script keeps each call, as a script engine does.
            let mut kept = Vec::new();
            if self.before != Before::Nothing {
                let mut slow = calls.begin("slow", json!({"path": "a.txt"}));
                slow.started().await;
                kept.push(slow);
            }
            if matches!(self.before, Before::Mixed | Before::Seal) {
                let denied = calls.call("read", json!({"path": "denied.txt"})).await;
                self.note(describe(denied));
                let mut asked = calls.begin("read", json!({"path": "ask.txt"}));
                if self.before == Before::Seal {
                    assert!(calls.seal_starts());
                    assert!(asked.started().await);
                    self.note(describe(asked.outcome().await));
                } else {
                    kept.push(asked);
                }
            }
            for _ in 0..2 {
                // A tool with a limit of its own waits for the list and
                // for its abort signal together.
                let close = Box::pin(calls.close());
                let stop = Box::pin(signal.wait());
                self.note(match futures::future::select(close, stop).await {
                    futures::future::Either::Left((Some(list), _)) => closed_text(&list),
                    futures::future::Either::Left((None, _)) => "no list".to_owned(),
                    futures::future::Either::Right(_) => "stopped by the abort signal".to_owned(),
                });
            }
            let mut late = calls.begin("read", json!({"path": "late.txt"}));
            let started = late.started().await;
            let end = describe(late.outcome().await);
            self.note(format!("late call: started={started}, {end}"));
            drop(kept);
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text("the script failed"),
                error: true,
            });
        })
    }
}

/// The identity, the name, the arguments, and the end of each call of a
/// close list.
fn closed_text(list: &[ClosedCall]) -> String {
    let calls: Vec<_> = list
        .iter()
        .map(|call| {
            format!(
                "{} {} {} {:?}",
                call.id, call.name, call.arguments, call.end
            )
        })
        .collect();
    calls.join(", ")
}

/// The list of the nested calls in the stored result message of the script,
/// in the form of a close list.
fn stored_list(f: &Fixture) -> String {
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    let result = cp
        .messages
        .iter()
        .find(|message| message.role == sawyer_runtime::protocol::Role::Tool)
        .expect("the result message of the script");
    let list: Vec<_> = sawyer_runtime::protocol::nested_calls(result)
        .unwrap()
        .into_iter()
        .map(crate::controller::execution::closed_call)
        .collect();
    closed_text(&list)
}

fn closing(before: Before, ending: Ending) -> (Fixture, Arc<AtomicUsize>, oneshot::Sender<()>) {
    let trace = Arc::new(Mutex::new(Vec::new()));
    let script = ClosingScript {
        before,
        trace: trace.clone(),
    };
    let (fixture, aborted, release) = with_slow(Arc::new(script), ending);
    (Fixture { trace, ..fixture }, aborted, release)
}

/// The late call of a closing script: the runner refused it.
fn late() -> String {
    let text = include_str!("../../../../prompts/tool-skipped-parent-ended.md").trim_end();
    format!("late call: started=false, parent_ended: {text}")
}

#[test]
fn a_close_aborts_the_call_that_runs_and_gives_the_list_of_the_result_message() {
    // nested.qnt: `CloseListIsResultList` and `CloseAnswerComes`.
    let (f, aborted, _release) = closing(Before::Mixed, Ending::Stopped);
    let mut run = f.start();
    // The run ends. It has no cancel, and the run signal is not set: the
    // close sent the abort request to the call that ran.
    assert!(
        run.settle(),
        "the close waits for a call that nothing stops"
    );
    assert!(!f.host.dispatch.signal.aborted());
    assert_eq!(aborted.load(Ordering::Relaxed), 1);
    // The call that ran gave its own receipt. The denied call had its end
    // before the close. The close ended the call that waited for a decision.
    let list = concat!(
        "call.1 slow {\"path\":\"a.txt\"} Completed { error: true }, ",
        "call.2 read {\"path\":\"denied.txt\"} Skipped { code: \"policy_denied\" }, ",
        "call.3 read {\"path\":\"ask.txt\"} Skipped { code: \"parent_ended\" }",
    );
    let trace = f.starts();
    assert_eq!(trace[0], "policy_denied: fixture policy");
    // The second close gives the list again.
    assert_eq!(trace[1..3], [list, list]);
    // A call after the close does not start, and it leaves no record.
    assert_eq!(trace[3], late());
    // The result message keeps the same calls, in the same order, with
    // the same ends.
    assert_eq!(stored_list(&f), list);
    assert_eq!(script_result(&run.wire), "the script failed");
    assert_eq!(f.host.dispatch.diagnostics.mismatches(), 0);
}

#[test]
fn a_seal_blocks_late_approval_but_only_close_aborts_the_running_tool() {
    let (f, aborted, _release) = closing(Before::Seal, Ending::Stopped);
    let mut run = f.start();
    assert!(!run.settle());
    assert_eq!(aborted.load(Ordering::Relaxed), 0);
    f.policy
        .question
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .send(())
        .unwrap();
    assert!(run.settle());
    assert!(f.read_calls().is_empty());
    assert_eq!(aborted.load(Ordering::Relaxed), 1);
    let trace = f.starts();
    assert_eq!(
        trace[1],
        "not_run parent_sealed: The parent stopped new calls before this tool started."
    );
    assert_eq!(trace[2], stored_list(&f));
    assert_eq!(trace[3], trace[2]);
    assert!(
        trace[2].ends_with(r#"call.3 read {"path":"ask.txt"} NotRun { code: "parent_sealed" }"#)
    );
    assert_eq!(f.host.dispatch.diagnostics.mismatches(), 0);
}

#[test]
fn a_close_gives_an_unknown_end_for_a_call_with_no_outcome() {
    let (f, aborted, _release) = closing(Before::Slow, Ending::Lost);
    f.start().settle();
    assert_eq!(aborted.load(Ordering::Relaxed), 1);
    let list = "call.1 slow {\"path\":\"a.txt\"} Unknown";
    assert_eq!(f.starts(), [list.to_owned(), list.to_owned(), late()]);
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    assert!(matches!(cp.nested[0].state, NestedState::Uncertain { .. }));
    // The tool of the parent gave a result. It is not a known result.
    assert!(matches!(&cp.tools[0].state, ToolState::Uncertain { .. }));
}

#[test]
fn a_close_with_no_nested_call_gives_an_empty_list() {
    let (f, _, _release) = closing(Before::Nothing, Ending::Stopped);
    let mut run = f.start();
    assert!(run.settle());
    // A close is final for a tool with no call too.
    assert_eq!(f.starts(), [String::new(), String::new(), late()]);
    assert_eq!(script_result(&run.wire), "the script failed");
    let cp = f.runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    assert!(cp.nested.is_empty());
}

#[test]
fn a_tool_that_waits_for_a_close_can_end_at_a_cancel_of_the_run() {
    // The called tool does not obey its abort request, so the close has no
    // answer. The tool of the parent is not held: it gets its turns, and
    // it ends at its own abort signal.
    let (f, _, release) = closing(Before::Slow, Ending::Held);
    let mut run = f.start();
    assert!(!run.settle());
    assert!(f.starts().is_empty());
    f.host.dispatch.signal.abort();
    // The script ended. Its result waits for the receipt of the call that
    // runs, as the result of each tool does.
    assert!(!run.settle());
    let stopped = "stopped by the abort signal";
    assert_eq!(f.starts(), [stopped.to_owned(), stopped.to_owned(), late()]);
    release.send(()).unwrap();
    assert!(run.settle());
    assert_eq!(
        stored_list(&f),
        "call.1 slow {\"path\":\"a.txt\"} Completed { error: false }"
    );
}
