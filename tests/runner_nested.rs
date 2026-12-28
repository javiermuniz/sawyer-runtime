//! Nested tool calls through the shared runner. The host below is a script
//! tool that reads two files with nested calls. Each test uses the real
//! runner, the real scheduler and a real store.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use futures::{
    channel::oneshot,
    future::BoxFuture,
    stream::{self, BoxStream},
};
use sawyer_runtime::{checkpoint::*, conformance::calls, protocol::*, runner::*, store::*};
use serde_json::{json, Value};
use std::{
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

#[derive(Default)]
struct NoProgress;
impl ModelProgress<String> for NoProgress {
    fn observe(&mut self, _: &String) {}
    fn interrupted(self) -> InterruptedOutput {
        InterruptedOutput::default()
    }
}

/// The operator cancels the run.
fn cancel(runtime: &Runtime) {
    runtime
        .admit(calls::control("stop", ControlKind::Cancel))
        .unwrap();
}

/// The decision of the host for a nested call.
#[derive(Clone, Copy, PartialEq)]
enum Policy {
    Allow,
    Deny,
    /// The host asks a person. No answer comes.
    Ask,
    /// The host asks a person. The test gives the answer: allow.
    AskThenAllow,
    /// The host asks a person. The run is cancelled before the answer.
    CancelWhileAsked,
}

/// What the script does when its body ends.
#[derive(Clone, Copy, PartialEq)]
enum End {
    /// Close the nested calls, wait, then complete.
    Close,
    /// Complete at once, with no close frame.
    Abandon,
    /// Close the nested calls, wait, make one more call, then complete.
    CloseThenCall,
    /// Close the nested calls two times with a list frame, and wait for
    /// each list. Then close, wait, and complete.
    List,
}

#[derive(Clone, Copy)]
struct Plan {
    policy: Policy,
    /// The first nested execution gives an unknown result.
    unknown: bool,
    /// The script waits for the end of each nested call.
    wait: bool,
    end: End,
    /// The model operation sends a nested frame. Only a tool can do that.
    misuse: bool,
    /// A nested execution waits for this signal before its result.
    hold: bool,
    /// The script waits for a signal after its calls, before it ends.
    linger: bool,
}

const PLAN: Plan = Plan {
    policy: Policy::Allow,
    unknown: false,
    wait: true,
    end: End::Close,
    misuse: false,
    hold: false,
    linger: false,
};

type Log = Arc<Mutex<Vec<String>>>;

struct Logged(Log, &'static str);
impl Drop for Logged {
    fn drop(&mut self) {
        self.0.lock().unwrap().push(self.1.into());
    }
}

struct ScriptHost {
    runtime: Runtime,
    plan: Plan,
    log: Log,
    release: Mutex<Option<oneshot::Receiver<()>>>,
    /// The answer of the person to the first question.
    answer: Mutex<Option<oneshot::Receiver<()>>>,
    /// The signal that ends a script that lingers.
    linger: Mutex<Option<oneshot::Receiver<()>>>,
}

/// One nested call of the script: the frame, the start notice, and the end.
struct Pending {
    frame: Frame<String>,
    started: oneshot::Receiver<()>,
    end: oneshot::Receiver<NestedResult>,
}

fn request(path: &str) -> Pending {
    let (started, start) = oneshot::channel();
    let (reply, end) = oneshot::channel();
    let request = NestedRequest {
        name: "read".into(),
        arguments: Arguments::Complete(json!({ "path": path })),
        started,
        reply,
    };
    Pending {
        frame: Frame::Nested(Box::new(request)),
        started: start,
        end,
    }
}

/// The committed state of nested call `number` of the script.
fn committed(runtime: &Runtime, number: usize) -> String {
    let snapshot = runtime.snapshot().unwrap();
    let id = format!("script.{number}");
    match snapshot.nested.iter().find(|n| n.call.id.0 == id) {
        None => "no record".into(),
        Some(record) => record.state.name().into(),
    }
}

fn describe(end: Result<NestedResult, oneshot::Canceled>) -> String {
    match end {
        Ok(NestedResult::Completed { value, error }) => format!("{value} error={error}"),
        Ok(NestedResult::NotRun { value, code }) => {
            format!("not_run {} {value}", code.as_str())
        }
        Ok(NestedResult::Skipped(cause)) => format!("skipped {:?}", cause.projection().0),
        Ok(NestedResult::Unknown { reason }) => format!("unknown {reason}"),
        Err(_) => "no answer".into(),
    }
}

/// The identity and the end of each call of a list.
fn ends(list: &[NestedSummary]) -> String {
    let ends: Vec<_> = list
        .iter()
        .map(|nested| format!("{} {:?}", nested.call.id.0, nested.end))
        .collect();
    ends.join(", ")
}

fn completed(value: Value) -> Frame<String> {
    Frame::complete(Completion::Tool(ToolOutcome::Completed {
        value,
        error: false,
        terminate: false,
    }))
}

fn script(
    plan: Plan,
    log: Log,
    runtime: Runtime,
    linger: Option<oneshot::Receiver<()>>,
) -> BoxStream<'static, Frame<String>> {
    Box::pin(async_stream::stream! {
        let mut seen = Vec::new();
        for (number, path) in ["a", "b"].into_iter().enumerate() {
            let Pending { frame, started, end } = request(path);
            yield frame;
            if plan.wait {
                // The notice comes when the dispatch is committed. A dropped
                // notice is a call that ended with no dispatch.
                let started = started.await.is_ok();
                let state = committed(&runtime, number + 1);
                log.lock().unwrap().push(format!("start {path}: {started}, {state}"));
                seen.push(describe(end.await));
            }
        }
        log.lock().unwrap().push(format!("script saw {seen:?}"));
        if let Some(linger) = linger {
            let _ = linger.await;
        }
        if plan.end == End::List {
            // The second close gives the list again.
            for _ in 0..2 {
                let (closed, wait) = oneshot::channel();
                yield Frame::CloseNestedList(closed);
                let list = wait.await.map_or("no answer".into(), |list| ends(&list));
                log.lock().unwrap().push(format!("close list: {list}"));
            }
        }
        if plan.end != End::Abandon {
            let (closed, wait) = oneshot::channel();
            yield Frame::CloseNested(closed);
            let _ = wait.await;
            log.lock().unwrap().push("nested calls closed".into());
        }
        if plan.end == End::CloseThenCall {
            // A host must not do this. The runner refuses the call.
            let Pending { frame, started, end } = request("late");
            yield frame;
            let started = started.await.is_ok();
            let end = describe(end.await);
            log.lock().unwrap().push(format!("late call: started={started}, {end}"));
        }
        yield completed(json!(seen.join(";")));
    })
}

impl Host for ScriptHost {
    type Event = String;
    type Progress = NoProgress;
    fn model_progress(&self, _: &OperationId) -> Self::Progress {
        NoProgress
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
        let log = self.log.clone();
        match effect {
            Effect::Model { round, .. } => {
                if self.plan.misuse {
                    return Box::pin(stream::iter([request("a").frame]));
                }
                let content = if round == 1 {
                    vec![Content::ToolCall(Call {
                        id: Id("script".into()),
                        name: "script".into(),
                        arguments: Arguments::Complete(json!({"code": "read a; read b"})),
                        metadata: Default::default(),
                    })]
                } else {
                    let results: Vec<_> = snapshot
                        .messages
                        .iter()
                        .filter(|m| m.role == Role::Tool)
                        .collect();
                    assert_eq!(results.len(), 1, "the model gets one tool result");
                    vec![Content::Text("done".into())]
                };
                let message = Message {
                    id: Id(format!("a{round}")),
                    role: Role::Assistant,
                    content,
                    metadata: Default::default(),
                };
                Box::pin(stream::iter([Frame::complete(Completion::Model(Ok(
                    ModelResult {
                        message,
                        truncated: false,
                        usage: json!({}),
                    },
                )))]))
            }
            Effect::Authorize { ref call, .. } => {
                log.lock().unwrap().push(format!("ask {}", call.id.0));
                let nested = call.name == "read";
                if nested && self.plan.policy == Policy::Deny {
                    return Box::pin(stream::iter([Frame::complete(Completion::Authorization(
                        Authorization::Denied("no".into()),
                    ))]));
                }
                if nested && self.plan.policy == Policy::AskThenAllow {
                    let answer = self.answer.lock().unwrap().take();
                    let grant = calls::grant(effect, EffectClass::ReadOnly, true);
                    return Box::pin(stream::once(async move {
                        if let Some(answer) = answer {
                            let _ = answer.await;
                        }
                        Frame::complete(Completion::Authorization(Authorization::Granted(
                            Box::new(grant),
                        )))
                    }));
                }
                if nested && self.plan.policy != Policy::Allow {
                    if self.plan.policy == Policy::CancelWhileAsked {
                        cancel(&self.runtime);
                    }
                    // The question stays open until the runner drops it.
                    let open = Logged(log, "question dismissed");
                    return Box::pin(stream::once(async move {
                        futures::future::pending::<()>().await;
                        drop(open);
                        unreachable!()
                    }));
                }
                Box::pin(stream::iter([Frame::complete(Completion::Authorization(
                    Authorization::Granted(Box::new(calls::grant(
                        effect,
                        EffectClass::ReadOnly,
                        true,
                    ))),
                ))]))
            }
            Effect::Execute(dispatch) => {
                let call = dispatch.grant.call;
                log.lock().unwrap().push(format!("run {}", call.id.0));
                if call.name == "script" {
                    let linger = self.linger.lock().unwrap().take();
                    return script(self.plan, log, self.runtime.clone(), linger);
                }
                if self.plan.unknown && call.id.0 == "script.1" {
                    return Box::pin(stream::iter([Frame::complete(Completion::Tool(
                        ToolOutcome::Uncertain {
                            reason: "connection lost".into(),
                        },
                    ))]));
                }
                let path = call.arguments.parsed().unwrap()["path"].clone();
                let release = self.release.lock().unwrap().take();
                Box::pin(stream::once(async move {
                    if let Some(release) = release {
                        let _ = release.await;
                    }
                    completed(json!(format!("text of {}", path.as_str().unwrap())))
                }))
            }
            _ => panic!("unexpected effect"),
        }
    }
}

struct Fixture {
    runtime: Runtime,
    log: Log,
    release: Option<oneshot::Sender<()>>,
    answer: Option<oneshot::Sender<()>>,
    end_script: Option<oneshot::Sender<()>>,
    stream: BoxStream<'static, Output<String>>,
}

fn start(plan: Plan) -> Fixture {
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let log = Log::default();
    let (release, held) = oneshot::channel();
    let (answer, asked) = oneshot::channel();
    let (end_script, lingers) = oneshot::channel();
    let host = Arc::new(ScriptHost {
        runtime: runtime.clone(),
        plan,
        log: log.clone(),
        release: Mutex::new(plan.hold.then_some(held)),
        answer: Mutex::new(Some(asked)),
        linger: Mutex::new(plan.linger.then_some(lingers)),
    });
    Fixture {
        runtime: runtime.clone(),
        log,
        release: Some(release),
        answer: Some(answer),
        end_script: Some(end_script),
        stream: Box::pin(run(runtime, host)),
    }
}

impl Fixture {
    /// Run to the end of the stream, or to the point where the runner waits
    /// and nothing woke it.
    fn drive(&mut self) -> Vec<Output<String>> {
        let (woken, waker) = calls::WakeCount::waker();
        let mut context = Context::from_waker(&waker);
        let mut outputs = Vec::new();
        loop {
            match self.stream.as_mut().poll_next(&mut context) {
                Poll::Ready(Some(output)) => {
                    // Stop at the end of the run. The runner releases its
                    // owner on the next poll, and that drops paired rounds.
                    let last = matches!(output, Output::Finished(_) | Output::Error(_));
                    outputs.push(output);
                    if last {
                        break;
                    }
                }
                Poll::Ready(None) => break,
                Poll::Pending if woken.take() > 0 => {}
                Poll::Pending => break,
            }
        }
        outputs
    }
    fn log(&self) -> Vec<String> {
        self.log.lock().unwrap().clone()
    }
    fn nested(&self) -> Vec<NestedRecord> {
        self.runtime.snapshot().unwrap().nested.to_vec()
    }
    fn result(&self) -> Value {
        let snapshot = self.runtime.snapshot().unwrap();
        snapshot
            .messages
            .iter()
            .find_map(|message| match &message.content[0] {
                Content::ToolResult { value, .. } => Some(value.clone()),
                _ => None,
            })
            .expect("the result of the script")
    }
    /// The list of the nested calls in the result message of the script.
    fn listed(&self) -> String {
        let snapshot = self.runtime.snapshot().unwrap();
        let message = snapshot
            .messages
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("the result message of the script");
        ends(&nested_calls(message).unwrap())
    }
    /// The answers of the list closes that the script got.
    fn lists(&self) -> Vec<String> {
        let lists = self.log().into_iter();
        lists
            .filter_map(|line| line.strip_prefix("close list: ").map(str::to_owned))
            .collect()
    }
}

fn finished(outputs: &[Output<String>]) -> Option<&Terminal> {
    match outputs.last() {
        Some(Output::Finished(terminal)) => Some(terminal),
        _ => None,
    }
}

impl Fixture {
    /// Drive the run. It ends with `terminal`.
    fn finishes(&mut self, terminal: Terminal) -> Vec<Output<String>> {
        let outputs = self.drive();
        assert_eq!(finished(&outputs), Some(&terminal), "{outputs:?}");
        outputs
    }
    /// Drive the run. It waits, and it does not end.
    fn waits(&mut self) -> Vec<Output<String>> {
        let outputs = self.drive();
        assert!(finished(&outputs).is_none(), "{outputs:?}");
        outputs
    }
    /// The close suppressed the second call, which did not start. The first
    /// call runs.
    fn close_suppressed_the_second_call(&self) {
        let nested = self.nested();
        assert!(matches!(nested[0].state, NestedState::Running(_)));
        assert_eq!(
            nested[1].state,
            NestedState::Suppressed(SuppressionCause::ParentEnded)
        );
    }
}

#[test]
fn each_nested_call_is_authorized_and_dispatched_and_the_tool_gets_its_result() {
    let mut f = start(PLAN);
    f.finishes(Terminal::Completed);
    assert_eq!(
        f.log(),
        [
            "ask script",
            "run script",
            "ask script.1",
            "start a: true, running",
            "run script.1",
            "ask script.2",
            "start b: true, running",
            "run script.2",
            "script saw [\"\\\"text of a\\\" error=false\", \"\\\"text of b\\\" error=false\"]",
            "nested calls closed",
        ]
    );
    assert_eq!(
        f.result(),
        json!("\"text of a\" error=false;\"text of b\" error=false")
    );
    // Each nested call has its own committed authorization and dispatch.
    let snapshot = f.runtime.snapshot().unwrap();
    for call in ["script.1", "script.2"] {
        let kinds: Vec<_> = snapshot
            .events
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::NestedCall { call: c, .. } if c.0 == call => Some("nested"),
                EventKind::AuthorizationIntent { call: c, .. } if c.0 == call => Some("ask"),
                EventKind::ToolIntent { call: c, .. } if c.0 == call => Some("start"),
                EventKind::ToolResult { call: c, .. } if c.0 == call => Some("end"),
                _ => None,
            })
            .collect();
        assert_eq!(kinds, ["nested", "ask", "start", "end"], "{call}");
    }
    assert_eq!(snapshot.dispatched, 3);
}

#[test]
fn the_checkpoint_keeps_the_receipt_of_a_nested_call_and_not_its_value() {
    let mut f = start(Plan { hold: true, ..PLAN });
    // The first nested call runs. The script waits for its result.
    f.waits();
    let nested = f.nested();
    assert!(matches!(nested[0].state, NestedState::Running(_)));
    f.release.take().unwrap().send(()).unwrap();
    f.finishes(Terminal::Completed);
    assert!(f.log().contains(&"run script.2".to_string()));
    // The tool got the value. The model sees it only in the script's result.
    assert!(f.result().as_str().unwrap().contains("text of a"));
    let stored = serde_json::to_string(&f.runtime.snapshot().unwrap().events).unwrap();
    assert!(!stored.contains("text of a"));
}

#[test]
fn the_start_notice_comes_only_after_the_dispatch_commits() {
    // The host asks a person about the first nested call. The host also
    // holds the execution of that call.
    let mut f = start(Plan {
        policy: Policy::AskThenAllow,
        hold: true,
        ..PLAN
    });
    f.waits();
    // The approval is pending. The call has a committed authorization intent
    // and no dispatch, and the script has no start notice.
    assert_eq!(f.nested()[0].state, NestedState::Authorizing);
    let log = f.log();
    assert!(log.contains(&"ask script.1".to_string()));
    assert!(
        !log.iter().any(|line| line.starts_with("start a")),
        "{log:?}"
    );

    f.answer.take().unwrap().send(()).unwrap();
    f.waits();
    // The notice follows the commit of the dispatch. The script read the
    // committed state at the notice: the call runs, and it has no result yet.
    assert!(matches!(f.nested()[0].state, NestedState::Running(_)));
    let log = f.log();
    assert!(
        log.contains(&"start a: true, running".to_string()),
        "{log:?}"
    );
    assert!(!log.iter().any(|line| line.starts_with("script saw")));

    f.release.take().unwrap().send(()).unwrap();
    f.finishes(Terminal::Completed);
    assert!(f.log().contains(&"start b: true, running".to_string()));
}

#[test]
fn the_start_notice_ends_with_no_dispatch_for_a_denied_or_refused_call() {
    // A denial: the call has a record, and it never has a dispatch.
    let mut f = start(Plan {
        policy: Policy::Deny,
        ..PLAN
    });
    f.drive();
    let log = f.log();
    for path in ["a", "b"] {
        assert!(
            log.contains(&format!("start {path}: false, suppressed")),
            "{log:?}"
        );
    }
    // A cancel request: the first call is suppressed. The kernel refuses the
    // second call and records nothing.
    let mut f = start(Plan {
        policy: Policy::CancelWhileAsked,
        ..PLAN
    });
    f.drive();
    let log = f.log();
    assert!(
        log.contains(&"start a: false, suppressed".to_string()),
        "{log:?}"
    );
    assert!(
        log.contains(&"start b: false, no record".to_string()),
        "{log:?}"
    );
    assert!(!log.iter().any(|line| line.starts_with("run script.")));
}

#[test]
fn a_denied_nested_call_is_a_skipped_result_and_nothing_runs() {
    let mut f = start(Plan {
        policy: Policy::Deny,
        ..PLAN
    });
    f.finishes(Terminal::Completed);
    assert_eq!(
        f.result(),
        json!("skipped PolicyDenied;skipped PolicyDenied")
    );
    assert!(!f.log().iter().any(|line| line.starts_with("run script.")));
    for record in f.nested() {
        assert_eq!(
            record.state,
            NestedState::Suppressed(SuppressionCause::PolicyDenied("no".into()))
        );
        assert!(record.execution.is_none());
    }
    assert_eq!(f.runtime.snapshot().unwrap().dispatched, 1);
}

#[test]
fn a_cancel_during_the_question_dismisses_it_and_starts_no_nested_call() {
    let mut f = start(Plan {
        policy: Policy::CancelWhileAsked,
        ..PLAN
    });
    f.finishes(Terminal::Cancelled);
    let log = f.log();
    // The question of the first call is dismissed. The second call is made
    // after the cancel request, so the host gets no question for it.
    assert_eq!(
        log,
        [
            "ask script",
            "run script",
            "ask script.1",
            "question dismissed",
            "start a: false, suppressed",
            "start b: false, no record",
            "script saw [\"skipped ControlCancel\", \"skipped ControlCancel\"]",
            "nested calls closed",
        ]
    );
    let cancelled = NestedState::Suppressed(SuppressionCause::Cancel(Id("stop".into())));
    // The kernel refused the second call. It has no record.
    let nested = f.nested();
    assert_eq!(nested.len(), 1);
    assert_eq!(nested[0].state, cancelled);
    assert_eq!(f.runtime.snapshot().unwrap().dispatched, 1);
}

#[test]
fn an_unknown_nested_result_reaches_the_tool_and_stops_the_run_for_recovery() {
    let mut f = start(Plan {
        unknown: true,
        ..PLAN
    });
    let outputs = f.drive();
    // The run does not finish: the result of the model's call is unknown.
    assert!(finished(&outputs).is_none(), "{outputs:?}");
    let log = f.log();
    // The script got the unknown result. Its later call got a refusal, and
    // the host got no question for it. The script then ran to its end.
    assert!(log.contains(
        &"script saw [\"unknown connection lost\", \"skipped NestedUnknown\"]".to_string()
    ));
    assert!(!log.contains(&"ask script.2".to_string()));
    assert!(log.contains(&"nested calls closed".to_string()));
    let snapshot = f.runtime.snapshot().unwrap();
    assert!(matches!(
        &snapshot.tools[0].state,
        ToolState::Uncertain { reason, .. }
            if reason == "nested call script.1 has an unknown result: connection lost"
    ));
    assert!(matches!(
        snapshot.nested[0].state,
        NestedState::Uncertain { .. }
    ));
    // The kernel refused the second call. It has no record.
    assert_eq!(snapshot.nested.len(), 1);
    // The recovery record of the model's call follows the end of its tool.
    let position = |wanted: &dyn Fn(&EventKind) -> bool| {
        snapshot
            .events
            .iter()
            .position(|event| wanted(&event.kind))
            .expect("the event")
    };
    let nested_end = position(
        &|kind| matches!(kind, EventKind::ToolResult { call, .. } if call.0 == "script.1"),
    );
    let recovery = position(
        &|kind| matches!(kind, EventKind::RecoveryRequired { call, .. } if call.0 == "script"),
    );
    assert!(nested_end < recovery);
}

#[test]
fn a_tool_with_an_unknown_nested_result_runs_until_its_own_end() {
    // The script gets an unknown nested result, and it continues to run.
    let mut f = start(Plan {
        unknown: true,
        linger: true,
        ..PLAN
    });
    f.waits();
    let snapshot = f.runtime.snapshot().unwrap();
    assert!(matches!(
        snapshot.nested[0].state,
        NestedState::Uncertain { .. }
    ));
    // The kernel still counts the model's call as a call that runs, because
    // its tool still executes. It has no recovery record yet. The nested
    // call has one.
    assert!(matches!(snapshot.tools[0].state, ToolState::Running(_)));
    let required: Vec<_> = snapshot
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::RecoveryRequired { call, .. } => Some(call.0.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(required, ["script.1"]);

    // A cancel request does not finish the run while the tool executes. The
    // runner must not drop a live tool.
    cancel(&f.runtime);
    f.waits();
    assert!(!f.log().contains(&"nested calls closed".to_string()));

    // The tool ends. Its result commits as an unknown result, and the
    // cancelled run finishes.
    f.end_script.take().unwrap().send(()).unwrap();
    f.finishes(Terminal::Cancelled);
    assert!(f.log().contains(&"nested calls closed".to_string()));
    let snapshot = f.runtime.snapshot().unwrap();
    assert!(matches!(
        snapshot.tools[0].state,
        ToolState::Uncertain { .. }
    ));
}

#[test]
fn the_end_of_the_tool_suppresses_a_nested_call_that_did_not_start() {
    // The script makes two calls and ends at once. It sends no close frame.
    // Each call still waits for a decision, so no nested call has a dispatch
    // and the result of the script commits.
    let mut f = start(Plan {
        policy: Policy::Ask,
        wait: false,
        end: End::Abandon,
        ..PLAN
    });
    f.finishes(Terminal::Completed);
    let ended = NestedState::Suppressed(SuppressionCause::ParentEnded);
    let nested = f.nested();
    assert_eq!(nested.len(), 2);
    assert!(nested.iter().all(|record| record.state == ended));
    let log = f.log();
    assert!(!log.iter().any(|line| line.starts_with("run script.")));
    // The end of the script dismisses each question that the host opened.
    let asked = log
        .iter()
        .filter(|line| line.starts_with("ask script."))
        .count();
    let dismissed = log
        .iter()
        .filter(|line| *line == "question dismissed")
        .count();
    assert!(asked >= 1, "{log:?}");
    assert_eq!(dismissed, asked, "{log:?}");
}

#[test]
fn a_close_frame_waits_for_the_receipt_of_a_nested_call_that_runs() {
    // The script does not wait for its calls, but it sends the close frame.
    let mut f = start(Plan {
        wait: false,
        hold: true,
        ..PLAN
    });
    f.waits();
    let log = f.log();
    assert!(log.contains(&"run script.1".to_string()));
    assert!(!log.contains(&"nested calls closed".to_string()));
    f.close_suppressed_the_second_call();
    let snapshot = f.runtime.snapshot().unwrap();
    assert!(matches!(snapshot.tools[0].state, ToolState::Running(_)));
    f.release.take().unwrap().send(()).unwrap();
    f.finishes(Terminal::Completed);
    assert!(f.log().contains(&"nested calls closed".to_string()));
    assert!(matches!(f.nested()[0].state, NestedState::Completed { .. }));
}

#[test]
fn a_list_close_waits_for_each_end_and_gives_the_list_of_the_result_message() {
    // nested.qnt: `CloseListIsResultList`. The old rule is the fault
    // LIST_AT_CLOSE: the list of a close frame has a call with no end.
    // The script does not wait for its calls. The host holds the first one.
    let mut f = start(Plan {
        wait: false,
        hold: true,
        end: End::List,
        ..PLAN
    });
    f.waits();
    // The first call runs, so the script has no list. The close suppressed
    // the second call.
    f.close_suppressed_the_second_call();
    assert!(f.lists().is_empty(), "{:?}", f.log());
    f.release.take().unwrap().send(()).unwrap();
    f.finishes(Terminal::Completed);
    let list = "script.1 Completed { error: false }, script.2 Skipped(ParentEnded)";
    // The second close gives the list again.
    assert_eq!(f.lists(), [list, list]);
    // The result message keeps the same calls, in the same order, with the
    // same ends.
    assert_eq!(f.listed(), list);
    assert!(f.log().contains(&"nested calls closed".to_string()));

    // A call that the policy denied ends with no start. The list has it.
    let mut f = start(Plan {
        policy: Policy::Deny,
        end: End::List,
        ..PLAN
    });
    f.finishes(Terminal::Completed);
    let list = "script.1 Skipped(PolicyDenied), script.2 Skipped(PolicyDenied)";
    assert_eq!(f.lists(), [list, list]);
    assert_eq!(f.listed(), list);
}

#[test]
fn a_list_close_gives_an_unknown_end_for_a_call_with_an_unknown_result() {
    let mut f = start(Plan {
        unknown: true,
        end: End::List,
        ..PLAN
    });
    // The run does not finish: the result of the model's call is unknown.
    f.waits();
    // The kernel refused the second call, so the list has one call.
    assert_eq!(f.lists(), ["script.1 Unknown", "script.1 Unknown"]);
    let snapshot = f.runtime.snapshot().unwrap();
    assert!(matches!(
        snapshot.tools[0].state,
        ToolState::Uncertain { .. }
    ));
}

#[test]
fn a_cancel_of_the_run_during_a_list_close_does_not_lose_the_list() {
    let mut f = start(Plan {
        wait: false,
        hold: true,
        end: End::List,
        ..PLAN
    });
    f.waits();
    // The run is cancelled while the script waits for the list. The runner
    // does not drop a tool that executes, and the answer still waits for
    // the receipt of the call that runs.
    cancel(&f.runtime);
    f.waits();
    assert!(f.lists().is_empty(), "{:?}", f.log());
    f.release.take().unwrap().send(()).unwrap();
    let outputs = f.drive();
    assert_eq!(
        finished(&outputs),
        Some(&Terminal::Cancelled),
        "{outputs:?}"
    );
    let list = "script.1 Completed { error: false }, script.2 Skipped(ParentEnded)";
    assert_eq!(f.lists(), [list, list]);
}

#[test]
fn a_nested_frame_after_the_close_frame_is_refused_and_leaves_no_record() {
    // Without the refusal, the kernel records the late call and gives it a
    // dispatch after the host got the answer to its close frame.
    let mut f = start(Plan {
        end: End::CloseThenCall,
        ..PLAN
    });
    f.finishes(Terminal::Completed);
    let log = f.log();
    assert!(
        log.contains(&"late call: started=false, skipped ParentEnded".to_string()),
        "{log:?}"
    );
    // The two calls of the script body, and no record of the late call.
    assert_eq!(f.nested().len(), 2);
    assert!(!log.iter().any(|line| line == "ask script.3"), "{log:?}");
}

#[test]
fn a_result_of_the_tool_while_a_nested_call_runs_waits_for_the_receipt() {
    let mut f = start(Plan {
        wait: false,
        end: End::Abandon,
        hold: true,
        ..PLAN
    });
    // The host holds the first nested execution. The script ends before the
    // receipt of that execution, and it sends no close frame. Its result is
    // a close: the runner holds the result, and the run does not end.
    let outputs = f.drive();
    assert!(
        !outputs
            .iter()
            .any(|output| matches!(output, Output::Error(_) | Output::Finished(_))),
        "{outputs:?}"
    );
    assert!(f.log().contains(&"run script.1".to_string()));
    let snapshot = f.runtime.snapshot().unwrap();
    assert!(matches!(snapshot.tools[0].state, ToolState::Running(_)));
    assert!(!snapshot.messages.iter().any(|m| m.role == Role::Tool));
    f.close_suppressed_the_second_call();
    f.release.take().unwrap().send(()).unwrap();
    f.finishes(Terminal::Completed);
    // The result that the script gave commits after the receipt.
    assert!(matches!(f.nested()[0].state, NestedState::Completed { .. }));
    assert_eq!(f.result(), json!(""));
    assert!(!f.log().iter().any(|line| line == "run script.2"));
}

#[test]
fn a_held_result_of_the_tool_commits_after_a_cancel_of_the_run() {
    let mut f = start(Plan {
        wait: false,
        end: End::Abandon,
        hold: true,
        ..PLAN
    });
    f.waits();
    // The run is cancelled while the runner holds the result. The nested
    // execution then ends, and the held result commits in the same way as
    // a result that came after a close frame.
    cancel(&f.runtime);
    f.release.take().unwrap().send(()).unwrap();
    let outputs = f.drive();
    assert!(
        !outputs
            .iter()
            .any(|output| matches!(output, Output::Error(_))),
        "{outputs:?}"
    );
    assert_eq!(
        finished(&outputs),
        Some(&Terminal::Cancelled),
        "{outputs:?}"
    );
    let snapshot = f.runtime.snapshot().unwrap();
    assert!(
        matches!(&snapshot.tools[0].state, ToolState::Done(ToolOutcome::Completed { value, .. }) if *value == json!("")),
        "{:?}",
        snapshot.tools[0].state
    );
    assert!(matches!(f.nested()[0].state, NestedState::Completed { .. }));
}

#[test]
fn only_a_tool_execution_can_send_a_nested_frame() {
    let mut f = start(Plan {
        misuse: true,
        ..PLAN
    });
    let outputs = f.drive();
    assert!(
        matches!(outputs.last(), Some(Output::Error(Error::Operation(text))) if text.contains("only a tool execution")),
        "{outputs:?}"
    );
    assert!(f.runtime.snapshot().unwrap().tools.is_empty());
}
