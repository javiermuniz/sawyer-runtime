//! A host changes the tool list of a live run. Each test uses the public
//! controller, the real owned runner, and `ToolLists::change`.
//! `specs/kernel/tool_list.qnt` has the rules.
use super::*;
use futures::channel::oneshot;
use sawyer_runtime::checkpoint::ToolState;

/// The text that the model gets for a call to a withheld tool.
const REASON: &str = "Plan mode is active. The tool is not available.";
const PLAN_TEXT: &str = "plan text";

type Log = Arc<Mutex<Vec<String>>>;

/// A tool that records each start.
struct Named {
    name: &'static str,
    /// The text of this tool in the log of the starts.
    tag: &'static str,
    started: Log,
    /// The tool waits for this before its result.
    hold: Mutex<Option<oneshot::Receiver<()>>>,
}
impl Tool for Named {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.into(),
            label: self.name.into(),
            description: "fixture".into(),
            parameters: json!({"type":"object"}),
        }
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        self.started.lock().unwrap().push(self.tag.into());
        let hold = self.hold.lock().unwrap().take();
        Box::pin(stream::once(async move {
            if let Some(hold) = hold {
                let _ = hold.await;
            }
            ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text("done"),
                error: false,
            })
        }))
    }
}
fn tagged(
    name: &'static str,
    tag: &'static str,
    started: &Log,
) -> (Arc<dyn Tool>, ToolExecutionMode) {
    (
        Arc::new(Named {
            name,
            tag,
            started: started.clone(),
            hold: Mutex::new(None),
        }),
        ToolExecutionMode::Parallel,
    )
}
fn tool(name: &'static str, started: &Log) -> (Arc<dyn Tool>, ToolExecutionMode) {
    tagged(name, name, started)
}

/// A tool that makes one nested call for each name in its `calls` argument,
/// one at a time. It records the end of each call.
struct Script {
    outcomes: Log,
}
impl Tool for Script {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "script".into(),
            label: "script".into(),
            description: "fixture".into(),
            parameters: json!({"type":"object","properties":{"calls":{"type":"array"}},"required":["calls"]}),
        }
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
            let names = input.arguments["calls"].as_array().cloned().unwrap_or_default();
            for name in names {
                let name = name.as_str().unwrap_or_default().to_owned();
                let line = match calls.begin(name.clone(), json!({})).outcome().await {
                    NestedOutcome::Completed { error, .. } => format!("{name}: error={error}"),
                    NestedOutcome::NotRun { code, text } => {
                        format!("{name}: not_run {code}: {text}")
                    }
                    NestedOutcome::Skipped { code, text } => format!("{name}: {code}: {text}"),
                    NestedOutcome::Unknown { reason } => format!("{name}: unknown: {reason}"),
                };
                self.outcomes.lock().unwrap().push(line);
            }
            yield ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text("script done"),
                error: false,
            });
        })
    }
}

/// One question to the policy: the tool, the policy revision, and whether a
/// running tool made the call.
type Asked = Arc<Mutex<Vec<(String, String, bool)>>>;

/// The policy of the host. It allows each call. It holds its first answer
/// for the tool `hold` until the test sends the release.
struct Gate {
    hold: &'static str,
    wait: Mutex<Option<oneshot::Receiver<()>>>,
    asked: Asked,
}
impl Authorizer for Gate {
    fn decide<'a>(
        &'a self,
        request: AuthorizationRequest<'a>,
    ) -> BoxFuture<'a, AuthorizationDecision> {
        let identity = request.identity;
        self.asked.lock().unwrap().push((
            identity.call.name.clone(),
            identity.policy_revision.clone(),
            identity.is_nested(),
        ));
        let wait = if identity.call.name == self.hold {
            self.wait.lock().unwrap().take()
        } else {
            None
        };
        async move {
            if let Some(wait) = wait {
                let _ = wait.await;
            }
            AuthorizationDecision::Allow {
                effect: EffectClass::NonIdempotent,
                parallel: true,
                host: json!("bound"),
            }
        }
        .boxed()
    }
}
fn gate(hold: &'static str) -> (Arc<Gate>, oneshot::Sender<()>, Asked) {
    let (release, wait) = oneshot::channel();
    let asked = Asked::default();
    (
        Arc::new(Gate {
            hold,
            wait: Mutex::new(Some(wait)),
            asked: asked.clone(),
        }),
        release,
        asked,
    )
}
fn asked(asked: &Asked) -> Vec<(String, String, bool)> {
    asked.lock().unwrap().clone()
}
fn question(name: &str, revision: &str, nested: bool) -> (String, String, bool) {
    (name.into(), revision.into(), nested)
}

/// A model answer with one call.
fn call(id: &str, name: &str, arguments: Value) -> AssistantMessage {
    let mut message = answer(true, StopReason::ToolUse);
    let AssistantContent::ToolCall(call) = &mut message.content[0] else {
        unreachable!()
    };
    call.id = id.into();
    call.name = name.into();
    call.arguments = arguments;
    message
}

fn build(started: &Log) -> Vec<(Arc<dyn Tool>, ToolExecutionMode)> {
    vec![tool("read", started), tool("write", started)]
}
/// The list of plan mode: no `write`, with a text for the model.
fn plan(tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>) -> ToolList {
    ToolList {
        label: Some("plan".into()),
        tools: tools.into_iter().map(Into::into).collect(),
        system: Some(Arc::from(PLAN_TEXT)),
        withheld: vec![Withheld {
            name: "write".into(),
            reason: REASON.into(),
        }],
    }
}

/// The tools and the system text of one model request.
fn offered(provider: &Provider, request: usize) -> (Vec<String>, Option<String>) {
    let requests = provider.requests.lock().unwrap();
    let context = &requests[request].1;
    (
        context
            .tools
            .iter()
            .flatten()
            .map(|tool| tool.name.clone())
            .collect(),
        context.system_prompt.as_deref().map(str::to_owned),
    )
}
fn full() -> (Vec<String>, Option<String>) {
    (
        vec!["read".into(), "write".into()],
        Some(with_guidance("system")),
    )
}
fn restricted() -> (Vec<String>, Option<String>) {
    (
        vec!["read".into()],
        Some(with_guidance(&format!("system\n\n{PLAN_TEXT}"))),
    )
}
/// The withheld calls that the events show.
fn withheld(events: &[AgentEvent]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::ToolExecutionSkipped {
                tool_name,
                cause: SkipCauseCode::ToolWithheld,
                reason,
                is_error: true,
                ..
            } if reason == REASON => Some(tool_name.as_str()),
            _ => None,
        })
        .collect()
}
fn skipped(events: &[AgentEvent]) -> usize {
    events
        .iter()
        .filter(|event| matches!(event, AgentEvent::ToolExecutionSkipped { .. }))
        .count()
}
fn commit(rt: &Runtime, lists: &ToolLists) {
    rt.transaction(|cp| cp.change_policy_revision(lists.revision().to_string()))
        .unwrap();
}
fn label(rt: &Runtime) -> Option<String> {
    tool_list_label(&rt.snapshot_shared().unwrap()).map(str::to_owned)
}

#[test]
fn plan_mode_during_a_run_refuses_the_next_write() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "write", json!({})),
        answer(false, StopReason::Stop),
    ]);
    let started = Log::default();
    let lists = ToolLists::new("initial", ToolList::unlabeled(build(&started))).unwrap();
    let (policy, release, questions) = gate("write");
    s.config.tools.lists = lists.clone();
    s.config.authorization.authorizer = policy;
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    assert_eq!(
        rt.snapshot_shared().unwrap().tools[0].state,
        ToolState::Authorizing
    );
    // The user starts plan mode while the policy has the call.
    lists
        .change(&rt, plan(vec![tool("read", &started)]))
        .unwrap();
    release.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
    // The answer of the policy for the first list does not start the tool.
    assert!(started.lock().unwrap().is_empty());
    assert_eq!(withheld(&events), ["write"]);
    assert_eq!(skipped(&events), 1);
    // The new list has no such tool, so the policy gets no second question.
    assert_eq!(asked(&questions), [question("write", "initial", false)]);
    assert_eq!(offered(&s.provider, 0), full());
    assert_eq!(offered(&s.provider, 1), restricted());
    assert_eq!(label(&rt).as_deref(), Some("plan"));
}

#[test]
fn build_mode_during_a_plan_run_gives_the_full_tools() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "read", json!({})),
        call("second", "write", json!({})),
        answer(false, StopReason::Stop),
    ]);
    let started = Log::default();
    let lists = ToolLists::new("initial", plan(vec![tool("read", &started)])).unwrap();
    assert_eq!(&*lists.revision(), "initial#tools:plan:0");
    commit(&rt, &lists);
    let (policy, release, questions) = gate("read");
    s.config.tools.lists = lists.clone();
    s.config.authorization.authorizer = policy;
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    assert_eq!(
        rt.snapshot_shared().unwrap().tools[0].state,
        ToolState::Authorizing
    );
    // The user starts build mode while the policy has the call.
    lists
        .change(&rt, ToolList::labeled("build", build(&started)))
        .unwrap();
    release.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
    assert_eq!(*started.lock().unwrap(), ["read", "write"]);
    assert_eq!(skipped(&events), 0);
    // The first answer was for the list of plan mode. The call is asked
    // again with the list of build mode.
    assert_eq!(
        asked(&questions),
        [
            question("read", "initial#tools:plan:0", false),
            question("read", "initial#tools:build:1", false),
            question("write", "initial#tools:build:1", false),
        ]
    );
    assert_eq!(offered(&s.provider, 0), restricted());
    assert_eq!(offered(&s.provider, 1), full());
    assert_eq!(offered(&s.provider, 2), full());
    assert_eq!(label(&rt).as_deref(), Some("build"));
}

#[test]
fn plan_mode_and_then_build_mode_in_one_wait_ask_again_with_the_last_list() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "write", json!({})),
        answer(false, StopReason::Stop),
    ]);
    let started = Log::default();
    let lists = ToolLists::new("initial", ToolList::unlabeled(build(&started))).unwrap();
    let (policy, release, questions) = gate("write");
    s.config.tools.lists = lists.clone();
    s.config.authorization.authorizer = policy;
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    lists
        .change(&rt, plan(vec![tool("read", &started)]))
        .unwrap();
    lists
        .change(&rt, ToolList::labeled("build", build(&started)))
        .unwrap();
    release.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    // The tool starts one time, with the answer for the last list.
    assert_eq!(*started.lock().unwrap(), ["write"]);
    assert_eq!(skipped(&events), 0);
    assert_eq!(
        asked(&questions),
        [
            question("write", "initial", false),
            question("write", "initial#tools:build:2", false),
        ]
    );
    assert_eq!(offered(&s.provider, 0), full());
    assert_eq!(offered(&s.provider, 1), full());
}

#[test]
fn a_call_that_did_not_start_gets_the_tool_of_the_new_list() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "bash", json!({})),
        answer(false, StopReason::Stop),
    ]);
    let started = Log::default();
    let lists = ToolLists::new(
        "initial",
        ToolList::unlabeled(vec![tagged("bash", "bash of build mode", &started)]),
    )
    .unwrap();
    let (policy, release, questions) = gate("bash");
    s.config.tools.lists = lists.clone();
    s.config.authorization.authorizer = policy;
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    // The two lists have a tool with the name `bash`. They are two tools.
    lists
        .change(
            &rt,
            plan(vec![tagged("bash", "bash of plan mode", &started)]),
        )
        .unwrap();
    release.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert_eq!(*started.lock().unwrap(), ["bash of plan mode"]);
    assert_eq!(
        asked(&questions),
        [
            question("bash", "initial", false),
            question("bash", "initial#tools:plan:1", false),
        ]
    );
}

#[test]
fn a_call_that_started_ends_with_the_tool_that_checked_it() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "write", json!({})),
        answer(false, StopReason::Stop),
    ]);
    let started = Log::default();
    let (end, hold) = oneshot::channel();
    let lists = ToolLists::new(
        "initial",
        ToolList::unlabeled(vec![
            tool("read", &started),
            (
                Arc::new(Named {
                    name: "write",
                    tag: "write",
                    started: started.clone(),
                    hold: Mutex::new(Some(hold)),
                }),
                ToolExecutionMode::Parallel,
            ),
        ]),
    )
    .unwrap();
    let (policy, _release, _) = gate("none");
    s.config.tools.lists = lists.clone();
    s.config.authorization.authorizer = policy;
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    assert_eq!(*started.lock().unwrap(), ["write"]);
    assert!(matches!(
        rt.snapshot_shared().unwrap().tools[0].state,
        ToolState::Running(_)
    ));
    // Plan mode starts while the tool runs. The call has its dispatch
    // reservation, so it runs to its end.
    lists
        .change(&rt, plan(vec![tool("read", &started)]))
        .unwrap();
    end.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert_eq!(*started.lock().unwrap(), ["write"]);
    assert_eq!(skipped(&events), 0);
    assert!(events.iter().any(|event| matches!(
        event,
        AgentEvent::ToolExecutionEnd { tool_name, is_error: false, .. } if tool_name == "write"
    )));
    // The next model request has the list of plan mode.
    assert_eq!(offered(&s.provider, 0), full());
    assert_eq!(offered(&s.provider, 1), restricted());
}

/// A controller with skills has a tool with the name `open_skill`. A list
/// that has a tool with that name, or that withholds that name, is refused
/// before the commit. The live run continues with its list.
#[test]
fn a_list_with_the_name_of_the_skill_tool_is_refused_in_a_live_run() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "write", json!({})),
        answer(false, StopReason::Stop),
    ]);
    let started = Log::default();
    let lists = ToolLists::new("initial", ToolList::unlabeled(build(&started))).unwrap();
    let (policy, release, _) = gate("write");
    s.config.tools.lists = lists.clone();
    s.config.authorization.authorizer = policy;
    // The skills give no tool. The name is reserved also then.
    super::skills::enable(&mut s, super::skills::source(&[]).1, 1000);
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    let stored = || serde_json::to_string(&*rt.snapshot_shared().unwrap()).unwrap();
    let before = stored();
    let mut withholds = plan(vec![tool("read", &started)]);
    withholds.withheld.push(Withheld {
        name: "open_skill".into(),
        reason: REASON.into(),
    });
    let has = ToolList::labeled("clash", vec![tool("open_skill", &started)]);
    for refused in [has, withholds] {
        assert!(matches!(
            lists.change(&rt, refused),
            Err(ToolListError::Reserved(name)) if name == "open_skill"
        ));
    }
    // No commit: the stored session and the list of the host did not change.
    assert_eq!(stored(), before);
    assert_eq!(&*lists.revision(), "initial");
    release.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
    // The run continues with the first list: the tool runs, and the next
    // model request has the same tools.
    assert_eq!(*started.lock().unwrap(), ["write"]);
    assert_eq!(skipped(&events), 0);
    assert_eq!(offered(&s.provider, 1), full());
    assert_eq!(label(&rt), None);
}

/// The script calls `write`, `read`, and `write`. Plan mode starts while
/// the policy has the first nested call.
fn script_run(script_in_plan: bool) {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "script", json!({"calls":["write","read","write"]})),
        answer(false, StopReason::Stop),
    ]);
    let started = Log::default();
    let outcomes = Log::default();
    let script = || -> (Arc<dyn Tool>, ToolExecutionMode) {
        (
            Arc::new(Script {
                outcomes: outcomes.clone(),
            }),
            ToolExecutionMode::Parallel,
        )
    };
    let mut first = build(&started);
    first.push(script());
    let lists = ToolLists::new("initial", ToolList::unlabeled(first)).unwrap();
    let (policy, release, questions) = gate("write");
    s.config.tools.lists = lists.clone();
    s.config.authorization.authorizer = policy;
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    assert_eq!(
        asked(&questions),
        [
            question("script", "initial", false),
            question("write", "initial", true),
        ]
    );
    let mut next = vec![tool("read", &started)];
    if script_in_plan {
        next.push(script());
    }
    lists.change(&rt, plan(next)).unwrap();
    release.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
    // The same refusal as for a call of the model. The script continues,
    // also when the new list does not have the tool of the script.
    let refused = format!("write: tool_withheld: {REASON}");
    assert_eq!(
        *outcomes.lock().unwrap(),
        [refused.as_str(), "read: error=false", refused.as_str()]
    );
    assert_eq!(*started.lock().unwrap(), ["read"]);
    assert_eq!(
        asked(&questions)[2..],
        [question("read", "initial#tools:plan:1", true)]
    );
    assert!(events.iter().any(|event| matches!(
        event,
        AgentEvent::ToolExecutionEnd { tool_name, is_error: false, .. } if tool_name == "script"
    )));
}

#[test]
fn plan_mode_during_a_script_refuses_each_nested_write() {
    script_run(true);
    script_run(false);
}

#[test]
fn a_change_with_no_run_and_a_restart_keep_the_list_of_the_session() {
    let rt = runtime(Limits::default());
    let started = Log::default();
    let lists = ToolLists::new("initial", ToolList::unlabeled(build(&started))).unwrap();
    // No run is live.
    lists
        .change(&rt, plan(vec![tool("read", &started)]))
        .unwrap();
    assert_eq!(label(&rt).as_deref(), Some("plan"));
    admit(&rt, "input");
    let mut s = setup(vec![
        call("first", "write", json!({})),
        answer(false, StopReason::Stop),
    ]);
    s.config.tools.lists = lists;
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert_eq!(withheld(&events), ["write"]);
    assert_eq!(offered(&s.provider, 0), restricted());
    assert_eq!(offered(&s.provider, 1), restricted());

    // A new process. The host reads the label, and it gives the same list.
    let stored = rt.snapshot_shared().unwrap();
    let revision = stored.policy_revision.clone();
    let same = ToolLists::resume("initial", plan(vec![tool("read", &started)]), &stored).unwrap();
    drop(stored);
    assert_eq!(&*same.revision(), revision);
    admit(&rt, "second");
    let mut s = setup(vec![answer(false, StopReason::Stop)]);
    s.config.tools.lists = same;
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert_eq!(offered(&s.provider, 0), restricted());
    assert_eq!(rt.snapshot_shared().unwrap().policy_revision, revision);

    // A new process with a different list. The revision of that list is
    // not in the session, so a run does not start before the host commits it.
    let stored = rt.snapshot_shared().unwrap();
    let other = ToolLists::resume(
        "initial",
        ToolList::labeled("build", build(&started)),
        &stored,
    )
    .unwrap();
    drop(stored);
    assert_eq!(&*other.revision(), "initial#tools:build:2");
    admit(&rt, "third");
    let mut s = setup(vec![]);
    s.config.tools.lists = other.clone();
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert_eq!(
        errors(&events),
        ["controller policy revision does not match the session"]
    );
    assert!(s.provider.requests.lock().unwrap().is_empty());
    commit(&rt, &other);
    let mut s = setup(vec![answer(false, StopReason::Stop)]);
    s.config.tools.lists = other;
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert_eq!(offered(&s.provider, 0), full());
    assert!(started.lock().unwrap().is_empty());
}

/// A session of this release that a build of v0.2.1 opens. The two releases
/// have the checkpoint version 19. This release adds two parts to the stored
/// form: the label of a tool list in the policy revision, and the skip cause
/// `tool_withheld`. `tests/compat/check-v0.2.1-reader.sh` gives the two
/// checkpoints of this test to the reader of tag v0.2.1. That reader reads
/// the checkpoint with a label. It refuses the checkpoint with a withheld
/// call, and it refuses the result message of that call.
#[test]
fn a_run_with_no_withheld_call_has_the_stored_form_of_v0_2_1() {
    // The number of the withheld calls in the messages of one run.
    let stored = |name: &str, called: &str| {
        let rt = runtime(Limits::default());
        let started = Log::default();
        let lists = ToolLists::new("initial", plan(vec![tool("read", &started)])).unwrap();
        commit(&rt, &lists);
        admit(&rt, "input");
        let mut s = setup(vec![
            call("first", called, json!({})),
            answer(false, StopReason::Stop),
        ]);
        s.config.tools.lists = lists;
        let events = collect(Controller::new(s.config).unwrap(), &rt);
        assert!(errors(&events).is_empty(), "{:?}", errors(&events));
        let cp = rt.snapshot_shared().unwrap();
        assert_eq!(cp.policy_revision, "initial#tools:plan:0");
        sawyer_runtime_host::codec::validate_checkpoint(None, &cp).unwrap();
        if let Some(directory) = std::env::var_os("V030_SESSIONS") {
            let directory = std::path::Path::new(&directory);
            std::fs::write(directory.join(name), serde_json::to_vec(&*cp).unwrap()).unwrap();
            // The messages stay in a session after the event of the refusal
            // leaves it. The old reader gets them without the checkpoint.
            let messages: Vec<_> = cp.messages.iter().collect();
            std::fs::write(
                directory.join(format!("messages-{name}")),
                serde_json::to_vec(&messages).unwrap(),
            )
            .unwrap();
        }
        let withheld = json!("tool_withheld");
        cp.messages
            .iter()
            .filter(|message| message.metadata.get(SUPPRESSION_METADATA) == Some(&withheld))
            .count()
    };
    assert_eq!(stored("labeled.json", "read"), 0);
    assert_eq!(stored("withheld.json", "write"), 1);
}
