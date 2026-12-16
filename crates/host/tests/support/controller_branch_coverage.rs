//! Missing composed-Host paths identified by the Review365 source audit.
use super::*;
use sawyer_runtime::checkpoint::ToolState;
use sawyer_runtime::store::Store;
use sawyer_runtime_messages::Message;
use std::sync::atomic::{AtomicUsize, Ordering};

fn errors(events: &[AgentEvent]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::RunError { error } => Some(error.as_str()),
            _ => None,
        })
        .collect()
}
fn poll_wait(run: &mut sawyer_runtime_host::AgentEventStream) -> Vec<AgentEvent> {
    let mut events = Vec::new();
    while let Some(event) = run.next().now_or_never() {
        match event {
            Some(event) => events.push(event),
            None => break,
        }
    }
    events
}
fn control(rt: &Runtime, id: &str, kind: ControlKind) {
    rt.admit(AdmittedControl {
        id: Id(id.into()),
        lane: Id("entry".into()),
        scope: "scope".into(),
        principal: "fixture".into(),
        kind,
    })
    .unwrap();
}

struct WaitingPolicy;
impl Authorizer for WaitingPolicy {
    fn decide<'a>(&'a self, _: AuthorizationRequest<'a>) -> BoxFuture<'a, AuthorizationDecision> {
        futures::future::ready(AuthorizationDecision::Waiting).boxed()
    }
}

#[test]
fn waiting_approval_then_cancel_has_no_execution_and_one_end() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![answer(true, StopReason::ToolUse)]);
    s.config.authorization.authorizer = Arc::new(WaitingPolicy);
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    let cp = rt.snapshot_shared().unwrap();
    assert_eq!(cp.tools[0].state, ToolState::WaitingApproval);
    assert!(cp.owner_active);
    control(&rt, "cancel", ControlKind::Cancel);
    events.extend(block_on(run.by_ref().collect::<Vec<_>>()));
    drop(run);
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert!(s.calls.lock().unwrap().is_empty());
    assert_eq!(
        rt.snapshot_shared().unwrap().phase,
        Phase::Terminal(Terminal::Cancelled)
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::AgentEnd { .. }))
            .count(),
        1
    );
}

#[test]
fn cancel_before_first_poll_sends_no_model_or_tool_request() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let s = setup(vec![]);
    let run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    control(&rt, "cancel", ControlKind::Cancel);
    let events = block_on(run.collect::<Vec<_>>());
    assert!(errors(&events).is_empty());
    assert!(s.provider.requests.lock().unwrap().is_empty());
    assert!(s.calls.lock().unwrap().is_empty());
    assert!(!rt.snapshot_shared().unwrap().owner_active);
}

struct ResultTool {
    uncertain: bool,
}
impl Tool for ResultTool {
    fn definition(&self) -> ToolDefinition {
        Echo(Arc::new(Mutex::new(vec![]))).definition()
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        let result = if self.uncertain {
            ToolCompletion::Uncertain {
                reason: "fixture lost result".into(),
            }
        } else {
            ToolCompletion::Known {
                output: ToolOutput::text("done").terminating(),
                error: false,
            }
        };
        Box::pin(stream::iter([ToolEvent::Complete(result)]))
    }
}

#[test]
fn terminating_tool_finishes_without_another_model_request() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![answer(true, StopReason::ToolUse)]);
    s.config.tools.tools = vec![(
        Arc::new(ResultTool { uncertain: false }),
        ToolExecutionMode::Parallel,
    )];
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(errors(&events).is_empty());
    assert_eq!(s.provider.requests.lock().unwrap().len(), 1);
    assert_eq!(
        rt.snapshot_shared().unwrap().phase,
        Phase::Terminal(Terminal::Completed)
    );
}

#[test]
fn uncertain_tool_cancel_keeps_unknown_and_has_no_fabricated_final() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![answer(true, StopReason::ToolUse)]);
    s.config.tools.tools = vec![(
        Arc::new(ResultTool { uncertain: true }),
        ToolExecutionMode::Parallel,
    )];
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    assert!(events
        .iter()
        .any(|e| matches!(e, AgentEvent::ToolRecoveryRequired { .. })));
    control(&rt, "cancel", ControlKind::Cancel);
    events.extend(block_on(run.by_ref().collect::<Vec<_>>()));
    drop(run);
    assert!(errors(&events).is_empty());
    assert!(!events
        .iter()
        .any(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. })));
    assert!(!events.iter().any(|e| matches!(
        e,
        AgentEvent::MessageEnd {
            message: Message::ToolResult(_)
        }
    )));
    let cp = rt.snapshot_shared().unwrap();
    assert_eq!(cp.phase, Phase::Terminal(Terminal::Cancelled));
    assert!(matches!(cp.tools[0].state, ToolState::Uncertain { .. }));
    assert!(!cp.owner_active);
}

#[test]
fn unresolved_tools_without_new_input_reports_recovery_without_invocation() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![answer(true, StopReason::ToolUse)]);
    s.config.tools.tools = vec![(
        Arc::new(ResultTool { uncertain: true }),
        ToolExecutionMode::Parallel,
    )];
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let first = poll_wait(&mut run);
    assert!(first
        .iter()
        .any(|e| matches!(e, AgentEvent::ToolRecoveryRequired { .. })));
    control(&rt, "cancel", ControlKind::Cancel);
    block_on(run.by_ref().collect::<Vec<_>>());
    drop(run);
    assert_eq!(
        rt.snapshot_shared().unwrap().successor_blocker(),
        Some(SuccessorBlock::UnresolvedTools)
    );
    let s = setup(vec![]);
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(
        matches!(events.as_slice(), [AgentEvent::ToolRecoveryRequired {
        tool_call_id, tool_name, reason
    }] if tool_call_id == "call" && tool_name == "echo" && reason == "fixture lost result")
    );
    assert!(s.provider.requests.lock().unwrap().is_empty());
    assert!(s.calls.lock().unwrap().is_empty());
    assert!(s.policy.lock().unwrap().is_empty());
    let cp = rt.snapshot_shared().unwrap();
    assert!(!cp.owner_active);
    assert!(matches!(cp.tools[0].state, ToolState::Uncertain { .. }));
    let again = setup(vec![]);
    let repeated = collect(Controller::new(again.config).unwrap(), &rt);
    assert_eq!(
        serde_json::to_value(&repeated).unwrap(),
        serde_json::to_value(&events).unwrap()
    );
    assert!(again.provider.requests.lock().unwrap().is_empty());
    assert!(again.calls.lock().unwrap().is_empty());
    assert!(again.policy.lock().unwrap().is_empty());
    let after = rt.snapshot_shared().unwrap();
    // Claim/release adds owner audit metadata. Execution and pending data do
    // not change, and no successor is started by either observation.
    assert!(!after.owner_active);
    assert_eq!(after.run, cp.run);
    assert_eq!(after.rounds, cp.rounds);
    assert_eq!(after.phase, cp.phase);
    assert_eq!(after.tools, cp.tools);
    assert_eq!(after.messages, cp.messages);
    assert_eq!(after.controls, cp.controls);
    assert_eq!(after.context, cp.context);
    assert_eq!(
        after.successor_blocker(),
        Some(SuccessorBlock::UnresolvedTools)
    );
}

#[test]
fn transferred_control_is_skipped_without_presenting_held_input() {
    fn cancelled(pending: bool) -> (Vec<AgentEvent>, Arc<Checkpoint>) {
        let rt = runtime(Limits::default());
        admit(&rt, "input");
        let mut s = setup(vec![answer(true, StopReason::ToolUse)]);
        s.config.tools.tools = vec![(
            Arc::new(ResultTool { uncertain: true }),
            ToolExecutionMode::Parallel,
        )];
        let mut run = Controller::new(s.config)
            .unwrap()
            .run_owned(rt.claim().unwrap());
        let mut events = poll_wait(&mut run);
        if pending {
            control(
                &rt,
                "held",
                ControlKind::FollowUp(
                    sawyer_runtime_host::codec::encode(
                        Id("held-message".into()),
                        &Message::User(sawyer_runtime_messages::UserMessage {
                            content: sawyer_runtime_messages::UserContent::Text("held body".into()),
                            timestamp: 123,
                        }),
                    )
                    .unwrap(),
                ),
            );
        }
        control(&rt, "cancel", ControlKind::Cancel);
        events.extend(block_on(run.by_ref().collect::<Vec<_>>()));
        drop(run);
        (events, rt.snapshot_shared().unwrap())
    }
    let (baseline, _) = cancelled(false);
    let (events, cp) = cancelled(true);
    assert!(cp
        .events
        .iter()
        .any(|e| matches!(&e.kind, EventKind::Transferred { id, .. } if id.0 == "held")));
    assert!(cp
        .controls
        .iter()
        .any(|c| c.id.0 == "held" && !c.closed && !c.applied && c.run == cp.run + 1));
    assert!(errors(&events).is_empty());
    assert_eq!(
        serde_json::to_value(events).unwrap(),
        serde_json::to_value(baseline).unwrap()
    );
}

#[test]
fn suppressed_length_keeps_truncated_event_and_executes_nothing() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        answer(true, StopReason::Length),
        answer(false, StopReason::Stop),
    ]);
    s.config.model.truncated_calls = TruncatedCalls::Suppress;
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(errors(&events).is_empty());
    assert!(s.calls.lock().unwrap().is_empty());
    assert!(s.policy.lock().unwrap().is_empty());
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::Truncated { .. }))
            .count(),
        1
    );
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::ToolExecutionSkipped {
            cause: sawyer_runtime::protocol::SkipCauseCode::Truncated,
            is_error: true,
            ..
        }
    )));
}

#[test]
fn tool_budget_reached_mid_round_suppresses_only_remaining_call() {
    let rt = runtime(Limits {
        tools: 1,
        parallel: 1,
        ..Default::default()
    });
    admit(&rt, "input");
    let mut message = answer(true, StopReason::ToolUse);
    let mut second = message.content[0].clone();
    if let AssistantContent::ToolCall(call) = &mut second {
        call.id = "second".into();
    }
    message.content.push(second);
    let s = setup(vec![message]);
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(errors(&events).is_empty());
    assert_eq!(s.calls.lock().unwrap().len(), 1);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(
                e,
                AgentEvent::ToolExecutionEnd {
                    is_error: false,
                    ..
                }
            ))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolExecutionSkipped { cause: sawyer_runtime::protocol::SkipCauseCode::Budget, tool_call_id, is_error: true, .. } if tool_call_id == "second"))
            .count(),
        1
    );
    assert_eq!(
        rt.snapshot_shared().unwrap().budget_reason,
        Some(BudgetReason::ToolDispatches)
    );
}

#[test]
fn retry_delay_blocks_second_request_until_the_real_future_is_released() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        answer(false, StopReason::Error),
        answer(false, StopReason::Stop),
    ]);
    let (tx, rx) = futures::channel::oneshot::channel::<()>();
    let receiver = Arc::new(Mutex::new(Some(rx)));
    let waits = Arc::new(Mutex::new(Vec::new()));
    let seen = waits.clone();
    s.config.delay = Arc::new(move |ms| {
        seen.lock().unwrap().push(ms);
        let rx = receiver.lock().unwrap().take().unwrap();
        async move {
            rx.await.unwrap();
        }
        .boxed()
    });
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    assert!(events.iter().any(|e| matches!(e, AgentEvent::Retry { .. })));
    assert_eq!(s.provider.requests.lock().unwrap().len(), 1);
    assert_eq!(waits.lock().unwrap().len(), 1);
    assert!(waits.lock().unwrap()[0] > 0);
    tx.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(errors(&events).is_empty());
    assert_eq!(s.provider.requests.lock().unwrap().len(), 2);
}

#[derive(Default)]
struct Writes {
    attempts: AtomicUsize,
    fail_at: AtomicUsize,
    committed: Mutex<Vec<Checkpoint>>,
}
struct FailingStore(Arc<Writes>);
impl Store for FailingStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        let n = self.0.attempts.fetch_add(1, Ordering::SeqCst) + 1;
        if n == self.0.fail_at.load(Ordering::SeqCst) {
            return Err(Error::Storage("injected run commit failure".into()));
        }
        cp.validate()?;
        self.0.committed.lock().unwrap().push(cp.clone());
        Ok(())
    }
}

fn run_commit_case(case: &str, fail_at: usize) -> (Arc<Writes>, Vec<AgentEvent>, bool, usize) {
    let writes = Arc::new(Writes::default());
    let context = matches!(case, "context" | "overflow");
    let mut cp = if case == "successor" {
        Checkpoint::new_closed(
            Id("entry".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        )
    } else {
        Checkpoint::new(
            Id("entry".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        )
    };
    if context {
        let mut past = answer(false, StopReason::Stop);
        past.usage.input = if case == "context" { 5000 } else { 100 };
        let history: Vec<_> = [
            Message::User(sawyer_runtime_messages::UserMessage {
                content: sawyer_runtime_messages::UserContent::Text("older history ".repeat(300)),
                timestamp: 123,
            }),
            Message::Assistant(past),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, m)| sawyer_runtime_host::codec::encode(Id(format!("history:{i}")), &m).unwrap())
        .collect();
        cp = Checkpoint::new(
            Id("entry".into()),
            "scope".into(),
            history,
            Limits::default(),
        );
        cp.configure_context(vec![], 1).unwrap();
    }
    let rt = Runtime::open(cp, Box::new(FailingStore(writes.clone()))).unwrap();
    admit(&rt, "input");
    let owner = rt.claim().unwrap();
    let before = writes.attempts.load(Ordering::SeqCst);
    writes.fail_at.store(fail_at, Ordering::SeqCst);
    let mut replies = Vec::new();
    if matches!(case, "retry" | "overflow") {
        replies.push(answer(false, StopReason::Error));
    }
    if context {
        let mut summary = answer(false, StopReason::Stop);
        summary.content = vec![AssistantContent::Text(
            sawyer_runtime_messages::TextContent {
                text: "short history".into(),
                text_signature: None,
            },
        )];
        replies.push(summary);
    }
    replies.extend([
        answer(true, StopReason::ToolUse),
        answer(false, StopReason::Stop),
    ]);
    let mut s = setup(replies);
    if context {
        s.config.context.settings = Some(sawyer_runtime_host::compaction::CompactionSettings {
            enabled: true,
            threshold_percent: 99,
            reserve_tokens: 100,
            keep_recent_tokens: 1,
        });
    }
    if case == "overflow" {
        s.config.model.classify_failure = |_| FailureKind {
            transient: false,
            overflow: true,
        };
    }
    let events = block_on(
        Controller::new(s.config)
            .unwrap()
            .run_owned(owner)
            .collect::<Vec<_>>(),
    );
    (writes, events, rt.fenced(), before)
}

#[test]
fn every_commit_in_normal_retry_context_overflow_and_successor_runs_fences_without_uncommitted_tool_final(
) {
    for case in ["normal", "retry", "context", "overflow", "successor"] {
        let (baseline, events, fenced, before) = run_commit_case(case, 0);
        assert!(!fenced);
        assert!(errors(&events).is_empty());
        let count = baseline.attempts.load(Ordering::SeqCst);
        let checkpoints = baseline.committed.lock().unwrap();
        assert_eq!(checkpoints.len(), count);
        assert!(checkpoints.iter().any(|cp| cp
            .events
            .iter()
            .any(|event| matches!(event.kind, EventKind::AuthorizationAnswered { .. }))));
        if matches!(case, "retry" | "overflow") {
            assert!(checkpoints.iter().any(|cp| cp
                .events
                .iter()
                .any(|event| matches!(event.kind, EventKind::StreamResolved { .. }))));
        }
        drop(checkpoints);
        for fail in before + 1..=count {
            let (writes, events, fenced, _) = run_commit_case(case, fail);
            assert!(fenced, "case={case} failed commit {fail}");
            assert_eq!(
                writes.attempts.load(Ordering::SeqCst),
                fail,
                "a fenced handle attempted another write"
            );
            let checkpoints = writes.committed.lock().unwrap();
            assert_eq!(checkpoints.len(), fail - 1);
            let durable = checkpoints.last().unwrap();
            let known = durable
                .tools
                .iter()
                .any(|tool| matches!(tool.state, ToolState::Done(_)))
                || durable
                    .messages
                    .iter()
                    .any(|message| message.role == Role::Tool);
            if !known {
                assert!(
                    !events.iter().any(|event| matches!(
                        event,
                        AgentEvent::ToolExecutionEnd { .. }
                            | AgentEvent::MessageEnd {
                                message: Message::ToolResult(_)
                            }
                    )),
                    "uncommitted tool result leaked: case={case}, write={fail}"
                );
            }
            // Release follows Finished and cannot retract the committed final
            // events. Other write failures must surface as a run error.
            if fail != count {
                assert!(!errors(&events).is_empty(), "case={case}, write={fail}");
            }
            assert!(
                events
                    .iter()
                    .filter(|event| matches!(event, AgentEvent::AgentEnd { .. }))
                    .count()
                    <= 1
            );
        }
    }
}

#[test]
fn ordinary_preparation_failure_continues_but_overflow_failure_and_limit_stop() {
    for case in [
        "ordinary-failure",
        "overflow-disabled",
        "overflow-off",
        "overflow-limit",
    ] {
        let mut past = answer(false, StopReason::Stop);
        past.usage.input = if case == "ordinary-failure" {
            5000
        } else {
            100
        };
        let history: Vec<_> = [
            Message::User(sawyer_runtime_messages::UserMessage {
                content: sawyer_runtime_messages::UserContent::Text("old history ".repeat(300)),
                timestamp: 123,
            }),
            Message::Assistant(past),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, m)| sawyer_runtime_host::codec::encode(Id(format!("old:{i}")), &m).unwrap())
        .collect();
        let mut cp = Checkpoint::new(
            Id("entry".into()),
            "scope".into(),
            history,
            Limits::default(),
        );
        cp.configure_context(vec![], u32::from(case != "overflow-off"))
            .unwrap();
        let rt = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        admit(&rt, "input");
        let mut failed = answer(false, StopReason::Error);
        failed.error_message = Some("summary refused".into());
        let mut s = if case == "overflow-limit" {
            let mut summary = answer(false, StopReason::Stop);
            summary.content = vec![AssistantContent::Text(
                sawyer_runtime_messages::TextContent {
                    text: "short history".into(),
                    text_signature: None,
                },
            )];
            setup(vec![failed.clone(), summary, failed])
        } else {
            setup(vec![failed, answer(false, StopReason::Stop)])
        };
        if case != "ordinary-failure" {
            s.config.model.classify_failure = |_| FailureKind {
                transient: false,
                overflow: true,
            };
        }
        if case != "overflow-disabled" {
            s.config.context.settings = Some(sawyer_runtime_host::compaction::CompactionSettings {
                enabled: true,
                threshold_percent: 99,
                reserve_tokens: 100,
                keep_recent_tokens: 1,
            });
        }
        let events = collect(Controller::new(s.config).unwrap(), &rt);
        let cp = rt.snapshot_shared().unwrap();
        assert!(!cp.owner_active);
        match case {
            "ordinary-failure" => {
                assert!(errors(&events).is_empty(), "{:?}", errors(&events));
                assert!(events
                    .iter()
                    .any(|e| matches!(e, AgentEvent::CompactionFailed { .. })));
                assert_eq!(cp.phase, Phase::Terminal(Terminal::Completed));
                assert_eq!(s.provider.requests.lock().unwrap().len(), 2);
            }
            "overflow-disabled" => {
                assert_eq!(
                    cp.phase,
                    Phase::Terminal(Terminal::Failed(
                        "context overflow with automatic compaction disabled".into()
                    ))
                );
                // The typed CompactionFailed is the failure event; the pump
                // suppresses a duplicate RunError for the same terminal cause.
                assert!(errors(&events).is_empty());
                assert!(events.iter().any(|event| matches!(event,
                    AgentEvent::CompactionFailed { error }
                    if error=="context overflow with automatic compaction disabled")));
                assert_eq!(s.provider.requests.lock().unwrap().len(), 1);
            }
            "overflow-off" => {
                assert_eq!(
                    cp.phase,
                    Phase::Terminal(Terminal::Failed("summary refused".into()))
                );
                assert!(errors(&events).is_empty());
                assert!(events.iter().any(|event| matches!(event,
                    AgentEvent::MessageEnd { message: Message::Assistant(message) }
                    if message.stop_reason==StopReason::Error
                        && message.error_message.as_deref()==Some("summary refused"))));
            }
            _ => {
                assert!(errors(&events).is_empty(), "{:?}", errors(&events));
                assert_eq!(cp.phase, Phase::Terminal(Terminal::Budget));
                assert_eq!(cp.budget_reason, Some(BudgetReason::ContextOverflow));
                assert_eq!(s.provider.requests.lock().unwrap().len(), 3);
            }
        }
    }
}

#[test]
fn no_work_and_budget_blocked_successor_have_no_agent_invocation() {
    let cp = Checkpoint::new_closed(
        Id("entry".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    let rt = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    let s = setup(vec![]);
    assert!(collect(Controller::new(s.config).unwrap(), &rt).is_empty());
    let rt = runtime(Limits {
        rounds: 0,
        ..Default::default()
    });
    admit(&rt, "first");
    let s = setup(vec![]);
    collect(Controller::new(s.config).unwrap(), &rt);
    admit(&rt, "next");
    let s = setup(vec![]);
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert_eq!(events.len(), 1);
    assert!(matches!(events[0], AgentEvent::RunBlocked { .. }));
    assert!(!rt.snapshot_shared().unwrap().owner_active);
}

struct GatePolicy(Mutex<Option<futures::channel::oneshot::Receiver<()>>>);
impl Authorizer for GatePolicy {
    fn decide<'a>(&'a self, _: AuthorizationRequest<'a>) -> BoxFuture<'a, AuthorizationDecision> {
        let wait = self.0.lock().unwrap().take();
        async move {
            if let Some(wait) = wait {
                wait.await.unwrap();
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
#[test]
fn policy_change_during_authorization_never_executes_stale_grant() {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    let mut s = setup(vec![
        answer(true, StopReason::ToolUse),
        answer(false, StopReason::Stop),
    ]);
    let (tx, rx) = futures::channel::oneshot::channel();
    s.config.authorization.authorizer = Arc::new(GatePolicy(Mutex::new(Some(rx))));
    let mut run = Controller::new(s.config)
        .unwrap()
        .run_owned(rt.claim().unwrap());
    let mut events = poll_wait(&mut run);
    assert_eq!(
        rt.snapshot_shared().unwrap().tools[0].state,
        ToolState::Authorizing
    );
    rt.transaction(|cp| cp.change_policy_revision("changed".into()))
        .unwrap();
    tx.send(()).unwrap();
    events.extend(block_on(run.collect::<Vec<_>>()));
    assert!(s.calls.lock().unwrap().is_empty());
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert!(events
        .iter()
        .any(|e| matches!(e, AgentEvent::ToolExecutionEnd { is_error: true, .. })));
    assert!(!rt.snapshot_shared().unwrap().owner_active);
}

#[test]
fn transient_retry_and_overflow_share_the_model_attempt_allowance() {
    let history = vec![
        sawyer_runtime_host::codec::encode(
            Id("old".into()),
            &Message::User(sawyer_runtime_messages::UserMessage {
                content: sawyer_runtime_messages::UserContent::Text("history ".repeat(300)),
                timestamp: 123,
            }),
        )
        .unwrap(),
        sawyer_runtime_host::codec::encode(
            Id("assistant".into()),
            &Message::Assistant(answer(false, StopReason::Stop)),
        )
        .unwrap(),
    ];
    let mut cp = Checkpoint::new(
        Id("entry".into()),
        "scope".into(),
        history,
        Limits {
            model_retries: 1,
            ..Default::default()
        },
    );
    cp.configure_context(vec![], 1).unwrap();
    let rt = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    admit(&rt, "input");
    let mut transient = answer(false, StopReason::Error);
    transient.error_message = Some("transient".into());
    let mut overflow = answer(false, StopReason::Error);
    overflow.error_message = Some("overflow".into());
    let mut summary = answer(false, StopReason::Stop);
    summary.content = vec![AssistantContent::Text(
        sawyer_runtime_messages::TextContent {
            text: "short history".into(),
            text_signature: None,
        },
    )];
    let mut s = setup(vec![transient, overflow.clone(), summary, overflow]);
    s.config.model.classify_failure = |m| FailureKind {
        transient: m.error_message.as_deref() == Some("transient"),
        overflow: m.error_message.as_deref() == Some("overflow"),
    };
    s.config.context.settings = Some(sawyer_runtime_host::compaction::CompactionSettings {
        enabled: true,
        threshold_percent: 99,
        reserve_tokens: 100,
        keep_recent_tokens: 1,
    });
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(errors(&events).is_empty(), "{:?}", errors(&events));
    assert_eq!(s.provider.requests.lock().unwrap().len(), 4);
    let cp = rt.snapshot_shared().unwrap();
    assert_eq!(cp.phase, Phase::Terminal(Terminal::Budget));
    assert_eq!(cp.budget_reason, Some(BudgetReason::ModelAttempts));
    assert_eq!(cp.model_budget.as_ref().unwrap().attempts_started, 3);
    assert!(!cp.owner_active);
}
