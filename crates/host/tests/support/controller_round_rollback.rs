//! Regression coverage through the public facade and the real kernel/runner.
use super::*;
use sawyer_runtime_messages::{Message, TextContent, UserContent, UserMessage};

fn assert_no_error(events: &[AgentEvent]) {
    let errors: Vec<_> = events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::RunError { error } => Some(error.as_str()),
            _ => None,
        })
        .collect();
    assert!(errors.is_empty(), "unexpected run errors: {errors:?}");
}

fn admit_control(runtime: &Runtime, kind: ControlKind) {
    runtime
        .admit(AdmittedControl {
            id: Id("during-retry".into()),
            lane: Id("entry".into()),
            scope: "scope".into(),
            principal: "fixture".into(),
            kind,
        })
        .unwrap();
}

#[test]
fn overflow_resolves_kept_partial_prepares_and_retries_model() {
    let mut history = answer(false, StopReason::Stop);
    history.usage.input = 100;
    let messages: Vec<_> = [
        Message::User(UserMessage {
            content: UserContent::Text("earlier history ".repeat(100)),
            timestamp: 123,
        }),
        Message::Assistant(history),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, message)| {
        sawyer_runtime_host::codec::encode(Id(format!("old:{i}")), &message).unwrap()
    })
    .collect();
    let mut cp = Checkpoint::new(
        Id("entry".into()),
        "scope".into(),
        messages,
        Limits::default(),
    );
    cp.configure_context(vec![], 1).unwrap();
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    admit(&runtime, "input");
    let mut failed = answer(false, StopReason::Error);
    failed.content = vec![AssistantContent::Text(TextContent {
        text: "visible partial".into(),
        text_signature: None,
    })];
    let mut summary = answer(false, StopReason::Stop);
    summary.content = vec![AssistantContent::Text(TextContent {
        text: "short history".into(),
        text_signature: None,
    })];
    let mut s = setup(vec![failed, summary, answer(false, StopReason::Stop)]);
    s.config.model.classify_failure = |_| FailureKind {
        transient: false,
        overflow: true,
    };
    s.config.context.settings = Some(sawyer_runtime_host::compaction::CompactionSettings {
        enabled: true,
        threshold_percent: 99,
        reserve_tokens: 100,
        keep_recent_tokens: 1,
    });
    let events = collect(Controller::new(s.config).unwrap(), &runtime);
    assert_no_error(&events);
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::Compaction { .. }))
            .count(),
        1
    );
    let requests = s.provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 3, "model, forced summary, model retry");
    assert_eq!(requests[0].1.system_prompt, Some(with_guidance("system")));
    assert_eq!(
        requests[1].1.system_prompt.as_deref(),
        Some("summary system")
    );
    assert_eq!(requests[2].1.system_prompt, Some(with_guidance("system")));
    let cp = runtime.snapshot_shared().unwrap();
    assert_eq!(cp.phase, Phase::Terminal(Terminal::Completed));
    assert_eq!(cp.rounds, 1);
    assert!(!cp.owner_active);
    assert_eq!(cp.interrupted.len(), 1);
    assert!(s.calls.lock().unwrap().is_empty());
    assert!(s.policy.lock().unwrap().is_empty());
}

#[test]
fn cancel_during_retry_wait_rolls_back_without_presentation_failure() {
    block_on(async {
        let runtime = runtime(Limits::default());
        admit(&runtime, "input");
        let s = setup(vec![answer(false, StopReason::Error)]);
        let mut run = Controller::new(s.config)
            .unwrap()
            .run_owned(runtime.claim().unwrap());
        let mut events = Vec::new();
        let mut cancelled = false;
        while let Some(event) = run.next().await {
            if matches!(event, AgentEvent::Retry { .. }) {
                assert!(!cancelled);
                admit_control(&runtime, ControlKind::Cancel);
                cancelled = true;
            }
            events.push(event);
        }
        drop(run);
        assert!(cancelled);
        assert_no_error(&events);
        assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
        let cp = runtime.snapshot_shared().unwrap();
        assert_eq!(cp.phase, Phase::Terminal(Terminal::Cancelled));
        assert_eq!(cp.rounds, 0);
        assert!(!cp.owner_active);
        assert_eq!(s.provider.requests.lock().unwrap().len(), 1);
    });
}

#[test]
fn steer_during_retry_rolls_back_and_reserves_in_the_same_observed_commit() {
    block_on(async {
        let runtime = runtime(Limits::default());
        admit(&runtime, "input");
        let s = setup(vec![
            answer(false, StopReason::Error),
            answer(false, StopReason::Error),
            answer(false, StopReason::Stop),
        ]);
        let mut run = Controller::new(s.config)
            .unwrap()
            .run_owned(runtime.claim().unwrap());
        let mut events = Vec::new();
        let mut steered = false;
        while let Some(event) = run.next().await {
            if matches!(event, AgentEvent::Retry { .. }) {
                assert!(!steered);
                assert_eq!(runtime.snapshot_shared().unwrap().rounds, 1);
                admit(&runtime, "steered");
                steered = true;
            }
            events.push(event);
        }
        drop(run);
        assert!(steered);
        assert_no_error(&events);
        let cp = runtime.snapshot_shared().unwrap();
        assert_eq!(cp.phase, Phase::Terminal(Terminal::Completed));
        assert_eq!(cp.rounds, 1);
        assert!(!cp.owner_active);
        assert_eq!(cp.interrupted.len(), 2);
        let requests = s.provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 3);
        assert!(requests[2].1.messages.iter().any(|m| matches!(
            m, Message::User(UserMessage { content: UserContent::Text(text), .. }) if text == "steered"
        )));
    });
}

#[test]
fn pause_during_retry_wait_rolls_back_and_resume_uses_same_run() {
    block_on(async {
        let runtime = runtime(Limits::default());
        admit(&runtime, "input");
        let s = setup(vec![
            answer(false, StopReason::Error),
            answer(false, StopReason::Error),
            answer(false, StopReason::Stop),
        ]);
        let mut run = Controller::new(s.config)
            .unwrap()
            .run_owned(runtime.claim().unwrap());
        let mut events = Vec::new();
        let mut paused = false;
        loop {
            match run.next().now_or_never() {
                Some(Some(event)) => {
                    if matches!(event, AgentEvent::Retry { .. }) && !paused {
                        admit_control(&runtime, ControlKind::Pause);
                        paused = true;
                    }
                    events.push(event);
                }
                Some(None) => break,
                None => break,
            }
        }
        assert!(paused);
        assert_no_error(&events);
        let cp = runtime.snapshot_shared().unwrap();
        assert_eq!(cp.phase, Phase::Ready);
        assert_eq!(cp.rounds, 0);
        assert!(cp.paused && cp.owner_active);
        let run_id = cp.run;
        runtime
            .admit(AdmittedControl {
                id: Id("resume".into()),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "fixture".into(),
                kind: ControlKind::Resume,
            })
            .unwrap();
        events.extend(run.by_ref().collect::<Vec<_>>().await);
        drop(run);
        assert_no_error(&events);
        let cp = runtime.snapshot_shared().unwrap();
        assert_eq!(cp.phase, Phase::Terminal(Terminal::Completed));
        assert_eq!(cp.run, run_id);
        assert!(!cp.owner_active);
        assert_eq!(s.provider.requests.lock().unwrap().len(), 3);
    });
}

#[test]
fn tool_round_then_overflow_preserves_wire_order_through_compaction_and_retry() {
    tool_round_then_overflow(false);
}

#[test]
fn tool_round_then_cancel_at_retry_preserves_wire_order_without_second_request() {
    tool_round_then_overflow(true);
}

fn tool_round_then_overflow(cancel: bool) {
    block_on(async {
        let historical = Message::User(UserMessage {
            content: UserContent::Text("old context ".repeat(300)),
            timestamp: 123,
        });
        let messages =
            vec![sawyer_runtime_host::codec::encode(Id("old".into()), &historical).unwrap()];
        let mut cp = Checkpoint::new(
            Id("entry".into()),
            "scope".into(),
            messages,
            Limits::default(),
        );
        cp.configure_context(vec![], 1).unwrap();
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        admit(&runtime, "input");
        let failed = answer(false, StopReason::Error);
        let mut summary = answer(false, StopReason::Stop);
        summary.content = vec![AssistantContent::Text(TextContent {
            text: "short history".into(),
            text_signature: None,
        })];
        let mut s = setup(vec![
            answer(true, StopReason::ToolUse),
            failed,
            summary,
            answer(false, StopReason::Stop),
        ]);
        if !cancel {
            s.config.model.classify_failure = |_| FailureKind {
                transient: false,
                overflow: true,
            };
        }
        s.config.context.settings = Some(sawyer_runtime_host::compaction::CompactionSettings {
            enabled: true,
            threshold_percent: 99,
            reserve_tokens: 100,
            keep_recent_tokens: 1,
        });
        let mut run = Controller::new(s.config)
            .unwrap()
            .run_owned(runtime.claim().unwrap());
        let mut events = Vec::new();
        let mut cancelled = false;
        while let Some(event) = run.next().await {
            if cancel && matches!(event, AgentEvent::Retry { .. }) {
                assert!(!cancelled);
                admit_control(&runtime, ControlKind::Cancel);
                cancelled = true;
            }
            events.push(event);
        }
        drop(run);
        assert_no_error(&events);
        assert_eq!(cancelled, cancel);
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, AgentEvent::AgentEnd { .. }))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, AgentEvent::ToolExecutionStart { .. }))
                .count(),
            1
        );
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. }))
                .count(),
            1
        );
        let tool_end = events
            .iter()
            .position(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. }))
            .unwrap();
        let tool_message_end = events
            .iter()
            .position(|e| {
                matches!(
                    e,
                    AgentEvent::MessageEnd {
                        message: Message::ToolResult(_)
                    }
                )
            })
            .unwrap();
        let turn_end = events
            .iter()
            .position(|e| matches!(e, AgentEvent::TurnEnd { .. }))
            .unwrap();
        assert!(tool_end < tool_message_end && tool_message_end < turn_end);
        // Compare the entire serialized first tool round with a separate ordinary
        // run. No filtering of fields or test-owned presentation drain.
        let baseline = runtime_for_tool_wire();
        let ordinary = setup(vec![
            answer(true, StopReason::ToolUse),
            answer(false, StopReason::Stop),
        ]);
        let baseline_events = Controller::new(ordinary.config)
            .unwrap()
            .run_owned(baseline.claim().unwrap())
            .collect::<Vec<_>>()
            .await;
        let baseline_end = baseline_events
            .iter()
            .position(|e| matches!(e, AgentEvent::TurnEnd { .. }))
            .unwrap();
        assert_eq!(
            serde_json::to_value(&events[..=turn_end]).unwrap(),
            serde_json::to_value(&baseline_events[..=baseline_end]).unwrap()
        );
        if cancel {
            assert_eq!(
                runtime.snapshot_shared().unwrap().phase,
                Phase::Terminal(Terminal::Cancelled)
            );
            assert_eq!(s.provider.requests.lock().unwrap().len(), 2);
            assert!(!events
                .iter()
                .any(|e| matches!(e, AgentEvent::Compaction { .. })));
        } else {
            let compact = events
                .iter()
                .position(|e| matches!(e, AgentEvent::Compaction { .. }))
                .unwrap();
            assert!(turn_end < compact);
            assert!(events[compact+1..].iter().any(|e| matches!(e, AgentEvent::MessageEnd { message: Message::Assistant(m) } if m.stop_reason==StopReason::Stop)));
            assert_eq!(
                runtime.snapshot_shared().unwrap().phase,
                Phase::Terminal(Terminal::Completed)
            );
            assert_eq!(s.provider.requests.lock().unwrap().len(), 4);
        }
        assert!(!runtime.snapshot_shared().unwrap().owner_active);
    });
}

fn runtime_for_tool_wire() -> Runtime {
    let rt = runtime(Limits::default());
    admit(&rt, "input");
    rt
}
