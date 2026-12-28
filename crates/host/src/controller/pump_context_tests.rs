use super::*;
use futures::FutureExt;
use sawyer_runtime::{context::ContextAnswer, runner::PreparationFailure, store::Store};
use std::collections::VecDeque;

enum Preparation {
    Unchanged,
    Compacted,
    CompactedWithStartFrames,
    Failed,
    CompactedPause,
}
struct ContextHost {
    inner: Arc<Script>,
    runtime: Runtime,
    preparations: Mutex<VecDeque<Preparation>>,
}
impl Host for ContextHost {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, op: &OperationId) -> Progress {
        self.inner.model_progress(op)
    }
    fn delay(&self, n: u64) -> Self::Delay {
        self.inner.delay(n)
    }
    fn perform(&self, effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        if matches!(effect, Effect::PrepareContext(_)) {
            match self
                .preparations
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected preparation")
            {
                Preparation::Unchanged => {
                    return stream::iter([Frame::complete(Completion::Context(Ok(
                        ContextAnswer::Unchanged,
                    )))])
                    .boxed()
                }
                Preparation::Failed => {
                    return stream::iter([Frame::complete(Completion::Context(Err(
                        PreparationFailure {
                            reason: "summary unavailable".into(),
                            continue_on_failure: true,
                        },
                    )))])
                    .boxed()
                }
                Preparation::CompactedPause => control(&self.runtime, "pause", ControlKind::Pause),
                Preparation::CompactedWithStartFrames => {
                    let Effect::PrepareContext(request) = &effect else {
                        unreachable!()
                    };
                    let mut stale = request.operation.clone();
                    stale.sequence += 99;
                    let active = request.operation.clone();
                    let overflow = request.overflow;
                    let inner = SpecialHost {
                        inner: self.inner.clone(),
                        uncertain: false,
                        wait_second: false,
                    }
                    .perform(effect, cp);
                    return stream::iter([
                        Frame::Output(HostFrame::CompactionStart {
                            operation: stale,
                            overflow,
                        }),
                        Frame::Output(HostFrame::CompactionStart {
                            operation: active.clone(),
                            overflow: !overflow,
                        }),
                        Frame::Output(HostFrame::CompactionStart {
                            operation: active.clone(),
                            overflow,
                        }),
                        Frame::Output(HostFrame::CompactionStart {
                            operation: active,
                            overflow,
                        }),
                    ])
                    .chain(inner)
                    .boxed();
                }
                Preparation::Compacted => {}
            }
            return SpecialHost {
                inner: self.inner.clone(),
                uncertain: false,
                wait_second: false,
            }
            .perform(effect, cp);
        }
        self.inner.perform(effect, cp)
    }
}
fn control(runtime: &Runtime, id: &str, kind: ControlKind) {
    let cp = runtime.snapshot_shared().unwrap();
    runtime
        .admit(AdmittedControl {
            id: Id(id.into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind,
        })
        .unwrap();
}
fn checkpoint() -> Checkpoint {
    let messages = [
        TypedMessage::User(UserMessage {
            content: UserContent::Text("old".repeat(100)),
            timestamp: 123,
        }),
        TypedMessage::Assistant(answer(false, StopReason::Stop)),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, m)| crate::codec::encode(Id(format!("history:{i}")), &m).unwrap())
    .collect::<Vec<_>>();
    let mut cp = Checkpoint::new(
        Id("context-pump".into()),
        "scope".into(),
        messages,
        Limits {
            parallel: 2,
            ..Default::default()
        },
    );
    cp.configure_context(vec![], 1).unwrap();
    cp
}
fn start_context(
    runtime: &Runtime,
    replies: Vec<AssistantMessage>,
    preparations: Vec<Preparation>,
) -> (AgentEventStream, Arc<Diagnostics>) {
    let inner = script(replies, true);
    let mut opts = options(&inner);
    opts.compaction = Some(Arc::new(Prompts {
        system: Arc::from(""),
        summarize: Arc::from(""),
        update: Arc::from(""),
        retry: Arc::from("shorter"),
        omitted: Arc::from(""),
        summary_prefix: Arc::from("<summary>"),
        summary_suffix: Arc::from("</summary>"),
    }));
    run(
        runtime.claim().unwrap(),
        Arc::new(ContextHost {
            inner,
            runtime: runtime.clone(),
            preparations: Mutex::new(preparations.into()),
        }),
        opts,
    )
}
#[test]
fn queued_steer_precedes_committed_compaction_notice() {
    let runtime = Runtime::open(checkpoint(), Box::new(MemoryStore)).unwrap();
    prompt(&runtime, "input");
    let (mut stream, diagnostics) = start_context(
        &runtime,
        vec![
            answer(true, StopReason::ToolUse),
            answer(false, StopReason::Stop),
        ],
        vec![Preparation::Unchanged, Preparation::Compacted],
    );
    let events = block_on(async {
        let mut out = vec![];
        let mut admitted = false;
        while let Some(event) = stream.next().await {
            if matches!(event, AgentEvent::ToolExecutionUpdate { .. }) && !admitted {
                prompt(&runtime, "queued steer");
                admitted = true;
            }
            out.push(event);
        }
        out
    });
    verify_end(&events);
    let wire = wire(&events);
    let index = wire.iter().position(|e| e["type"] == "compaction").unwrap();
    assert_eq!(wire[index - 1]["type"], "message_end");
    assert_eq!(wire[index - 1]["message"]["content"], "queued steer");
    assert_eq!(wire[index + 1]["type"], "message_start");
    assert_eq!(wire[index + 1]["message"]["role"], "assistant");
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
#[test]
fn failed_compaction_continues_after_input_and_before_model() {
    let runtime = Runtime::open(checkpoint(), Box::new(MemoryStore)).unwrap();
    prompt(&runtime, "input");
    let (stream, diagnostics) = start_context(
        &runtime,
        vec![answer(false, StopReason::Stop)],
        vec![Preparation::Failed],
    );
    let events = block_on(stream.collect::<Vec<_>>());
    verify_end(&events);
    let wire = wire(&events);
    let index = wire
        .iter()
        .position(|e| e["type"] == "compaction_failed")
        .unwrap();
    assert_eq!(wire[index]["error"], "summary unavailable");
    assert_eq!(wire[index - 1]["type"], "message_end");
    assert_eq!(wire[index - 1]["message"]["content"], "input");
    assert_eq!(wire[index + 1]["type"], "message_start");
    assert_eq!(wire[index + 1]["message"]["role"], "assistant");
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
struct FailModelIntent;
impl Store for FailModelIntent {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        if cp
            .events
            .iter()
            .any(|e| matches!(e.kind, EventKind::ModelIntent { .. }))
        {
            Err(Error::Storage("model reservation write failed".into()))
        } else {
            cp.validate()
        }
    }
}
#[test]
fn committed_notice_precedes_run_error_when_model_reservation_cannot_commit() {
    let runtime = Runtime::open(checkpoint(), Box::new(FailModelIntent)).unwrap();
    prompt(&runtime, "input");
    let (mut stream, diagnostics) =
        start_context(&runtime, vec![], vec![Preparation::CompactedPause]);
    let mut events = vec![];
    // Pause during the real context operation separates its receipt from the
    // next reservation. No test hook or manual presentation drain is involved.
    while let Some(event) = stream.next().now_or_never() {
        events.push(event.unwrap());
    }
    let committed = runtime.snapshot_shared().unwrap();
    assert!(committed.paused);
    assert!(committed
        .events
        .iter()
        .any(|e| matches!(e.kind, EventKind::ContextResult { .. })));
    assert!(!events
        .iter()
        .any(|e| matches!(e, AgentEvent::Compaction { .. })));
    control(&runtime, "resume", ControlKind::Resume);
    events.extend(block_on(stream.collect::<Vec<_>>()));
    let wire = wire(&events);
    let types: Vec<_> = wire.iter().map(|e| e["type"].as_str().unwrap()).collect();
    assert_eq!(
        types,
        [
            "agent_start",
            "turn_start",
            "compaction",
            "run_error",
            "agent_end"
        ]
    );
    assert_eq!(wire.last().unwrap()["messages"], json!([]));
    // A failed store fences the runtime. The pump must use its saved committed
    // observation, not read through that fence while flushing the notice.
    assert!(matches!(runtime.snapshot_shared(), Err(Error::Storage(_))));
    assert!(!committed
        .events
        .iter()
        .any(|e| matches!(e.kind, EventKind::ModelIntent { .. })));
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        0
    );
}
#[test]
fn pending_input_threshold_gap_is_an_explicit_request_oracle_limit() {
    // Evidence of the existing request difference, not an assertion that this
    // is the desired cutover behavior. U5.4a must resolve it before parity.
    let runtime = Runtime::open(checkpoint(), Box::new(MemoryStore)).unwrap();
    prompt(&runtime, &"x".repeat(4096));
    let owner = runtime.claim().unwrap();
    let Effect::PrepareContext(request) = owner.advance().unwrap() else {
        panic!("preparation")
    };
    let cp = runtime.snapshot_shared().unwrap();
    let selected = cp.messages[request.start..request.length]
        .iter()
        .map(|message| crate::projection::decode(message))
        .collect::<Result<Vec<_>, _>>()
        .unwrap();
    let mut with_input = selected.clone();
    with_input.push(TypedMessage::User(UserMessage {
        content: UserContent::Text("x".repeat(4096)),
        timestamp: 123,
    }));
    let before = crate::compaction::estimate_context_tokens(&selected);
    let native = crate::compaction::estimate_context_tokens(&with_input);
    let settings = crate::compaction::CompactionSettings {
        threshold_percent: 50,
        reserve_tokens: 0,
        ..Default::default()
    };
    assert_eq!(request.length, 2);
    assert!(!crate::compaction::should_compact(before, 1024, &settings));
    assert!(crate::compaction::should_compact(native, 1024, &settings));
    println!("known request gap: committed={before}, with pending input={native}, threshold=512");
}

#[test]
fn correcting_the_host_trigger_alone_does_not_match_the_native_cut() {
    use crate::compaction::{
        estimate_context_tokens, estimate_tokens, find_message_cut, find_message_cut_before,
        should_compact, CompactionSettings,
    };
    let old_user = TypedMessage::User(UserMessage {
        content: UserContent::Text("x".repeat(800)),
        timestamp: 123,
    });
    let mut old_assistant = answer(false, StopReason::Stop);
    old_assistant.content = vec![AssistantContent::Text(
        sawyer_runtime_messages::TextContent {
            text: "y".repeat(160),
            text_signature: None,
        },
    )];
    old_assistant.usage.input = 100;
    let history = vec![old_user, TypedMessage::Assistant(old_assistant)];
    let settings = CompactionSettings {
        threshold_percent: 50,
        reserve_tokens: 0,
        keep_recent_tokens: 256,
        ..Default::default()
    };
    for (tokens, should_trigger) in [(411, false), (412, false), (413, true)] {
        let input = TypedMessage::User(UserMessage {
            content: UserContent::Text("z".repeat(tokens * 4)),
            timestamp: 123,
        });
        let mut combined = history.clone();
        combined.push(input.clone());
        let corrected_estimate = estimate_context_tokens(&history) + estimate_tokens(&input);
        assert_eq!(corrected_estimate, estimate_context_tokens(&combined));
        assert_eq!(
            should_compact(corrected_estimate, 1024, &settings),
            should_trigger
        );
        if !should_trigger {
            continue;
        }
        let mut cp = Checkpoint::new(
            Id("cut-gap".into()),
            "scope".into(),
            history
                .iter()
                .enumerate()
                .map(|(i, m)| crate::codec::encode(Id(format!("old:{i}")), m).unwrap())
                .collect::<Vec<_>>(),
            Limits::default(),
        );
        cp.configure_context(vec![], 1).unwrap();
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        prompt(&runtime, &"z".repeat(tokens * 4));
        let owner = runtime.claim().unwrap();
        let Effect::PrepareContext(request) = owner.advance().unwrap() else {
            panic!("preparation")
        };
        let native_cut = find_message_cut(&combined, settings.keep_recent_tokens, 1);
        // Even including pending input when choosing the cut cannot move the
        // existing kernel frontier past the last committed assistant.
        let constrained_cut =
            find_message_cut_before(&combined, settings.keep_recent_tokens, 1, request.frontier);
        assert_eq!(
            (
                corrected_estimate,
                request.frontier,
                native_cut,
                constrained_cut
            ),
            (513, 1, 2, 1)
        );
        assert!(!runtime
            .snapshot_shared()
            .unwrap()
            .context_cut_allowed(native_cut));
        println!("host-only witness: estimate={corrected_estimate}, native cut={native_cut}, allowed cut={constrained_cut}; native summarizes old user+assistant, host can summarize old user only");
    }
}

#[test]
fn compaction_start_emits_once_before_compaction_and_rejects_stale_or_duplicate_frames() {
    let runtime = Runtime::open(checkpoint(), Box::new(MemoryStore)).unwrap();
    prompt(&runtime, "input");
    let (stream, diagnostics) = start_context(
        &runtime,
        vec![answer(false, StopReason::Stop)],
        vec![Preparation::CompactedWithStartFrames],
    );
    let events = block_on(stream.collect::<Vec<_>>());
    verify_end(&events);
    let wire = wire(&events);
    let start_indices: Vec<_> = wire
        .iter()
        .enumerate()
        .filter_map(|(i, e)| (e["type"] == "compaction_start").then_some(i))
        .collect();
    assert_eq!(start_indices.len(), 1);
    let start_idx = start_indices[0];
    assert_eq!(wire[start_idx]["overflow"], false);
    let done_idx = wire.iter().position(|e| e["type"] == "compaction").unwrap();
    assert!(start_idx < done_idx);
    assert_eq!(
        diagnostics.counts.rejected_frames.load(Ordering::Relaxed),
        3,
        "stale operation, mismatched overflow, and duplicate start are all rejected"
    );
}
