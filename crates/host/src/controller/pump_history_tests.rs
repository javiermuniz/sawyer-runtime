use super::*;
use sawyer_runtime::context::ContextAnswer;

struct RecentContext(Arc<Script>);
impl Host for RecentContext {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, operation: &OperationId) -> Progress {
        self.0.model_progress(operation)
    }
    fn delay(&self, n: u64) -> Self::Delay {
        self.0.delay(n)
    }
    fn perform(&self, effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        if let Effect::PrepareContext(request) = effect {
            return stream::iter([Frame::complete(Completion::Context(Ok(
                ContextAnswer::RequestOnly {
                    cut: request.frontier,
                },
            )))])
            .boxed();
        }
        self.0.perform(effect, cp)
    }
}
fn fixture(history: usize, rounds: usize) -> (Runtime, AgentEventStream) {
    let messages = (0..history)
        .map(|i| {
            crate::codec::encode(
                Id(format!("old:{i}")),
                &if i % 2 == 0 {
                    TypedMessage::User(UserMessage {
                        content: UserContent::Text("old".into()),
                        timestamp: 123,
                    })
                } else {
                    TypedMessage::Assistant(answer(false, StopReason::Stop))
                },
            )
            .unwrap()
        })
        .collect::<Vec<_>>();
    let mut cp = Checkpoint::new(
        Id("history-cost".into()),
        "scope".into(),
        messages,
        Limits {
            rounds: 1000,
            parallel: 2,
            ..Default::default()
        },
    );
    cp.configure_context(vec![], 0).unwrap();
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    prompt(&runtime, "input");
    let replies = (1..rounds)
        .map(|_| answer(true, StopReason::ToolUse))
        .chain([answer(false, StopReason::Stop)])
        .collect();
    let host = script(replies, true);
    let (stream, _) = run(
        runtime.claim().unwrap(),
        Arc::new(RecentContext(host.clone())),
        options(&host),
    );
    (runtime, stream)
}
fn consume(mut stream: AgentEventStream, rounds: usize) {
    block_on(async {
        let mut turns = 0;
        let mut ends = 0;
        while let Some(event) = stream.next().await {
            match &event {
                AgentEvent::RunError { error } => panic!("{error}"),
                AgentEvent::TurnEnd { .. } => turns += 1,
                AgentEvent::AgentEnd { messages } => {
                    ends += 1;
                    assert_eq!(messages.len(), 2 + (rounds - 1) * 3);
                }
                _ => {}
            }
            drop(event);
        }
        assert_eq!(turns, rounds);
        assert_eq!(ends, 1);
    });
}
#[test]
fn presentation_decodes_each_delivered_final_once() {
    use crate::projection::{ASSISTANT_DECODES, TOOL_DECODES};

    // A second provider request would decode the paired results for its own context.
    for parallel in [true, false] {
        let cp = Checkpoint::new(
            Id("decode-count".into()),
            "scope".into(),
            vec![],
            Limits {
                rounds: 1,
                parallel: 2,
                ..Default::default()
            },
        );
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        let (mut stream, _) = start(&runtime, vec![answer(true, StopReason::ToolUse)], parallel);
        ASSISTANT_DECODES.set(0);
        TOOL_DECODES.set(0);
        let mut events = Vec::new();
        while let (Some(event), calls) = crate::test_allocations::count(|| block_on(stream.next()))
        {
            if matches!(event, AgentEvent::AgentEnd { .. }) {
                // No user input in this run. Only the output vector needs storage.
                assert_eq!(calls, 1, "AgentEnd copied a delivered payload");
            }
            events.push(event);
        }
        verify_end(&events);
        assert!(events.iter().any(|event| matches!(event,
            AgentEvent::TurnEnd { tool_results, .. } if tool_results.len() == 2
        )));
        assert_eq!(ASSISTANT_DECODES.get(), 1);
        assert_eq!(TOOL_DECODES.get(), 2);
    }
}

#[test]
fn one_round_allocation_count_does_not_grow_with_unselected_history() {
    let mut counts = vec![];
    for history in [32, 4096] {
        let (_runtime, stream) = fixture(history, 1);
        let (_, count) = crate::test_allocations::count(|| consume(stream, 1));
        counts.push(count);
        println!("history={history}, one round allocation calls={count}");
    }
    // Current context and output are equal; historical bodies are shared and
    // not selected. Permit eight fixed bookkeeping allocations, not one/row.
    assert!(counts[1] <= counts[0] + 8, "{counts:?}");
}
#[test]
fn long_session_round_timing_is_diagnostic_only() {
    let (_runtime, stream) = fixture(10_000, 50);
    let start = std::time::Instant::now();
    consume(stream, 50);
    println!(
        "10,000 historical messages, 50 rounds: {:.3} ms (debug diagnostic, no timing bound)",
        start.elapsed().as_secs_f64() * 1000.0
    );
}
