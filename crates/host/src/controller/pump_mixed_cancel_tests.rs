use super::*;
use futures::channel::oneshot;
use sawyer_runtime::policy::{ExecutionPolicy, SuccessorPolicy, UnknownOutcomePolicy};

struct MixedHost {
    inner: Arc<Script>,
    release: Mutex<Option<oneshot::Sender<()>>>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
}
impl Host for MixedHost {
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
        match effect {
            Effect::Execute(d) if d.grant.call.id.0 == "call:0" => {
                let gate = self.gate.lock().unwrap().take().unwrap();
                stream::once(async move {
                    gate.await.unwrap();
                    Frame::complete(Completion::Tool(ToolOutcome::Uncertain {
                        reason: "lost".into(),
                    }))
                })
                .boxed()
            }
            Effect::Execute(ref d) if d.grant.call.id.0 == "call:1" => {
                self.release
                    .lock()
                    .unwrap()
                    .take()
                    .unwrap()
                    .send(())
                    .unwrap();
                self.inner.perform(effect, cp)
            }
            Effect::Authorize { ref call, .. } if call.id.0 == "call:2" => {
                stream::iter([Frame::complete(Completion::Authorization(
                    Authorization::Waiting,
                ))])
                .boxed()
            }
            other => self.inner.perform(other, cp),
        }
    }
}

#[test]
fn mixed_cancel_flushes_only_known_results_and_successor_does_not_repeat_them() {
    for mode in [ToolExecutionMode::Sequential, ToolExecutionMode::Parallel] {
        let mut cp = Checkpoint::new(
            Id("mixed".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                ..Default::default()
            },
        );
        cp.configure_execution_policy(ExecutionPolicy {
            successor: SuccessorPolicy {
                unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        let rt = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        prompt(&rt, "input");
        let mut first = answer(true, StopReason::ToolUse);
        first.content.push(AssistantContent::ToolCall(ToolCall {
            id: "call:2".into(),
            name: "fixture".into(),
            arguments: json!({}),
            thought_signature: None,
        }));
        // The kernel needs two parallel grants for this shape. Only the presentation mode changes.
        let inner = script(vec![first, answer(false, StopReason::Stop)], true);
        let (release, gate) = oneshot::channel();
        let host = Arc::new(MixedHost {
            inner: inner.clone(),
            release: Mutex::new(Some(release)),
            gate: Mutex::new(Some(gate)),
        });
        let mut opts = options(&inner);
        opts.mode = mode;
        let (mut events, _) = run(rt.claim().unwrap(), host.clone(), opts);
        let mut first = vec![];
        while let Some(e) = block_on(events.next()) {
            if matches!(e, AgentEvent::ToolRecoveryRequired { .. }) {
                let cp = rt.snapshot_shared().unwrap();
                rt.admit(AdmittedControl {
                    id: Id("cancel".into()),
                    lane: cp.lane.clone(),
                    scope: cp.scope.clone(),
                    principal: "fixture".into(),
                    kind: ControlKind::Cancel,
                })
                .unwrap();
            }
            first.push(e);
        }
        drop(events);
        verify_end(&first);
        let first_wire = wire(&first);
        let ids = |tag: &str| {
            first_wire
                .iter()
                .filter(|e| e["type"] == tag)
                .map(|e| e["toolCallId"].as_str().unwrap())
                .collect::<Vec<_>>()
        };
        assert_eq!(ids("tool_recovery_required"), ["call:0"]);
        assert_eq!(ids("tool_execution_start"), ["call:0", "call:1"]);
        assert_eq!(ids("tool_execution_end"), ["call:1"]);
        assert_eq!(ids("tool_execution_skipped"), ["call:2"]);
        let skip = first_wire
            .iter()
            .position(|e| e["type"] == "tool_execution_skipped")
            .unwrap();
        assert_eq!(first_wire[skip]["cause"], "control_cancel");
        assert_eq!(first_wire[skip]["isError"], false);
        assert_eq!(first_wire[skip + 1]["type"], "message_start");
        assert_eq!(first_wire[skip + 2]["type"], "message_end");
        assert_eq!(
            first_wire[skip + 1]["message"],
            first_wire[skip + 2]["message"]
        );
        let results = first_wire
            .iter()
            .filter(|e| e["type"] == "message_end" && e["message"]["role"] == "toolResult")
            .map(|e| e["message"].clone())
            .collect::<Vec<_>>();
        assert_eq!(
            results
                .iter()
                .map(|r| r["toolCallId"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ["call:1", "call:2"]
        );
        let turn = first
            .iter()
            .find_map(|e| match e {
                AgentEvent::TurnEnd { tool_results, .. } => Some(tool_results),
                _ => None,
            })
            .unwrap();
        assert_eq!(
            json!(turn
                .iter()
                .cloned()
                .map(TypedMessage::ToolResult)
                .collect::<Vec<_>>()),
            json!(results)
        );
        prompt(&rt, "successor");
        let mut opts = options(&inner);
        opts.mode = mode;
        let (events, _) = run(rt.claim().unwrap(), host, opts);
        let next = block_on(events.collect::<Vec<_>>());
        verify_end(&next);
        for event in wire(&next) {
            assert!(!event["type"].as_str().unwrap().starts_with("tool_"));
            assert_ne!(event["message"]["role"], "toolResult");
        }
        let cp = rt.snapshot_shared().unwrap();
        assert_eq!(cp.run, 2);
        let paired = cp
            .messages
            .iter()
            .filter_map(|m| match m.content.as_slice() {
                [Content::ToolResult { call, .. }] => Some(call.0.as_str()),
                _ => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(paired, ["call:0", "call:1", "call:2"]);
    }
}
