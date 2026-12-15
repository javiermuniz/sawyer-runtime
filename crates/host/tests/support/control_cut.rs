//! Real controller traces. A channel holds the first provider answer.
#![allow(clippy::expect_used)]
use super::*;
use futures::channel::oneshot;
use quint_connect::{switch, Driver, State, Step};
use sawyer_runtime::checkpoint::ToolState;
use sawyer_runtime_host::AgentEventStream;
use sawyer_runtime_messages::{InputContent, Message as WireMessage};
use serde::Deserialize;
#[path = "control_cut_cases.rs"]
mod cases;
use cases::TeamList;

struct Gate {
    inner: Arc<Provider>,
    first_tool: String,
    first: Mutex<Option<oneshot::Receiver<()>>>,
}
impl ApiProvider for Gate {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        panic!("simple only")
    }
    fn stream_simple(
        &self,
        m: &Model,
        c: &Context,
        o: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        let reply = self.inner.stream_simple(m, c, o);
        match self.first.lock().unwrap().take() {
            Some(gate) => AssistantMessageEventStream::new(
                stream::iter([
                    AssistantMessageEvent::Start {
                        partial: answer(false, StopReason::ToolUse),
                    },
                    AssistantMessageEvent::ToolcallStart {
                        content_index: 0,
                        id: "call".into(),
                        name: self.first_tool.clone(),
                    },
                    AssistantMessageEvent::ToolcallDelta {
                        content_index: 0,
                        delta: "{".into(),
                    },
                ])
                .chain(
                    stream::once(async move {
                        gate.await.unwrap();
                        reply
                    })
                    .flatten(),
                ),
            ),
            None => reply,
        }
    }
}
struct Scenario {
    rt: Runtime,
    provider: Arc<Provider>,
    calls: Arc<Mutex<Vec<ToolInvocation>>>,
    gate: Option<oneshot::Sender<()>>,
    stream: Option<AgentEventStream>,
    events: Vec<AgentEvent>,
}
impl Scenario {
    fn new() -> Self {
        Self::case("normal")
    }
    fn case(case: &str) -> Self {
        let mut reply = answer(
            true,
            if case == "truncated" {
                StopReason::Length
            } else {
                StopReason::ToolUse
            },
        );
        let AssistantContent::ToolCall(call) = &mut reply.content[0] else {
            unreachable!()
        };
        call.name = if case == "unknown" {
            "missing"
        } else {
            "team_list"
        }
        .into();
        if case == "invalid" {
            call.arguments = json!({"unexpected":true});
        }
        if matches!(case, "mixed" | "budget" | "uncertain") {
            let mut other = call.clone();
            other.id = "second".into();
            reply.content.push(AssistantContent::ToolCall(other));
        }
        let mut s = setup(vec![
            reply,
            answer(false, StopReason::Stop),
            answer(false, StopReason::Stop),
        ]);
        s.config.tools.lists = lists(vec![(
            Arc::new(TeamList {
                echo: Echo(s.calls.clone()),
                refuse: case == "check",
                uncertain: case == "uncertain",
            }),
            ToolExecutionMode::Sequential,
        )]);
        s.config.tools.mode = ToolExecutionMode::Sequential;
        if case == "deny" {
            s.config.authorization.authorizer = Arc::new(cases::Deny);
        }
        s.config.model.truncated_calls = TruncatedCalls::Suppress;
        let (send, recv) = oneshot::channel();
        s.config.model.provider = Arc::new(Gate {
            inner: s.provider.clone(),
            first_tool: if case == "unknown" {
                "missing"
            } else {
                "team_list"
            }
            .into(),
            first: Mutex::new(Some(recv)),
        });
        let rt = runtime(if case == "budget" {
            Limits {
                tools: 1,
                ..Default::default()
            }
        } else {
            Limits::default()
        });
        admit(&rt, "input");
        let stream = Controller::new(s.config)
            .unwrap()
            .run_owned(rt.claim().unwrap());
        Self {
            rt,
            provider: s.provider,
            calls: s.calls,
            gate: Some(send),
            stream: Some(stream),
            events: vec![],
        }
    }
    fn pending(&mut self) {
        let stream = self.stream.as_mut().unwrap();
        while let Some(event) = stream.next().now_or_never() {
            self.events.push(event.expect("provider gate is closed"));
        }
        assert!(matches!(
            self.rt.snapshot().unwrap().phase,
            Phase::Model { .. }
        ));
        assert_eq!(self.provider.requests.lock().unwrap().len(), 1);
        assert!(self.events.iter().any(|e|matches!(e,AgentEvent::MessageUpdate{assistant_message_event} if matches!(assistant_message_event.as_ref(),AssistantMessageEvent::ToolcallStart{id,..} if id=="call"))));
        assert!(self.events.iter().any(|e|matches!(e,AgentEvent::MessageUpdate{assistant_message_event} if matches!(assistant_message_event.as_ref(),AssistantMessageEvent::ToolcallDelta{delta,..} if delta=="{"))));
        assert!(self.rt.snapshot().unwrap().tools.is_empty());
    }
    fn reserve(&mut self) {
        self.gate.take().unwrap().send(()).unwrap();
        loop {
            let event = self
                .stream
                .as_mut()
                .unwrap()
                .next()
                .now_or_never()
                .expect("no pending external input")
                .unwrap();
            let start = matches!(event, AgentEvent::ToolExecutionStart { .. });
            self.events.push(event);
            if start {
                break;
            }
        }
        assert!(matches!(
            self.rt.snapshot().unwrap().tools[0].state,
            ToolState::Running(_)
        ));
        assert!(self.calls.lock().unwrap().is_empty());
    }
    fn steer(&self) {
        admit(&self.rt, "redirect");
    }
    fn finish(&mut self) {
        if let Some(gate) = self.gate.take() {
            gate.send(()).unwrap();
        }
        let stream = self.stream.take().unwrap();
        self.events.extend(
            stream
                .collect::<Vec<_>>()
                .now_or_never()
                .expect("no pending external input"),
        );
        assert!(matches!(
            self.events.last(),
            Some(AgentEvent::AgentEnd { .. })
        ));
        let cp = self.rt.snapshot().unwrap();
        let applied = cp
            .events
            .iter()
            .position(|e| matches!(&e.kind,EventKind::Applied{id,..} if id.0=="redirect"))
            .unwrap();
        let requests: Vec<_> = cp
            .events
            .iter()
            .enumerate()
            .filter(|(_, e)| matches!(e.kind, EventKind::ModelIntent { .. }))
            .collect();
        assert_eq!(requests.len(), 2);
        assert!(requests[0].0 < applied && applied < requests[1].0);
        let requests = self.provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let messages = &requests[1].1.messages;
        let results: Vec<_> = messages
            .iter()
            .filter_map(|m| {
                if let WireMessage::ToolResult(t) = m {
                    Some(t)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(results.len(), 1);
        let result = results[0];
        assert_eq!(
            (&*result.tool_call_id, &*result.tool_name, result.is_error),
            ("call", "team_list", false)
        );
        let user = messages.last().unwrap();
        assert!(matches!(user, WireMessage::User(_)));
        assert!(serde_json::to_value(user)
            .unwrap()
            .to_string()
            .contains("redirect"));
        let starts = self
            .events
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolExecutionStart { .. }))
            .count();
        let ends = self
            .events
            .iter()
            .filter(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. }))
            .count();
        let executions = self.calls.lock().unwrap().len();
        assert_eq!((starts, ends), (executions, executions));
        for event in &self.events {
            if let AgentEvent::ToolExecutionSkipped {
                tool_call_id,
                tool_name,
                cause,
                reason,
                is_error,
            } = event
            {
                assert_eq!(
                    (tool_call_id.as_str(), tool_name.as_str(), *cause, *is_error),
                    ("call", "team_list", SkipCauseCode::ControlSteer, false)
                );
                assert!(
                    matches!(result.content.as_slice(), [InputContent::Text(t)] if &t.text == reason)
                );
                assert!(!self
                    .events
                    .iter()
                    .any(|e| matches!(e, AgentEvent::ToolExecutionUpdate { .. })));
            }
        }
    }
}
#[derive(Debug, PartialEq, Deserialize)]
struct View {
    requests: usize,
    reserved: usize,
    calls: usize,
    skipped: usize,
    accepted: bool,
    applied: bool,
    owned: bool,
}
impl State<Scenario> for View {
    fn from_driver(d: &Scenario) -> quint_connect::Result<Self> {
        let cp = d.rt.snapshot()?;
        Ok(Self {
            requests: d.provider.requests.lock().unwrap().len(),
            reserved: cp
                .events
                .iter()
                .filter(|e| matches!(e.kind, EventKind::ToolIntent { .. }))
                .count(),
            calls: d.calls.lock().unwrap().len(),
            skipped: d
                .events
                .iter()
                .filter(|e| matches!(e, AgentEvent::ToolExecutionSkipped { .. }))
                .count(),
            accepted: cp.controls.iter().any(|c| c.id.0 == "redirect"),
            applied: cp
                .controls
                .iter()
                .any(|c| c.id.0 == "redirect" && c.applied),
            owned: cp.owner_active,
        })
    }
}
impl Driver for Scenario {
    type State = View;
    fn config() -> quint_connect::Config {
        quint_connect::Config {
            state: &["observed"],
            nondet: &["taken"],
        }
    }
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> quint_connect::Result {
        switch!(step {init=>*self=Scenario::new(),Pending=>self.pending(),Reserve=>self.reserve(),Steer=>self.steer(),Finish=>self.finish(),Drop=>drop(self.stream.take())})
    }
}
#[test]
fn gated_model_answer_and_reserved_execute() {
    for reverse in [false, true] {
        let mut d = Scenario::new();
        d.pending();
        if reverse {
            d.reserve()
        }
        d.steer();
        d.finish();
        let state = View::from_driver(&d).unwrap();
        assert_eq!(
            (state.reserved, state.calls, state.skipped),
            (
                usize::from(reverse),
                usize::from(reverse),
                usize::from(!reverse)
            )
        );
        assert!(state.applied && !state.owned);
    }
}
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_control_cut_replay() -> quint_connect::Result {
    use quint_connect::runner::{run_test, Config, TestConfig};
    for test in ["earlyTest", "reservedTest", "dropTest"] {
        run_test(
            Scenario::new(),
            Config {
                test_name: format!("control-cut/{test}"),
                gen_config: TestConfig {
                    spec: concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../../specs/control-cut/trace.qnt"
                    )
                    .into(),
                    main: Some("control_cut_trace".into()),
                    test: test.into(),
                    seed: "1".into(),
                    max_samples: Some(1),
                },
            },
        )?;
    }
    Ok(())
}
