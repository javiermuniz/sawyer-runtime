use super::*;

pub(super) struct TeamList {
    pub(super) echo: Echo,
    pub(super) refuse: bool,
    pub(super) uncertain: bool,
}
pub(super) struct Deny;
impl Authorizer for Deny {
    fn decide<'a>(&'a self, _: AuthorizationRequest<'a>) -> BoxFuture<'a, AuthorizationDecision> {
        futures::future::ready(AuthorizationDecision::Deny("fixture refusal".into())).boxed()
    }
}
impl Tool for TeamList {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "team_list".into(),
            label: "List team".into(),
            ..self.echo.definition()
        }
    }
    fn check(&self, args: &Value) -> Result<ToolCheck, ToolError> {
        if self.refuse {
            Err(ToolError::new("fixture refusal"))
        } else {
            self.echo.check(args)
        }
    }
    fn execute(&self, call: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        if self.uncertain {
            self.echo.0.lock().unwrap().push(call);
            Box::pin(stream::iter([ToolEvent::Complete(
                ToolCompletion::Uncertain {
                    reason: "unknown".into(),
                },
            )]))
        } else {
            self.echo.execute(call, signal)
        }
    }
}
struct Cases(Scenario);
impl Cases {
    fn control(&self, kind: &str) {
        let rt = &self.0.rt;
        if kind == "Steer" {
            admit(rt, "redirect");
            return;
        }
        let control = match kind {
            "Cancel" => ControlKind::Cancel,
            "Pause" => ControlKind::Pause,
            "Resume" => ControlKind::Resume,
            "Observation" => ControlKind::Observation(
                sawyer_runtime::input::external(
                    Id("external".into()),
                    "worker".into(),
                    "inventory".into(),
                )
                .into(),
            ),
            "FollowUp" => ControlKind::FollowUp(
                sawyer_runtime_host::codec::encode(
                    Id("follow".into()),
                    &WireMessage::User(sawyer_runtime_messages::UserMessage {
                        content: sawyer_runtime_messages::UserContent::Text("new task".into()),
                        timestamp: 123,
                    }),
                )
                .unwrap()
                .into(),
            ),
            _ => panic!("unknown control"),
        };
        rt.admit(AdmittedControl {
            id: Id(kind.into()),
            kind: control,
            lane: Id("entry".into()),
            scope: "scope".into(),
            principal: "fixture".into(),
        })
        .unwrap();
    }
    fn release(&mut self) {
        self.0.gate.take().unwrap().send(()).unwrap();
    }
    fn hold(&mut self) {
        self.release();
        let s = self.0.stream.as_mut().unwrap();
        while let Some(event) = s.next().now_or_never() {
            self.0
                .events
                .push(event.expect("paused before reservation"));
        }
        let cp = self.0.rt.snapshot().unwrap();
        assert!(cp.paused);
        assert_eq!(cp.tools.len(), 1);
        assert!(!cp.tools[0].paired);
    }
    fn drain(&mut self) {
        let d = &mut self.0;
        if let Some(send) = d.gate.take() {
            let _ = send.send(());
        }
        d.events.extend(
            d.stream
                .take()
                .unwrap()
                .collect::<Vec<_>>()
                .now_or_never()
                .expect("all required releases occurred"),
        );
        assert!(
            matches!(d.events.last(), Some(AgentEvent::AgentEnd { .. })),
            "{:?}",
            d.events
        );
        let cp = d.rt.snapshot().unwrap();
        let mut results = vec![];
        for m in &cp.messages {
            if let [Content::ToolResult { call, error, .. }] = m.content.as_slice() {
                results.push((call.0.as_str(), *error));
            }
        }
        let mut projected = vec![];
        for (i, e) in d.events.iter().enumerate() {
            match e {
                AgentEvent::MessageEnd {
                    message: WireMessage::ToolResult(t),
                } => projected.push((t.tool_call_id.as_str(), t.is_error)),
                AgentEvent::ToolExecutionSkipped {
                    tool_call_id,
                    tool_name,
                    cause,
                    reason,
                    is_error,
                } => {
                    let suppressed: Vec<_> = cp
                        .events
                        .iter()
                        .filter_map(|e| {
                            if let EventKind::Suppressed { call, reason, .. } = &e.kind {
                                (&call.0 == tool_call_id).then_some(reason)
                            } else {
                                None
                            }
                        })
                        .collect();
                    assert_eq!(suppressed.len(), 1);
                    match suppressed[0] {
                        SuppressionCause::Steer(id) => assert_eq!(id.0, "redirect"),
                        SuppressionCause::Cancel(id) => assert_eq!(id.0, "Cancel"),
                        _ => {}
                    }
                    assert_eq!(
                        suppressed[0].projection(),
                        (*cause, reason.as_str(), *is_error)
                    );
                    assert!(!d.events.iter().any(|e|matches!(e,AgentEvent::ToolExecutionStart{tool_call_id:id,..}|AgentEvent::ToolExecutionEnd{tool_call_id:id,..}|AgentEvent::ToolExecutionUpdate{tool_call_id:id,..} if id==tool_call_id)));
                    assert!(d.events[i+1..].iter().any(|e|matches!(e,AgentEvent::MessageEnd{message:WireMessage::ToolResult(t)} if &t.tool_call_id==tool_call_id && &t.tool_name==tool_name && t.is_error==*is_error && matches!(t.content.as_slice(),[InputContent::Text(text)] if &text.text==reason))));
                }
                _ => {}
            }
        }
        if cp.cancel_requested {
            assert!(matches!(cp.phase, Phase::Terminal(Terminal::Cancelled)));
        }
        if cp
            .tools
            .iter()
            .any(|t| matches!(t.state, ToolState::Uncertain { .. }))
        {
            assert!(cp.cancel_requested && results.is_empty());
            assert_eq!(projected, vec![("second", false)]);
            assert!(d.events.iter().any(|e| matches!(e,AgentEvent::ToolRecoveryRequired{tool_call_id,..} if tool_call_id=="call")));
        } else {
            assert_eq!(results, projected);
        }
        for (id, payload, request) in [("Observation", "inventory", 1), ("FollowUp", "new task", 2)]
        {
            if cp.controls.iter().any(|c| c.id.0 == id) {
                let requests = d.provider.requests.lock().unwrap();
                for (index, (_, ctx, _)) in requests.iter().enumerate() {
                    assert_eq!(
                        serde_json::to_value(&ctx.messages)
                            .unwrap()
                            .to_string()
                            .contains(payload),
                        index >= request
                    );
                }
            }
        }
    }
}
#[derive(Deserialize, Debug, PartialEq)]
struct Evidence {
    requests: usize,
    calls: Vec<String>,
    skips: Vec<String>,
    errors: Vec<bool>,
    paired: Vec<String>,
    paused: bool,
    cancelled: bool,
    reserved: usize,
    owned: bool,
}
impl State<Cases> for Evidence {
    fn from_driver(d: &Cases) -> quint_connect::Result<Self> {
        let d = &d.0;
        let cp = d.rt.snapshot()?;
        let skipped = d.events.iter().filter_map(|e| {
            if let AgentEvent::ToolExecutionSkipped {
                cause, is_error, ..
            } = e
            {
                Some((
                    serde_json::to_value(cause)
                        .unwrap()
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    *is_error,
                ))
            } else {
                None
            }
        });
        let (skips, errors) = skipped.unzip();
        Ok(Self {
            requests: d.provider.requests.lock().unwrap().len(),
            calls: d
                .calls
                .lock()
                .unwrap()
                .iter()
                .map(|c| c.call_id.clone())
                .collect(),
            skips,
            errors,
            paired: cp
                .messages
                .iter()
                .filter_map(|m| {
                    if let [Content::ToolResult { call, .. }] = m.content.as_slice() {
                        Some(call.0.clone())
                    } else {
                        None
                    }
                })
                .collect(),
            paused: cp.paused,
            cancelled: cp.cancel_requested,
            reserved: cp
                .events
                .iter()
                .filter(|e| matches!(e.kind, EventKind::ToolIntent { .. }))
                .count(),
            owned: cp.owner_active,
        })
    }
}
impl Driver for Cases {
    type State = Evidence;
    fn config() -> quint_connect::Config {
        quint_connect::Config {
            state: &["v"],
            nondet: &["taken"],
        }
    }
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> quint_connect::Result {
        switch!(step {init(arg:String)=>self.0=Scenario::case(&arg),Pending=>self.0.pending(),Reserve=>self.0.reserve(),Admit(arg:String)=>self.control(&arg),Hold=>self.hold(),Finish=>self.drain()})
    }
}
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_control_cut_cases() -> quint_connect::Result {
    use quint_connect::runner::{run_test, Config, TestConfig};
    for name in [
        "cancelModel",
        "pauseResume",
        "observation",
        "followUp",
        "mixedSteer",
        "mixedCancel",
        "unknownTerminal",
        "cancelFirst",
        "firstBarrier",
        "unknownTool",
        "invalidParams",
        "truncated",
        "budget",
        "policy",
        "check",
    ] {
        let test = format!("{name}Test");
        run_test(
            Cases(Scenario::new()),
            Config {
                test_name: format!("control-cut/{test}"),
                gen_config: TestConfig {
                    spec: concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../../specs/control-cut/cases.qnt"
                    )
                    .into(),
                    main: Some("control_cut_cases".into()),
                    test,
                    seed: "1".into(),
                    max_samples: Some(1),
                },
            },
        )?;
    }
    Ok(())
}
