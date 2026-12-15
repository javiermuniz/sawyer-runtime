use super::*;
use crate::controller::{
    catalog::ToolCatalog,
    drain::{self, ToolPlan},
    tool_result,
};
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::Effect,
    protocol::*,
    store::{Runtime, Store},
};
use sawyer_runtime_interfaces::{ToolCompletion, ToolOutput};
use sawyer_runtime_messages::Message;
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, InputContent, TextContent, ToolCall,
};
use serde_json::json;
struct Memory;
impl Store for Memory {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        cp.validate()
    }
}
pub(in crate::controller) fn tools() -> (
    Runtime,
    sawyer_runtime::store::Owner,
    PresentationState,
    Vec<Dispatch>,
) {
    tools_with_assistant(AssistantMessage {
        content: (0..2)
            .map(|n| {
                AssistantContent::ToolCall(ToolCall {
                    id: format!("call:{n}"),
                    name: "fixture".into(),
                    arguments: json!({"index":n}),
                    thought_signature: None,
                })
            })
            .collect(),
        ..Default::default()
    })
}

pub(in crate::controller) fn tools_with_assistant(
    assistant: AssistantMessage,
) -> (
    Runtime,
    sawyer_runtime::store::Owner,
    PresentationState,
    Vec<Dispatch>,
) {
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("render-tools".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                ..Default::default()
            },
        ),
        Box::new(Memory),
    )
    .unwrap();
    let owner = runtime.claim().unwrap();
    let state = PresentationState::bind(&runtime.snapshot_shared().unwrap());
    let Effect::Model {
        operation,
        run,
        round,
        ..
    } = owner.advance().unwrap()
    else {
        panic!("model")
    };
    runtime
        .transaction(|cp| {
            cp.model_result(
                &operation,
                ModelResult {
                    message: crate::codec::encode(
                        Id(format!("{run}:{round}:assistant")),
                        &Message::Assistant(assistant),
                    )
                    .unwrap(),
                    usage: Value::Null,
                    truncated: false,
                },
            )
        })
        .unwrap();
    let mut dispatches = vec![];
    while dispatches.len() < 2 {
        match owner.advance().unwrap() {
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => {
                runtime
                    .transaction(|cp| {
                        cp.authorize(Grant {
                            authorization: operation,
                            policy_revision,
                            run,
                            round,
                            epoch,
                            scope,
                            call,
                            effect: EffectClass::NonIdempotent,
                            parallel: true,
                            host: Value::Null,
                        })?;
                        Ok(())
                    })
                    .unwrap();
            }
            Effect::Execute(dispatch) => dispatches.push(dispatch),
            _ => panic!("tool"),
        }
    }
    (runtime, owner, state, dispatches)
}
#[test]
fn progress_requires_announced_exact_operation_and_stale_frames_are_counted() {
    let (runtime, _owner, mut state, dispatches) = tools();
    let cp = runtime.snapshot_shared().unwrap();
    let mut surface = ToolSurface::default();
    assert!(surface
        .progress(
            &mut state,
            &cp,
            ToolExecutionMode::Parallel,
            &dispatches[0].operation,
            ToolOutput::text("early")
        )
        .unwrap()
        .is_none());
    let catalog = ToolCatalog::new([]).unwrap();
    for i in 0..2 {
        let Some(ToolPlan::Start(position)) =
            drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
        else {
            panic!("start")
        };
        assert_eq!(position.index, i);
        assert!(matches!(
            start(&cp, position).unwrap(),
            AgentEvent::ToolExecutionStart { .. }
        ));
    }
    let event = surface
        .progress(
            &mut state,
            &cp,
            ToolExecutionMode::Parallel,
            &dispatches[0].operation,
            ToolOutput::text("visible"),
        )
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(event).unwrap()["partialResult"]["content"][0]["text"],
        "visible"
    );
    let mut foreign = dispatches[0].operation.clone();
    foreign.sequence += 999;
    assert!(surface
        .progress(
            &mut state,
            &cp,
            ToolExecutionMode::Parallel,
            &foreign,
            ToolOutput::text("stale")
        )
        .unwrap()
        .is_none());
    assert_eq!(surface.rejected_frames(), 2);
}
proptest! {
    #[test]
    fn prop_unpaired_final_and_paired_message_share_the_same_full_decoder(
        text in ".{0,64}", detail in prop::option::of(".{0,32}"), error in any::<bool>(), terminate in any::<bool>(), timestamp in any::<i64>(),
    ){
        let(runtime,owner,mut state,dispatches)=tools();let catalog=ToolCatalog::new([]).unwrap();
        let cp=runtime.snapshot_shared().unwrap();
        while matches!(drain::next_tool(&mut state,&cp,&catalog,ToolExecutionMode::Parallel).unwrap(),Some(ToolPlan::Start(_))) {}
        for dispatch in dispatches.iter().rev(){
            let output=ToolOutput {content:vec![InputContent::Text(TextContent{text:text.clone(),text_signature:Some("signature".into())})],details:detail.as_ref().map_or(Value::Null,|s|json!({"value":s})),terminate};
            let outcome=tool_result::complete(&dispatch.grant.call,ToolCompletion::Known{output,error},||timestamp).unwrap();
            runtime.transaction(|cp|cp.tool_result(dispatch,outcome)).unwrap();
        }
        let cp=runtime.snapshot_shared().unwrap();let mut message_ends=vec![];
        for index in 0..2 {
            let Some(ToolPlan::Final(position))=drain::next_tool(&mut state,&cp,&catalog,ToolExecutionMode::Parallel).unwrap() else{panic!("final")};prop_assert_eq!(position.index,index);
            let mut cursor=ToolFinal::new(&cp,position).unwrap();let mut events=vec![];while let Some(event)=cursor.next().unwrap(){events.push(serde_json::to_value(event).unwrap());}
            prop_assert_eq!(events.iter().map(|e|e["type"].as_str().unwrap()).collect::<Vec<_>>(),["tool_execution_end","message_start","message_end"]);
            prop_assert_eq!(&events[1]["message"],&events[2]["message"]);
            prop_assert_eq!(&events[2]["message"]["details"],&detail.as_ref().map_or(Value::Null,|s|json!({"value":s})));
            prop_assert_eq!(&events[0]["result"]["terminate"],&json!(terminate));
            prop_assert_eq!(&events[2]["message"]["timestamp"],&json!(timestamp));
            message_ends.push(events.pop().unwrap()["message"].clone());
        }
        runtime.transaction(|cp|{cp.pair_tools(owner.token())?;Ok(())}).unwrap();
        let cp=runtime.snapshot_shared().unwrap();let paired:Vec<_>=cp.messages.iter().filter(|m|m.role==Role::Tool).map(|m|serde_json::to_value(crate::projection::decode(m).unwrap()).unwrap()).collect();
        prop_assert_eq!(paired,message_ends);
    }
}

#[test]
fn unpaired_done_and_uncertain_have_distinct_terminal_presentations() {
    let (runtime, owner, mut state, dispatches) = tools();
    let outcome = tool_result::complete(
        &dispatches[0].grant.call,
        ToolCompletion::Known {
            output: ToolOutput::text("done"),
            error: false,
        },
        || 123,
    )
    .unwrap();
    runtime
        .transaction(|cp| {
            cp.tool_result(&dispatches[0], outcome)?;
            cp.tool_result(
                &dispatches[1],
                ToolOutcome::Uncertain {
                    reason: "receipt lost".into(),
                },
            )?;
            Ok(())
        })
        .unwrap();
    let cp = runtime.snapshot_shared().unwrap();
    runtime
        .admit(AdmittedControl {
            id: Id("cancel".into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
    assert!(matches!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Cancelled)
    ));
    let cp = runtime.snapshot_shared().unwrap();
    let catalog = ToolCatalog::new([]).unwrap();
    let Some(ToolPlan::Start(position)) =
        drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
    else {
        panic!("done start")
    };
    assert_eq!(position.index, 0);
    let Some(ToolPlan::Final(position)) =
        drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
    else {
        panic!("done final")
    };
    assert_eq!(position.index, 0);
    let mut final_cursor = ToolFinal::new(&cp, position).unwrap();
    let mut kinds = vec![];
    while let Some(event) = final_cursor.next().unwrap() {
        kinds.push(
            serde_json::to_value(event).unwrap()["type"]
                .as_str()
                .unwrap()
                .to_owned(),
        );
    }
    assert_eq!(
        kinds,
        ["tool_execution_end", "message_start", "message_end"]
    );
    let Some(ToolPlan::Recovery(position)) =
        drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
    else {
        panic!("uncertain notice")
    };
    assert_eq!(position.index, 1);
    let wire = serde_json::to_value(recovery(&cp, position).unwrap()).unwrap();
    assert_eq!(
        wire,
        json!({"type":"tool_recovery_required","toolCallId":"call:1","toolName":"fixture","reason":"receipt lost"})
    );
    assert!(ToolFinal::new(&cp, position).is_err());
    assert!(completed_message(&cp.tools[1]).is_err());
    assert!(
        drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel)
            .unwrap()
            .is_none()
    );
}

#[derive(Clone, Copy)]
enum KernelSuppression {
    Control,
    Budget,
    Policy,
    CutAnswer,
    Invalid,
}

fn assert_kernel_suppression(cause: KernelSuppression, reason: &str) {
    use crate::controller::{render_model::FinalSource, render_turn::VisibleTurn};
    let mut cp = Checkpoint::new(
        Id("suppression".into()),
        "scope".into(),
        vec![],
        Limits {
            rounds: 1,
            tools: 1,
            ..Default::default()
        },
    );
    let owner = cp.claim_owner().unwrap();
    let mut state = PresentationState::bind(&cp);
    let Effect::Model {
        operation,
        round,
        run,
        ..
    } = cp.advance(&owner).unwrap()
    else {
        panic!("model")
    };
    let intent = cp.events.len() - 1;
    let target = usize::from(matches!(cause, KernelSuppression::Budget));
    let mut assistant = AssistantMessage {
        content: vec![AssistantContent::ToolCall(ToolCall {
            id: "call:0".into(),
            name: "fixture".into(),
            arguments: json!({"index":0}),
            thought_signature: None,
        })],
        ..Default::default()
    };
    if target == 1 {
        assistant.content.push(AssistantContent::ToolCall(ToolCall {
            id: "call:1".into(),
            name: "fixture".into(),
            arguments: json!({"index":1}),
            thought_signature: None,
        }));
    }
    let mut message = crate::codec::encode(
        Id(format!("{run}:{round}:assistant")),
        &Message::Assistant(assistant),
    )
    .unwrap();
    if matches!(cause, KernelSuppression::Invalid) {
        let Content::ToolCall(call) = &mut message.content[0] else {
            panic!("call")
        };
        call.arguments = Arguments::Invalid {
            raw: "{broken".into(),
            reason: reason.into(),
        };
    }
    cp.model_result(
        &operation,
        ModelResult {
            message,
            usage: Value::Null,
            truncated: matches!(cause, KernelSuppression::CutAnswer),
        },
    )
    .unwrap();
    let event = cp
        .events
        .iter()
        .rposition(
            |e| matches!(&e.kind, EventKind::ModelResult { operation: op, .. } if op == &operation),
        )
        .unwrap();
    if target == 1 {
        let Effect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = cp.advance(&owner).unwrap()
        else {
            panic!("first authorization")
        };
        cp.authorize(Grant {
            authorization: operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
            effect: EffectClass::NonIdempotent,
            parallel: false,
            host: Value::Null,
        })
        .unwrap();
        let Effect::Execute(dispatch) = cp.advance(&owner).unwrap() else {
            panic!("first execution")
        };
        cp.tool_result(
            &dispatch,
            ToolOutcome::Completed {
                value: json!("first result"),
                error: false,
                terminate: false,
            },
        )
        .unwrap();
        // The completed first call is old for this observer; the second is
        // still pending and will exercise actual dispatch-budget suppression.
        state = PresentationState::bind(&cp);
    }
    match cause {
        KernelSuppression::Control => {
            cp.admit(
                AdmittedControl {
                    id: Id("cancel".into()),
                    lane: cp.lane.clone(),
                    scope: cp.scope.clone(),
                    principal: "fixture".into(),
                    kind: ControlKind::Cancel,
                },
                Durability::Volatile,
            )
            .unwrap();
            assert!(matches!(
                cp.advance(&owner).unwrap(),
                Effect::Finished(Terminal::Cancelled)
            ));
        }
        KernelSuppression::Budget | KernelSuppression::Policy => {
            let Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } = cp.advance(&owner).unwrap()
            else {
                panic!("authorize")
            };
            if matches!(cause, KernelSuppression::Policy) {
                assert!(cp
                    .deny(&operation, &policy_revision, reason.into())
                    .unwrap());
            } else {
                assert!(cp
                    .authorize(Grant {
                        authorization: operation,
                        policy_revision,
                        run,
                        round,
                        epoch,
                        scope,
                        call,
                        effect: EffectClass::NonIdempotent,
                        parallel: true,
                        host: Value::Null
                    })
                    .unwrap());
                assert!(matches!(
                    cp.advance(&owner).unwrap(),
                    Effect::Finished(Terminal::Budget)
                ));
            }
        }
        KernelSuppression::CutAnswer | KernelSuppression::Invalid => {}
    }
    cp.validate().unwrap();
    let expected = match cause {
        KernelSuppression::Control => SuppressionCause::Cancel(Id("cancel".into())),
        KernelSuppression::Budget => SuppressionCause::Budget,
        KernelSuppression::Policy => SuppressionCause::PolicyDenied(reason.into()),
        KernelSuppression::CutAnswer => SuppressionCause::Truncated,
        KernelSuppression::Invalid => SuppressionCause::InvalidArguments(reason.into()),
    };
    assert_eq!(
        cp.tools[target].state,
        ToolState::Suppressed(expected.clone())
    );
    let (code, reason, is_error) = expected.projection();
    let mut turn = VisibleTurn::new(
        &cp,
        operation,
        round,
        intent,
        FinalSource::Message { index: 0, event },
    )
    .unwrap();
    let catalog = ToolCatalog::new([]).unwrap();
    let mut wire = Vec::new();
    let Some(ToolPlan::Final(position)) =
        drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
    else {
        panic!("final")
    };
    let mut cursor = ToolFinal::new(&cp, position).unwrap();
    while let Some(event) = cursor.next().unwrap() {
        wire.push(serde_json::to_value(event).unwrap());
    }
    turn.message_ended(&cp, position).unwrap();
    let end = serde_json::to_value(turn.end(&cp).unwrap()).unwrap();
    assert_eq!(
        wire.iter()
            .map(|v| v["type"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["tool_execution_skipped", "message_start", "message_end"]
    );
    assert_eq!(
        wire[0],
        json!({"type":"tool_execution_skipped","toolCallId":format!("call:{target}"),"toolName":"fixture","cause":code,"reason":reason,"isError":is_error})
    );
    assert_eq!(wire[1]["message"], wire[2]["message"]);
    assert_eq!(
        wire[2]["message"]["content"],
        json!([{"type":"text","text":reason}])
    );
    assert_eq!(wire[2]["message"]["timestamp"], 0);
    assert_eq!(wire[2]["message"]["isError"], is_error);
    assert!(wire[2]["message"].get("details").is_none());
    let expected = completed_message(&cp.tools[target]).unwrap();
    assert_eq!(end["toolResults"], json!([expected]));
    if matches!(cause, KernelSuppression::Invalid) {
        crate::codec::validate(&cp.messages[0]).unwrap();
        assert!(crate::codec::decode(&cp.messages[0]).is_err());
        assert!(crate::projection::decode(&cp.messages[0]).is_ok());
        assert!(crate::projection::decode_context(&cp).is_err());
        let display = crate::projection::display(&cp.messages[0]).unwrap();
        assert_eq!(
            serde_json::to_value(&display).unwrap()["content"][0]["arguments"],
            "{broken"
        );
        assert!(crate::codec::encode(Id("display".into()), &display).is_err());
    }
    if !cp.tools[target].paired {
        assert!(cp.pair_tools(&owner).unwrap());
    }
    if matches!(cause, KernelSuppression::Invalid) {
        let original = cp.messages[0].clone();
        let context = crate::projection::decode_context(&cp).unwrap();
        assert_eq!(
            serde_json::to_value(&context[0]).unwrap()["content"][0]["arguments"],
            json!({})
        );
        let round_trip =
            serde_json::from_value(serde_json::to_value(&context[0]).unwrap()).unwrap();
        assert!(crate::codec::encode(Id("replay".into()), &round_trip).is_err());
        assert_eq!(cp.messages[0], original);
        assert!(
            matches!(&original.content[0], Content::ToolCall(c) if matches!(&c.arguments, Arguments::Invalid{ raw,.. } if raw == "{broken"))
        );
        let mut wrong = cp.clone();
        let Content::ToolResult { call, .. } = &mut wrong.messages[1].content[0] else {
            panic!("result")
        };
        call.0 = "other".into();
        assert!(crate::projection::decode_context(&wrong).is_err());
        wrong = cp.clone();
        wrong.messages[1].metadata.remove(SUPPRESSION_METADATA);
        assert!(crate::projection::decode_context(&wrong).is_ok());
        for code in [json!("policy_denied"), json!("unknown"), json!(true)] {
            wrong.messages[1]
                .metadata
                .insert(SUPPRESSION_METADATA.into(), code);
            assert!(crate::projection::decode_context(&wrong).is_err());
        }
        wrong = cp.clone();
        let Content::ToolResult { value, error, .. } = &mut wrong.messages[1].content[0] else {
            panic!("result")
        };
        *value = json!("different display prose");
        *error = false;
        assert!(crate::codec::validate(&wrong.messages[1]).is_err());
        assert!(crate::projection::decode_context(&wrong).is_err());
        let Content::ToolResult { error, .. } = &mut wrong.messages[1].content[0] else {
            panic!("result")
        };
        *error = true;
        assert!(crate::projection::decode_context(&wrong).is_ok());
        wrong.messages[0]
            .metadata
            .insert(SUPPRESSION_METADATA.into(), json!("invalid_arguments"));
        assert!(crate::projection::display(&wrong.messages[0]).is_err());
        wrong = cp.clone();
        let other = wrong.messages[0].clone();
        wrong.messages.insert(1, other);
        assert!(crate::projection::decode_context(&wrong).is_err());
    }
    let paired = cp
        .messages
        .iter()
        .find(|m| m.id.0 == format!("{run}:{round}:call:{target}:result"))
        .unwrap();
    assert_eq!(
        serde_json::to_value(crate::projection::decode(paired).unwrap()).unwrap(),
        wire[2]["message"]
    );
    assert!(
        drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel)
            .unwrap()
            .is_none()
    );
}
#[test]
fn kernel_control_suppression_has_skip_message_and_turn() {
    assert_kernel_suppression(KernelSuppression::Control, "");
}
#[test]
fn kernel_budget_suppression_has_skip_message_and_turn() {
    assert_kernel_suppression(KernelSuppression::Budget, "");
}
#[test]
fn kernel_policy_suppression_has_skip_message_and_turn() {
    assert_kernel_suppression(KernelSuppression::Policy, "fixture policy denial");
}
#[test]
fn kernel_cut_answer_suppression_has_skip_message_and_turn() {
    assert_kernel_suppression(KernelSuppression::CutAnswer, "");
}
#[test]
fn malformed_arguments_render_a_skip_without_a_start() {
    assert_kernel_suppression(KernelSuppression::Invalid, "invalid object");
}

#[test]
fn every_skip_cause_has_the_public_code_reason_and_flag() {
    use SuppressionCause as S;
    let cases = [
        (
            S::Steer(Id("private".into())),
            "control_steer",
            "The tool did not run because the turn was redirected.",
            false,
        ),
        (
            S::Cancel(Id("private".into())),
            "control_cancel",
            "The tool did not run because the turn was cancelled.",
            false,
        ),
        (
            S::Budget,
            "budget",
            "The tool did not run because the tool budget was exhausted.",
            true,
        ),
        (
            S::Truncated,
            "truncated",
            "The tool did not run because the model response was truncated.",
            true,
        ),
        (
            S::InvalidArguments("bad".into()),
            "invalid_arguments",
            "bad",
            true,
        ),
        (
            S::PolicyDenied("denied".into()),
            "policy_denied",
            "denied",
            true,
        ),
        (
            S::UnknownTool("unknown".into()),
            "preflight_unknown_tool",
            "unknown",
            true,
        ),
        (
            S::ToolWithheld("withheld".into()),
            "tool_withheld",
            "withheld",
            true,
        ),
        (
            S::InvalidParameters("parameters".into()),
            "preflight_arguments",
            "parameters",
            true,
        ),
        (
            S::CheckFailed("check".into()),
            "preflight_check",
            "check",
            true,
        ),
        (
            S::AuthorizationUnavailable,
            "authorization_unavailable",
            "The tool did not run because authorization ended without a decision.",
            true,
        ),
        (
            S::Legacy("private legacy text".into()),
            "legacy",
            "The tool did not run. The original reason is unavailable.",
            true,
        ),
    ];
    let (runtime, _owner, _, _) = tools();
    let mut cp = (*runtime.snapshot_shared().unwrap()).clone();
    let pos = ToolPosition {
        run: cp.run,
        round: cp.rounds,
        index: 0,
    };
    cp.tools[0].execution = None;
    for (cause, code, reason, is_error) in cases {
        cp.tools[0].state = ToolState::Suppressed(cause);
        let mut cursor = ToolFinal::new(&cp, pos).unwrap();
        assert_eq!(
            serde_json::to_value(cursor.next().unwrap().unwrap()).unwrap(),
            json!({"type":"tool_execution_skipped","toolCallId":"call:0","toolName":"fixture","cause":code,"reason":reason,"isError":is_error})
        );
        for tag in ["message_start", "message_end"] {
            let event = serde_json::to_value(cursor.next().unwrap().unwrap()).unwrap();
            assert_eq!(event["type"], tag);
            assert_eq!(event["message"]["content"][0]["text"], reason);
            assert_eq!(event["message"]["isError"], is_error);
        }
        assert!(cursor.next().unwrap().is_none());
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_kernel_suppression_matches_paired_projection(reason in "(?s).{0,128}") {
        assert_kernel_suppression(KernelSuppression::Policy, &reason);
    }
}
