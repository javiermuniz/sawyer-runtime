use super::*;
use crate::controller::{
    catalog::ToolCatalog,
    drain::{self, ToolPlan},
    presentation::PresentationState,
    render_tool::{self, ToolFinal},
    tool_result,
};
use sawyer_runtime::{checkpoint::Effect, protocol::*};
use sawyer_runtime_interfaces::{ToolCompletion, ToolExecutionMode, ToolOutput};
use serde_json::{json, Value};

fn turn(cp: &Checkpoint) -> VisibleTurn {
    let (intent, operation, round) = cp
        .events
        .iter()
        .enumerate()
        .find_map(|(index, event)| match &event.kind {
            EventKind::ModelIntent {
                operation, round, ..
            } => Some((index, operation.clone(), *round)),
            _ => None,
        })
        .unwrap();
    let event = cp.events.iter().position(|event| matches!(&event.kind,EventKind::ModelResult{operation: op,..} if op == &operation)).unwrap();
    VisibleTurn::new(
        cp,
        operation,
        round,
        intent,
        FinalSource::Message { index: 0, event },
        None,
    )
    .unwrap()
}

fn outcome(dispatch: &Dispatch) -> ToolOutcome {
    tool_result::complete(
        &dispatch.grant.call,
        ToolCompletion::Known {
            output: ToolOutput {
                content: ToolOutput::text(&dispatch.grant.call.id.0).content,
                details: Value::Null,
                terminate: false,
            },
            error: false,
        },
        || 123,
    )
    .unwrap()
}

fn drain(cp: &Checkpoint, state: &mut PresentationState, turn: &mut VisibleTurn) -> Vec<Value> {
    let catalog = ToolCatalog::new([]).unwrap();
    let mut emitted_results = vec![];
    while let Some(plan) =
        drain::next_tool(state, cp, &catalog, ToolExecutionMode::Parallel).unwrap()
    {
        if let ToolPlan::Final(position) = plan {
            let receipt = ToolFinal::new(cp, position).unwrap();
            for event in receipt.events() {
                if let AgentEvent::MessageEnd {
                    message: sawyer_runtime_messages::Message::ToolResult(message),
                } = event
                {
                    emitted_results.push(serde_json::to_value(&message).unwrap());
                    turn.message_ended(cp, position, message.into()).unwrap();
                }
            }
        }
    }
    emitted_results
}

#[test]
fn unpaired_cancel_turn_contains_only_results_with_a_message_end() {
    let (runtime, owner, mut state, dispatches) = render_tool::tests::tools();
    let mut visible = turn(&runtime.snapshot_shared().unwrap());
    runtime
        .transaction(|cp| {
            cp.tool_result(&dispatches[0], outcome(&dispatches[0]))?;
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
    let messages = drain(&cp, &mut state, &mut visible);
    let event = serde_json::to_value(visible.end(&cp).unwrap()).unwrap();
    assert_eq!(event["toolResults"], json!(messages));
    assert_eq!(event["toolResults"].as_array().unwrap().len(), 1);
    assert_eq!(event["toolResults"][0]["toolCallId"], "call:0");
    assert!(event["toolResults"][0]
        .get("details")
        .is_some_and(Value::is_null));
    assert_eq!(
        event["message"],
        serde_json::to_value(crate::projection::decode(&cp.messages[0]).unwrap()).unwrap()
    );
    assert_eq!(
        cp.messages.len(),
        1,
        "no pairing was needed to build the turn"
    );
}

#[test]
fn resumed_turn_does_not_add_old_done_results_when_later_pairing_reveals_them() {
    let (runtime, owner, _, dispatches) = render_tool::tests::tools();
    runtime
        .transaction(|cp| cp.tool_result(&dispatches[0], outcome(&dispatches[0])))
        .unwrap();
    let cp = runtime.snapshot_shared().unwrap();
    let mut state = PresentationState::bind(&cp);
    let mut visible = turn(&cp); // Context only; no assistant message replay.
    owner
        .complete_and_advance(|cp| {
            cp.tool_result(&dispatches[1], outcome(&dispatches[1]))?;
            Ok(None)
        })
        .unwrap();
    let cp = runtime.snapshot_shared().unwrap();
    let messages = drain(&cp, &mut state, &mut visible);
    let event = serde_json::to_value(visible.end(&cp).unwrap()).unwrap();
    assert_eq!(event["toolResults"], json!(messages));
    assert_eq!(event["toolResults"].as_array().unwrap().len(), 1);
    assert_eq!(event["toolResults"][0]["toolCallId"], "call:1");
    assert_eq!(
        cp.messages.iter().filter(|m| m.role == Role::Tool).count(),
        2
    );
}

#[test]
fn turn_refuses_wrong_positions_and_does_not_add_selected_but_unemitted_finals() {
    let (runtime, _owner, mut state, dispatches) = render_tool::tests::tools();
    for dispatch in &dispatches {
        runtime
            .transaction(|cp| cp.tool_result(dispatch, outcome(dispatch)))
            .unwrap();
    }
    let cp = runtime.snapshot_shared().unwrap();
    let mut visible = turn(&cp);
    let p = ToolPosition {
        run: cp.run,
        round: cp.rounds,
        index: 0,
    };
    let message = ToolFinal::new(&cp, p).unwrap().message;
    assert!(visible
        .message_ended(
            &cp,
            ToolPosition {
                run: p.run + 1,
                ..p
            },
            message.clone(),
        )
        .is_err());
    assert!(visible
        .message_ended(
            &cp,
            ToolPosition {
                round: p.round + 1,
                ..p
            },
            message.clone(),
        )
        .is_err());
    let catalog = ToolCatalog::new([]).unwrap();
    while matches!(
        drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap(),
        Some(ToolPlan::Start(_))
    ) {}
    assert!(
        state.presented_or_old(&cp, 0).unwrap(),
        "the loop above selected the first final"
    );
    let event = serde_json::to_value(visible.end(&cp).unwrap()).unwrap();
    assert_eq!(
        event["toolResults"],
        json!([]),
        "selection alone does not prove MessageEnd delivery"
    );
    let mut visible = turn(&cp);
    visible.message_ended(&cp, p, message.clone()).unwrap();
    assert!(visible.message_ended(&cp, p, message).is_err());
}

proptest::proptest! {
    #[test]
    fn prop_turn_results_equal_emitted_receipts_before_and_after_pairing(
        text in ".{0,64}", detail in proptest::option::of(".{0,32}"), error in proptest::bool::ANY, timestamp in proptest::num::i64::ANY,
    ) {
        let (runtime, owner, mut state, dispatches) = render_tool::tests::tools();
        for dispatch in dispatches.iter().rev() {
            let output = ToolOutput {
                content: ToolOutput::text(text.clone()).content,
                details: detail.as_ref().map_or(Value::Null, |s| json!({"value": s})),
                terminate: false,
            };
            let result = tool_result::complete(&dispatch.grant.call, ToolCompletion::Known {output,error}, || timestamp).unwrap();
            runtime.transaction(|cp| cp.tool_result(dispatch, result)).unwrap();
        }
        let cp = runtime.snapshot_shared().unwrap();
        let mut before = turn(&cp);
        let messages = drain(&cp, &mut state, &mut before);
        let mut after = turn(&cp);
        for index in 0..2 {
            let position = ToolPosition { run: cp.run, round: cp.rounds, index };
            let message = ToolFinal::new(&cp, position).unwrap().message;
            after.message_ended(&cp, position, message).unwrap();
        }
        let before = serde_json::to_value(before.end(&cp).unwrap()).unwrap();
        runtime.transaction(|cp| {cp.pair_tools(owner.token())?; Ok(())}).unwrap();
        let cp = runtime.snapshot_shared().unwrap();
        let after = serde_json::to_value(after.end(&cp).unwrap()).unwrap();
        proptest::prop_assert_eq!(&before, &after);
        proptest::prop_assert_eq!(&before["toolResults"], &json!(messages));
    }
}

#[test]
fn combined_pair_and_steer_projection_matches_native_wire_through_next_user() {
    use crate::controller::{
        message_cursor::{MessageCursor, MessagePlan},
        render_model::ModelSurface,
    };
    use sawyer_runtime_messages::Message;
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/steer_tool_order.json")).unwrap();
    let first = serde_json::from_value(fixture["first"].clone()).unwrap();
    let (runtime, owner, mut state, dispatches) = render_tool::tests::tools_with_assistant(first);
    let cp = runtime.snapshot_shared().unwrap();
    let mut cursor = MessageCursor::bind(&state);
    let mut visible = turn(&cp);
    let mut wire = vec![];
    assert_eq!(cursor.next(&cp, &state).unwrap(), MessagePlan::Message(0));
    let mut model = ModelSurface::default();
    let receipt = model
        .committed(&cp, &visible.operation, visible.source, None)
        .unwrap();
    for e in receipt.events() {
        wire.push(serde_json::to_value(e).unwrap());
    }
    let catalog = ToolCatalog::new([]).unwrap();
    for _ in 0..2 {
        let Some(ToolPlan::Start(p)) =
            drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
        else {
            panic!("start")
        };
        wire.push(serde_json::to_value(render_tool::start(&cp, p).unwrap()).unwrap());
    }
    let steer: Message = serde_json::from_value(fixture["wire"][15]["message"].clone()).unwrap();
    runtime
        .admit(AdmittedControl {
            id: Id("steer-control".into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind: ControlKind::Steer(
                crate::codec::encode(Id("steer".into()), &steer)
                    .unwrap()
                    .into(),
            ),
        })
        .unwrap();
    for (index, dispatch) in dispatches.iter().enumerate() {
        let result = tool_result::complete(
            &dispatch.grant.call,
            ToolCompletion::Known {
                output: ToolOutput::text("done"),
                error: false,
            },
            || fixture["tool_clocks"][index].as_i64().unwrap(),
        )
        .unwrap();
        owner
            .complete_and_advance(|cp| {
                cp.tool_result(dispatch, result)?;
                Ok(None)
            })
            .unwrap();
    }
    let cp = runtime.snapshot_shared().unwrap();
    assert_eq!(cp.rounds, 2);
    for _ in 0..2 {
        let MessagePlan::ToolBarrier(p) = cursor.next(&cp, &state).unwrap() else {
            panic!("barrier")
        };
        assert_eq!(
            drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap(),
            Some(ToolPlan::Final(p))
        );
        let receipt = ToolFinal::new(&cp, p).unwrap();
        let message = receipt.message.clone();
        for event in receipt.events() {
            let ended = matches!(event, AgentEvent::MessageEnd { .. });
            wire.push(serde_json::to_value(event).unwrap());
            if ended {
                visible.message_ended(&cp, p, message.clone()).unwrap();
            }
        }
    }
    // Boundary placement is the test driver's explicit implementation of the
    // reviewed drain contract. The complete owned event pump is still owed.
    wire.push(serde_json::to_value(visible.end(&cp).unwrap()).unwrap());
    wire.push(serde_json::to_value(AgentEvent::TurnStart).unwrap());
    let MessagePlan::Message(index) = cursor.next(&cp, &state).unwrap() else {
        panic!("user")
    };
    let message = crate::projection::decode(&cp.messages[index]).unwrap();
    wire.push(
        serde_json::to_value(AgentEvent::MessageStart {
            message: message.clone(),
        })
        .unwrap(),
    );
    wire.push(serde_json::to_value(AgentEvent::MessageEnd { message }).unwrap());
    assert_eq!(wire, fixture["wire"].as_array().unwrap()[2..16]);
    assert_eq!(model.rejected_frames(), 0);
}

#[test]
fn released_empty_tools_bind_no_work_and_a_fresh_successor() {
    let (runtime, owner, mut state, dispatches) = render_tool::tests::tools();
    for dispatch in &dispatches {
        runtime
            .transaction(|cp| cp.tool_result(dispatch, outcome(dispatch)))
            .unwrap();
    }
    runtime
        .transaction(|cp| {
            cp.pair_tools(owner.token())?;
            cp.admit(
                AdmittedControl {
                    id: Id("stop".into()),
                    lane: cp.lane.clone(),
                    scope: cp.scope.clone(),
                    principal: "person".into(),
                    kind: ControlKind::Cancel,
                },
                Durability::Volatile,
            )?;
            Ok(())
        })
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
    let finished = runtime.snapshot_shared().unwrap();
    drop(owner);
    let released = runtime.snapshot_shared().unwrap();
    assert!(released.tools.is_empty());
    let mut visible = turn(&finished);
    assert_eq!(drain(&finished, &mut state, &mut visible).len(), 2);
    assert_eq!(
        serde_json::to_value(visible.end(&finished).unwrap()).unwrap()["toolResults"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    let catalog = ToolCatalog::new([]).unwrap();
    let mut owner = runtime.claim().unwrap();
    assert!(!owner.start_successor().unwrap());
    let idle = runtime.snapshot_shared().unwrap();
    let mut bound = PresentationState::bind(&idle);
    assert_eq!(bound.message_baseline(), idle.messages.len());
    assert!(!bound.began());
    assert!(
        drain::next_tool(&mut bound, &idle, &catalog, ToolExecutionMode::Parallel)
            .unwrap()
            .is_none()
    );
    runtime
        .admit(AdmittedControl {
            id: Id("fresh".into()),
            lane: idle.lane.clone(),
            scope: idle.scope.clone(),
            principal: "person".into(),
            kind: ControlKind::Steer(
                crate::codec::encode(
                    Id("fresh".into()),
                    &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
                        content: sawyer_runtime_messages::UserContent::Text("new".into()),
                        timestamp: 0,
                    }),
                )
                .unwrap()
                .into(),
            ),
        })
        .unwrap();
    assert!(owner.start_successor().unwrap());
    let next = runtime.snapshot_shared().unwrap();
    let mut bound = PresentationState::bind(&next);
    assert!(bound.began());
    assert_eq!(bound.message_baseline(), next.messages.len());
    assert!(
        drain::next_tool(&mut bound, &next, &catalog, ToolExecutionMode::Parallel)
            .unwrap()
            .is_none()
    );
}
