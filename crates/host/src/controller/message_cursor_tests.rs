use super::*;
use crate::controller::{
    catalog::ToolCatalog,
    drain::{self, ToolPlan},
    render_tool, tool_result,
};
use sawyer_runtime::protocol::*;
use sawyer_runtime_interfaces::{ToolCompletion, ToolExecutionMode, ToolOutput};
use sawyer_runtime_messages::{Message as TypedMessage, UserContent, UserMessage};
use serde_json::json;
fn outcome(call: &Call) -> ToolOutcome {
    tool_result::complete(
        call,
        ToolCompletion::Known {
            output: ToolOutput::text("done"),
            error: false,
        },
        || 123,
    )
    .unwrap()
}
#[test]
fn steer_after_combined_pair_and_reservation_cannot_overtake_old_finals() {
    let (runtime, owner, mut state, dispatches) = render_tool::tests::tools();
    let catalog = ToolCatalog::new([]).unwrap();
    let mut cursor = MessageCursor::bind(&state);
    let cp = runtime.snapshot_shared().unwrap();
    assert_eq!(cursor.next(&cp, &state).unwrap(), MessagePlan::Message(0));
    for index in 0..2 {
        let Some(ToolPlan::Start(position)) =
            drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
        else {
            panic!("start")
        };
        assert_eq!(position.index, index);
    }
    runtime
        .admit(AdmittedControl {
            id: Id("steer-control".into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind: ControlKind::Steer(
                crate::codec::encode(
                    Id("steer".into()),
                    &TypedMessage::User(UserMessage {
                        content: UserContent::Text("next input".into()),
                        timestamp: 123,
                    }),
                )
                .unwrap(),
            ),
        })
        .unwrap();
    for dispatch in &dispatches {
        owner
            .complete_and_advance(|cp| {
                cp.tool_result(dispatch, outcome(&dispatch.grant.call))?;
                Ok(None)
            })
            .unwrap();
    }
    let cp = runtime.snapshot_shared().unwrap();
    assert_eq!(cp.rounds, 2);
    assert!(matches!(
        cp.phase,
        sawyer_runtime::checkpoint::Phase::Model { round: 2, .. }
    ));
    assert_eq!(cp.messages.len(), 4);
    for index in 0..2 {
        let MessagePlan::ToolBarrier(position) = cursor.next(&cp, &state).unwrap() else {
            panic!("barrier")
        };
        assert_eq!(position.index, index);
        // Repeating the observation cannot move past the unpresented result.
        assert_eq!(
            cursor.next(&cp, &state).unwrap(),
            MessagePlan::ToolBarrier(position)
        );
        let Some(ToolPlan::Final(final_position)) =
            drain::next_tool(&mut state, &cp, &catalog, ToolExecutionMode::Parallel).unwrap()
        else {
            panic!("final")
        };
        assert_eq!(position, final_position);
        let mut final_cursor = render_tool::ToolFinal::new(&cp, position).unwrap();
        let mut events = vec![];
        while let Some(e) = final_cursor.next().unwrap() {
            events.push(serde_json::to_value(e).unwrap());
        }
        assert_eq!(events.last().unwrap()["type"], "message_end");
    }
    assert_eq!(cursor.next(&cp, &state).unwrap(), MessagePlan::Message(3));
    assert_eq!(cp.messages[3].id.0, "steer");
    assert_eq!(cursor.next(&cp, &state).unwrap(), MessagePlan::CaughtUp);
}
#[test]
fn resumed_cursor_skips_old_paired_result_and_waits_for_new_result() {
    let (runtime, owner, _old_state, dispatches) = render_tool::tests::tools();
    runtime
        .transaction(|cp| cp.tool_result(&dispatches[0], outcome(&dispatches[0].grant.call)))
        .unwrap();
    let initial = runtime.snapshot_shared().unwrap();
    let mut state = PresentationState::bind(&initial);
    let mut cursor = MessageCursor::bind(&state);
    let catalog = ToolCatalog::new([]).unwrap();
    assert_eq!(
        cursor.next(&initial, &state).unwrap(),
        MessagePlan::CaughtUp
    );
    owner
        .complete_and_advance(|cp| {
            cp.tool_result(&dispatches[1], outcome(&dispatches[1].grant.call))?;
            Ok(None)
        })
        .unwrap();
    let cp = runtime.snapshot_shared().unwrap();
    let MessagePlan::ToolBarrier(position) = cursor.next(&cp, &state).unwrap() else {
        panic!("new result")
    };
    assert_eq!(position.index, 1);
    assert!(
        matches!(drain::next_tool(&mut state,&cp,&catalog,ToolExecutionMode::Parallel).unwrap(),Some(ToolPlan::Start(p)) if p==position)
    );
    assert!(
        matches!(drain::next_tool(&mut state,&cp,&catalog,ToolExecutionMode::Parallel).unwrap(),Some(ToolPlan::Final(p)) if p==position)
    );
    assert_eq!(cursor.next(&cp, &state).unwrap(), MessagePlan::CaughtUp);
}
#[test]
fn unattributed_tool_message_is_an_error_not_a_skipped_barrier() {
    let (runtime, _owner, state, _) = render_tool::tests::tools();
    let mut cursor = MessageCursor::bind(&state);
    let mut cp = runtime.snapshot().unwrap();
    assert_eq!(cursor.next(&cp, &state).unwrap(), MessagePlan::Message(0));
    cp.messages.push(Message {
        id: Id("not-a-paired-result".into()),
        role: Role::Tool,
        content: vec![Content::ToolResult {
            call: Id("call:0".into()),
            value: json!("unexpected"),
            error: false,
        }],
        metadata: Default::default(),
    });
    assert!(cursor
        .next(&cp, &state)
        .unwrap_err()
        .contains("without its record"));
}
