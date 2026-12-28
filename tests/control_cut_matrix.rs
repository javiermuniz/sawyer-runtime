//! These tests exercise the kernel after a valid model answer. The controller tests cover cancellation during the request.
#![allow(clippy::unwrap_used)]
use sawyer_runtime::{checkpoint::*, protocol::*};
use serde_json::json;
fn message(role: Role) -> Message {
    Message {
        id: Id("payload".into()),
        role,
        content: vec![Content::Text("redirect".into())],
        metadata: Default::default(),
    }
}
fn controls() -> [ControlKind; 6] {
    [
        ControlKind::Steer(message(Role::User).into()),
        ControlKind::Cancel,
        ControlKind::Pause,
        ControlKind::Resume,
        ControlKind::FollowUp(message(Role::User).into()),
        ControlKind::Observation(
            sawyer_runtime::input::external(
                Id("external".into()),
                "source".into(),
                "observation".into(),
            )
            .into(),
        ),
    ]
}
fn admit(cp: &mut Checkpoint, kind: ControlKind) {
    cp.admit(
        AdmittedControl {
            id: Id("new".into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "fixture".into(),
            kind,
        },
        Durability::Volatile,
    )
    .unwrap();
}
fn at(phase: &str, sibling: bool) -> (Checkpoint, OwnerToken) {
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            parallel: 2,
            ..Limits::default()
        },
    );
    let owner = cp.claim_owner().unwrap();
    let Effect::Model {
        operation: model, ..
    } = cp.advance(&owner).unwrap()
    else {
        panic!("model")
    };
    let mut reply = message(Role::Assistant);
    reply.id = Id("answer".into());
    let call = |id: &str| {
        Content::ToolCall(Call {
            id: Id(id.into()),
            name: "team_list".into(),
            arguments: Arguments::Complete(json!({})),
            metadata: Default::default(),
        })
    };
    reply.content = if sibling {
        vec![call("reserved"), call("call")]
    } else {
        vec![call("call")]
    };
    cp.model_result(
        &model,
        ModelResult {
            message: reply,
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    if sibling {
        let g = authorization(&mut cp, &owner);
        assert!(cp.authorize(g).unwrap());
        assert!(matches!(cp.advance(&owner).unwrap(), Effect::Execute(_)));
    }
    if phase == "pending" {
        return (cp, owner);
    }
    let grant = authorization(&mut cp, &owner);
    if phase == "authorizing" {
        return (cp, owner);
    }
    if phase == "waiting" {
        assert!(cp
            .wait_approval(&grant.authorization, &grant.policy_revision)
            .unwrap());
        return (cp, owner);
    }
    assert!(cp.authorize(grant).unwrap());
    if phase == "prepared" {
        return (cp, owner);
    }
    let Effect::Execute(dispatch) = cp.advance(&owner).unwrap() else {
        panic!("reservation")
    };
    if phase != "reserved" {
        let result = if phase == "done" {
            ToolOutcome::Completed {
                value: json!("ok"),
                error: false,
                terminate: false,
            }
        } else {
            ToolOutcome::Uncertain {
                reason: "unknown".into(),
            }
        };
        assert!(cp.tool_result(&dispatch, result).unwrap());
    }
    (cp, owner)
}

fn authorization(cp: &mut Checkpoint, owner: &OwnerToken) -> Grant {
    let Effect::Authorize {
        run,
        round,
        epoch,
        scope,
        call,
        operation,
        policy_revision,
    } = cp.advance(owner).unwrap()
    else {
        panic!("authorization")
    };
    Grant {
        authorization: operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
        effect: EffectClass::NonIdempotent,
        parallel: true,
        host: Default::default(),
    }
}
#[test]
fn six_controls_at_seven_tool_boundaries() {
    for phase in [
        "pending",
        "authorizing",
        "waiting",
        "prepared",
        "reserved",
        "done",
        "uncertain",
    ] {
        for sibling in [false, true] {
            for control in controls() {
                let (mut cp, owner) = at(phase, sibling);
                let i = usize::from(sibling);
                let first = cp.tools[0].clone();
                let epoch = cp.epoch;
                let cause = match &control {
                    ControlKind::Steer(_) => Some(SuppressionCause::Steer(Id("new".into()))),
                    ControlKind::Cancel => Some(SuppressionCause::Cancel(Id("new".into()))),
                    _ => None,
                };
                let barrier = cause.is_some();
                let paused = matches!(control, ControlKind::Pause);
                let before = cp.tools[i].state.clone();
                admit(&mut cp, control);
                assert_eq!(cp.epoch, epoch + u64::from(barrier));
                assert_eq!(cp.paused, paused);
                cp.suppress_stale();
                if let Some(cause) =
                    cause.filter(|_| !matches!(phase, "reserved" | "done" | "uncertain"))
                {
                    assert_eq!(cp.tools[i].state, ToolState::Suppressed(cause));
                    assert!(cp.tools[i].execution.is_none());
                } else {
                    assert_eq!(cp.tools[i].state, before);
                }
                if phase == "prepared" {
                    assert_eq!(
                        cp.reserve_call(&owner, i).unwrap().is_some(),
                        !paused && !barrier
                    );
                }
                if sibling {
                    assert_eq!(cp.tools[0], first);
                }
                cp.validate().unwrap();
            }
        }
    }
}

#[path = "support/control_matrix_trace.rs"]
mod trace;
