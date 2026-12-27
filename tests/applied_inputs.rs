#![allow(clippy::unwrap_used)]
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    context::ContextAnswer,
    edits::{AdmittedEdit, EditKind},
    input,
    protocol::*,
    records::Record,
    repository::migration::StoredCheckpoint,
};
use serde_json::json;
use std::sync::Arc;

fn admit(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind,
    }
}
fn message(text: &str) -> Message {
    Message {
        id: Id("same-id".into()),
        role: Role::User,
        content: vec![
            Content::Text(text.into()),
            Content::Image {
                mime: "image/png".into(),
                source: json!({"data":"YWJj"}),
            },
        ],
        metadata: [("signature".into(), json!([1, 2, 3]))].into(),
    }
}
fn steer(text: &str) -> AdmittedControl {
    admit(text, ControlKind::Steer(message(text).into()))
}
fn body(c: &ControlRecord) -> &Record<Message> {
    match &c.kind {
        ControlKind::Steer(m) | ControlKind::FollowUp(m) | ControlKind::Observation(m) => m,
        _ => panic!("expected message control"),
    }
}
fn check_shared(cp: &Checkpoint, control: usize, message: usize) {
    assert!(cp.controls[control].applied);
    assert!(Arc::ptr_eq(
        body(&cp.controls[control]).as_arc(),
        cp.messages.records()[message].as_arc()
    ));
}
fn seed() -> Checkpoint {
    Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default())
}
fn edit(cp: &mut Checkpoint, kind: EditKind) {
    cp.edit(
        AdmittedEdit {
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "operator".into(),
            target: cp.edit_target(),
            kind,
            host: Default::default(),
        },
        Durability::RestartSafe,
    )
    .unwrap();
}

#[test]
fn applying_a_control_preserves_the_original_arc_until_either_side_changes() {
    let mut cp = seed();
    let original = Arc::new(message("shared"));
    let input = ControlKind::Steer(Record::from_arc(original.clone()));
    let payload = serde_json::to_string(&*original).unwrap();
    assert_eq!(
        serde_json::to_string(&input).unwrap(),
        format!(r#"{{"Steer":{payload}}}"#)
    );
    cp.admit(admit("first", input), Durability::Volatile)
        .unwrap();
    let owner = cp.claim_owner().unwrap();
    cp.advance(&owner).unwrap();
    check_shared(&cp, 0, 0);
    assert!(Arc::ptr_eq(&original, cp.messages.records()[0].as_arc()));
    let ControlKind::Steer(control) = &mut cp.controls[0].kind else {
        panic!()
    };
    control.content.clear();
    assert!(!Arc::ptr_eq(&original, control.as_arc()));
    assert_eq!(cp.messages[0], *original);
}

#[test]
fn applied_inputs_keep_the_exact_admission_across_reopen_fork_and_edit() {
    let mut cp = seed();
    let d = Durability::RestartSafe;
    cp.admit(
        admit("follow", ControlKind::FollowUp(message("follow").into())),
        d.clone(),
    )
    .unwrap();
    cp.admit(steer("first"), d.clone()).unwrap();
    cp.admit(steer("other"), d.clone()).unwrap();
    cp.admit(
        admit(
            "mail",
            ControlKind::Observation(
                input::external(Id("mail".into()), "sender".into(), "post".into()).into(),
            ),
        ),
        d.clone(),
    )
    .unwrap();
    let owner = cp.claim_owner().unwrap();
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!()
    };
    assert!(!cp.controls[0].applied);
    cp.model_result(
        &operation,
        ModelResult {
            message: Message {
                role: Role::Assistant,
                ..message("answer")
            },
            truncated: false,
            usage: json!(null),
        },
    )
    .unwrap();
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
    for (c, i) in [(0, 4), (1, 0), (2, 1), (3, 2)] {
        check_shared(&cp, c, i);
    }
    // Logical JSON keeps the original bodies for older readers.
    let bytes = serde_json::to_vec(&cp).unwrap();
    let mut cp = StoredCheckpoint::decode(&bytes)
        .unwrap()
        .checkpoint()
        .clone();
    for (c, i) in [(0, 4), (1, 0), (2, 1), (3, 2)] {
        check_shared(&cp, c, i);
    }
    assert_eq!(serde_json::to_vec(&cp).unwrap(), bytes);
    let receipt = cp.admit(steer("first"), d.clone()).unwrap();
    assert!(receipt.applied);
    for change in 0..7 {
        let mut attempt = steer("first");
        let ControlKind::Steer(m) = &mut attempt.kind else {
            panic!()
        };
        match change {
            0 => m.content[0] = Content::Text("other".into()),
            1 => {
                m.content[1] = Content::Image {
                    mime: "image/png".into(),
                    source: json!({"data":"YWJk"}),
                }
            }
            2 => m.metadata.clear(),
            3 => m.id = Id("other".into()),
            4 => attempt.kind = ControlKind::FollowUp(m.clone()),
            5 => attempt.principal = "another".into(),
            _ => m.content.reverse(),
        }
        assert!(matches!(cp.admit(attempt, d.clone()), Err(Error::Conflict)));
    }
    let mut fork = cp
        .fork(Id("fork".into()), Id("stop".into()), "operator")
        .unwrap();
    check_shared(&fork, 1, 0);
    edit(
        &mut fork,
        EditKind::Retract {
            settings: json!(null),
        },
    );
    check_shared(&fork, 0, 4);
    edit(&mut fork, EditKind::erase());
    assert!(fork.messages.is_empty());
    assert!(matches!(
        fork.controls[1].kind,
        ControlKind::Erased(ControlClass::Steer)
    ));
    assert!(!serde_json::to_string(&fork).unwrap().contains("YWJj"));
    check_shared(&cp, 1, 0);
}

#[test]
fn history_and_audit_detach_independently_and_compaction_preserves_the_body() {
    let mut cp = seed();
    cp.configure_context(vec![], 1).unwrap();
    cp.admit(steer("first"), Durability::Volatile).unwrap();
    let owner = cp.claim_owner().unwrap();
    let Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
        panic!()
    };
    cp.context_result(&request, ContextAnswer::Unchanged)
        .unwrap();
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!()
    };
    cp.model_result(
        &operation,
        ModelResult {
            message: Message {
                role: Role::Assistant,
                ..message("reply")
            },
            truncated: false,
            usage: json!(null),
        },
    )
    .unwrap();
    cp.admit(steer("next"), Durability::Volatile).unwrap();
    let Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
        panic!()
    };
    cp.context_result(
        &request,
        ContextAnswer::Compacted {
            start: 0,
            cut: 1,
            summary: vec![message("summary")],
        },
    )
    .unwrap();
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
    check_shared(&cp, 0, 0);
    assert!(
        cp.admit(steer("first"), Durability::Volatile)
            .unwrap()
            .applied
    );
    let mut copy = cp.clone();
    copy.messages[0].content.clear();
    assert_eq!(body(&copy.controls[0]), &message("first"));
    copy.controls[1].kind = ControlKind::Erased(ControlClass::Steer);
    assert_eq!(copy.messages[2], message("next"));
    check_shared(&cp, 1, 2);
    let record = &cp.messages.records()[0];
    assert!(Arc::ptr_eq(record.as_arc(), record.clone().as_arc()));
    assert_eq!(record.clone().into_inner(), message("first"));
}
