//! The kernel checks the host's pending-input attestation, not opaque archive bytes.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::conformance::canonical;

use proptest::prelude::*;
use sawyer_runtime::{checkpoint::Checkpoint, edits::*, protocol::*};
use serde_json::json;

fn message(id: &str) -> Message {
    Message {
        id: Id(id.into()),
        role: Role::User,
        content: vec![Content::Text(format!("prompt {id}"))],
        metadata: Default::default(),
    }
}

// Expected membership comes from fixture tags, independently of the kernel's
// ControlKind classifier. Every case includes all eight kinds and two pending
// prompts, so every malformed attestation (including reorder) is exercised.
fn fixture(flags: [(bool, bool); 8]) -> (Checkpoint, Vec<Id>) {
    let mut cp = Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        ImportedHistory::new(vec![], vec![]).unwrap(),
        Limits::default(),
    );
    cp.host = json!({"test.archive":"retained"}).into();
    let mut expected = Vec::new();
    for index in 0..10 {
        let id = Id(format!("control-{index}"));
        let (applied, mut closed) = flags.get(index).copied().unwrap_or((false, false));
        let kind = match index {
            0 | 8 => ControlKind::Steer(message(&id.0).into()),
            1 | 9 => ControlKind::FollowUp(message(&id.0).into()),
            2 => ControlKind::Observation(
                sawyer_runtime::input::external(id.clone(), "agent".into(), "observation".into())
                    .into(),
            ),
            3 => ControlKind::Retry(json!({"model":"fixture"})),
            4 => {
                // An actionable erased receipt is invalid in every checkpoint.
                closed |= !applied;
                ControlKind::Erased(ControlClass::FollowUp)
            }
            5 => ControlKind::Pause,
            6 => ControlKind::Resume,
            7 => ControlKind::Cancel,
            _ => unreachable!(),
        };
        if matches!(index, 0 | 1 | 8 | 9) && !applied && !closed {
            expected.push(id.clone());
        }
        cp.controls.push(ControlRecord {
            barrier_epoch: None,
            run_bound: false,
            id,
            admission_run: cp.run,
            closed,
            run: cp.run,
            sequence: index as u64 + 1,
            principal: "operator".into(),
            scope: cp.scope.clone(),
            kind,
            applied,
        });
    }
    cp.next_control = 10;
    cp.validate().unwrap();
    (cp, expected)
}

fn preserve(cp: &Checkpoint, sealed_inputs: Vec<Id>) -> AdmittedEdit {
    AdmittedEdit {
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "operator".into(),
        target: cp.edit_target(),
        kind: EditKind::Clear {
            disposition: HistoryDisposition::Preserve,
            branch_observations: Default::default(),
            sealed_inputs,
        },
        // A deliberately opaque fixture: this test makes no claim that an ID
        // attestation alone proves the host encoded the corresponding message.
        host: json!({"test.archive":"candidate"}).into(),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_history_edit_event_roundtrip(choice in 0..3u8, retained in 0..1000usize) {
        let kind = match choice {
            0 => HistoryEdit::Clear(HistoryDisposition::Erase),
            1 => HistoryEdit::Clear(HistoryDisposition::Preserve),
            _ => HistoryEdit::Retract,
        };
        let event = EventKind::HistoryEdited { kind, retained };
        let bytes = serde_json::to_vec(&event).unwrap();
        prop_assert_eq!(serde_json::from_slice::<EventKind>(&bytes).unwrap(), event);
        // An old boolean or omitted kind never defaults to either disposition.
        let legacy = json!({"HistoryEdited":{"clear":true,"retained":retained}});
        prop_assert!(serde_json::from_value::<EventKind>(legacy).is_err());
        let missing = json!({"HistoryEdited":{"retained":retained}});
        prop_assert!(serde_json::from_value::<EventKind>(missing).is_err());
    }

    #[test]
    fn prop_preserve_requires_exact_ordered_pending_inputs(
        flags in prop::array::uniform8((any::<bool>(), any::<bool>())),
    ) {
        let (before, expected) = fixture(flags);
        let mut exact = before.clone();
        prop_assert!(exact.edit(preserve(&before, expected.clone()), Durability::RestartSafe).is_ok());
        let mut missing = expected.clone();
        missing.remove(0);
        let mut extra = expected.clone();
        extra.push(Id("not-a-pending-control".into()));
        let mut duplicate = expected.clone();
        duplicate.push(expected[0].clone());
        let mut reordered = expected.clone();
        reordered.swap(0, 1);
        for malformed in [missing, extra, duplicate, reordered] {
            let mut candidate = before.clone();
            prop_assert!(candidate.edit(preserve(&before, malformed), Durability::RestartSafe).is_err());
            prop_assert_eq!(&candidate, &before);
        }
    }
}

#[test]
fn missing_first_pending_input_is_refused() {
    // Plain regression for the property’s all-false shrunk flags.
    let (mut cp, mut expected) = fixture([(false, false); 8]);
    let before = cp.clone();
    expected.remove(0);
    assert!(cp
        .edit(preserve(&before, expected), Durability::RestartSafe)
        .is_err());
    assert_eq!(cp, before);
}

#[test]
fn platform_refused_preserve_keeps_file_and_live_archive() {
    let directory = tempfile::tempdir().unwrap();
    let (initial, _) = fixture([(false, false); 8]);
    let repository =
        canonical::repository(directory.path(), std::path::Path::new(""), initial).unwrap();
    let runtime = repository.runtime().unwrap();
    let before = runtime.snapshot().unwrap();
    let path = directory.path().join(".runtime/kernel.session");
    let bytes = std::fs::read(&path).unwrap();
    let result = repository.edit_prepared(&runtime, |cp| Ok(preserve(cp, vec![])));
    assert!(result.is_err());
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(std::fs::read(path).unwrap(), bytes);
}

#[test]
fn stale_target_with_changed_pending_inputs_returns_conflict() {
    let (mut cp, _) = fixture([(false, false); 8]);
    let before = cp.clone();
    let mut request = preserve(&cp, vec![]);
    request.target.control -= 1;
    assert!(matches!(
        cp.edit(request, Durability::RestartSafe),
        Err(Error::Conflict)
    ));
    assert_eq!(cp, before);
}

#[test]
fn erase_refuses_any_sealed_input_without_mutation() {
    let (mut cp, expected) = fixture([(false, false); 8]);
    let before = cp.clone();
    let mut request = preserve(&cp, expected);
    let EditKind::Clear { disposition, .. } = &mut request.kind else {
        unreachable!()
    };
    *disposition = HistoryDisposition::Erase;
    assert!(cp.edit(request, Durability::RestartSafe).is_err());
    assert_eq!(cp, before);
}

#[test]
fn only_pending_observation_survives_an_unchanged_preserve() {
    let (mut cp, _) = fixture([(false, false); 8]);
    cp.controls
        .retain(|c| matches!(c.kind, ControlKind::Observation(_)));
    let before = cp.clone();
    let mut request = preserve(&cp, vec![]);
    request.host = cp.host.clone();
    assert!(!cp.edit(request, Durability::RestartSafe).unwrap().changed);
    assert_eq!(cp, before);
    assert!(!cp.controls[0].closed && !cp.controls[0].applied);
}

#[test]
fn preserve_retires_pending_retry_without_archiving_its_settings() {
    let (mut cp, _) = fixture([(false, false); 8]);
    cp.controls
        .retain(|c| matches!(c.kind, ControlKind::Retry(_)));
    let mut request = preserve(&cp, vec![]);
    request.host = cp.host.clone();
    assert!(cp.edit(request, Durability::RestartSafe).unwrap().changed);
    assert!(cp.controls[0].closed && !cp.controls[0].applied);
    assert!(matches!(
        cp.controls[0].kind,
        ControlKind::Erased(ControlClass::Retry)
    ));
    assert_eq!(cp.host, json!({"test.archive":"retained"}));
}

#[test]
fn preserve_checks_named_observations_against_pending_records_and_sealed_order() {
    let (cp, users) = fixture([(false, false); 8]);
    let id = |n: usize| Id(format!("control-{n}"));
    let mut complete = users.clone();
    complete.insert(2, id(2));
    for (named, sealed, valid) in [
        (vec![id(2)], complete.clone(), true),
        (vec![id(2)], users.clone(), false),
        (vec![id(3)], users.clone(), false),
        (vec![id(77)], users.clone(), false),
        (vec![id(1)], users, false),
        (vec![], complete, false),
    ] {
        let mut image = cp.clone();
        let mut edit = preserve(&cp, sealed);
        let EditKind::Clear {
            branch_observations,
            ..
        } = &mut edit.kind
        else {
            unreachable!()
        };
        branch_observations.extend(named);
        let result = image.edit(edit, Durability::RestartSafe);
        assert_eq!(result.is_ok(), valid);
        if valid {
            assert!(
                image.controls[2].closed
                    && matches!(
                        image.controls[2].kind,
                        ControlKind::Erased(ControlClass::Observation)
                    )
            );
        } else {
            assert_eq!(image, cp);
        }
    }
}
