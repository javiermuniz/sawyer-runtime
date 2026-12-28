//! Foundation witnesses for same-lane history edits.
use sawyer_runtime::{checkpoint::*, protocol::*, store::*};

fn initial() -> Checkpoint {
    Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default())
}
fn control(id: &str) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "user".into(),
        kind: ControlKind::Pause,
    }
}
#[test]
fn history_pruning_cannot_reuse_control_or_event_sequence() {
    let runtime = Runtime::open(initial(), Box::new(MemoryStore)).unwrap();
    let first = runtime.admit(control("first")).unwrap();
    let old_event = runtime.snapshot().unwrap().events.last().unwrap().sequence;
    // The erasure transition will prune payload-bearing records in this same
    // transaction. Allocation must depend on durable counters, not vec length.
    runtime
        .transaction(|cp| {
            cp.controls.clear();
            cp.events.clear();
            Ok(())
        })
        .unwrap();
    let bytes = serde_json::to_vec(&runtime.snapshot().unwrap()).unwrap();
    let reopened = Runtime::open(
        serde_json::from_slice(&bytes).unwrap(),
        Box::new(MemoryStore),
    )
    .unwrap();
    let second = reopened.admit(control("second")).unwrap();
    assert!(second.sequence > first.sequence);
    assert!(reopened.snapshot().unwrap().events.last().unwrap().sequence > old_event);
}

#[test]
fn imported_closed_lane_has_no_execution_and_starts_at_run_one() {
    let message = Message {
        id: Id("imported-user".into()),
        role: Role::User,
        content: vec![Content::Text("existing history".into())],
        metadata: Default::default(),
    };
    let cp = Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        vec![message.clone()],
        Limits::default(),
    );
    assert_eq!(cp.run, 0);
    assert_eq!(cp.phase, Phase::Terminal(Terminal::Completed));
    assert!(cp.events.is_empty());
    assert_eq!(cp.messages, vec![message.clone()]);
    assert!(!cp.has_runnable_continuation());
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    let mut owner = runtime.claim().unwrap();
    assert!(!owner.start_successor().unwrap());
    let mut input = control("new-user");
    input.kind = ControlKind::FollowUp(
        Message {
            id: Id("new-user".into()),
            ..message
        }
        .into(),
    );
    let receipt = runtime.admit(input).unwrap();
    assert_eq!(
        (receipt.admission_run, receipt.run, receipt.sequence),
        (0, 1, 1)
    );
    assert!(owner.start_successor().unwrap());
    assert!(matches!(
        owner.advance().unwrap(),
        Effect::Model { run: 1, .. }
    ));
    let saved = runtime.snapshot().unwrap();
    assert_eq!(saved.messages.len(), 2);
    assert!(saved.controls[0].applied);
    assert!(matches!(owner.start_successor(), Err(Error::Busy)));
}

#[test]
fn pruned_history_does_not_reopen_hosting_policy_configuration() {
    let runtime = Runtime::open(initial(), Box::new(MemoryStore)).unwrap();
    runtime.admit(control("first")).unwrap();
    runtime
        .transaction(|cp| {
            cp.controls.clear();
            cp.events.clear();
            Ok(())
        })
        .unwrap();
    assert!(runtime
        .transaction(|cp| cp.configure_execution_policy(Default::default()))
        .is_err());
}

#[test]
fn exhausted_sequence_never_returns_an_acceptance_or_changes_the_store() {
    for event in [false, true] {
        let mut cp = initial();
        if event {
            cp.next_event = u64::MAX - 1;
        } else {
            cp.next_control = u64::MAX - 1;
        }
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        let before = runtime.snapshot().unwrap();
        assert!(runtime.admit(control("exhausted")).is_err());
        assert_eq!(runtime.snapshot().unwrap(), before);
    }
}

#[test]
fn damaged_sequence_and_previous_schema_are_refused_at_reopen() {
    let runtime = Runtime::open(initial(), Box::new(MemoryStore)).unwrap();
    runtime.admit(control("first")).unwrap();
    for variant in 0..5 {
        let mut damaged = runtime.snapshot().unwrap();
        match variant {
            0 => damaged.next_control = 0,
            1 => damaged.next_event = 0,
            2 => damaged.controls.push(damaged.controls[0].clone()),
            3 => damaged.events.push(damaged.events[0].clone()),
            _ => damaged.version = SCHEMA_VERSION - 1,
        }
        assert!(Runtime::open(damaged, Box::new(MemoryStore)).is_err());
    }
    let mut bytes = serde_json::to_value(runtime.snapshot().unwrap()).unwrap();
    bytes.as_object_mut().unwrap().remove("next_event");
    assert!(serde_json::from_value::<Checkpoint>(bytes).is_err());
}
