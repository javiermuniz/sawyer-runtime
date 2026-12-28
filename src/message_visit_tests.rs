use crate::{
    checkpoint::{Checkpoint, Phase},
    context::ContextRequest,
    protocol::*,
};
use proptest::prelude::*;

fn message(id: &str) -> Message {
    Message {
        id: Id(id.into()),
        role: Role::User,
        content: vec![Content::Text(id.into())],
        metadata: Default::default(),
    }
}

fn all_locations() -> Checkpoint {
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![message("history")],
        Limits::default(),
    );
    cp.configure_context(vec![message("pinned")], 1).unwrap();
    for (index, kind) in [
        ControlKind::Steer(message("steer").into()),
        ControlKind::FollowUp(message("followup").into()),
        ControlKind::Observation(message("observation").into()),
    ]
    .into_iter()
    .enumerate()
    {
        cp.controls.push(ControlRecord {
            barrier_epoch: None,
            run_bound: false,
            id: Id(index.to_string()),
            admission_run: 1,
            closed: false,
            run: 1,
            sequence: index as u64 + 1,
            principal: "host".into(),
            scope: cp.scope.clone(),
            kind,
            applied: false,
        });
    }
    let operation = OperationId {
        lane: cp.lane.clone(),
        owner: 1,
        run: 1,
        sequence: 1,
    };
    cp.interrupted.push(InterruptedModel {
        operation: operation.clone(),
        message_count: 1,
        message: message("interrupted"),
    });
    cp.pending_interruption = Some(
        PendingInterruption {
            operation: operation.clone(),
            message: Some(message("pending")),
        }
        .into(),
    );
    cp.phase = Phase::ModelFailed {
        model: operation.clone(),
        round: 1,
        epoch: 0,
        attempt: 0,
        failure: ModelFailure {
            message: "failure".into(),
            transient: false,
            output_started: true,
            partial: Some(message("partial")),
            reset_supported: false,
            retry_after_ms: 0,
        }
        .into(),
        resolved: false,
        chosen_resolution: None,
        resolving: None,
    };
    let context = cp.context.as_mut().unwrap();
    context.durable.summary.push(message("durable"));
    context.view.summary.push(message("view"));
    context.model_request.push(message("model_request"));
    context.active = Some(ContextRequest {
        operation,
        length: 1,
        frontier: 1,
        overflow: false,
        finishing: false,
        start: 0,
        summary: vec![message("active")].into(),
    });
    cp
}

#[test]
fn every_message_location_is_visited_once_and_shared_records_are_reused() {
    // This inventories stored fields, including states which cannot coexist in
    // a valid running checkpoint. Validation is intentionally the callback's job.
    let before = all_locations();
    let after = before.clone();
    let mut ids = Vec::new();
    after
        .visit_changed_messages(None, |message| {
            ids.push(message.id.0.clone());
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(
        ids,
        [
            "history",
            "steer",
            "followup",
            "observation",
            "interrupted",
            "pending",
            "partial",
            "pinned",
            "durable",
            "view",
            "model_request",
            "active"
        ]
    );
    let mut count = 0;
    after
        .visit_changed_messages(Some(&before), |_| {
            count += 1;
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(count, 0);

    let mut changed = after;
    changed.messages[0] = before.messages[0].clone();
    changed
        .visit_changed_messages(Some(&before), |_| {
            count += 1;
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(count, 1, "equal value in a new allocation must be visited");
}

#[test]
fn identity_reuse_is_position_scoped_and_errors_stop_the_visit() {
    let mut before = all_locations();
    before.messages.push(message("second"));
    let mut after = before.clone();
    after.messages.retain(|message| message.id.0 == "second");
    let mut seen = Vec::new();
    after
        .visit_changed_messages(Some(&before), |message| {
            seen.push(message.id.0.clone());
            Ok::<_, ()>(())
        })
        .unwrap();
    assert_eq!(seen, ["second"]);
    let mut calls = 0;
    let result = before.visit_changed_messages(None, |_| {
        calls += 1;
        Err("stop")
    });
    assert_eq!(result, Err("stop"));
    assert_eq!(calls, 1);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_open_visits_occurrences_and_clone_reuses_them(
        ids in prop::collection::vec("[a-z]{0,8}", 0..40)
    ) {
        let before = Checkpoint::new(Id("lane".into()), "scope".into(),
            ids.iter().map(|id| message(id)).collect::<Vec<_>>(), Limits::default());
        let mut after = before.clone();
        let mut seen = Vec::new();
        after.visit_changed_messages(None, |message| {
            seen.push(message.id.0.clone()); Ok::<_, ()>(())
        }).unwrap();
        prop_assert_eq!(&seen, &ids);
        seen.clear();
        after.visit_changed_messages(Some(&before), |message| {
            seen.push(message.id.0.clone()); Ok::<_, ()>(())
        }).unwrap();
        prop_assert!(seen.is_empty());
        after.messages = before.messages.to_vec().into();
        after.visit_changed_messages(Some(&before), |message| {
            seen.push(message.id.0.clone()); Ok::<_, ()>(())
        }).unwrap();
        prop_assert_eq!(seen, ids);
    }
}
