#![allow(clippy::unwrap_used, clippy::expect_used)]
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    policy::{Backoff, ExecutionPolicy},
    protocol::*,
};
use std::num::NonZeroUsize;
fn checkpoint(batch: Option<NonZeroUsize>) -> Checkpoint {
    let mut checkpoint =
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    checkpoint
        .configure_execution_policy(ExecutionPolicy {
            follow_up_batch: batch,
            ..Default::default()
        })
        .unwrap();
    checkpoint
}
fn message(id: &str, role: Role) -> Message {
    Message {
        id: Id(id.into()),
        role,
        content: vec![Content::Text(id.into())],
        metadata: Default::default(),
    }
}
fn answer(checkpoint: &mut Checkpoint, operation: &OperationId) {
    checkpoint
        .model_result(
            operation,
            ModelResult {
                message: message("answer", Role::Assistant),
                truncated: false,
                usage: serde_json::json!({}),
            },
        )
        .unwrap();
}
fn admit(checkpoint: &mut Checkpoint, id: &str, steer: bool) {
    checkpoint
        .admit(
            AdmittedControl {
                id: Id(id.into()),
                lane: checkpoint.lane.clone(),
                scope: checkpoint.scope.clone(),
                principal: "operator".into(),
                kind: if steer {
                    ControlKind::Steer(message(id, Role::User).into())
                } else {
                    ControlKind::FollowUp(message(id, Role::User).into())
                },
            },
            Durability::Volatile,
        )
        .unwrap();
}
#[test]
fn one_followup_remains_pending_until_the_next_answer() {
    let mut s = checkpoint(NonZeroUsize::new(1));
    let owner = s.claim_owner().unwrap();
    let Effect::Model { operation, .. } = s.advance(&owner).unwrap() else {
        panic!("model")
    };
    admit(&mut s, "first", false);
    admit(&mut s, "second", false);
    answer(&mut s, &operation);
    let Effect::Model { operation, .. } = s.advance(&owner).unwrap() else {
        panic!("first follow-up")
    };
    assert!(s.controls[0].applied);
    assert!(!s.controls[1].applied);
    answer(&mut s, &operation);
    let Effect::Model { operation, .. } = s.advance(&owner).unwrap() else {
        panic!("must not close over second follow-up")
    };
    assert!(s.controls[1].applied);
    answer(&mut s, &operation);
    assert_eq!(
        s.advance(&owner).unwrap(),
        Effect::Finished(Terminal::Completed)
    );
}
#[test]
fn releasing_live_follow_up_pacing_restores_the_stored_batch_limit() {
    use sawyer_runtime::store::{FollowUpPacing, MemoryStore, Runtime};

    let runtime = Runtime::open(checkpoint(NonZeroUsize::new(2)), Box::new(MemoryStore)).unwrap();
    let pacing = FollowUpPacing::new(true);
    let mut owner = runtime.claim().unwrap();
    owner.set_follow_up_pacing(pacing.clone());
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    runtime
        .transaction(|cp| {
            for id in ["a", "b", "c", "d"] {
                admit(cp, id, false);
            }
            answer(cp, &operation);
            Ok(())
        })
        .unwrap();

    for expected in [1, 3, 4] {
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("queued follow-up")
        };
        let cp = runtime.snapshot_shared().unwrap();
        assert_eq!(cp.controls.iter().filter(|c| c.applied).count(), expected);
        assert!(cp.controls[..expected].iter().all(|c| c.applied));
        pacing.set_one_at_a_time(false);
        runtime
            .transaction(|cp| {
                answer(cp, &operation);
                Ok(())
            })
            .unwrap();
    }
    assert_eq!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Completed)
    );
}

#[test]
fn configured_retry_delay_is_recorded_in_the_intent_transaction() {
    let mut s = checkpoint(None);
    s.configure_execution_policy(ExecutionPolicy {
        backoff: Backoff {
            base_ms: 0,
            computed_cap_ms: None,
            ..Default::default()
        },
        ..Default::default()
    })
    .unwrap();
    let owner = s.claim_owner().unwrap();
    let Effect::Model { operation, .. } = s.advance(&owner).unwrap() else {
        panic!("model")
    };
    s.model_failure(
        &operation,
        ModelFailure {
            message: "retry".into(),
            transient: true,
            output_started: false,
            partial: None,
            reset_supported: false,
            retry_after_ms: 0,
        },
    )
    .unwrap();
    let delay = s.events.iter().find_map(|e| {
        if let EventKind::ModelRetry { delay_ms, .. } = e.kind {
            Some(delay_ms)
        } else {
            None
        }
    });
    assert_eq!(delay, Some(0));
}

#[test]
fn policy_survives_recovery_and_cannot_change_after_admission_or_ownership() {
    let mut s = checkpoint(NonZeroUsize::new(1));
    let policy = s.execution_policy().clone();
    let owner = s.claim_owner().unwrap();
    s.release_owner(&owner).unwrap();
    assert!(s
        .configure_execution_policy(ExecutionPolicy::default())
        .is_err());
    let mut restored: Checkpoint =
        serde_json::from_slice(&serde_json::to_vec(&s).unwrap()).unwrap();
    restored.recover().unwrap();
    assert_eq!(restored.execution_policy(), &policy);
    assert!(restored
        .configure_execution_policy(ExecutionPolicy::default())
        .is_err());
    let mut unclaimed = checkpoint(None);
    admit(&mut unclaimed, "pending", false);
    assert!(unclaimed.configure_execution_policy(policy).is_err());
}
#[test]
fn schema_six_is_rejected_even_when_the_new_field_defaults() {
    let mut image = serde_json::to_value(checkpoint(None)).unwrap();
    image["version"] = serde_json::json!(6);
    image.as_object_mut().unwrap().remove("execution_policy");
    let old: Checkpoint = serde_json::from_value(image).unwrap();
    assert!(matches!(old.validate(), Err(Error::Schema(6))));
}
#[test]
fn sawyer_backoff_allows_zero_and_more_than_sixty_seconds() {
    let mut policy = Backoff {
        base_ms: 0,
        computed_cap_ms: None,
        ..Default::default()
    };
    assert_eq!(policy.delay_ms(4, 0), 0);
    assert_eq!(policy.delay_ms(4, 70_000), 60_000);
    policy.base_ms = 90_000;
    assert_eq!(policy.delay_ms(1, 0), 90_000);
    assert_eq!(policy.delay_ms(2, 0), 180_000);
    assert_eq!(policy.delay_ms(100, 0), policy.delay_ms(17, 0));
    policy.exponent_cap = u32::MAX;
    assert_eq!(policy.delay_ms(u32::MAX, 0), u64::MAX);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_backoff_matches_independent_integer_oracle(
        base in any::<u64>(), retry in 0u32..200, exponent_cap in 0u32..100,
        cap in prop::option::of(any::<u64>()), after in any::<u64>(), after_cap in any::<u64>()
    ) {
        let policy=Backoff {base_ms:base,exponent_cap,computed_cap_ms:cap,retry_after_cap_ms:after_cap};
        // Repeated doubling in wider integers, independent of the shift and
        // saturating-multiply implementation. Inputs bound only test duration.
        let mut computed=u128::from(base);
        for _ in 1..retry.min(exponent_cap+1) {computed=(computed*2).min(u128::from(u64::MAX));}
        let limited=computed.min(u128::from(cap.unwrap_or(u64::MAX))) as u64;
        let expected=limited.max(after.min(after_cap));
        prop_assert_eq!(policy.delay_ms(retry,after),expected);
        prop_assert!(policy.delay_ms(retry+1,after)>=expected);
        prop_assert!(expected<=cap.unwrap_or(u64::MAX).max(after_cap));
        let zero=Backoff {base_ms:0,..policy.clone()};
        prop_assert_eq!(zero.delay_ms(retry,after),after.min(after_cap));
        prop_assert_eq!(policy.delay_ms(exponent_cap+1,after),policy.delay_ms(exponent_cap+10,after));
    }
    #[test]
    fn prop_followup_batches_preserve_fifo_and_do_not_limit_steering(
        kinds in prop::collection::vec(any::<bool>(),1..33), batch in 1usize..5
    ) {
        let mut s=checkpoint(NonZeroUsize::new(batch));let owner=s.claim_owner().unwrap();
        let Effect::Model {operation,..}=s.advance(&owner).unwrap() else {panic!("model")};
        for (i,steer) in kinds.iter().enumerate() {admit(&mut s,&format!("{i}"),*steer);}
        answer(&mut s,&operation);
        let steering=kinds.iter().enumerate().filter(|(_,kind)|**kind).map(|(i,_)|Id(i.to_string())).collect::<Vec<_>>();
        let follow=kinds.iter().enumerate().filter(|(_,kind)|!**kind).map(|(i,_)|Id(i.to_string())).collect::<Vec<_>>();
        let mut expected=vec![];
        if !steering.is_empty() {expected.push(steering);}
        expected.extend(follow.chunks(batch).map(|chunk|chunk.to_vec()));
        let mut seen=0;
        for group in expected {
            let Effect::Model {operation,..}=s.advance(&owner).unwrap() else {panic!("queued message lost")};
            let users=s.messages.iter().filter(|m|m.role==Role::User).map(|m|m.id.clone()).collect::<Vec<_>>();
            prop_assert_eq!(&users[seen..],group.as_slice());seen=users.len();answer(&mut s,&operation);
        }
        prop_assert_eq!(s.advance(&owner).unwrap(),Effect::Finished(Terminal::Completed));
        prop_assert_eq!(seen,kinds.len());
        prop_assert!(s.controls.iter().all(|c|c.applied));
        for control in &s.controls {
            prop_assert_eq!(s.messages.iter().filter(|m|m.id==control.id).count(),1);
        }
    }
}
