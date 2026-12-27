use super::*;
use crate::{edits::*, policy::*};
use proptest::prelude::*;
use serde_json::json;

fn text(id: &str, role: Role, value: &str) -> Message {
    Message {
        id: Id(id.into()),
        role,
        content: vec![Content::Text(value.into())],
        metadata: Default::default(),
    }
}
fn admit(cp: &mut Checkpoint, id: &str, kind: ControlKind) {
    cp.admit(
        AdmittedControl {
            id: Id(id.into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "person".into(),
            kind,
        },
        Durability::Volatile,
    )
    .unwrap();
}

// Each phase is reached through real transitions, not phase/receipt injection.
fn source(kind: u8) -> (Checkpoint, OwnerToken) {
    let mut cp = Checkpoint::new(
        Id("source".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    cp.configure_execution_policy(ExecutionPolicy {
        observation_continuation: true,
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    let owner = cp.claim_owner().unwrap();
    if kind == 0 {
        return (cp, owner);
    }
    admit(
        &mut cp,
        "first",
        ControlKind::Steer(text("first", Role::User, "history").into()),
    );
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!("model")
    };
    if kind == 1 {
        return (cp, owner);
    }
    if kind == 2 || kind == 3 {
        cp.model_failure(
            &operation,
            ModelFailure {
                message: "interruption".into(),
                transient: true,
                output_started: true,
                partial: Some(text("partial", Role::Assistant, "partial history")),
                reset_supported: kind == 3,
                retry_after_ms: 0,
            },
        )
        .unwrap();
        return (cp, owner);
    }
    let mut answer = text("answer", Role::Assistant, "answer history");
    if kind < 9 {
        answer.content.push(Content::ToolCall(Call {
            id: Id("call".into()),
            name: "write".into(),
            arguments: Arguments::Complete(json!({"value":1})),
            metadata: Default::default(),
        }));
    }
    cp.model_result(
        &operation,
        ModelResult {
            message: answer,
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    if kind == 4 || kind == 10 {
        return (cp, owner);
    }
    if kind == 9 {
        assert!(matches!(cp.advance(&owner).unwrap(), Effect::Finished(_)));
        return (cp, owner);
    }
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
    if kind == 5 {
        return (cp, owner);
    }
    if kind == 6 {
        cp.wait_approval(&operation, &policy_revision).unwrap();
        return (cp, owner);
    }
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
        host: json!({"source_authority":true}),
    })
    .unwrap();
    if kind == 8 {
        assert!(matches!(cp.advance(&owner).unwrap(), Effect::Execute(_)));
    }
    (cp, owner)
}

// Reference is source recovery/stop, without fork/rebind/receipt erasure.
fn stopped_source(source: &Checkpoint) -> Checkpoint {
    let mut cp = source.clone();
    cp.recover().unwrap();
    let owner = cp.claim_owner().unwrap();
    if !matches!(cp.phase, Phase::Terminal(_)) {
        admit(&mut cp, "fork-cancel", ControlKind::Cancel);
        loop {
            match cp.advance(&owner).unwrap() {
                Effect::Finished(_) => break,
                Effect::ResolveStream { operation, .. } => {
                    assert!(cp.stream_resolved(&operation).unwrap())
                }
                other => panic!("unexpected source effect {other:?}"),
            }
        }
    }
    // Independent oracle for the newly added release cleanup. Preserve the old
    // stopping result and change only the eligible tools list; no normalization
    // of events, counters, controls or archived state is allowed.
    let mut released = cp.clone();
    released.recover().unwrap();
    let retained = released
        .tools
        .iter()
        .filter(|tool| {
            released.tools.iter().any(|peer| {
                peer.round == tool.round
                    && (!peer.paired
                        || !matches!(
                            peer.state,
                            ToolState::Done(ToolOutcome::Completed { .. })
                                | ToolState::Suppressed(_)
                        ))
            })
        })
        .cloned()
        .collect();
    released.tools = retained;
    cp.release_owner(&owner).unwrap();
    assert_eq!(
        serde_json::to_value(&cp).unwrap(),
        serde_json::to_value(released).unwrap()
    );
    cp
}

// Independent whole-value oracle: edit only the serialized fields named in the
// design table, so any unintended counter, flag or history change is visible.
fn expected_fork(stopped: &Checkpoint) -> serde_json::Value {
    let mut expected = serde_json::to_value(stopped).unwrap();
    expected["lane"] = json!("fork");
    for tool in expected["tools"].as_array_mut().unwrap() {
        if tool["state"].get("Uncertain").is_some() {
            tool["state"]["Uncertain"]["dispatch"]["operation"]["lane"] = json!("fork");
            tool["execution"]["lane"] = json!("fork");
        }
    }
    for record in expected["unknown_archive"].as_array_mut().unwrap() {
        record["dispatch"]["operation"]["lane"] = json!("fork");
    }
    for control in expected["controls"].as_array_mut().unwrap() {
        if control["closed"] == false && control["applied"] == false {
            let class = ["Steer", "FollowUp", "Observation", "Retry"]
                .into_iter()
                .find(|kind| control["kind"].get(kind).is_some())
                .unwrap();
            control["kind"] = json!({"Erased":class});
            control["closed"] = json!(true);
        }
    }
    expected
}

fn assert_new_turn(mut fork: Checkpoint) {
    let unknown: Vec<_> = fork
        .tools
        .iter()
        .filter_map(|tool| match &tool.state {
            ToolState::Uncertain { dispatch, .. } => Some(dispatch.clone()),
            _ => None,
        })
        .collect();
    admit(
        &mut fork,
        "fresh-fork-input",
        ControlKind::Steer(text("fresh-fork-input", Role::User, "new work").into()),
    );
    let mut owner = fork.claim_owner().unwrap();
    assert!(fork.start_successor(&mut owner).unwrap());
    for old in unknown {
        let record = fork
            .unknown_archive
            .iter()
            .find(|r| r.dispatch.operation == old.operation)
            .unwrap();
        assert_eq!(record.dispatch.operation.lane, fork.lane);
        let grant = &record.dispatch.grant;
        let result_id = format!("{}:{}:{}:result", grant.run, grant.round, grant.call.id.0);
        assert!(fork.messages.iter().any(|m| m.id.0 == result_id));
    }
    let operation = match fork.advance(&owner).unwrap() {
        Effect::Model { operation, .. } => operation,
        Effect::PrepareContext(request) => request.operation,
        effect => panic!("new turn effect {effect:?}"),
    };
    assert_eq!(operation.lane, fork.lane);
    fork.validate().unwrap();
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_fork_erases_only_queued_bodies_and_cannot_start_old_work(
        phase in 0u8..11,
        inputs in prop::collection::vec((0u8..3,"[a-zA-Z0-9]{1,80}"),1..8),
    ) {
        let (mut cp,old_owner)=source(phase);
        for (i,(kind,body)) in inputs.iter().enumerate() {
            let id=format!("queued-{i}");let marked=format!("UNSENT_ONLY_{i}_{body}");
            let control=match kind {
                0=>ControlKind::Steer(text(&id,Role::User,&marked).into()),
                1=>ControlKind::FollowUp(text(&id,Role::User,&marked).into()),
                _=>ControlKind::Observation(crate::input::external(Id(id.clone()),"sender".into(),marked).into()),
            };
            admit(&mut cp,&id,control);
        }
        let original=serde_json::to_vec(&cp).unwrap();
        let reference=stopped_source(&cp);
        let fork=cp.fork(Id("fork".into()),Id("fork-cancel".into()),"person").unwrap();
        prop_assert_eq!(serde_json::to_value(&fork).unwrap(),expected_fork(&reference));
        prop_assert_eq!(serde_json::to_vec(&cp).unwrap(),original);
        prop_assert_eq!(&fork.messages,&reference.messages);
        prop_assert_eq!(&fork.events,&reference.events);
        prop_assert_eq!(&fork.context,&reference.context);
        prop_assert_eq!(&fork.interrupted,&reference.interrupted);
        prop_assert_eq!(&fork.pending_interruption,&reference.pending_interruption);
        prop_assert_eq!(fork.input_turns(),reference.input_turns());
        prop_assert!(!fork.owns(&old_owner));
        prop_assert!(!fork.owner_active);
        let serialized=serde_json::to_string(&fork).unwrap();
        for (i,(_,body)) in inputs.iter().enumerate() {
            prop_assert!(!serialized.contains(&format!("UNSENT_ONLY_{i}_{body}")), "queued body survived");
        }
        for old in &cp.controls {
            if old.closed || old.applied {
                let new=fork.controls.iter().find(|c|c.id==old.id).unwrap();
                prop_assert_eq!(serde_json::to_vec(new).unwrap(),serde_json::to_vec(old).unwrap());
            }
        }
        let mut duplicates=fork.clone();
        for old in reference.controls.iter().filter(|c| !c.applied && !c.closed) {
            let new=fork.controls.iter().find(|c|c.id==old.id).unwrap();
            prop_assert_eq!(&new.kind,&ControlKind::Erased(old.kind.class()));
            prop_assert!(new.closed && !new.applied);
            prop_assert_eq!((new.sequence,new.admission_run,new.run),(old.sequence,old.admission_run,old.run));
            prop_assert_eq!((&new.principal,&new.scope),(&old.principal,&old.scope));
            let receipt=duplicates.admit(AdmittedControl{id:old.id.clone(),lane:fork.lane.clone(),scope:old.scope.clone(),principal:old.principal.clone(),kind:old.kind.clone()},Durability::Volatile).unwrap();
            prop_assert!(receipt.closed && !receipt.applied);
        }
        prop_assert_eq!(&duplicates,&fork);
        let mut resting=fork.clone();let mut owner=resting.claim_owner().unwrap();
        prop_assert!(!resting.start_successor(&mut owner).unwrap());
        prop_assert!(matches!(resting.advance(&owner).unwrap(),Effect::Finished(_)));
        assert_new_turn(fork);
    }
}

#[test]
fn fork_follows_keep_and_reset_and_keeps_interrupted_provenance() {
    for kind in [2, 3] {
        let (cp, _) = source(kind);
        let expected = stopped_source(&cp);
        let fork = cp
            .fork(Id("fork".into()), Id("fork-cancel".into()), "person")
            .unwrap();
        assert_eq!(fork.messages, expected.messages);
        assert_eq!(fork.interrupted, expected.interrupted);
        assert_eq!(fork.interrupted.len(), usize::from(kind == 2));
        if kind == 2 {
            assert_eq!(fork.interrupted[0].operation.lane, cp.lane);
        }
    }
}

#[test]
fn fork_closes_paused_model_and_tools_and_can_start_new_work() {
    for phase in [1, 4, 8] {
        let (mut cp, _) = source(phase);
        admit(&mut cp, "pause", ControlKind::Pause);
        assert!(cp.paused);
        let fork = cp
            .fork(Id("fork".into()), Id("fork-cancel".into()), "person")
            .unwrap();
        assert_eq!(
            serde_json::to_value(&fork).unwrap(),
            expected_fork(&stopped_source(&cp))
        );
        assert_new_turn(fork);
    }
}

#[test]
fn fork_parallel_batch_keeps_done_and_rebinds_running_result() {
    let (mut cp, owner) = source(0);
    cp.configure_run_limits(
        &owner,
        Limits {
            parallel: 2,
            ..Limits::default()
        },
    )
    .unwrap();
    admit(
        &mut cp,
        "first",
        ControlKind::Steer(text("first", Role::User, "history").into()),
    );
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
    let Phase::Model { operation, .. } = cp.phase.clone() else {
        panic!("model")
    };
    let mut answer = text("answer", Role::Assistant, "two calls");
    for id in ["done-call", "running-call"] {
        answer.content.push(Content::ToolCall(Call {
            id: Id(id.into()),
            name: "write".into(),
            arguments: Arguments::Complete(json!({})),
            metadata: Default::default(),
        }));
    }
    cp.model_result(
        &operation,
        ModelResult {
            message: answer,
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    let mut dispatches = Vec::new();
    for _ in 0..2 {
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
            panic!("authorization")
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
            parallel: true,
            host: json!({}),
        })
        .unwrap();
        let Effect::Execute(dispatch) = cp.advance(&owner).unwrap() else {
            panic!("execute")
        };
        dispatches.push(dispatch);
    }
    cp.tool_result(
        &dispatches[0],
        ToolOutcome::Completed {
            value: json!("done"),
            error: false,
            terminate: false,
        },
    )
    .unwrap();
    assert!(matches!(cp.tools[0].state, ToolState::Done(_)));
    assert!(matches!(cp.tools[1].state, ToolState::Running(_)));
    let fork = cp
        .fork(Id("fork".into()), Id("fork-cancel".into()), "person")
        .unwrap();
    assert_eq!(
        serde_json::to_value(&fork).unwrap(),
        expected_fork(&stopped_source(&cp))
    );
    assert_new_turn(fork);
}

#[test]
fn fork_rebinds_uncertain_execution_and_keeps_grant_provenance() {
    let (cp, _) = source(8);
    let ToolState::Running(original) = &cp.tools[0].state else {
        panic!()
    };
    let mut fork = cp
        .fork(Id("fork".into()), Id("fork-cancel".into()), "person")
        .unwrap();
    let ToolState::Uncertain { dispatch, .. } = &fork.tools[0].state else {
        panic!()
    };
    assert_eq!(dispatch.grant, original.grant);
    assert_eq!(dispatch.operation.lane, fork.lane);
    assert_eq!(fork.tools[0].execution.as_ref(), Some(&dispatch.operation));
    let dispatch = dispatch.clone();
    assert!(fork
        .reconcile(
            original,
            ToolOutcome::Completed {
                value: json!("wrong lane"),
                error: false,
                terminate: false
            }
        )
        .is_err());
    fork.reconcile(
        &dispatch,
        ToolOutcome::Completed {
            value: json!("known"),
            error: false,
            terminate: false,
        },
    )
    .unwrap();
}

#[test]
fn fork_closes_a_retry_from_a_real_retract_without_losing_receipt() {
    let (mut cp, owner) = source(9);
    cp.release_owner(&owner).unwrap();
    let edited = cp
        .edit(
            AdmittedEdit {
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "person".into(),
                target: cp.edit_target(),
                kind: EditKind::Retract {
                    settings: json!({"private":"RETRY_BODY_ONLY"}),
                },
                host: cp.host.clone(),
            },
            Durability::Volatile,
        )
        .unwrap();
    let id = edited.retry.unwrap();
    let fork = cp
        .fork(Id("fork".into()), Id("fork-cancel".into()), "person")
        .unwrap();
    let retry = fork.controls.iter().find(|c| c.id == id).unwrap();
    assert_eq!(retry.kind, ControlKind::Erased(ControlClass::Retry));
    assert!(retry.closed);
    assert!(!serde_json::to_string(&fork)
        .unwrap()
        .contains("RETRY_BODY_ONLY"));
    assert_eq!(
        fork.successor_blocker(),
        Some(SuccessorBlock::NoPendingMessage)
    );
}

#[test]
fn fork_keeps_archived_unknown_result_join_through_retract() {
    let (running, _) = source(8);
    let mut cp = stopped_source(&running);
    admit(
        &mut cp,
        "next",
        ControlKind::Steer(text("next", Role::User, "continue").into()),
    );
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    assert_eq!(cp.unknown_archive.len(), 1);
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!("model")
    };
    cp.model_result(
        &operation,
        ModelResult {
            message: text("last", Role::Assistant, "last reply"),
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Finished(_)));
    cp.release_owner(&owner).unwrap();
    let mut fork = cp
        .fork(Id("fork".into()), Id("another-cancel".into()), "person")
        .unwrap();
    let record = &fork.unknown_archive[0];
    assert_eq!(record.dispatch.operation.lane, fork.lane);
    assert_eq!(record.dispatch.grant, cp.unknown_archive[0].dispatch.grant);
    let grant = &record.dispatch.grant;
    let result_id = format!("{}:{}:{}:result", grant.run, grant.round, grant.call.id.0);
    let result = fork
        .messages
        .iter()
        .find(|m| m.id.0 == result_id)
        .unwrap()
        .clone();
    fork.edit(
        AdmittedEdit {
            lane: fork.lane.clone(),
            scope: fork.scope.clone(),
            principal: "person".into(),
            target: fork.edit_target(),
            kind: EditKind::Retract {
                settings: json!({}),
            },
            host: fork.host.clone(),
        },
        Durability::Volatile,
    )
    .unwrap();
    assert_eq!(
        fork.messages.iter().find(|m| m.id.0 == result_id),
        Some(&result)
    );
    assert_eq!(fork.unknown_archive.len(), 1);
    fork.validate().unwrap();
}

#[test]
fn fork_recovers_context_preparation_without_discarding_pinned_or_durable_view() {
    for compacted in [false, true] {
        let mut cp = Checkpoint::new(
            Id("source".into()),
            "scope".into(),
            vec![
                text("u", Role::User, "old input"),
                text("a", Role::Assistant, "old answer"),
            ],
            Limits::default(),
        );
        cp.configure_context(vec![text("pin", Role::User, "pinned")], 1)
            .unwrap();
        let owner = cp.claim_owner().unwrap();
        let Effect::PrepareContext(request) = cp.prepare_context(&owner).unwrap() else {
            panic!("context")
        };
        if compacted {
            assert!(cp
                .context_result(
                    &request,
                    crate::context::ContextAnswer::Compacted {
                        start: 0,
                        cut: 1,
                        summary: vec![text("summary", Role::User, "summary")]
                    }
                )
                .unwrap());
        }
        let expected = cp.context.as_ref().unwrap().durable.clone();
        let fork = cp
            .fork(Id("fork".into()), Id("cancel".into()), "person")
            .unwrap();
        let context = fork.context.as_ref().unwrap();
        assert!(context.active.is_none());
        assert!(context.model_request.is_empty());
        assert_eq!(context.durable, expected);
        assert_eq!(context.view, expected);
        assert_eq!(context.pinned, cp.context.as_ref().unwrap().pinned);
        assert_eq!(fork.messages, cp.messages);
    }
}

#[test]
fn fork_refuses_bad_identity_cancel_collision_and_erasure_audit_without_source_change() {
    let (mut cp, _) = source(1);
    let before = serde_json::to_vec(&cp).unwrap();
    assert!(matches!(
        cp.fork(cp.lane.clone(), Id("new".into()), "person"),
        Err(ForkError::InvalidIdentity)
    ));
    assert!(matches!(
        cp.fork(Id("fork".into()), Id("first".into()), "person"),
        Err(ForkError::InvalidCancellation)
    ));
    assert!(matches!(
        cp.fork(Id("fork".into()), Id("new".into()), " "),
        Err(ForkError::InvalidCancellation)
    ));
    assert_eq!(serde_json::to_vec(&cp).unwrap(), before);
    cp.erased_unknown.push(UnknownAudit {
        operation: OperationId {
            lane: cp.lane.clone(),
            owner: 1,
            run: cp.run,
            sequence: 1,
        },
        call: Id("call".into()),
        tool: "tool".into(),
    });
    cp.validate().unwrap();
    let before = serde_json::to_vec(&cp).unwrap();
    assert!(matches!(
        cp.fork(Id("fork".into()), Id("new".into()), "person"),
        Err(ForkError::UnsupportedErasureAudit)
    ));
    assert_eq!(serde_json::to_vec(&cp).unwrap(), before);
}
