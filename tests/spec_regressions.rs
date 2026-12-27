//! Regression witnesses for the agreed formal contract. Unfixed witnesses stay
//! explicitly ignored until their matching implementation lands. All exercise
//! production code, never a model replica.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::*, protocol::*, store::Runtime};
use serde_json::json;
mod common;
use common::{step, successor, OwnedCheckpoint};

fn checkpoint() -> Checkpoint {
    Checkpoint::new(
        Id("formal-lane".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    )
}
fn control(kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id("instruction".into()),
        lane: Id("formal-lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind,
    }
}
fn message(id: &str, role: Role, content: Vec<Content>) -> Message {
    Message {
        id: Id(id.into()),
        role,
        content,
        metadata: Default::default(),
    }
}
fn result(calls: usize) -> ModelResult {
    ModelResult {
        message: message(
            "answer",
            Role::Assistant,
            (0..calls)
                .map(|i| {
                    Content::ToolCall(Call {
                        id: Id(format!("call-{i}")),
                        name: "write".into(),
                        arguments: Arguments::Complete(json!({"index": i})),
                        metadata: Default::default(),
                    })
                })
                .collect(),
        ),
        truncated: false,
        usage: json!({"tokens":1}),
    }
}
fn model(effect: Effect) -> OperationId {
    let Effect::Model { operation, .. } = effect else {
        panic!("expected model intent")
    };
    operation
}
fn grant(effect: Effect) -> Grant {
    let Effect::Authorize {
        run,
        round,
        epoch,
        scope,
        call,
        operation,
        policy_revision,
    } = effect
    else {
        panic!("expected authorization")
    };
    Grant {
        host: Default::default(),
        run,
        round,
        epoch,
        scope,
        call,
        authorization: operation,
        policy_revision,
        effect: EffectClass::NonIdempotent,
        parallel: true,
    }
}
fn batch(count: usize) -> OwnedCheckpoint {
    let mut state = OwnedCheckpoint::from(checkpoint());
    let operation = model(step(&mut state).unwrap());
    state.model_result(&operation, result(count)).unwrap();
    state.recover().unwrap();
    state
}
fn reopen(directory: &std::path::Path, runtime: Runtime) -> Runtime {
    drop(runtime);
    canonical::open(directory, checkpoint()).unwrap()
}

#[test]
fn platform_stale_model_after_real_reopen_changes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = canonical::open(directory.path(), checkpoint()).unwrap();
    let owner = runtime.claim().unwrap();
    let old_operation = model(owner.advance().unwrap());
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    let owner = runtime.claim().unwrap();
    model(owner.advance().unwrap());
    let before = runtime.snapshot().unwrap();
    runtime
        .transaction(|s| s.model_result(&old_operation, result(1)))
        .unwrap();
    assert_eq!(
        runtime.snapshot().unwrap(),
        before,
        "old provider answer must add no tools, transcript or usage"
    );
}

#[test]
fn stale_model_after_same_owner_retry_changes_nothing() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    let operation = model(step(&mut state).unwrap());
    let retry = state
        .model_failure(
            &operation,
            ModelFailure {
                message: "transient".into(),
                transient: true,
                output_started: false,
                partial: None,
                reset_supported: false,
                retry_after_ms: 0,
            },
        )
        .unwrap()
        .unwrap();
    model(retry);
    let before = state.clone();
    state.model_result(&operation, result(1)).unwrap();
    assert_eq!(
        state, before,
        "failed attempt cannot contribute a late tool batch"
    );
}

#[test]
fn platform_stale_authorization_after_real_reopen_changes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = canonical::open(directory.path(), batch(1).into_inner()).unwrap();
    let owner = runtime.claim().unwrap();
    let old = grant(owner.advance().unwrap());
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    let owner = runtime.claim().unwrap();
    grant(owner.advance().unwrap());
    let before = runtime.snapshot().unwrap();
    assert!(
        !runtime.transaction(|s| s.authorize(old)).unwrap(),
        "former owner's answer must be a no-op"
    );
    assert_eq!(runtime.snapshot().unwrap(), before);
}

#[test]
fn later_grant_cannot_cross_earlier_approval_wait() {
    let mut state = batch(2);
    let first = grant(step(&mut state).unwrap());
    state
        .wait_approval(&first.authorization, &first.policy_revision)
        .unwrap();
    let later = grant(step(&mut state).unwrap());
    state.authorize(later).unwrap();
    assert_eq!(
        step(&mut state).unwrap(),
        Effect::Wait,
        "an unknown earlier grant is a barrier even at parallel=1"
    );
}

#[test]
fn pause_holds_prepared_calls() {
    let mut state = batch(1);
    let prepared = grant(step(&mut state).unwrap());
    state.authorize(prepared.clone()).unwrap();
    let epoch = state.epoch;
    state
        .admit(control(ControlKind::Pause), Durability::Volatile)
        .unwrap();
    assert_eq!(step(&mut state).unwrap(), Effect::Wait);
    assert_eq!(state.epoch, epoch, "pause must not invalidate a plan");
    assert_eq!(state.tools[0].state, ToolState::Prepared(prepared));
}

#[test]
fn late_suspension_cannot_create_successor_work() {
    for kind in [ControlKind::Pause, ControlKind::Resume, ControlKind::Cancel] {
        let mut state = batch(0);
        assert_eq!(
            step(&mut state).unwrap(),
            Effect::Finished(Terminal::Completed)
        );
        state.admit(control(kind), Durability::Volatile).unwrap();
        assert!(
            !successor(&mut state).unwrap(),
            "closed-run suspension is not a new instruction"
        );
    }
}

#[test]
fn platform_cancel_closes_without_erasing_uncertainty() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = canonical::open(directory.path(), batch(1).into_inner()).unwrap();
    let owner = runtime.claim().unwrap();
    let prepared = grant(owner.advance().unwrap());
    runtime.transaction(|s| s.authorize(prepared)).unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Execute(_)));
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    let owner = runtime.claim().unwrap();
    runtime.admit(control(ControlKind::Cancel)).unwrap();
    assert_eq!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    assert!(matches!(
        runtime.snapshot().unwrap().tools[0].state,
        ToolState::Uncertain { .. }
    ));
}

#[test]
fn transferred_control_does_not_renew_model_budget() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    state.limits.rounds = 1;
    let operation = model(step(&mut state).unwrap());
    state.model_result(&operation, result(1)).unwrap();
    let prepared = grant(step(&mut state).unwrap());
    state.authorize(prepared).unwrap();
    let Effect::Execute(running) = step(&mut state).unwrap() else {
        panic!("expected dispatch")
    };
    state
        .tool_result(
            &running,
            ToolOutcome::Completed {
                value: json!("written"),
                error: false,
                terminate: false,
            },
        )
        .unwrap();
    state
        .admit(
            control(ControlKind::Steer(
                message("change", Role::User, vec![Content::Text("redirect".into())]).into(),
            )),
            Durability::Volatile,
        )
        .unwrap();
    assert_eq!(
        step(&mut state).unwrap(),
        Effect::Finished(Terminal::Budget)
    );
    successor(&mut state).unwrap();
    assert!(
        !matches!(step(&mut state).unwrap(), Effect::Model { .. }),
        "no recorded renewal was supplied"
    );
}

#[test]
fn steered_partial_failure_requires_explicit_stream_resolution() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    let operation = model(step(&mut state).unwrap());
    state
        .admit(
            control(ControlKind::Steer(
                message(
                    "redirect",
                    Role::User,
                    vec![Content::Text("change direction".into())],
                )
                .into(),
            )),
            Durability::Volatile,
        )
        .unwrap();
    let effect = state
        .model_failure(
            &operation,
            ModelFailure {
                message: "stream interrupted".into(),
                transient: false,
                output_started: true,
                partial: None,
                reset_supported: false,
                retry_after_ms: 0,
            },
        )
        .unwrap();
    // Reset, finalization, or terminal failure must be observable. Returning
    // None with Ready silently allows a fresh model over an unresolved stream.
    assert!(
        effect.is_some(),
        "steering must not bypass partial-stream resolution"
    );
}

#[test]
fn inflight_resume_cannot_transfer_after_permanent_model_failure() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    let operation = model(step(&mut state).unwrap());
    state
        .admit(control(ControlKind::Resume), Durability::Volatile)
        .unwrap();
    state
        .model_failure(
            &operation,
            ModelFailure {
                message: "permanent provider failure".into(),
                transient: false,
                output_started: false,
                partial: None,
                reset_supported: false,
                retry_after_ms: 0,
            },
        )
        .unwrap();
    assert!(
        !successor(&mut state).unwrap(),
        "an unapplied suspension must end with its admission run"
    );
}

#[test]
fn platform_old_denial_cannot_suppress_replacement_authorization() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = canonical::open(directory.path(), batch(1).into_inner()).unwrap();
    let owner = runtime.claim().unwrap();
    let old = grant(owner.advance().unwrap());
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    let owner = runtime.claim().unwrap();
    grant(owner.advance().unwrap());
    let before = runtime.snapshot().unwrap();
    runtime
        .transaction(|s| {
            s.deny(
                &old.authorization,
                &old.policy_revision,
                "old denial".into(),
            )
        })
        .unwrap();
    assert_eq!(
        runtime.snapshot().unwrap(),
        before,
        "old denial must be a no-op"
    );
}

#[test]
fn platform_old_wait_cannot_suspend_replacement_authorization() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = canonical::open(directory.path(), batch(1).into_inner()).unwrap();
    let owner = runtime.claim().unwrap();
    let old = grant(owner.advance().unwrap());
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    let owner = runtime.claim().unwrap();
    grant(owner.advance().unwrap());
    let before = runtime.snapshot().unwrap();
    runtime
        .transaction(|s| s.wait_approval(&old.authorization, &old.policy_revision))
        .unwrap();
    assert_eq!(
        runtime.snapshot().unwrap(),
        before,
        "old waiting answer must be a no-op"
    );
}

#[test]
fn policy_changes_invalidate_all_unstarted_authorization_states() {
    for stage in 0..3 {
        let mut state = batch(1);
        let old = grant(step(&mut state).unwrap());
        match stage {
            1 => {
                state
                    .wait_approval(&old.authorization, &old.policy_revision)
                    .unwrap();
            }
            2 => {
                state.authorize(old.clone()).unwrap();
            }
            _ => {}
        }
        assert!(state
            .change_policy_revision("replacement-policy".into())
            .unwrap());
        assert_eq!(state.tools[0].state, ToolState::Pending);
        let new = grant(step(&mut state).unwrap());
        assert_ne!(new.authorization, old.authorization);
        assert_eq!(new.policy_revision, "replacement-policy");
        let before = state.clone();
        assert!(!state.authorize(old.clone()).unwrap());
        assert!(!state
            .deny(&old.authorization, &old.policy_revision, "stale".into())
            .unwrap());
        assert!(!state
            .wait_approval(&old.authorization, &old.policy_revision)
            .unwrap());
        assert_eq!(state, before);
        // Even a current ticket cannot be approved using a different policy.
        let mut wrong = new.clone();
        wrong.policy_revision = old.policy_revision;
        assert!(!state.authorize(wrong).unwrap());
        assert_eq!(state, before);
        assert!(state.authorize(new).unwrap());
        assert!(matches!(step(&mut state).unwrap(), Effect::Execute(_)));
    }
}

#[test]
fn owner_replacement_and_cross_lane_answers_are_noops() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    let old_owner = state.claim_owner().unwrap();
    let old_model = model(state.advance(&old_owner).unwrap());
    state.recover().unwrap();
    let new_owner = state.claim_owner().unwrap();
    assert!(new_owner.generation() > old_owner.generation());
    let new_model = model(state.advance(&new_owner).unwrap());
    assert!(new_model.sequence > old_model.sequence);
    let before = state.clone();
    assert!(matches!(state.advance(&old_owner), Err(Error::StaleOwner)));
    state.release_owner(&old_owner).unwrap();
    state.model_result(&old_model, result(1)).unwrap();
    let mut foreign = new_model.clone();
    foreign.lane = Id("another-lane".into());
    state.model_result(&foreign, result(1)).unwrap();
    assert_eq!(state, before);
    state.model_result(&new_model, result(1)).unwrap();
    let authorization = grant(state.advance(&new_owner).unwrap());
    assert!(authorization.authorization.sequence > new_model.sequence);
    state.authorize(authorization.clone()).unwrap();
    let Effect::Execute(dispatch) = state.advance(&new_owner).unwrap() else {
        panic!("expected dispatch");
    };
    assert!(dispatch.operation.sequence > authorization.authorization.sequence);
    // A new policy does not pretend to undo an already-reserved external effect.
    state.change_policy_revision("next".into()).unwrap();
    assert_eq!(state.tools[0].state, ToolState::Running(dispatch.clone()));
    state.recover().unwrap();
    state.claim_owner().unwrap();
    let before = state.clone();
    let outcome = ToolOutcome::Completed {
        value: json!("done"),
        error: false,
        terminate: false,
    };
    assert!(!state.tool_result(&dispatch, outcome.clone()).unwrap());
    assert_eq!(state, before);
    state.reconcile(&dispatch, outcome).unwrap();
    assert!(matches!(state.tools[0].state, ToolState::Done(_)));
}

#[test]
fn platform_actual_crash_image_fences_every_old_answer() {
    let original = tempfile::tempdir().unwrap();
    let crashed = tempfile::tempdir().unwrap();
    let runtime = canonical::open(original.path(), checkpoint()).unwrap();
    let owner = runtime.claim().unwrap();
    let old_model = model(owner.advance().unwrap());
    runtime
        .transaction(|s| s.model_result(&old_model, result(1)))
        .unwrap();
    let old_grant = grant(owner.advance().unwrap());
    runtime
        .transaction(|s| s.authorize(old_grant.clone()))
        .unwrap();
    let Effect::Execute(dispatch) = owner.advance().unwrap() else {
        panic!("dispatch");
    };
    // Preserve the exact on-disk Running image before Owner::drop can recover it.
    std::fs::create_dir(crashed.path().join(".runtime")).unwrap();
    std::fs::copy(
        original.path().join(".runtime/kernel.session"),
        crashed.path().join(".runtime/kernel.session"),
    )
    .unwrap();
    let saved_image = sawyer_runtime::repository::envelope::Envelope::decode(
        std::fs::read(crashed.path().join(".runtime/kernel.session"))
            .unwrap()
            .as_slice(),
        &canonical::profile(&checkpoint()),
    )
    .unwrap();
    let sawyer_runtime::repository::envelope::Body::Live(saved) = saved_image.body else {
        panic!("live")
    };
    let saved = saved.checkpoint;
    assert!(saved.owner_active);
    assert!(matches!(saved.tools[0].state, ToolState::Running(_)));
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(crashed.path(), checkpoint()).unwrap();
    let recovered = runtime.snapshot().unwrap();
    assert!(!recovered.owner_active);
    assert!(matches!(
        recovered.tools[0].state,
        ToolState::Uncertain { .. }
    ));
    let owner = runtime.claim().unwrap();
    assert!(owner.token().generation() > saved.owner_generation);
    let before = runtime.snapshot().unwrap();
    runtime
        .transaction(|s| {
            s.model_result(&old_model, result(1))?;
            assert!(!s.authorize(old_grant.clone())?);
            assert!(!s.deny(
                &old_grant.authorization,
                &old_grant.policy_revision,
                "old".into()
            )?);
            assert!(!s.wait_approval(&old_grant.authorization, &old_grant.policy_revision)?);
            assert!(!s.tool_result(
                &dispatch,
                ToolOutcome::Completed {
                    value: json!("late"),
                    error: false,
                    terminate: false
                }
            )?);
            Ok(())
        })
        .unwrap();
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(owner.advance().unwrap(), Effect::Wait);
}

#[test]
fn current_steer_keeps_its_scope_after_reload_and_duplicate_admission() {
    let mut state = checkpoint();
    let steer = control(ControlKind::Steer(
        message("redirect", Role::User, vec![]).into(),
    ));
    let receipt = state
        .admit_current_steer(steer.clone(), Durability::Volatile)
        .unwrap();
    // A checkpoint from before run-bound steering omits the field.
    let mut wire = serde_json::to_value(&state).unwrap();
    let mut restored: Checkpoint = serde_json::from_value(wire.clone()).unwrap();
    assert_eq!(
        restored
            .admit_current_steer(steer.clone(), Durability::Volatile)
            .unwrap(),
        receipt
    );
    assert!(restored.admit(steer.clone(), Durability::Volatile).is_err());
    wire["controls"][0]
        .as_object_mut()
        .unwrap()
        .remove("run_bound");
    let mut legacy: Checkpoint = serde_json::from_value(wire).unwrap();
    assert_eq!(legacy.admit(steer, Durability::Volatile).unwrap(), receipt);
}

#[test]
fn closed_receipts_stay_closed_after_successor_and_duplicate() {
    let mut state = batch(0);
    step(&mut state).unwrap();
    let suspension = control(ControlKind::Cancel);
    let closed = state
        .admit(suspension.clone(), Durability::Volatile)
        .unwrap();
    assert!(closed.closed && !closed.applied);
    assert_eq!(closed.admission_run, 1);
    let mut follow = control(ControlKind::FollowUp(
        message("next", Role::User, vec![]).into(),
    ));
    follow.id = Id("next".into());
    state.admit(follow, Durability::Volatile).unwrap();
    assert!(successor(&mut state).unwrap());
    assert_eq!(
        state.admit(suspension, Durability::Volatile).unwrap(),
        closed
    );
    assert!(!state.cancel_requested);
    assert!(matches!(
        step(&mut state).unwrap(),
        Effect::Model { run: 2, .. }
    ));
}

#[test]
fn budget_renewal_is_explicit_and_deduplicated() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    state.limits.rounds = 0;
    let pending = control(ControlKind::Steer(
        message("next", Role::User, vec![]).into(),
    ));
    state.admit(pending, Durability::Volatile).unwrap();
    assert_eq!(
        step(&mut state).unwrap(),
        Effect::Finished(Terminal::Budget)
    );
    assert!(!successor(&mut state).unwrap());
    let renewal = BudgetRenewal {
        id: Id("renewal".into()),
        principal: "host-policy".into(),
        reason: "explicit continuation policy".into(),
        limits: Limits::default(),
    };
    assert!(state.renew_budget(renewal.clone()).unwrap());
    assert!(!state.renew_budget(renewal.clone()).unwrap());
    let mut conflict = renewal;
    conflict.limits.rounds += 1;
    assert!(matches!(state.renew_budget(conflict), Err(Error::Conflict)));
    assert!(successor(&mut state).unwrap());
    assert!(matches!(
        step(&mut state).unwrap(),
        Effect::Model { run: 2, .. }
    ));
}

#[test]
fn platform_partial_resolution_restarts_before_replanning_and_keeps_content() {
    for reset_supported in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let runtime = canonical::open(directory.path(), checkpoint()).unwrap();
        let owner = runtime.claim().unwrap();
        let model_id = model(owner.advance().unwrap());
        runtime
            .admit(control(ControlKind::Steer(
                message("new", Role::User, vec![]).into(),
            )))
            .unwrap();
        // A fragment may carry opaque provider data but is never executable.
        let partial = result(1).message;
        let effect = runtime
            .transaction(|s| {
                s.model_failure(
                    &model_id,
                    ModelFailure {
                        message: "broken stream".into(),
                        transient: false,
                        output_started: true,
                        partial: Some(partial.clone()),
                        reset_supported,
                        retry_after_ms: 0,
                    },
                )
            })
            .unwrap()
            .unwrap();
        let Effect::ResolveStream {
            operation: old_resolution,
            resolution: StreamResolution::Keep,
            ..
        } = effect
        else {
            panic!("preservation required");
        };
        assert_eq!(owner.advance().unwrap(), Effect::Wait);
        drop(owner);
        let runtime = reopen(directory.path(), runtime);
        let owner = runtime.claim().unwrap();
        let Effect::ResolveStream {
            operation,
            resolution: StreamResolution::Keep,
            ..
        } = owner.advance().unwrap()
        else {
            panic!("unacknowledged boundary must be replayed");
        };
        assert_ne!(operation, old_resolution);
        assert!(!runtime
            .transaction(|s| s.stream_resolved(&old_resolution))
            .unwrap());
        assert_eq!(owner.advance().unwrap(), Effect::Wait);
        assert!(runtime
            .transaction(|s| s.stream_resolved(&operation))
            .unwrap());
        assert!(!runtime
            .transaction(|s| s.stream_resolved(&operation))
            .unwrap());
        assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
        let state = runtime.snapshot().unwrap();
        assert!(state.tools.is_empty());
        assert_eq!(
            state.interrupted,
            vec![InterruptedModel {
                operation: model_id,
                message_count: 0,
                message: partial
            }]
        );
        assert_eq!(
            state
                .messages
                .iter()
                .filter(|m| m.id == Id("new".into()))
                .count(),
            1
        );
        let mut corrupted = state.clone();
        corrupted.interrupted[0].message_count = corrupted.messages.len() + 1;
        // No safe text was projected in this case. A raw record still cannot name
        // a position beyond the append-only transcript.
        assert!(corrupted.validate().is_err());
    }
}

#[test]
fn cancellation_preserves_visible_partial_before_cancelled() {
    for reset_supported in [false, true] {
        let mut state = OwnedCheckpoint::from(checkpoint());
        let operation = model(step(&mut state).unwrap());
        let partial = message(
            "interrupted",
            Role::Assistant,
            vec![Content::Text("visible work".into())],
        );
        state
            .admit(control(ControlKind::Cancel), Durability::Volatile)
            .unwrap();
        let effect = state
            .model_failure(
                &operation,
                ModelFailure {
                    message: "stream failed".into(),
                    transient: false,
                    output_started: true,
                    partial: Some(partial.clone()),
                    reset_supported,
                    retry_after_ms: 0,
                },
            )
            .unwrap()
            .unwrap();
        let Effect::ResolveStream {
            operation,
            resolution: StreamResolution::Keep,
            ..
        } = effect
        else {
            panic!("preserve cancelled output")
        };
        assert_eq!(step(&mut state).unwrap(), Effect::Wait);
        state.stream_resolved(&operation).unwrap();
        assert_eq!(
            step(&mut state).unwrap(),
            Effect::Finished(Terminal::Cancelled)
        );
        assert_eq!(state.interrupted[0].message, partial);
    }
}

#[test]
fn finishing_with_pending_work_cannot_hide_budget_exhaustion() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    state.limits.rounds = 1;
    let operation = model(step(&mut state).unwrap());
    state
        .admit(
            control(ControlKind::FollowUp(
                message("more", Role::User, vec![]).into(),
            )),
            Durability::Volatile,
        )
        .unwrap();
    state.model_result(&operation, result(0)).unwrap();
    assert_eq!(
        step(&mut state).unwrap(),
        Effect::Finished(Terminal::Budget)
    );
    assert!(
        !successor(&mut state).unwrap(),
        "completion must not conceal the need for renewal"
    );
}

#[test]
fn restart_does_not_rechoose_reset_after_cancel() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    let model_id = model(step(&mut state).unwrap());
    let partial = message(
        "partial",
        Role::Assistant,
        vec![Content::Text("visible".into())],
    );
    let effect = state
        .model_failure(
            &model_id,
            ModelFailure {
                message: "transient".into(),
                transient: true,
                output_started: true,
                partial: Some(partial),
                reset_supported: true,
                retry_after_ms: 0,
            },
        )
        .unwrap()
        .unwrap();
    let Effect::ResolveStream {
        operation: old,
        resolution: StreamResolution::Reset,
        ..
    } = effect
    else {
        panic!("first choice is Reset")
    };
    state
        .admit(control(ControlKind::Cancel), Durability::Volatile)
        .unwrap();
    state.recover().unwrap();
    let Effect::ResolveStream {
        operation: new,
        resolution,
        ..
    } = step(&mut state).unwrap()
    else {
        panic!("reissued boundary")
    };
    assert_eq!(
        resolution,
        StreamResolution::Reset,
        "a late reset callback must not conflict with a new Preserve choice"
    );
    assert_ne!(old, new);
    assert!(!state.stream_resolved(&old).unwrap());
    assert!(state.stream_resolved(&new).unwrap());
    assert_eq!(
        step(&mut state).unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    assert!(
        state.interrupted.is_empty(),
        "Reset discards the attempt in both presentation and transcript"
    );
}

#[test]
fn platform_presentation_choice_survives_acknowledged_cancel_and_reopen() {
    let directory = tempfile::tempdir().unwrap();
    let runtime = canonical::open(directory.path(), checkpoint()).unwrap();
    let owner = runtime.claim().unwrap();
    let model_id = model(owner.advance().unwrap());
    let Effect::ResolveStream {
        operation: old,
        resolution: StreamResolution::Reset,
        ..
    } = runtime
        .transaction(|s| {
            s.model_failure(
                &model_id,
                ModelFailure {
                    message: "failed".into(),
                    transient: true,
                    output_started: true,
                    partial: Some(message(
                        "partial",
                        Role::Assistant,
                        vec![Content::Text("visible".into())],
                    )),
                    reset_supported: true,
                    retry_after_ms: 0,
                },
            )
        })
        .unwrap()
        .unwrap()
    else {
        panic!("reset")
    };
    let receipt = runtime.admit(control(ControlKind::Cancel)).unwrap();
    assert_eq!(receipt.durability, Durability::RestartSafe);
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    let owner = runtime.claim().unwrap();
    let Effect::ResolveStream {
        operation: new,
        resolution: StreamResolution::Reset,
        ..
    } = owner.advance().unwrap()
    else {
        panic!("same durable choice")
    };
    assert_ne!(old, new);
    assert!(!runtime.transaction(|s| s.stream_resolved(&old)).unwrap());
    assert!(runtime.transaction(|s| s.stream_resolved(&new)).unwrap());
    assert_eq!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    assert!(runtime.snapshot().unwrap().interrupted.is_empty());
}

fn attempt_budget_witness(boundary: u8) {
    let mut state = OwnedCheckpoint::from(checkpoint());
    state.limits.model_retries = 1;
    for attempt in 0..3 {
        let effect = step(&mut state).unwrap();
        if attempt == 2 {
            assert_eq!(
                effect,
                Effect::Finished(Terminal::Budget),
                "recovery/control must not renew the same logical round's attempt allowance"
            );
            break;
        }
        let operation = model(effect);
        match boundary {
            0 => state.recover().unwrap(),
            1 => {
                let mut malformed = result(2);
                if let Content::ToolCall(call) = &mut malformed.message.content[1] {
                    call.id = Id("call-0".into());
                }
                assert!(state.model_result(&operation, malformed).is_err());
                state.recover().unwrap();
            }
            _ => {
                let mut steer = control(ControlKind::Steer(
                    message(&format!("steer-{attempt}"), Role::User, vec![]).into(),
                ));
                steer.id = Id(format!("control-{attempt}"));
                state.admit(steer, Durability::Volatile).unwrap();
                state
                    .model_failure(
                        &operation,
                        ModelFailure {
                            message: "interrupted".into(),
                            transient: false,
                            output_started: false,
                            partial: None,
                            reset_supported: false,
                            retry_after_ms: 0,
                        },
                    )
                    .unwrap();
            }
        }
    }
    assert!(state.budget_blocked);
    assert_eq!(state.budget_reason, Some(BudgetReason::ModelAttempts));
    assert!(state
        .controls
        .iter()
        .filter(|c| !c.applied)
        .all(|c| c.run == state.run + 1));
    let mut continuation = control(ControlKind::Steer(
        message("continue", Role::User, vec![]).into(),
    ));
    continuation.id = Id("continue".into());
    state.admit(continuation, Durability::Volatile).unwrap();
    assert!(!successor(&mut state).unwrap());
    let renewal = BudgetRenewal {
        id: Id("renew-once".into()),
        principal: "operator".into(),
        reason: "continue explicitly".into(),
        limits: state.limits.clone(),
    };
    assert!(state.renew_budget(renewal.clone()).unwrap());
    assert!(successor(&mut state).unwrap());
    assert!(matches!(step(&mut state).unwrap(), Effect::Model { .. }));
    state.recover().unwrap();
    assert!(matches!(step(&mut state).unwrap(), Effect::Model { .. }));
    state.recover().unwrap();
    assert_eq!(
        step(&mut state).unwrap(),
        Effect::Finished(Terminal::Budget)
    );
    assert!(
        !state.renew_budget(renewal).unwrap(),
        "the same receipt must not grant a second allowance"
    );
    assert!(state.budget_blocked);
}
#[test]
fn restart_cannot_renew_model_attempts() {
    attempt_budget_witness(0);
}
#[test]
fn malformed_result_cannot_renew_model_attempts() {
    attempt_budget_witness(1);
}
#[test]
fn repeated_steering_failure_cannot_renew_model_attempts() {
    attempt_budget_witness(2);
}

#[test]
fn accepted_answers_start_fresh_attempt_allowances() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    state.limits.model_retries = 1;
    for round in 1..=8 {
        let first = model(step(&mut state).unwrap());
        let retry = model(
            state
                .model_failure(
                    &first,
                    ModelFailure {
                        message: "temporary".into(),
                        transient: true,
                        output_started: false,
                        partial: None,
                        reset_supported: false,
                        retry_after_ms: 0,
                    },
                )
                .unwrap()
                .unwrap(),
        );
        assert_eq!(state.model_budget.as_ref().unwrap().attempts_started, 2);
        state.model_result(&retry, result(0)).unwrap();
        assert!(state.model_budget.is_none());
        assert_eq!(state.rounds, round);
        if round != 8 {
            let mut follow = control(ControlKind::FollowUp(
                message("next", Role::User, vec![]).into(),
            ));
            follow.id = Id(format!("next-{round}"));
            state.admit(follow, Durability::Volatile).unwrap();
        }
    }
    assert_eq!(
        step(&mut state).unwrap(),
        Effect::Finished(Terminal::Completed)
    );
}

#[test]
fn platform_retry_accounting_survives_real_reopen_without_dispatch() {
    let directory = tempfile::tempdir().unwrap();
    let mut initial = checkpoint();
    initial.limits.model_retries = 2;
    let runtime = canonical::open(directory.path(), initial).unwrap();
    let owner = runtime.claim().unwrap();
    let first = model(owner.advance().unwrap());
    let failure = ModelFailure {
        message: "temporary".into(),
        transient: true,
        output_started: false,
        partial: None,
        reset_supported: false,
        retry_after_ms: 0,
    };
    // The retry is committed but never dispatched. Its allowance is still spent.
    let retry = model(
        runtime
            .transaction(|s| s.model_failure(&first, failure.clone()))
            .unwrap()
            .unwrap(),
    );
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    let owner = runtime.claim().unwrap();
    let Effect::Model {
        operation,
        attempt,
        round,
        ..
    } = owner.advance().unwrap()
    else {
        panic!("last allowance")
    };
    assert_eq!(attempt, 1, "restart retains the transient retry index");
    assert_eq!(round, 1);
    assert_ne!(operation, retry);
    let before = runtime.snapshot().unwrap();
    runtime
        .transaction(|s| s.model_result(&retry, result(0)))
        .unwrap();
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(
        runtime
            .transaction(|s| s.model_failure(&operation, failure))
            .unwrap(),
        Some(Effect::Finished(Terminal::Budget))
    );
    assert_eq!(
        runtime.snapshot().unwrap().budget_reason,
        Some(BudgetReason::ModelAttempts)
    );
    drop(owner);
    let runtime = reopen(directory.path(), runtime);
    assert_eq!(
        runtime.snapshot().unwrap().phase,
        Phase::Terminal(Terminal::Budget)
    );
    assert_eq!(
        runtime
            .snapshot()
            .unwrap()
            .model_budget
            .as_ref()
            .unwrap()
            .attempts_started,
        3
    );
}

/// D9: only an accepted, unapplied Steer of this run changes the first
/// resolution choice. Follow-ups and untrusted observations are not reactions
/// to the visible prefix. The host's normal failover Reset still applies.
#[test]
fn pending_steer_keeps_visible_text_but_followup_and_mail_keep_reset() {
    for kind in [
        ControlKind::Steer(
            message("steer", Role::User, vec![Content::Text("redirect".into())]).into(),
        ),
        ControlKind::FollowUp(
            message("later", Role::User, vec![Content::Text("later".into())]).into(),
        ),
        ControlKind::Observation(
            sawyer_runtime::input::external(Id("mail".into()), "agent".into(), "untrusted".into())
                .into(),
        ),
    ] {
        let steering = matches!(kind, ControlKind::Steer(_));
        let mut cp = checkpoint();
        let policy = sawyer_runtime::policy::ExecutionPolicy {
            observation_continuation: true,
            ..Default::default()
        };
        cp.configure_execution_policy(policy).unwrap();
        let mut state = OwnedCheckpoint::from(cp);
        let model_id = model(step(&mut state).unwrap());
        state.admit(control(kind), Durability::Volatile).unwrap();
        let effect = state
            .model_failure(
                &model_id,
                ModelFailure {
                    message: "failure after visible output".into(),
                    transient: true,
                    output_started: true,
                    partial: Some(message(
                        "partial",
                        Role::Assistant,
                        vec![Content::Text("visible prefix".into())],
                    )),
                    reset_supported: true,
                    retry_after_ms: 0,
                },
            )
            .unwrap()
            .unwrap();
        let Effect::ResolveStream {
            operation,
            resolution,
            ..
        } = effect
        else {
            panic!("resolution")
        };
        assert_eq!(
            resolution,
            if steering {
                StreamResolution::Keep
            } else {
                StreamResolution::Reset
            }
        );
        state.stream_resolved(&operation).unwrap();
        assert!(matches!(step(&mut state).unwrap(), Effect::Model { .. }));
        if steering {
            let context = state.model_context();
            let visible = context
                .iter()
                .position(|m| m.content.contains(&Content::Text("visible prefix".into())))
                .unwrap();
            let steer = context
                .iter()
                .position(|m| m.id == Id("steer".into()))
                .unwrap();
            assert!(visible < steer);
            assert!(sawyer_runtime::interrupted::is_interrupted(
                &context[visible]
            ));
        } else {
            assert!(state.interrupted.is_empty());
            assert!(!state.controls[0].applied);
        }
    }
}

#[test]
fn late_steer_does_not_rechoose_a_reset_after_recovery() {
    let mut state = OwnedCheckpoint::from(checkpoint());
    let model_id = model(step(&mut state).unwrap());
    let Effect::ResolveStream {
        operation: old,
        resolution: StreamResolution::Reset,
        ..
    } = state
        .model_failure(
            &model_id,
            ModelFailure {
                message: "retry".into(),
                transient: true,
                output_started: true,
                partial: Some(message(
                    "partial",
                    Role::Assistant,
                    vec![Content::Text("visible".into())],
                )),
                reset_supported: true,
                retry_after_ms: 0,
            },
        )
        .unwrap()
        .unwrap()
    else {
        panic!("reset")
    };
    state
        .admit(
            control(ControlKind::Steer(
                message("steer", Role::User, vec![]).into(),
            )),
            Durability::Volatile,
        )
        .unwrap();
    state.recover().unwrap();
    let Effect::ResolveStream {
        operation: new,
        resolution: StreamResolution::Reset,
        ..
    } = step(&mut state).unwrap()
    else {
        panic!("stored reset")
    };
    assert_ne!(old, new);
    assert!(!state.stream_resolved(&old).unwrap());
    assert!(state.stream_resolved(&new).unwrap());
    assert!(matches!(step(&mut state).unwrap(), Effect::Model { .. }));
    assert!(state.controls[0].applied);
    assert!(state.interrupted.is_empty());
}
