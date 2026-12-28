#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::{checkpoint::*, protocol::*, store::*};
use serde_json::json;
mod common;
use common::{step, successor, OwnedCheckpoint};

fn message(text: &str) -> Message {
    Message {
        id: Id(text.into()),
        role: Role::User,
        content: vec![Content::Text(text.into())],
        metadata: Default::default(),
    }
}
fn initial() -> OwnedCheckpoint {
    Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![message("start")],
        Limits {
            parallel: 2,
            ..Limits::default()
        },
    )
    .into()
}
fn runtime() -> Runtime {
    Runtime::open(initial().into_inner(), Box::new(MemoryStore)).unwrap()
}
fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        principal: "operator".into(),
        scope: "scope".into(),
        kind,
    }
}
fn calls(state: &mut OwnedCheckpoint, names: &[&str]) {
    let Effect::Model {
        operation, round, ..
    } = step(state).unwrap()
    else {
        panic!("model")
    };
    state
        .model_result(
            &operation,
            ModelResult {
                message: Message {
                    id: Id(format!("round-{round}")),
                    role: Role::Assistant,
                    content: names
                        .iter()
                        .map(|name| {
                            Content::ToolCall(Call {
                                id: Id((*name).into()),
                                name: (*name).into(),
                                arguments: Arguments::Complete(json!({"x":1})),
                                metadata: Default::default(),
                            })
                        })
                        .collect(),
                    metadata: Default::default(),
                },
                truncated: false,
                usage: json!({}),
            },
        )
        .unwrap();
}
fn grant(state: &mut OwnedCheckpoint) -> Grant {
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = step(state).unwrap()
    else {
        panic!("authorize")
    };
    Grant {
        host: Default::default(),
        authorization: operation,
        run,
        round,
        epoch,
        scope,
        call,
        policy_revision,
        effect: EffectClass::NonIdempotent,
        parallel: true,
    }
}
fn reserve(state: &mut OwnedCheckpoint) -> Dispatch {
    let g = grant(state);
    state.authorize(g.clone()).unwrap();
    let Effect::Execute(dispatch) = step(state).unwrap() else {
        panic!("dispatch")
    };
    assert_eq!(dispatch.grant, g);
    assert_ne!(dispatch.operation, dispatch.grant.authorization);
    dispatch
}
fn done() -> ToolOutcome {
    ToolOutcome::Completed {
        value: json!("completed write"),
        error: false,
        terminate: false,
    }
}

#[test]
fn steering_between_model_intent_and_response_suppresses_every_unstarted_tool() {
    let mut s = initial();
    let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
        panic!()
    };
    let receipt = s
        .admit(
            control("c1", ControlKind::Steer(message("new approach").into())),
            Durability::Volatile,
        )
        .unwrap();
    assert!(!receipt.applied);
    s.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id("assistant".into()),
                role: Role::Assistant,
                content: vec![Content::ToolCall(Call {
                    id: Id("write".into()),
                    name: "write".into(),
                    arguments: Arguments::Complete(json!({})),
                    metadata: Default::default(),
                })],
                metadata: Default::default(),
            },
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Model { epoch: 1, .. }
    ));
    assert!(matches!(s.tools[0].state, ToolState::Suppressed(_)));
    assert_eq!(s.dispatched, 0);
    assert!(s.controls[0].applied);
    let cause = SuppressionCause::Steer(Id("c1".into()));
    assert_eq!(s.tools[0].state, ToolState::Suppressed(cause.clone()));
    assert_eq!(s.controls[0].barrier_epoch, Some(1));
    let result = s.messages.iter().find(|m| m.role == Role::Tool).unwrap();
    assert_eq!(result.metadata[SUPPRESSION_METADATA], "control_steer");
    assert_eq!(
        result.content,
        [Content::ToolResult {
            call: Id("write".into()),
            value: json!(cause.projection().1),
            error: false
        }]
    );
    assert_eq!(s.messages.last().unwrap(), &message("new approach"));
}

#[test]
fn the_first_barrier_wins_after_reload_and_duplicate_admission() {
    for cancel_first in [false, true] {
        let mut s = initial();
        calls(&mut s, &["a", "b"]);
        let steer = ControlKind::Steer(message("redirect").into());
        let (first, second, expected) = if cancel_first {
            (
                ControlKind::Cancel,
                steer,
                SuppressionCause::Cancel(Id("first".into())),
            )
        } else {
            (
                steer,
                ControlKind::Cancel,
                SuppressionCause::Steer(Id("first".into())),
            )
        };
        for (id, kind) in [
            ("first", first.clone()),
            ("pause", ControlKind::Pause),
            ("first", first),
            ("last", second),
        ] {
            s.admit(control(id, kind), Durability::Volatile).unwrap();
        }
        s.state = serde_json::from_slice(&serde_json::to_vec(&s.state).unwrap()).unwrap();
        assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
        assert_eq!(
            s.controls
                .iter()
                .map(|c| c.barrier_epoch)
                .collect::<Vec<_>>(),
            [Some(1), None, Some(2)]
        );
        assert!(s
            .tools
            .iter()
            .all(|t| t.paired && t.state == ToolState::Suppressed(expected.clone())));
        s.suppress_stale();
        assert_eq!(s.events.iter().filter(|e| matches!(&e.kind, EventKind::Suppressed { reason, .. } if reason == &expected)).count(), 2);
        for kind in [
            ControlKind::Steer(message("late").into()),
            ControlKind::Cancel,
        ] {
            let id = if matches!(kind, ControlKind::Cancel) {
                "late cancel"
            } else {
                "late steer"
            };
            s.admit(control(id, kind), Durability::Volatile).unwrap();
            assert_eq!(s.controls.last().unwrap().barrier_epoch, None);
        }
    }
}

#[test]
fn upgraded_stale_work_does_not_inherit_a_later_native_barrier() {
    for stale in [true, false] {
        let mut s = initial();
        if stale {
            calls(&mut s, &["old"]);
        }
        s.admit(
            control("v17", ControlKind::Steer(message("old input").into())),
            Durability::Volatile,
        )
        .unwrap();
        // The v17 reader cannot infer the missing admission evidence.
        s.controls[0].barrier_epoch = None;
        if !stale {
            calls(&mut s, &["fresh"]);
        }
        s.admit(control("v18", ControlKind::Cancel), Durability::Volatile)
            .unwrap();
        assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
        let ToolState::Suppressed(cause) = &s.tools[0].state else {
            panic!("expected skip")
        };
        assert_eq!(cause.projection().2, stale);
        if stale {
            assert!(matches!(cause, SuppressionCause::Legacy(_)));
        } else {
            assert_eq!(cause, &SuppressionCause::Cancel(Id("v18".into())));
        }
    }
}

#[test]
fn fork_preserves_the_first_barrier_without_its_steering_text() {
    let mut s = initial();
    calls(&mut s, &["running", "pending"]);
    reserve(&mut s);
    s.admit(
        control(
            "steer",
            ControlKind::Steer(message("private instruction").into()),
        ),
        Durability::Volatile,
    )
    .unwrap();
    let fork = s
        .fork(Id("other".into()), Id("fork-cancel".into()), "test")
        .unwrap();
    fork.validate().unwrap();
    assert!(matches!(fork.tools[0].state, ToolState::Uncertain { .. }));
    assert_eq!(
        fork.tools[1].state,
        ToolState::Suppressed(SuppressionCause::Steer(Id("steer".into())))
    );
    assert_eq!(
        fork.controls[0].kind,
        ControlKind::Erased(ControlClass::Steer)
    );
    assert!(!serde_json::to_string(&fork)
        .unwrap()
        .contains("private instruction"));
}

#[test]
fn damaged_barriers_cannot_attribute_a_skip_to_the_wrong_control() {
    let mut s = initial();
    calls(&mut s, &["call"]);
    s.admit(
        control("first", ControlKind::Steer(message("new").into())),
        Durability::Volatile,
    )
    .unwrap();
    s.admit(control("second", ControlKind::Cancel), Durability::Volatile)
        .unwrap();
    s.suppress_stale();
    s.validate().unwrap();
    for fault in 0..6 {
        let mut damaged = s.clone();
        match fault {
            0 => damaged.controls[0].barrier_epoch = Some(0),
            1 => damaged.controls[1].barrier_epoch = Some(3),
            2 => damaged.controls[1].barrier_epoch = Some(1),
            3 => damaged.controls[0].kind = ControlKind::Resume,
            4 => damaged.controls[0].admission_run += 1,
            _ => {
                damaged.tools[0].state =
                    ToolState::Suppressed(SuppressionCause::Steer(Id("second".into())))
            }
        }
        assert!(damaged.validate().is_err(), "fault {fault}");
    }
}

#[test]
fn parallel_running_work_is_retained_and_remaining_work_is_suppressed() {
    let mut s = initial();
    calls(&mut s, &["one", "two", "three"]);
    let one = reserve(&mut s);
    let two = reserve(&mut s);
    s.admit(
        control("c", ControlKind::Steer(message("redirect").into())),
        Durability::Volatile,
    )
    .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.tool_result(&two, done()).unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.tool_result(&one, done()).unwrap();
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Model { epoch: 1, .. }
    ));
    assert!(matches!(s.tools[0].state, ToolState::Done(_)));
    assert!(matches!(s.tools[1].state, ToolState::Done(_)));
    assert!(matches!(s.tools[2].state, ToolState::Suppressed(_)));
    assert_eq!(s.dispatched, 2);
}

#[test]
fn steering_invalidates_waiting_and_prepared_operation_approvals() {
    for waiting in [true, false] {
        let mut s = initial();
        calls(&mut s, &["write"]);
        let g = grant(&mut s);
        if waiting {
            s.wait_approval(&g.authorization, &g.policy_revision)
                .unwrap();
        } else {
            s.authorize(g.clone()).unwrap();
        }
        s.admit(
            control("c", ControlKind::Steer(message("change").into())),
            Durability::Volatile,
        )
        .unwrap();
        assert!(!s.authorize(g).unwrap());
        assert!(matches!(
            step(&mut s).unwrap(),
            Effect::Model { epoch: 1, .. }
        ));
        assert_eq!(s.dispatched, 0);
    }
}

#[test]
fn approval_wait_and_denial_bind_lane_run_and_operation() {
    let mut s = initial();
    calls(&mut s, &["write"]);
    let g = grant(&mut s);
    let before = s.clone();
    let mut foreign = g.authorization.clone();
    foreign.run += 1;
    assert!(!s.wait_approval(&foreign, &g.policy_revision).unwrap());
    assert!(!s
        .deny(&foreign, &g.policy_revision, "denied".into())
        .unwrap());
    foreign = g.authorization.clone();
    foreign.lane = Id("other lane".into());
    assert!(!s.wait_approval(&foreign, &g.policy_revision).unwrap());
    assert!(!s
        .deny(&foreign, &g.policy_revision, "denied".into())
        .unwrap());
    assert_eq!(s, before);
}

#[test]
fn accepted_control_owns_the_boundary_before_a_failed_model_can_retry() {
    for kind in [
        ControlKind::Steer(message("redirect").into()),
        ControlKind::Pause,
        ControlKind::Cancel,
    ] {
        let mut s = initial();
        let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
            panic!()
        };
        s.admit(control("c", kind.clone()), Durability::Volatile)
            .unwrap();
        assert!(s
            .model_failure(
                &operation,
                ModelFailure {
                    message: "overloaded".into(),
                    transient: true,
                    output_started: false,
                    partial: None,
                    reset_supported: false,
                    retry_after_ms: 0,
                }
            )
            .unwrap()
            .is_none());
        let next = step(&mut s).unwrap();
        match kind {
            ControlKind::Steer(m) => {
                assert!(matches!(next, Effect::Model { epoch: 1, .. }));
                assert_eq!(s.messages.last(), Some(&*m));
            }
            ControlKind::Pause => assert_eq!(next, Effect::Wait),
            ControlKind::Cancel => assert_eq!(next, Effect::Finished(Terminal::Cancelled)),
            _ => unreachable!(),
        }
    }
}

#[test]
fn completion_and_control_admission_have_both_serialized_orders() {
    for completion_first in [false, true] {
        let mut s = initial();
        calls(&mut s, &[]);
        if completion_first {
            assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Completed));
        }
        let receipt = s
            .admit(
                control("c", ControlKind::Steer(message("continue").into())),
                Durability::Volatile,
            )
            .unwrap();
        assert_eq!(receipt.run, if completion_first { 2 } else { 1 });
        if completion_first {
            assert!(successor(&mut s).unwrap());
        }
        assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
        assert_eq!(
            s.messages
                .iter()
                .filter(|m| **m == message("continue"))
                .count(),
            1
        );
        assert!(s.controls[0].applied);
    }
}

#[test]
fn duplicate_controls_acknowledge_once_and_conflicts_do_not_mutate_state() {
    let r = runtime();
    let c = control("c", ControlKind::Steer(message("change").into()));
    let first = r.admit(c.clone()).unwrap();
    assert_eq!(first.durability, Durability::Volatile);
    assert_eq!(r.admit(c).unwrap(), first);
    let before = r.snapshot().unwrap();
    assert!(r
        .admit(control(
            "c",
            ControlKind::Steer(message("different").into())
        ))
        .is_err());
    assert_eq!(r.snapshot().unwrap(), before);
    assert_eq!(before.epoch, 1);
}

#[test]
fn controls_cannot_change_lane_scope_or_operation_authority() {
    let r = runtime();
    let mut c = control("c", ControlKind::Cancel);
    c.scope = "another scope".into();
    assert!(matches!(r.admit(c), Err(Error::Admission)));
    let mut c = control("c", ControlKind::Cancel);
    c.lane = Id("another lane".into());
    assert!(matches!(r.admit(c), Err(Error::Admission)));
    let mut s = initial();
    calls(&mut s, &["write"]);
    let mut g = grant(&mut s);
    g.call.arguments = Arguments::Complete(json!({"x":2}));
    assert!(s.authorize(g).is_err());
    assert_eq!(s.dispatched, 0);
}

#[test]
fn restart_after_dispatch_requires_reconciliation_even_for_idempotent_tools() {
    let mut s = initial();
    calls(&mut s, &["write"]);
    let g = reserve(&mut s);
    let bytes = serde_json::to_vec(&s.state).unwrap();
    let mut restarted =
        OwnedCheckpoint::from(serde_json::from_slice::<Checkpoint>(&bytes).unwrap());
    restarted.recover().unwrap();
    assert_eq!(step(&mut restarted).unwrap(), Effect::Wait);
    assert!(matches!(
        restarted.tools[0].state,
        ToolState::Uncertain { .. }
    ));
    assert!(!restarted.tool_result(&g, done()).unwrap());
    restarted.reconcile(&g, done()).unwrap();
    assert!(matches!(
        step(&mut restarted).unwrap(),
        Effect::Model { .. }
    ));
    assert_eq!(restarted.dispatched, 1);
}

#[test]
fn malformed_and_truncated_arguments_never_dispatch() {
    for truncated in [false, true] {
        for cancel in [false, true] {
            let mut s = initial();
            let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
                panic!()
            };
            if cancel {
                s.admit(control("stop", ControlKind::Cancel), Durability::Volatile)
                    .unwrap();
            }
            s.model_result(
                &operation,
                ModelResult {
                    message: Message {
                        id: Id("a".into()),
                        role: Role::Assistant,
                        content: vec![Content::ToolCall(Call {
                            id: Id("bad".into()),
                            name: "write".into(),
                            arguments: Arguments::Invalid {
                                raw: "{".into(),
                                reason: "invalid JSON".into(),
                            },
                            metadata: Default::default(),
                        })],
                        metadata: Default::default(),
                    },
                    truncated,
                    usage: json!({}),
                },
            )
            .unwrap();
            let next = step(&mut s).unwrap();
            if cancel {
                assert_eq!(next, Effect::Finished(Terminal::Cancelled));
            } else {
                assert!(matches!(next, Effect::Model { .. }));
            }
            assert_eq!(s.dispatched, 0);
            let cause = if truncated {
                SuppressionCause::Truncated
            } else {
                SuppressionCause::InvalidArguments("invalid JSON".into())
            };
            let result = s.messages.iter().find(|m| m.role == Role::Tool).unwrap();
            assert_eq!(
                result.metadata[SUPPRESSION_METADATA],
                json!(cause.projection().0)
            );
            assert!(
                matches!(result.content.as_slice(), [Content::ToolResult { error:true, value, .. }] if value.as_str()==Some(cause.projection().1))
            );
            assert_eq!(s.tools[0].state, ToolState::Suppressed(cause));
        }
    }
}

#[test]
fn pause_resume_cancel_and_follow_up_have_distinct_boundaries() {
    let mut s = initial();
    s.admit(control("pause", ControlKind::Pause), Durability::Volatile)
        .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.admit(control("resume", ControlKind::Resume), Durability::Volatile)
        .unwrap();
    s.admit(
        control("later", ControlKind::FollowUp(message("later").into())),
        Durability::Volatile,
    )
    .unwrap();
    calls(&mut s, &[]);
    assert!(!s.controls[2].applied);
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert!(s.controls[2].applied);
    s.admit(control("cancel", ControlKind::Cancel), Durability::Volatile)
        .unwrap();
    s.recover().unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
}

#[test]
fn failed_store_never_acknowledges_acceptance_or_dispatches() {
    struct Fails(bool);
    impl Store for Fails {
        fn durability(&self) -> Durability {
            Durability::RestartSafe
        }
        fn commit(&mut self, _: &Checkpoint) -> Result<(), Error> {
            if self.0 {
                Err(Error::Storage("disk failure".into()))
            } else {
                self.0 = true;
                Ok(())
            }
        }
    }
    let r = Runtime::open(initial().into_inner(), Box::new(Fails(false))).unwrap();
    assert!(r
        .admit(control("c", ControlKind::Steer(message("change").into())))
        .is_err());
    assert!(r.claim().is_err());
}

#[test]
fn one_execution_owner_with_concurrent_admission() {
    let r = runtime();
    let owner = r.claim().unwrap();
    assert!(matches!(r.claim(), Err(Error::Busy)));
    r.admit(control("c", ControlKind::Steer(message("change").into())))
        .unwrap();
    drop(owner);
    assert!(r.claim().is_ok());
}

#[test]
fn retries_require_classified_transience_and_partial_output_reset() {
    for (transient, started, reset, retry) in [
        (true, false, false, true),
        (true, true, false, false),
        (true, true, true, true),
        (false, false, true, false),
    ] {
        let mut s = initial();
        let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
            panic!("model")
        };
        let mut effect = s
            .model_failure(
                &operation,
                ModelFailure {
                    message: "upstream".into(),
                    transient,
                    output_started: started,
                    partial: None,
                    reset_supported: reset,
                    retry_after_ms: 0,
                },
            )
            .unwrap()
            .unwrap();
        if let Effect::ResolveStream {
            operation,
            resolution,
            ..
        } = effect
        {
            assert_eq!(resolution, StreamResolution::Reset);
            assert_eq!(step(&mut s).unwrap(), Effect::Wait);
            assert!(s.stream_resolved(&operation).unwrap());
            effect = step(&mut s).unwrap();
        }
        assert_eq!(matches!(effect, Effect::Model { attempt: 1, .. }), retry);
        assert_eq!(s.messages.len(), 1);
    }
}

#[test]
fn unknown_schema_rejected_without_guessing_recovery() {
    for version in (1..SCHEMA_VERSION).chain([99]) {
        let mut s = initial();
        s.version = version;
        assert!(matches!(s.recover(), Err(Error::Schema(found)) if found == version));
    }
}

#[test]
fn paused_steering_is_accepted_until_a_model_request_can_apply_it() {
    let mut s = initial();
    s.admit(
        control("steer", ControlKind::Steer(message("change").into())),
        Durability::Volatile,
    )
    .unwrap();
    s.admit(control("pause", ControlKind::Pause), Durability::Volatile)
        .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(!s.controls[0].applied);
    s.admit(control("resume", ControlKind::Resume), Durability::Volatile)
        .unwrap();
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert!(s.controls[0].applied);
}

#[test]
fn cancel_does_not_lose_accepted_unapplied_follow_up() {
    let mut s = initial();
    s.admit(
        control("later", ControlKind::FollowUp(message("later").into())),
        Durability::Volatile,
    )
    .unwrap();
    s.admit(control("cancel", ControlKind::Cancel), Durability::Volatile)
        .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    assert_eq!(s.controls[0].run, 2);
    assert!(!s.controls[0].applied);
}

#[test]
fn successor_includes_late_follow_up_in_its_first_model_request() {
    let mut s = initial();
    calls(&mut s, &[]);
    step(&mut s).unwrap();
    s.admit(
        control("later", ControlKind::FollowUp(message("late work").into())),
        Durability::Volatile,
    )
    .unwrap();
    assert!(successor(&mut s).unwrap());
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Model { run: 2, .. }
    ));
    assert_eq!(s.messages.last().unwrap(), &message("late work"));
    assert!(s.controls[0].applied);
}

#[test]
fn admission_between_revision_read_and_wait_registration_is_not_lost() {
    use std::{
        future::Future,
        task::{Context, Poll},
    };
    let runtime = runtime();
    let revision = runtime.revision();
    runtime
        .admit(control(
            "wake",
            ControlKind::Steer(message("redirect").into()),
        ))
        .unwrap();
    let mut wait = Box::pin(runtime.changed(revision));
    let waker = futures::task::noop_waker();
    assert_eq!(
        wait.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(())
    );
}
