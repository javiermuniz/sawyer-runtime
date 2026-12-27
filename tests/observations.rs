#![allow(clippy::unwrap_used, clippy::expect_used)]
use proptest::prelude::*;
use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::*, context::ContextAnswer, policy::*, protocol::*};
use serde_json::json;
mod common;
use common::{step, successor, OwnedCheckpoint};

fn message(id: &str, role: Role, content: Vec<Content>) -> Message {
    Message {
        id: Id(id.into()),
        role,
        content,
        metadata: Default::default(),
    }
}
fn user(id: &str) -> Message {
    message(id, Role::User, vec![Content::Text(id.into())])
}
fn external(id: &str) -> Message {
    sawyer_runtime::input::external(Id(id.into()), "agent".into(), "untrusted data".into())
}
fn real_call() -> Vec<Content> {
    vec![Content::ToolCall(Call {
        id: Id("real".into()),
        name: "fixture".into(),
        arguments: Arguments::Complete(json!({})),
        metadata: Default::default(),
    })]
}
fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "host".into(),
        kind,
    }
}
fn observe(id: &str) -> AdmittedControl {
    control(id, ControlKind::Observation(external(id).into()))
}
fn initial() -> Checkpoint {
    let mut s = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![user("start")],
        Limits::default(),
    );
    s.configure_context(vec![], 1).unwrap();
    s
}
fn model(s: &mut OwnedCheckpoint) -> OperationId {
    let effect = step(s).unwrap();
    let effect = if let Effect::PrepareContext(request) = effect {
        s.context_result(&request, ContextAnswer::Unchanged)
            .unwrap();
        step(s).unwrap()
    } else {
        effect
    };
    let Effect::Model { operation, .. } = effect else {
        panic!("expected model: {effect:?}");
    };
    s.validate().unwrap();
    operation
}
fn answer(s: &mut OwnedCheckpoint, op: &OperationId, content: Vec<Content>) {
    s.model_result(
        op,
        ModelResult {
            message: message("answer", Role::Assistant, content),
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
}
fn keep(s: &mut OwnedCheckpoint, transient: bool) {
    let op = model(s);
    let Effect::ResolveStream { operation, .. } = s
        .model_failure(
            &op,
            ModelFailure {
                message: "interrupted".into(),
                transient,
                output_started: true,
                partial: Some(message(
                    "partial",
                    Role::Assistant,
                    vec![Content::Text("visible partial".into())],
                )),
                reset_supported: false,
                retry_after_ms: 0,
            },
        )
        .unwrap()
        .unwrap()
    else {
        panic!("keep")
    };
    s.stream_resolved(&operation).unwrap();
}
fn applied(s: &Checkpoint, id: &str) -> bool {
    s.controls.iter().find(|c| c.id.0 == id).unwrap().applied
}

#[test]
fn observation_before_steer_does_not_move_kept_partial_position() {
    for observation_first in [true, false] {
        let mut s = OwnedCheckpoint::from(initial());
        keep(&mut s, true);
        let old_len = s.messages.len();
        let frontier = s.context.as_ref().unwrap().frontier;
        let mail = observe("mail");
        let steer = control("steer", ControlKind::Steer(user("redirect").into()));
        for c in if observation_first {
            [mail, steer]
        } else {
            [steer, mail]
        } {
            s.admit(c, Durability::Volatile).unwrap();
        }
        model(&mut s);
        assert_eq!(
            s.messages[old_len].content[0],
            Content::Text("visible partial".into())
        );
        let after_partial: Vec<_> = s.messages[old_len + 1..]
            .iter()
            .map(|m| m.id.0.as_str())
            .collect();
        assert_eq!(
            after_partial,
            if observation_first {
                vec!["mail", "redirect"]
            } else {
                vec!["redirect", "mail"]
            }
        );
        assert_eq!(s.context.as_ref().unwrap().frontier, frontier);
        assert!(applied(&s, "mail") && applied(&s, "steer"));
        assert!(s.pending_interruption.is_none());
        assert_eq!(s.model_context(), &s.messages);
    }
}

#[test]
fn observation_cannot_project_kept_partial_by_itself() {
    let mut s = OwnedCheckpoint::from(initial());
    keep(&mut s, true);
    let old = s.messages.clone();
    s.admit(control("pause", ControlKind::Pause), Durability::Volatile)
        .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.admit(control("resume", ControlKind::Resume), Durability::Volatile)
        .unwrap();
    s.admit(observe("mail"), Durability::Volatile).unwrap();
    let op = model(&mut s);
    assert_eq!(s.messages, old);
    assert!(!applied(&s, "mail"));
    assert!(s.pending_interruption.is_some());
    // A real answer clears the slot. The following needed request consumes mail.
    answer(&mut s, &op, real_call());
    s.admit(
        control("steer", ControlKind::Steer(user("new").into())),
        Durability::Volatile,
    )
    .unwrap();
    model(&mut s);
    assert!(applied(&s, "mail"));
    assert!(s.pending_interruption.is_none());
}

#[test]
fn observation_transfers_after_failed_partial_and_applies_with_successor_message() {
    let mut s = OwnedCheckpoint::from(initial());
    keep(&mut s, false);
    s.admit(observe("mail"), Durability::Volatile).unwrap();
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Finished(Terminal::Failed(_))
    ));
    assert!(s.pending_interruption.is_some());
    assert!(s.tools.iter().all(|t| t.paired));
    assert!(!successor(&mut s).unwrap());
    s.admit(
        control("new", ControlKind::Steer(user("new").into())),
        Durability::Volatile,
    )
    .unwrap();
    assert!(successor(&mut s).unwrap());
    model(&mut s);
    assert_eq!(
        s.messages[1].content[0],
        Content::Text("visible partial".into())
    );
    assert_eq!(
        s.messages[2..]
            .iter()
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>(),
        ["mail", "new"]
    );
    assert_eq!(s.interrupted.len(), 1);
    assert!(applied(&s, "mail"));
}

#[test]
fn cancel_projects_partial_and_transfers_observation_without_starting_work() {
    let mut s = OwnedCheckpoint::from(initial());
    keep(&mut s, true);
    s.admit(observe("mail"), Durability::Volatile).unwrap();
    s.admit(control("stop", ControlKind::Cancel), Durability::Volatile)
        .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    assert!(s.pending_interruption.is_none());
    assert!(!applied(&s, "mail"));
    assert_eq!(s.messages.len(), 2);
    assert_eq!(s.controls[0].run, 2);
    assert!(!successor(&mut s).unwrap());
    s.validate().unwrap();
}

#[test]
fn observation_neither_reopens_a_completed_turn_nor_funds_budget() {
    for zero_budget in [false, true] {
        let mut state = initial();
        if zero_budget {
            state.limits.rounds = 0;
        }
        state
            .configure_execution_policy(ExecutionPolicy {
                successor: SuccessorPolicy {
                    fresh_budget: true,
                    unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
                },
                ..ExecutionPolicy::default()
            })
            .unwrap();
        let mut s = OwnedCheckpoint::from(state);
        if !zero_budget {
            let op = model(&mut s);
            answer(&mut s, &op, vec![Content::Text("done".into())]);
        }
        s.admit(observe("mail"), Durability::Volatile).unwrap();
        assert!(matches!(step(&mut s).unwrap(), Effect::Finished(_)));
        let epoch = s.epoch;
        assert!(!successor(&mut s).unwrap());
        assert_eq!(s.epoch, epoch);
        assert!(!s.has_runnable_continuation());
        assert!(!applied(&s, "mail"));
    }
}

#[test]
fn platform_observation_acknowledgment_survives_restart_and_is_applied_once() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = canonical::open(dir.path(), initial()).unwrap();
    let receipt = runtime.admit(observe("mail")).unwrap();
    assert!(!receipt.applied);
    drop(runtime);
    let runtime = canonical::open(dir.path(), initial()).unwrap();
    assert_eq!(runtime.admit(observe("mail")).unwrap(), receipt);
    let owner = runtime.claim().unwrap();
    let Effect::PrepareContext(request) = owner.advance().unwrap() else {
        panic!("prepare")
    };
    runtime
        .transaction(|s| s.context_result(&request, ContextAnswer::Unchanged))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    assert!(runtime.admit(observe("mail")).unwrap().applied);
    assert_eq!(runtime.snapshot().unwrap().messages.len(), 2);
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(dir.path(), initial()).unwrap();
    assert!(runtime.admit(observe("mail")).unwrap().applied);
    assert_eq!(runtime.snapshot().unwrap().messages.len(), 2);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_external_input_preserves_payload_and_records_boundary(text in ".{0,256}") {
        let mut input=external("mail");
        input.content=vec![Content::Text(format!("untrusted: {text}"))];
        let mut s=OwnedCheckpoint::from(initial());
        s.admit(control("mail",ControlKind::Observation(input.clone().into())),Durability::Volatile).unwrap();
        model(&mut s);
        prop_assert_eq!(&s.messages[1],&input);
        prop_assert_eq!(s.input_turns(),&[1]);
        prop_assert_eq!(s.context.as_ref().unwrap().frontier,0);
        let Phase::Model{operation,..}=s.phase.clone() else {unreachable!()};
        answer(&mut s,&operation,vec![Content::Text("answer".into())]);
        for cut in 0..=2 {
            let mut test=s.clone();
            test.context.as_mut().unwrap().view.cut=cut;
            prop_assert!(test.validate().is_ok());
        }
    }
}

#[test]
fn invalid_observation_from_serialization_is_refused_without_receipt() {
    let mut value = serde_json::to_value(external("mail")).unwrap();
    value["role"] = json!("Tool");
    let invalid: Message = serde_json::from_value(value).unwrap();
    let mut s = initial();
    let before = s.clone();
    assert!(s
        .admit(
            control("mail", ControlKind::Observation(invalid.into())),
            Durability::Volatile
        )
        .is_err());
    assert_eq!(s, before);
}

#[test]
fn observation_does_not_invalidate_a_pending_operation_approval() {
    let mut s = OwnedCheckpoint::from(initial());
    let op = model(&mut s);
    answer(&mut s, &op, real_call());
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = step(&mut s).unwrap()
    else {
        panic!("authorize")
    };
    let grant = Grant {
        host: Default::default(),
        authorization: operation.clone(),
        policy_revision: policy_revision.clone(),
        run,
        round,
        epoch,
        scope,
        call,
        effect: EffectClass::ReadOnly,
        parallel: false,
    };
    s.wait_approval(&operation, &policy_revision).unwrap();
    s.admit(observe("mail"), Durability::Volatile).unwrap();
    assert_eq!(s.epoch, epoch);
    assert!(s.authorize(grant).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Execute(_)));
    assert!(!applied(&s, "mail"));
}

#[test]
fn observations_reject_invalid_or_privileged_messages() {
    let good = external("mail");
    let mut invalid = Vec::new();
    for role in [Role::Assistant, Role::System, Role::Tool] {
        let mut bad = good.clone();
        bad.role = role;
        invalid.push(bad);
    }
    for content in [
        vec![],
        vec![Content::Text(" ".into())],
        vec![Content::Text("a".into()), Content::Text("b".into())],
        real_call(),
        vec![Content::ToolResult {
            call: Id("c".into()),
            value: json!("answer"),
            error: false,
        }],
        vec![Content::Image {
            mime: "image/png".into(),
            source: json!("image"),
        }],
        vec![Content::Extension {
            namespace: "provider".into(),
            value: json!({}),
        }],
    ] {
        let mut bad = good.clone();
        bad.content = content;
        invalid.push(bad);
    }
    let mut bad = good.clone();
    bad.id = Id(String::new());
    invalid.push(bad);
    let mut bad = good.clone();
    bad.metadata.clear();
    invalid.push(bad);
    for value in [
        json!({}),
        json!({"sender":""}),
        json!({"sender":"agent","permission":true}),
        json!("agent"),
    ] {
        let mut bad = good.clone();
        bad.metadata
            .insert(sawyer_runtime::input::EXTERNAL_INPUT.into(), value);
        invalid.push(bad);
    }
    for message in invalid {
        let mut s = initial();
        let before = s.clone();
        assert!(s
            .admit(
                control("mail", ControlKind::Observation(message.into())),
                Durability::RestartSafe
            )
            .is_err());
        assert_eq!(s, before);
    }
    for kind in [
        ControlKind::Steer(good.clone().into()),
        ControlKind::FollowUp(good.into()),
    ] {
        let mut s = initial();
        let before = s.clone();
        assert!(s
            .admit(control("forged", kind), Durability::RestartSafe)
            .is_err());
        assert_eq!(s, before);
    }
}

#[test]
fn platform_observation_and_host_policy_are_one_durable_admission() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = canonical::open(dir.path(), initial()).unwrap();
    let receipt = runtime
        .transaction(|s| {
            s.host = json!({"outside_read":true,"mail_batch":"1:2:3"}).into();
            s.change_policy_revision("outside-read".into())?;
            s.admit(observe("mail"), Durability::RestartSafe)
        })
        .unwrap();
    assert!(!receipt.applied);
    drop(runtime);
    let runtime = canonical::open(dir.path(), initial()).unwrap();
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(
        snapshot.host,
        json!({"outside_read":true,"mail_batch":"1:2:3"})
    );
    assert_eq!(snapshot.policy_revision, "outside-read");
    assert_eq!(runtime.admit(observe("mail")).unwrap(), receipt);
}

#[test]
fn ordinary_retry_keeps_frozen_request_even_without_a_partial() {
    let mut s = OwnedCheckpoint::from(initial());
    let op = model(&mut s);
    let request = s.model_context().to_vec();
    s.admit(observe("mail"), Durability::Volatile).unwrap();
    assert!(matches!(
        s.model_failure(
            &op,
            ModelFailure {
                message: "transient".into(),
                transient: true,
                output_started: false,
                partial: None,
                reset_supported: true,
                retry_after_ms: 0
            }
        )
        .unwrap(),
        Some(Effect::Model { .. })
    ));
    assert_eq!(s.model_context(), &request);
    assert!(!applied(&s, "mail"));
    s.validate().unwrap();
}

#[test]
fn kept_partial_after_tool_round_cannot_leave_unpaired_results_for_successor() {
    let mut s = OwnedCheckpoint::from(initial());
    let op = model(&mut s);
    answer(&mut s, &op, real_call());
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = step(&mut s).unwrap()
    else {
        panic!("authorize")
    };
    s.authorize(Grant {
        host: Default::default(),
        authorization: operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
        effect: EffectClass::ReadOnly,
        parallel: false,
    })
    .unwrap();
    let Effect::Execute(dispatch) = step(&mut s).unwrap() else {
        panic!("execute")
    };
    s.tool_result(
        &dispatch,
        ToolOutcome::Completed {
            value: json!("done"),
            error: false,
            terminate: false,
        },
    )
    .unwrap();
    keep(&mut s, false);
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Finished(Terminal::Failed(_))
    ));
    assert!(s.pending_interruption.is_some());
    assert_eq!(s.tools.len(), 1);
    assert!(s.tools[0].paired);
    let before = s.messages.len();
    s.admit(observe("mail"), Durability::Volatile).unwrap();
    s.admit(
        control("new", ControlKind::Steer(user("new").into())),
        Durability::Volatile,
    )
    .unwrap();
    assert!(successor(&mut s).unwrap());
    assert_eq!(s.messages.len(), before);
    model(&mut s);
    assert_eq!(
        s.messages[before].content[0],
        Content::Text("visible partial".into())
    );
}

#[test]
fn reserved_interruption_metadata_is_rejected_before_any_control_receipt() {
    for kind in 0..3 {
        let mut cp = initial();
        let input = if kind == 0 {
            let mut value = serde_json::to_value(external("mail")).unwrap();
            value["metadata"][sawyer_runtime::interrupted::NAMESPACE] = json!({"x":1});
            ControlKind::Observation(serde_json::from_value(value).unwrap())
        } else {
            let mut input = message(
                "forged",
                Role::Assistant,
                vec![Content::Text("partial".into())],
            );
            input.metadata.insert(
                sawyer_runtime::interrupted::NAMESPACE.into(),
                json!({"x":1}),
            );
            if kind == 1 {
                ControlKind::Steer(input.into())
            } else {
                ControlKind::FollowUp(input.into())
            }
        };
        let before = cp.clone();
        assert!(cp
            .admit(control("poison", input), Durability::RestartSafe)
            .is_err());
        assert_eq!(cp, before);
    }
}

#[test]
fn observation_collisions_are_refused_before_acknowledgment() {
    for id in ["start", "first", "pending-message"] {
        let mut s = OwnedCheckpoint::from(initial());
        s.admit(observe("first"), Durability::Volatile).unwrap();
        s.admit(
            control(
                "pending-control",
                ControlKind::FollowUp(user("pending-message").into()),
            ),
            Durability::Volatile,
        )
        .unwrap();
        let before = s.clone();
        assert!(s
            .admit(
                control("second", ControlKind::Observation(external(id).into())),
                Durability::RestartSafe
            )
            .is_err());
        assert_eq!(s, before);
        assert_eq!(
            s.admit(observe("first"), Durability::Volatile).unwrap().id,
            Id("first".into())
        );
    }
    let mut s = OwnedCheckpoint::from(initial());
    keep(&mut s, true);
    let projected = s
        .pending_interruption
        .as_ref()
        .unwrap()
        .message
        .as_ref()
        .unwrap()
        .id
        .clone();
    let mut input = external("collision-with-partial");
    input.id = projected;
    let before = s.clone();
    assert!(s
        .admit(
            control("collision", ControlKind::Observation(input.into())),
            Durability::RestartSafe
        )
        .is_err());
    assert_eq!(s, before);
}

#[test]
fn malformed_pending_observation_in_serialized_checkpoint_is_refused() {
    let mut cp = initial();
    cp.admit(observe("mail"), Durability::Volatile).unwrap();
    let mut saved = serde_json::to_value(cp).unwrap();
    saved["controls"][0]["kind"]["Observation"]["role"] = json!("System");
    let corrupt: Checkpoint = serde_json::from_value(saved).unwrap();
    assert!(corrupt.validate().is_err());
}

fn chat_initial() -> Checkpoint {
    let mut s = initial();
    s.configure_execution_policy(ExecutionPolicy {
        observation_continuation: true,
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    s
}

#[test]
fn chat_mail_wakes_idle_lane_without_steering() {
    let mut s = chat_initial();
    let epoch = s.epoch;
    assert!(!s.has_runnable_continuation());
    s.admit(observe("mail"), Durability::RestartSafe).unwrap();
    assert!(s.has_runnable_continuation(), "chat mail is accepted work");
    assert_eq!(s.epoch, epoch);
    let mut owned = OwnedCheckpoint::from(s);
    model(&mut owned);
    assert!(applied(&owned, "mail"));
    assert_eq!(owned.epoch, epoch);
}

#[test]
fn chat_mail_at_finishing_continues_same_run() {
    let mut s = OwnedCheckpoint::from(chat_initial());
    let op = model(&mut s);
    answer(&mut s, &op, vec![Content::Text("done".into())]);
    let run = s.run;
    let epoch = s.epoch;
    s.admit(observe("mail"), Durability::RestartSafe).unwrap();
    model(&mut s);
    assert_eq!(s.run, run);
    assert_eq!(s.epoch, epoch);
    assert!(applied(&s, "mail"));
}

#[test]
fn chat_mail_funds_one_budget_even_when_transferred_unapplied() {
    let mut state = chat_initial();
    state.limits.rounds = 0;
    let mut s = OwnedCheckpoint::from(state);
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
    let receipt = s.admit(observe("mail"), Durability::RestartSafe).unwrap();
    assert!(successor(&mut s).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
    assert_eq!(
        s.admit(observe("mail"), Durability::RestartSafe)
            .unwrap()
            .sequence,
        receipt.sequence
    );
    assert!(
        !successor(&mut s).unwrap(),
        "same mail cannot fund a second budget"
    );
    s.admit(observe("second-mail"), Durability::RestartSafe)
        .unwrap();
    assert!(successor(&mut s).unwrap());
}

#[test]
fn chat_mail_projects_kept_partial_before_complete_external() {
    let mut s = OwnedCheckpoint::from(chat_initial());
    keep(&mut s, true);
    s.admit(
        control("pause", ControlKind::Pause),
        Durability::RestartSafe,
    )
    .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.admit(observe("mail"), Durability::RestartSafe).unwrap();
    s.admit(
        control("resume", ControlKind::Resume),
        Durability::RestartSafe,
    )
    .unwrap();
    model(&mut s);
    assert_eq!(
        s.messages[1].content[0],
        Content::Text("visible partial".into())
    );
    assert_eq!(
        s.messages[2..]
            .iter()
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>(),
        ["mail"]
    );
    assert!(s.pending_interruption.is_none());
    assert_eq!(s.model_context().last().unwrap().role, Role::User);
}

#[test]
fn platform_chat_mail_ack_restart_preserves_wake_and_single_application() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = canonical::open(dir.path(), chat_initial()).unwrap();
    let receipt = runtime.admit(observe("mail")).unwrap();
    drop(runtime);
    let runtime = canonical::open(dir.path(), chat_initial()).unwrap();
    assert!(runtime.snapshot().unwrap().has_runnable_continuation());
    assert_eq!(runtime.admit(observe("mail")).unwrap(), receipt);
    let owner = runtime.claim().unwrap();
    let Effect::PrepareContext(request) = owner.advance().unwrap() else {
        panic!("prepare")
    };
    runtime
        .transaction(|s| s.context_result(&request, ContextAnswer::Unchanged))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(dir.path(), chat_initial()).unwrap();
    assert!(runtime.admit(observe("mail")).unwrap().applied);
    assert_eq!(runtime.snapshot().unwrap().messages.len(), 2);
}

#[test]
fn chat_stop_with_pending_mail_starts_serialized_successor() {
    let mut s = OwnedCheckpoint::from(chat_initial());
    s.admit(observe("mail"), Durability::RestartSafe).unwrap();
    s.admit(
        control("stop", ControlKind::Cancel),
        Durability::RestartSafe,
    )
    .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    assert!(!applied(&s, "mail"));
    assert!(successor(&mut s).unwrap());
    model(&mut s);
    assert_eq!(s.run, 2);
    assert_eq!(
        s.messages[1..]
            .iter()
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>(),
        ["mail"]
    );
}

#[test]
fn strict_observation_cannot_fund_transferred_message_with_fresh_budget_policy() {
    let mut cp = initial();
    cp.limits.rounds = 0;
    cp.configure_execution_policy(ExecutionPolicy {
        observation_continuation: false,
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    let mut s = OwnedCheckpoint::from(cp);
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
    s.admit(
        control("old", ControlKind::FollowUp(user("old").into())),
        Durability::RestartSafe,
    )
    .unwrap();
    assert!(successor(&mut s).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
    assert!(!applied(&s, "old"));
    s.admit(observe("new-mail"), Durability::RestartSafe)
        .unwrap();
    assert!(!successor(&mut s).unwrap());
}

#[test]
fn instruction_control_requires_a_user_role_before_durable_admission() {
    use sawyer_runtime::store::{MemoryStore, Runtime};
    for role in [Role::System, Role::Assistant, Role::Tool] {
        for steer in [false, true] {
            let runtime = Runtime::open(initial(), Box::new(MemoryStore)).unwrap();
            let input = message(
                "invalid-role",
                role,
                vec![Content::Text("instruction".into())],
            );
            let kind = if steer {
                ControlKind::Steer(input.into())
            } else {
                ControlKind::FollowUp(input.into())
            };
            let before = runtime.snapshot().unwrap();
            let revision = runtime.revision();
            assert!(runtime.admit(control("invalid", kind)).is_err());
            assert_eq!(runtime.snapshot().unwrap(), before);
            assert_eq!(runtime.revision(), revision);
            // A refusal leaves the lane usable; the good input can be applied.
            runtime
                .admit(control(
                    "valid",
                    ControlKind::Steer(user("valid-input").into()),
                ))
                .unwrap();
            let owner = runtime.claim().unwrap();
            let mut effect = owner.advance().unwrap();
            if let Effect::PrepareContext(request) = effect {
                runtime
                    .transaction(|cp| {
                        cp.context_result(&request, ContextAnswer::Unchanged)
                            .map(|_| ())
                    })
                    .unwrap();
                effect = owner.advance().unwrap();
            }
            assert!(matches!(effect, Effect::Model { .. }));
            let cp = runtime.snapshot().unwrap();
            cp.validate().unwrap();
            assert_eq!(cp.messages.last().unwrap(), &user("valid-input"));
        }
    }
}
