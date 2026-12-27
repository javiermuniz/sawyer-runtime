//! Real-transition witnesses for the approved closed-lane edit protocol.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use proptest::prelude::*;
use sawyer_runtime::conformance::{calls, canonical};
use sawyer_runtime::{
    checkpoint::*, context::ContextAnswer, edits::*, policy::*, protocol::*, store::*,
};
use serde_json::json;

fn message(id: &str, role: Role) -> Message {
    Message {
        id: Id(id.into()),
        role,
        content: vec![Content::Text(id.into())],
        metadata: Default::default(),
    }
}
fn initial() -> Checkpoint {
    imported(
        vec![
            message("old-user", Role::User),
            message("old-answer", Role::Assistant),
        ],
        vec![0],
    )
}
fn imported(messages: Vec<Message>, turns: Vec<usize>) -> Checkpoint {
    let mut cp = Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        ImportedHistory::new(messages, turns).unwrap(),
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
    cp.host = json!({"secret":"old host payload","restricted":true}).into();
    cp
}
fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind,
    }
}
fn admit(cp: &mut Checkpoint, id: &str, kind: ControlKind) -> Receipt {
    cp.admit(control(id, kind), Durability::RestartSafe)
        .unwrap()
}
fn request(cp: &Checkpoint, kind: EditKind) -> AdmittedEdit {
    AdmittedEdit {
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "operator".into(),
        target: cp.edit_target(),
        kind,
        host: json!({"restricted":true}).into(),
    }
}
fn edit(cp: &mut Checkpoint, kind: EditKind) -> Edited {
    let r = request(cp, kind);
    cp.edit(r, Durability::RestartSafe).unwrap()
}
fn retry() -> EditKind {
    EditKind::Retract {
        settings: json!({"model":"chosen"}),
    }
}
fn model(cp: &mut Checkpoint, owner: &OwnerToken) -> OperationId {
    loop {
        match cp.advance(owner).unwrap() {
            Effect::Model { operation, .. } => return operation,
            Effect::PrepareContext(r) => {
                cp.context_result(&r, ContextAnswer::Unchanged).unwrap();
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
fn answer(cp: &mut Checkpoint, owner: &OwnerToken) {
    let operation = model(cp, owner);
    cp.model_result(
        &operation,
        ModelResult {
            message: message(&format!("answer-{}", cp.run), Role::Assistant),
            usage: json!({}),
            truncated: false,
        },
    )
    .unwrap();
    assert_eq!(
        cp.advance(owner).unwrap(),
        Effect::Finished(Terminal::Completed)
    );
}
/// A successor run that the model answers with one message.
fn answer_run(cp: &mut Checkpoint) {
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    answer(cp, &owner);
    cp.release_owner(&owner).unwrap();
}
/// Retract removes the last answer, and it keeps the archive of the calls
/// with an unknown result.
fn retract_keeps_the_archive(cp: &mut Checkpoint) {
    let archive = cp.unknown_archive.clone();
    let prefix = cp.messages[..cp.messages.len() - 1].to_vec();
    edit(cp, retry());
    assert_eq!(cp.messages.records(), prefix);
    assert_eq!(cp.unknown_archive, archive);
}
fn observation(id: &str) -> ControlKind {
    ControlKind::Observation(
        sawyer_runtime::input::external(Id(id.into()), "agent".into(), "mail-body".into()).into(),
    )
}
fn unknown() -> (Checkpoint, Dispatch) {
    unknown_with_mail(false)
}
fn unknown_with_mail(preclose_mail: bool) -> (Checkpoint, Dispatch) {
    unknown_with_pending(preclose_mail, false)
}
/// A run for a new user message. The model makes one call in the message
/// `answer`, and the call has its dispatch.
fn one_call(call: Call, answer: &str, parallel: bool) -> (Checkpoint, OwnerToken, Dispatch) {
    let mut cp = initial();
    admit(
        &mut cp,
        "new-user",
        ControlKind::FollowUp(message("new-user", Role::User).into()),
    );
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    let operation = model(&mut cp, &owner);
    let mut steps = (&mut cp, &owner);
    calls::model_calls(&mut steps, &operation, answer, [call]);
    let dispatch = calls::run_next(&mut steps, EffectClass::NonIdempotent, parallel);
    (cp, owner, dispatch)
}
/// The run is cancelled, and its owner releases the lane.
fn cancel(cp: &mut Checkpoint, owner: &OwnerToken) {
    admit(cp, "cancel", ControlKind::Cancel);
    assert_eq!(
        cp.advance(owner).unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    cp.release_owner(owner).unwrap();
}
fn unknown_with_pending(preclose_mail: bool, preclose_user: bool) -> (Checkpoint, Dispatch) {
    let call = calls::call("effect", "write", json!({"secret":"unknown-arguments"}));
    let (mut cp, owner, dispatch) = one_call(call, "unknown-call", false);
    cp.tool_result(
        &dispatch,
        ToolOutcome::Uncertain {
            reason: "unknown-reason".into(),
        },
    )
    .unwrap();
    if preclose_mail {
        admit(&mut cp, "fresh-mail", observation("fresh-mail"));
    }
    if preclose_user {
        admit(
            &mut cp,
            "old-pending-user",
            ControlKind::FollowUp(message("old-pending-user", Role::User).into()),
        );
    }
    cancel(&mut cp, &owner);
    (cp, dispatch)
}

#[test]
fn trusted_input_offsets_preserve_control_body_and_ignore_other_provider_user_rows() {
    let mut cp = imported(
        vec![
            message("replay", Role::User),
            message("real", Role::User),
            message("attachment", Role::User),
            message("reply", Role::Assistant),
        ],
        vec![1],
    );
    assert_eq!(edit(&mut cp, retry()).retained, 2);
    assert_eq!(cp.input_turns(), &[1]);
    admit(
        &mut cp,
        "user",
        ControlKind::FollowUp(message("new", Role::User).into()),
    );
    answer_run(&mut cp);
    let body = cp
        .controls
        .iter()
        .find(|c| c.id.0 == "user")
        .unwrap()
        .kind
        .clone();
    assert!(matches!(body, ControlKind::FollowUp(_)));
    assert_eq!(cp.input_turns(), &[1, 2]);
    edit(&mut cp, retry());
    assert_eq!(
        cp.controls.iter().find(|c| c.id.0 == "user").unwrap().kind,
        body
    );
    edit(&mut cp, EditKind::erase());
    assert!(cp.input_turns().is_empty());
}

#[test]
fn trusted_offsets_require_explicit_import_and_valid_order_role_and_bounds() {
    let messages = vec![
        message("replay", Role::User),
        message("answer", Role::Assistant),
    ];
    for turns in [vec![1], vec![2], vec![0, 0], vec![1, 0]] {
        assert!(ImportedHistory::new(messages.clone(), turns).is_err());
    }
    let mut unclassified = Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        messages,
        Limits::default(),
    );
    let before = unclassified.clone();
    let request = request(&unclassified, retry());
    assert!(unclassified.edit(request, Durability::RestartSafe).is_err());
    assert_eq!(unclassified, before);
    let cp = initial();
    for turns in [json!([2]), json!([0, 0]), json!([1]), json!([1, 0])] {
        let mut raw = serde_json::to_value(&cp).unwrap();
        raw["input_turns"] = turns;
        let damaged: Checkpoint = serde_json::from_value(raw).unwrap();
        assert!(damaged.validate().is_err());
    }
    let mut raw = serde_json::to_value(cp).unwrap();
    raw.as_object_mut().unwrap().remove("input_turns");
    assert!(serde_json::from_value::<Checkpoint>(raw).is_err());
}

#[test]
fn edit_authentication_and_open_ownerless_lane_refuse_without_changes() {
    for kind in [EditKind::erase(), retry()] {
        for mutation in 0..3 {
            let mut cp = initial();
            let mut request = request(&cp, kind.clone());
            match mutation {
                0 => request.lane = Id("foreign".into()),
                1 => request.scope = "foreign".into(),
                _ => request.principal = " \t".into(),
            }
            let before = cp.clone();
            assert!(matches!(
                cp.edit(request, Durability::RestartSafe),
                Err(Error::Admission)
            ));
            assert_eq!(cp, before);
        }
        let mut cp = initial();
        admit(
            &mut cp,
            "user",
            ControlKind::FollowUp(message("user", Role::User).into()),
        );
        let mut owner = cp.claim_owner().unwrap();
        assert!(cp.start_successor(&mut owner).unwrap());
        model(&mut cp, &owner);
        cp.recover().unwrap();
        assert!(!cp.owner_active);
        assert!(!matches!(cp.phase, Phase::Terminal(_)));
        let before = cp.clone();
        let request = request(&cp, kind);
        assert!(matches!(
            cp.edit(request, Durability::RestartSafe),
            Err(Error::Busy)
        ));
        assert_eq!(cp, before);
    }
}

#[test]
fn old_pending_user_cannot_regenerate_an_unknown_tail() {
    let (mut cp, _) = unknown_with_pending(false, true);
    assert!(cp
        .controls
        .iter()
        .any(|c| c.id.0 == "old-pending-user" && !c.applied));
    let before = cp.clone();
    let request = request(&cp, retry());
    assert!(cp.edit(request, Durability::RestartSafe).is_err());
    assert_eq!(cp, before);
    admit(
        &mut cp,
        "new",
        ControlKind::FollowUp(message("new", Role::User).into()),
    );
    let before = cp.clone();
    assert!(!edit(&mut cp, retry()).changed);
    assert_eq!(cp, before);
}

#[test]
fn retry_with_applied_mail_can_be_regenerated_again() {
    let mut cp = initial();
    let first = edit(&mut cp, retry());
    admit(&mut cp, "mail", observation("mail"));
    answer_run(&mut cp);
    assert!(cp.controls.iter().any(|c| c.id.0 == "mail" && c.applied));
    let second = edit(&mut cp, retry());
    assert!(second.changed);
    assert_ne!(first.retry, second.retry);
    let ControlKind::Observation(mail) = observation("mail") else {
        unreachable!()
    };
    assert_eq!(
        cp.messages,
        vec![message("old-user", Role::User), mail.into_inner()]
    );
    assert!(matches!(
        cp.controls.iter().find(|c| c.id.0 == "mail").unwrap().kind,
        ControlKind::Observation(_)
    ));
}

fn interrupted_reply(cancel: bool) -> Checkpoint {
    let mut cp = initial();
    admit(
        &mut cp,
        "user",
        ControlKind::FollowUp(message("user", Role::User).into()),
    );
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    let operation = model(&mut cp, &owner);
    let Some(Effect::ResolveStream {
        operation: resolve,
        resolution: StreamResolution::Keep,
        ..
    }) = cp
        .model_failure(
            &operation,
            ModelFailure {
                message: "provider failure".into(),
                transient: false,
                output_started: true,
                partial: Some(message("private-partial", Role::Assistant)),
                reset_supported: false,
                retry_after_ms: 0,
            },
        )
        .unwrap()
    else {
        panic!("keep partial")
    };
    assert!(cp.stream_resolved(&resolve).unwrap());
    if cancel {
        admit(&mut cp, "stop", ControlKind::Cancel);
    }
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Finished(_)));
    cp.release_owner(&owner).unwrap();
    cp
}

#[test]
fn stopped_partial_at_user_cut_is_removed_by_retract() {
    let mut cp = interrupted_reply(true);
    let cut = cp
        .messages
        .iter()
        .rposition(|m| m.role == Role::User)
        .unwrap()
        + 1;
    assert_eq!(cp.interrupted.len(), 1);
    assert_eq!(cp.interrupted[0].message_count, cut);
    assert!(cp
        .messages
        .iter()
        .any(sawyer_runtime::interrupted::is_interrupted));
    edit(&mut cp, retry());
    assert!(cp.interrupted.is_empty());
    assert!(!serde_json::to_string(&cp)
        .unwrap()
        .contains("private-partial"));
}

#[test]
fn failed_keep_can_close_with_pending_interruption_and_both_edits_remove_it() {
    for kind in [EditKind::erase(), retry()] {
        let mut cp = interrupted_reply(false);
        assert!(matches!(cp.phase, Phase::Terminal(Terminal::Failed(_))));
        assert!(cp.pending_interruption.is_some());
        cp.validate().unwrap();
        edit(&mut cp, kind);
        assert!(cp.pending_interruption.is_none());
        assert!(!serde_json::to_string(&cp)
            .unwrap()
            .contains("private-partial"));
    }
}

#[test]
fn clear_erases_older_unknown_archive_payload_and_keeps_unknown_identity() {
    let (mut cp, dispatch) = unknown();
    admit(
        &mut cp,
        "continue",
        ControlKind::FollowUp(message("continue", Role::User).into()),
    );
    answer_run(&mut cp);
    assert_eq!(cp.unknown_archive.len(), 1);
    assert!(cp.tools.is_empty());
    edit(&mut cp, EditKind::erase());
    assert!(cp.unknown_archive.is_empty());
    assert_eq!(cp.erased_unknown.len(), 1);
    assert_eq!(cp.erased_unknown[0].operation, dispatch.operation);
    let bytes = serde_json::to_string(&cp).unwrap();
    assert!(!bytes.contains("unknown-arguments"));
    assert!(!bytes.contains("unknown-reason"));
}

/// A closed run with one call of the model, `script`, that made the nested
/// call `script.1`. The result of the nested call is not known, and thus the
/// result of `script` is not known.
fn nested_unknown() -> (Checkpoint, Dispatch, Dispatch) {
    let script = calls::call("script", "run_code", json!({"code":"write"}));
    let (mut cp, owner, parent) = one_call(script, "script-call", true);
    let mut steps = (&mut cp, &owner);
    let nested = calls::call("", "write", json!({"secret":"unknown-arguments"}));
    let nested = calls::run_nested(
        &mut steps,
        &parent,
        nested,
        EffectClass::NonIdempotent,
        true,
    );
    calls::lose_nested(&mut steps, &parent, &nested, "unknown-reason");
    cancel(&mut cp, &owner);
    (cp, parent, nested)
}

#[test]
fn clear_keeps_the_identity_of_a_nested_call_with_an_unknown_result() {
    let (mut cp, parent, nested) = nested_unknown();
    // The unknown records stay after the release of the owner.
    assert_eq!((cp.tools.len(), cp.nested.len()), (1, 1));
    edit(&mut cp, EditKind::erase());
    assert!(cp.tools.is_empty() && cp.nested.is_empty());
    // The audit keeps the call of the model and the nested call. The nested
    // call is the one that had the effect.
    assert_eq!(
        cp.erased_unknown,
        vec![
            UnknownAudit {
                operation: parent.operation.clone(),
                call: Id("script".into()),
                tool: "run_code".into()
            },
            UnknownAudit {
                operation: nested.operation.clone(),
                call: Id("script.1".into()),
                tool: "write".into()
            }
        ]
    );
    let bytes = serde_json::to_string(&cp).unwrap();
    assert!(!bytes.contains("unknown-arguments"));
    assert!(!bytes.contains("unknown-reason"));
    cp.validate().unwrap();
}

#[test]
fn clear_of_strict_budget_stop_keeps_the_renewal_exit() {
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            rounds: 0,
            ..Limits::default()
        },
    );
    cp.host = json!({"secret":"old host payload"}).into();
    let owner = cp.claim_owner().unwrap();
    assert_eq!(
        cp.advance(&owner).unwrap(),
        Effect::Finished(Terminal::Budget)
    );
    cp.release_owner(&owner).unwrap();
    edit(&mut cp, EditKind::erase());
    assert_eq!(cp.phase, Phase::Terminal(Terminal::Budget));
    assert!(cp.budget_blocked);
    assert!(cp
        .renew_budget(BudgetRenewal {
            id: Id("renew".into()),
            principal: "operator".into(),
            reason: "more work".into(),
            limits: Limits::default()
        })
        .unwrap());
    admit(
        &mut cp,
        "next",
        ControlKind::FollowUp(message("next", Role::User).into()),
    );
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
}

#[test]
fn clear_erases_payload_preserves_security_counters_and_unknown_audit() {
    let (mut cp, dispatch) = unknown();
    cp.configure_context(vec![], 0).unwrap_err(); // an old lane cannot reconfigure authority
    let counters = (
        cp.run,
        cp.owner_generation,
        cp.next_operation,
        cp.next_control,
        cp.rounds,
        cp.dispatched,
    );
    edit(&mut cp, EditKind::erase());
    assert_eq!(
        (
            cp.run,
            cp.owner_generation,
            cp.next_operation,
            cp.next_control,
            cp.rounds,
            cp.dispatched
        ),
        counters
    );
    assert!(cp.messages.is_empty() && cp.tools.is_empty() && cp.unknown_archive.is_empty());
    assert_eq!(
        cp.erased_unknown,
        vec![UnknownAudit {
            operation: dispatch.operation.clone(),
            call: Id("effect".into()),
            tool: "write".into()
        }]
    );
    assert_eq!(cp.host, json!({"restricted":true}));
    let bytes = serde_json::to_string(&cp).unwrap();
    for secret in [
        "unknown-arguments",
        "unknown-reason",
        "old host payload",
        "old-answer",
    ] {
        assert!(!bytes.contains(secret), "{secret}");
    }
    let before = cp.clone();
    assert!(!cp
        .tool_result(
            &dispatch,
            ToolOutcome::Completed {
                value: json!("late"),
                error: false,
                terminate: false
            }
        )
        .unwrap());
    assert_eq!(cp, before);
    let target = cp.edit_target();
    assert!(!edit(&mut cp, EditKind::erase()).changed);
    assert_eq!(cp.edit_target(), target);
}
#[test]
fn imported_retract_and_repeated_regenerate_retain_exact_prefix_without_a_user_message() {
    let mut cp = initial();
    let prefix = cp.messages[..1].to_vec();
    for _ in 0..3 {
        let outcome = edit(&mut cp, retry());
        assert!(outcome.changed);
        assert_eq!(cp.messages.records(), prefix);
        let before = cp.clone();
        assert!(!edit(&mut cp, retry()).changed);
        assert_eq!(cp, before);
        let mut owner = cp.claim_owner().unwrap();
        assert!(cp.start_successor(&mut owner).unwrap());
        assert!(
            cp.controls
                .iter()
                .find(|c| Some(&c.id) == outcome.retry.as_ref())
                .unwrap()
                .applied
        );
        answer(&mut cp, &owner);
        assert!(!cp.start_successor(&mut owner).unwrap());
        cp.release_owner(&owner).unwrap();
        assert_eq!(
            cp.messages.iter().filter(|m| m.role == Role::User).count(),
            1
        );
    }
}
#[test]
fn pending_user_retract_is_unchanged_and_clear_closes_it_without_applying() {
    let mut cp = initial();
    admit(
        &mut cp,
        "pending",
        ControlKind::FollowUp(message("pending", Role::User).into()),
    );
    let before = cp.clone();
    assert!(!edit(&mut cp, retry()).changed);
    assert_eq!(cp, before);
    edit(&mut cp, EditKind::erase());
    let receipt = admit(
        &mut cp,
        "pending",
        ControlKind::FollowUp(message("changed-body", Role::User).into()),
    );
    assert!(receipt.closed && !receipt.applied);
    assert!(!cp.has_runnable_continuation());
    let mut foreign = control(
        "pending",
        ControlKind::FollowUp(message("foreign", Role::User).into()),
    );
    foreign.principal = "other".into();
    assert!(matches!(
        cp.admit(foreign, Durability::RestartSafe),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        cp.admit(
            control(
                "pending",
                ControlKind::Steer(message("changed-kind", Role::User).into())
            ),
            Durability::RestartSafe
        ),
        Err(Error::Conflict)
    ));
}
#[test]
fn stale_target_and_owner_claim_refuse_without_changes() {
    for kind in [EditKind::erase(), retry()] {
        let mut cp = initial();
        let stale = request(&cp, kind.clone());
        admit(
            &mut cp,
            "pending",
            ControlKind::FollowUp(message("pending", Role::User).into()),
        );
        let before = cp.clone();
        assert!(matches!(
            cp.edit(stale, Durability::RestartSafe),
            Err(Error::Conflict)
        ));
        assert_eq!(cp, before);
        let request = request(&cp, kind);
        let owner = cp.claim_owner().unwrap();
        let before = cp.clone();
        assert!(matches!(
            cp.edit(request, Durability::RestartSafe),
            Err(Error::Busy)
        ));
        assert_eq!(cp, before);
        cp.release_owner(&owner).unwrap();
    }
}
#[test]
fn pending_mail_survives_clear_and_consumed_mail_cannot_redeliver_after_reopen() {
    let mut cp = initial();
    let original = admit(&mut cp, "inbox", observation("inbox"));
    edit(&mut cp, EditKind::erase());
    answer_run(&mut cp);
    assert!(cp.messages.iter().any(|m| m.id.0 == "inbox"));
    edit(&mut cp, EditKind::erase());
    let runtime = Runtime::open(
        serde_json::from_slice(&serde_json::to_vec(&cp).unwrap()).unwrap(),
        Box::new(MemoryStore),
    )
    .unwrap();
    let receipt = runtime
        .admit(control("inbox", observation("inbox")))
        .unwrap();
    assert!(receipt.applied);
    assert_eq!(receipt.sequence, original.sequence);
    assert!(!runtime.snapshot().unwrap().has_runnable_continuation());
    assert!(!serde_json::to_string(&runtime.snapshot().unwrap())
        .unwrap()
        .contains("mail-body"));
}
#[test]
fn retry_and_user_admission_fund_one_run_and_preserve_input_order() {
    let mut cp = initial();
    edit(&mut cp, retry());
    admit(&mut cp, "mail", observation("mail"));
    admit(
        &mut cp,
        "user",
        ControlKind::FollowUp(message("user", Role::User).into()),
    );
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    answer(&mut cp, &owner);
    assert!(!cp.start_successor(&mut owner).unwrap());
    cp.release_owner(&owner).unwrap();
    let ids: Vec<_> = cp.messages.iter().map(|m| m.id.0.as_str()).collect();
    assert_eq!(ids, vec!["old-user", "mail", "user", "answer-1"]);
}
#[test]
fn stop_before_retry_model_does_not_reuse_the_retry_credit() {
    let mut cp = initial();
    let retry_id = edit(&mut cp, retry()).retry.unwrap();
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    admit(&mut cp, "stop", ControlKind::Cancel);
    assert_eq!(
        cp.advance(&owner).unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    assert!(!cp.start_successor(&mut owner).unwrap());
    cp.release_owner(&owner).unwrap();
    assert!(
        cp.controls
            .iter()
            .find(|c| c.id == retry_id)
            .unwrap()
            .applied
    );
    edit(&mut cp, retry()); // an explicit fresh Regenerate supplies another credit
}
#[test]
fn retract_works_after_a_successor_archived_a_nested_call_with_an_unknown_result() {
    let (mut cp, parent, nested) = nested_unknown();
    admit(
        &mut cp,
        "continue",
        ControlKind::FollowUp(message("continue", Role::User).into()),
    );
    answer_run(&mut cp);
    // The archive has the call of the model, and then its nested call. The
    // record of the nested call names its parent call.
    let archived: Vec<_> = cp
        .unknown_archive
        .iter()
        .map(|record| (record.dispatch.clone(), record.parent.clone()))
        .collect();
    assert_eq!(
        archived,
        [(parent, None), (nested, Some(Id("script".into())))]
    );
    // The result message of the parent call has the list of its nested
    // calls. The successor wrote it with the message.
    //
    // nested.qnt: `ResultListsEachCall` after `Edit`. The old rule is the
    // fault `nested_list_from_log`, and its counterexample is the run
    // `listEditTest`: a reader that makes the list from the records of the
    // calls gets no list after an edit. A Retract keeps the message in the
    // prefix. A Clear keeps no message in the checkpoint: the kept branch
    // has it. See the test of that branch in
    // `crates/session/src/runtime_archive_tests.rs`.
    let listed = |cp: &Checkpoint| {
        let result = cp
            .messages
            .iter()
            .find(|message| message.id.0.ends_with(":script:result"))
            .expect("the result message of the script");
        nested_calls(result).unwrap()
    };
    let list = listed(&cp);
    assert_eq!(list.len(), 1);
    assert_eq!(
        (list[0].call.id.0.as_str(), list[0].call.name.as_str()),
        ("script.1", "write")
    );
    assert_eq!(list[0].end, NestedEnd::Unknown);
    // A nested call has no result message. The result message of its parent
    // call is in the kept prefix, and that is the check for both records.
    retract_keeps_the_archive(&mut cp);
    // The edit removes the records and the events of the calls. The list
    // stays with the message.
    assert!(cp.nested.is_empty());
    assert!(!cp
        .events
        .iter()
        .any(|event| matches!(event.kind, EventKind::NestedCall { .. })));
    assert_eq!(listed(&cp), list);
    cp.validate().unwrap();
}

#[test]
fn unknown_tail_refuses_retract_but_new_answer_retains_the_older_unknown_payload() {
    let (mut cp, _) = unknown();
    let before = cp.clone();
    let r = request(&cp, retry());
    assert!(cp.edit(r, Durability::RestartSafe).is_err());
    assert_eq!(cp, before);
    admit(
        &mut cp,
        "continue",
        ControlKind::FollowUp(message("continue", Role::User).into()),
    );
    let pending = cp.clone();
    assert!(!edit(&mut cp, retry()).changed);
    assert_eq!(cp, pending);
    answer_run(&mut cp);
    retract_keeps_the_archive(&mut cp);
    assert!(serde_json::to_string(&cp)
        .unwrap()
        .contains("unknown-arguments"));
}
#[test]
fn safe_summary_is_kept_overlapping_summary_refuses_and_clear_erases_frozen_context() {
    let mut cp = imported(
        vec![
            message("older", Role::User),
            message("older-answer", Role::Assistant),
            message("old-user", Role::User),
            message("old-answer", Role::Assistant),
        ],
        vec![0, 2],
    );
    cp.configure_context(vec![message("pinned-secret", Role::System)], 1)
        .unwrap();
    let context = cp.context.as_mut().unwrap();
    context.frontier = 4;
    context.durable.cut = 2;
    context.durable.summary = vec![message("summary-secret", Role::System)].into();
    context.view = context.durable.clone();
    context.model_request = vec![message("frozen-secret", Role::User)].into();
    let mut invalid = cp.clone();
    let context = invalid.context.as_mut().unwrap();
    context.durable.cut = 4;
    context.view = context.durable.clone();
    let before = invalid.clone();
    let r = request(&invalid, retry());
    assert!(invalid.edit(r, Durability::RestartSafe).is_err());
    assert_eq!(invalid, before);
    edit(&mut cp, retry());
    assert_eq!(cp.context.as_ref().unwrap().durable.cut, 2);
    assert!(cp.context.as_ref().unwrap().model_request.is_empty());
    edit(&mut cp, EditKind::erase());
    let bytes = serde_json::to_string(&cp).unwrap();
    for secret in ["pinned-secret", "summary-secret", "frozen-secret"] {
        assert!(!bytes.contains(secret));
    }
}
#[test]
fn mail_only_tail_retracts_and_clear_does_not_renew_a_strict_budget() {
    let mut cp = initial();
    admit(&mut cp, "mail", observation("mail"));
    let mut owner = cp.claim_owner().unwrap();
    cp.start_successor(&mut owner).unwrap();
    answer(&mut cp, &owner);
    cp.release_owner(&owner).unwrap();
    let r = request(&cp, retry());
    assert!(cp.edit(r, Durability::RestartSafe).unwrap().retry.is_some());
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            rounds: 0,
            ..Limits::default()
        },
    );
    let owner = cp.claim_owner().unwrap();
    assert_eq!(
        cp.advance(&owner).unwrap(),
        Effect::Finished(Terminal::Budget)
    );
    cp.release_owner(&owner).unwrap();
    edit(&mut cp, EditKind::erase());
    admit(
        &mut cp,
        "user",
        ControlKind::FollowUp(message("user", Role::User).into()),
    );
    let mut owner = cp.claim_owner().unwrap();
    assert!(!cp.start_successor(&mut owner).unwrap());
    assert!(cp.budget_blocked);
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_retract_keeps_prefix_byte_equal(older in 0usize..8, tail in prop::collection::vec("[a-z]{1,40}",1..8)) {
        let mut messages=vec![];
        for i in 0..older {messages.push(message(&format!("user-{i}"),Role::User));messages.push(message(&format!("answer-{i}"),Role::Assistant));}
        messages.push(message("last-user",Role::User));let prefix=serde_json::to_vec(&messages).unwrap();
        for text in tail {messages.push(message(&text,Role::Assistant));}
        let mut cp=imported(messages,(0..=older).map(|i|i*2).collect());
        edit(&mut cp,retry());prop_assert_eq!(serde_json::to_vec(&cp.messages).unwrap(),prefix);
    }
}

#[test]
fn platform_close_before_release_reopens_and_edits_without_an_owner() {
    const CHILD: &str = "SAWYER_RUNTIME_EDIT_CRASH_CHILD";
    if let Some(path) = std::env::var_os(CHILD) {
        let runtime = canonical::open(std::path::Path::new(&path), initial()).unwrap();
        runtime
            .admit(control(
                "fresh",
                ControlKind::FollowUp(message("fresh", Role::User).into()),
            ))
            .unwrap();
        let mut owner = runtime.claim().unwrap();
        assert!(owner.start_successor().unwrap());
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("model")
        };
        runtime
            .transaction(|cp| {
                cp.model_result(
                    &operation,
                    ModelResult {
                        message: message("answer", Role::Assistant),
                        truncated: false,
                        usage: json!({}),
                    },
                )
            })
            .unwrap();
        assert_eq!(
            owner.advance().unwrap(),
            Effect::Finished(Terminal::Completed)
        );
        assert!(runtime.snapshot().unwrap().owner_active);
        // Deliberately bypass Drop for both Owner and the native repository, like process death.
        std::process::exit(0);
    }
    let directory = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "platform_close_before_release_reopens_and_edits_without_an_owner",
            "--nocapture",
        ])
        .env(CHILD, directory.path())
        .status()
        .unwrap();
    assert!(status.success());
    let runtime = canonical::open(directory.path(), initial()).unwrap();
    let reopened = runtime.snapshot().unwrap();
    assert!(!reopened.owner_active);
    assert_eq!(reopened.run, 1);
    let request = request(&reopened, EditKind::erase());
    assert!(
        runtime
            .transaction(|cp| cp.edit(request, Durability::RestartSafe))
            .unwrap()
            .changed
    );
    drop(runtime);
    let reopened = canonical::open(directory.path(), initial()).unwrap();
    assert!(reopened.snapshot().unwrap().messages.is_empty());
}

#[test]
fn failed_or_ambiguous_edit_commit_never_returns_success_and_reopen_sees_one_image() {
    use std::sync::{Arc, Mutex};
    #[derive(Clone)]
    struct Disk {
        image: Checkpoint,
        fail: u8,
    }
    struct Fault(Arc<Mutex<Disk>>);
    impl Store for Fault {
        fn durability(&self) -> Durability {
            Durability::RestartSafe
        }
        fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
            let mut disk = self.0.lock().unwrap();
            if disk.fail == 1 {
                return Err(Error::Storage("before write".into()));
            }
            disk.image = cp.clone();
            if disk.fail == 2 {
                Err(Error::Storage("after write".into()))
            } else {
                Ok(())
            }
        }
    }
    for fail in [1, 2] {
        let disk = Arc::new(Mutex::new(Disk {
            image: initial(),
            fail: 0,
        }));
        let runtime = Runtime::open(initial(), Box::new(Fault(disk.clone()))).unwrap();
        let before = runtime.snapshot().unwrap();
        let mut expected = before.clone();
        edit(&mut expected, retry());
        disk.lock().unwrap().fail = fail;
        let request = request(&before, retry());
        assert!(runtime
            .transaction(|cp| cp.edit(request, Durability::RestartSafe))
            .is_err());
        assert!(runtime.snapshot().is_err());
        drop(runtime);
        let recovered = {
            let mut disk = disk.lock().unwrap();
            disk.fail = 0;
            disk.image.clone()
        };
        let reopened = Runtime::open(recovered, Box::new(Fault(disk))).unwrap();
        assert_eq!(
            reopened.snapshot().unwrap(),
            if fail == 1 { before } else { expected }
        );
        if fail == 2 {
            let mut owner = reopened.claim().unwrap();
            assert!(owner.start_successor().unwrap());
            assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
        }
    }
}

#[test]
fn clearing_renewal_and_dismissal_reasons_keeps_their_dedup_dispositions() {
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            rounds: 0,
            ..Limits::default()
        },
    );
    let owner = cp.claim_owner().unwrap();
    assert_eq!(
        cp.advance(&owner).unwrap(),
        Effect::Finished(Terminal::Budget)
    );
    cp.release_owner(&owner).unwrap();
    let renewal = BudgetRenewal {
        id: Id("renewal".into()),
        principal: "operator".into(),
        reason: "renewal-secret".into(),
        limits: Limits::default(),
    };
    assert!(cp.renew_budget(renewal.clone()).unwrap());
    admit(
        &mut cp,
        "pending",
        ControlKind::FollowUp(message("pending", Role::User).into()),
    );
    let dismissal = AdmittedDismissal {
        id: Id("dismissal".into()),
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "operator".into(),
        control: Id("pending".into()),
        reason: "dismissal-secret".into(),
    };
    let receipt = cp
        .dismiss_control(dismissal.clone(), Durability::RestartSafe)
        .unwrap()
        .receipt;
    edit(&mut cp, EditKind::erase());
    let before = cp.clone();
    let mut foreign = renewal.clone();
    foreign.principal = "foreign-operator".into();
    assert!(matches!(cp.renew_budget(foreign), Err(Error::Conflict)));
    assert_eq!(cp, before);
    assert!(!cp.renew_budget(renewal).unwrap());
    assert_eq!(
        cp.dismiss_control(dismissal, Durability::RestartSafe)
            .unwrap()
            .receipt,
        receipt
    );
    assert_eq!(cp, before);
    let bytes = serde_json::to_string(&cp).unwrap();
    assert!(!bytes.contains("renewal-secret"));
    assert!(!bytes.contains("dismissal-secret"));
}

#[test]
fn delayed_empty_clear_keeps_new_pending_mail_and_returns_unchanged_success() {
    let mut cp = initial();
    let mut delayed = request(&cp, EditKind::erase());
    edit(&mut cp, EditKind::erase());
    admit(&mut cp, "mail", observation("mail"));
    delayed.host = cp.host.clone();
    let before = cp.clone();
    assert!(!cp.edit(delayed, Durability::RestartSafe).unwrap().changed);
    assert_eq!(cp, before);
}

#[test]
fn old_mail_cannot_unlock_an_unknown_tail_until_clear_or_fresh_input() {
    let (mut cp, _) = unknown_with_mail(true);
    admit(&mut cp, "fresh-mail", observation("fresh-mail"));
    let mut owner = cp.claim_owner().unwrap();
    assert!(!cp.start_successor(&mut owner).unwrap());
    cp.release_owner(&owner).unwrap();
    edit(&mut cp, EditKind::erase());
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
}

#[test]
fn every_erased_control_class_returns_its_disposition_without_renewing_authority() {
    let kinds = vec![
        ControlKind::Steer(message("secret-steer", Role::User).into()),
        ControlKind::FollowUp(message("secret-follow", Role::User).into()),
        observation("mail"),
        ControlKind::Pause,
        ControlKind::Resume,
        ControlKind::Cancel,
        ControlKind::Retry(json!({"secret":"settings"})),
    ];
    for kind in kinds {
        let mut cp = initial();
        let id = if matches!(kind, ControlKind::Retry(_)) {
            edit(
                &mut cp,
                EditKind::Retract {
                    settings: json!({"secret":"settings"}),
                },
            )
            .retry
            .unwrap()
        } else {
            let receipt = admit(&mut cp, "control", kind.clone());
            if matches!(kind, ControlKind::Observation(_)) {
                cp.dismiss_control(
                    AdmittedDismissal {
                        id: Id("dispose".into()),
                        lane: cp.lane.clone(),
                        scope: cp.scope.clone(),
                        principal: "operator".into(),
                        control: receipt.id.clone(),
                        reason: "dispose secret".into(),
                    },
                    Durability::RestartSafe,
                )
                .unwrap();
            }
            receipt.id
        };
        edit(&mut cp, EditKind::erase());
        let before = cp.clone();
        let expected = cp.controls.iter().find(|c| c.id == id).unwrap();
        assert!(matches!(expected.kind, ControlKind::Erased(_)));
        let expected = (expected.sequence, expected.applied, expected.closed);
        let changed = match kind {
            ControlKind::Steer(_) => ControlKind::Steer(message("changed", Role::User).into()),
            ControlKind::FollowUp(_) => {
                ControlKind::FollowUp(message("changed", Role::User).into())
            }
            ControlKind::Observation(_) => observation("changed-mail"),
            ControlKind::Retry(_) => ControlKind::Retry(json!({"changed":true})),
            other => other,
        };
        let receipt = cp
            .admit(control(&id.0, changed.clone()), Durability::RestartSafe)
            .unwrap();
        assert_eq!(
            (receipt.sequence, receipt.applied, receipt.closed),
            expected
        );
        assert_eq!(cp, before);
        for foreign_scope in [false, true] {
            let mut request = control(&id.0, changed.clone());
            if foreign_scope {
                request.scope = "foreign".into();
            } else {
                request.principal = "foreign".into();
            }
            assert!(cp.admit(request, Durability::RestartSafe).is_err());
            assert_eq!(cp, before);
        }
    }
    let mut cp = initial();
    let before = cp.clone();
    for kind in [
        ControlKind::Retry(json!({})),
        ControlKind::Erased(ControlClass::FollowUp),
    ] {
        assert!(cp
            .admit(control("forged", kind), Durability::RestartSafe)
            .is_err());
        assert_eq!(cp, before);
    }
}

#[test]
fn two_distinct_mail_inputs_can_retry_the_last_reply_after_reopen() {
    let mut cp = initial();
    for id in ["mail-a", "mail-b"] {
        admit(&mut cp, id, observation(id));
        let mut owner = cp.claim_owner().unwrap();
        assert!(cp.start_successor(&mut owner).unwrap());
        answer(&mut cp, &owner);
        cp.release_owner(&owner).unwrap();
    }
    let mut expected = cp.messages.clone();
    expected.pop(); // Only the reply after the second input is removed.
    let raw = serde_json::to_vec(&cp).unwrap();
    let mut cp: Checkpoint = serde_json::from_slice(&raw).unwrap();
    cp.recover().unwrap();
    let request = request(&cp, retry());
    let edited = cp.edit(request, Durability::RestartSafe).unwrap();
    assert!(edited.retry.is_some());
    assert_eq!(cp.messages, expected);
    assert_eq!(cp.input_turns().len(), 3); // Imported person, then two distinct agents.
    for id in ["mail-a", "mail-b"] {
        let before = cp.clone();
        let receipt = admit(&mut cp, id, observation(id));
        assert!(receipt.applied);
        assert_eq!(cp, before);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_two_mail_inputs_keep_the_last_input_and_earlier_reply(
        first in "(?s).{0,80}", second in "(?s).{0,80}", retry_twice in proptest::bool::ANY,
    ) {
        let mut cp=initial();
        let mut expected=cp.messages.clone();
        for (index,text) in [first,second].into_iter().enumerate() {
            let id=format!("mail-{index}");
            let input=sawyer_runtime::input::external(Id(id.clone()),format!("agent-{index}"),format!("framed: {text}"));
            admit(&mut cp,&id,ControlKind::Observation(input.clone().into()));
            expected.push(input);
            let mut owner=cp.claim_owner().unwrap();
            prop_assert!(cp.start_successor(&mut owner).unwrap());
            answer(&mut cp,&owner);cp.release_owner(&owner).unwrap();
            if index==0 {expected.push(message("answer-1",Role::Assistant));}
        }
        for _ in 0..if retry_twice {2} else {1} {
            cp=serde_json::from_slice(&serde_json::to_vec(&cp).unwrap()).unwrap();
            cp.recover().unwrap();
            edit(&mut cp,retry());
            prop_assert_eq!(&cp.messages,&expected);
            prop_assert_eq!(cp.input_turns(),&[0,2,4]);
            let mut owner=cp.claim_owner().unwrap();
            prop_assert!(cp.start_successor(&mut owner).unwrap());
            answer(&mut cp,&owner);cp.release_owner(&owner).unwrap();
        }
    }
}
