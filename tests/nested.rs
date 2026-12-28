//! Nested tool calls: a call that a running call makes. Each test uses the
//! real reducer and the real scheduler.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::{
    checkpoint::*,
    conformance::calls::{self as support, control},
    protocol::*,
};
use serde_json::json;
mod common;
use common::{step, OwnedCheckpoint};

fn initial(limits: Limits) -> OwnedCheckpoint {
    Checkpoint::new(Id("lane".into()), "scope".into(), vec![], limits).into()
}
fn parallel(parallel: usize) -> OwnedCheckpoint {
    initial(Limits {
        parallel,
        ..Limits::default()
    })
}
fn admit(state: &mut OwnedCheckpoint, id: &str, kind: ControlKind) {
    state
        .admit(control(id, kind), Durability::Volatile)
        .unwrap();
}
fn steer() -> ControlKind {
    ControlKind::Steer(
        Message {
            id: Id("steer".into()),
            role: Role::User,
            content: vec![Content::Text("stop that".into())],
            metadata: Default::default(),
        }
        .into(),
    )
}
/// The model makes one call for each name.
fn calls(state: &mut OwnedCheckpoint, names: &[&str]) {
    let Effect::Model { operation, .. } = step(state).unwrap() else {
        panic!("model")
    };
    let scripts = names
        .iter()
        .map(|name| support::call(name, "script", json!({"code": name})));
    support::model_calls(state, &operation, "answer", scripts);
}
/// The next effect is an authorization. This is the grant that a host makes
/// from the identity of that effect.
fn offer(state: &mut OwnedCheckpoint, parallel: bool) -> Grant {
    support::grant(step(state).unwrap(), EffectClass::NonIdempotent, parallel)
}
/// Authorize the next call, commit its grant, and reserve its dispatch.
fn run_next(state: &mut OwnedCheckpoint, parallel: bool) -> Dispatch {
    support::run_next(state, EffectClass::NonIdempotent, parallel)
}
/// One model call named `script` that runs.
fn script(limit: usize) -> (OwnedCheckpoint, Dispatch) {
    let mut state = parallel(limit);
    calls(&mut state, &["script"]);
    let parent = run_next(&mut state, true);
    (state, parent)
}
/// The answer of the kernel to one more call of the script.
fn try_nest(state: &mut OwnedCheckpoint, parent: &Dispatch) -> NestedAdmission {
    state
        .nest_call(
            parent,
            "read".into(),
            Arguments::Complete(json!({"path": "a.txt"})),
        )
        .unwrap()
}
fn nest(state: &mut OwnedCheckpoint, parent: &Dispatch) -> Id {
    match try_nest(state, parent) {
        NestedAdmission::Recorded(id) => id,
        NestedAdmission::Refused(cause) => panic!("the parent call runs: {cause:?}"),
    }
}
fn refused(cause: SuppressionCause) -> NestedAdmission {
    NestedAdmission::Refused(cause)
}
fn done() -> ToolOutcome {
    support::known(json!("file text"))
}
fn unknown() -> ToolOutcome {
    ToolOutcome::Uncertain {
        reason: "lost".into(),
    }
}
fn nested(state: &OwnedCheckpoint) -> Vec<&NestedRecord> {
    state.nested.iter().collect()
}
fn skipped(cause: SuppressionCause) -> NestedState {
    NestedState::Suppressed(cause)
}
/// The result message of the model call `script`.
fn result_message(cp: &Checkpoint) -> &Message {
    cp.messages
        .iter()
        .find(|message| {
            matches!(message.content.as_slice(),
                [Content::ToolResult { call, .. }] if call.0 == "script")
        })
        .expect("the result message of the script")
}
/// The identity and the end of each nested call in the result message.
fn listed(cp: &Checkpoint) -> Vec<(String, NestedEnd)> {
    nested_calls(result_message(cp))
        .unwrap()
        .into_iter()
        .map(|nested| (nested.call.id.0, nested.end))
        .collect()
}
fn failed() -> ToolOutcome {
    ToolOutcome::Completed {
        value: json!("no file"),
        error: true,
        terminate: false,
    }
}

#[test]
fn a_nested_call_goes_through_authorization_dispatch_and_a_receipt() {
    let (mut s, parent) = script(1);
    let id = nest(&mut s, &parent);
    assert_eq!(id, Id("script.1".into()));
    assert_eq!(nested(&s)[0].state, NestedState::Pending);

    // The scheduler asks for an authorization of the nested call. The nested
    // call has the round and the epoch of its parent.
    let grant = offer(&mut s, true);
    assert_eq!(grant.call.id, id);
    assert_eq!(grant.call.name, "read");
    assert_eq!(
        (grant.round, grant.epoch),
        (parent.grant.round, parent.grant.epoch)
    );
    assert_ne!(grant.authorization, parent.grant.authorization);
    // There is no dispatch before the grant commits.
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(nested(&s)[0].execution.is_none());
    assert!(s.authorize(grant.clone()).unwrap());
    let Effect::Execute(child) = step(&mut s).unwrap() else {
        panic!("dispatch of the nested call")
    };
    assert_eq!(child.grant, grant);
    assert_eq!(s.dispatched, 2);

    // The result of the parent cannot commit while the nested call runs.
    assert!(s.tool_result(&parent, done()).is_err());
    assert!(!s.close_nested(&parent).unwrap());
    assert!(s.tool_result(&child, done()).unwrap());
    // The record keeps the receipt, and not the result value.
    assert_eq!(
        nested(&s)[0].state,
        NestedState::Completed {
            error: false,
            value: NestedValue::NotKept
        }
    );
    assert_eq!(nested(&s)[0].parent, parent.operation);
    assert_eq!(nested(&s)[0].execution, Some(child.operation.clone()));
    assert!(s.close_nested(&parent).unwrap());
    assert!(s.tool_result(&parent, done()).unwrap());
    s.validate().unwrap();

    let events: Vec<_> = s
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::NestedCall { parent, call } => Some(format!("nest {} {}", parent.0, call.0)),
            EventKind::AuthorizationIntent { call, .. } => Some(format!("ask {}", call.0)),
            EventKind::ToolIntent { call, .. } => Some(format!("start {}", call.0)),
            EventKind::ToolResult { call, .. } => Some(format!("end {}", call.0)),
            _ => None,
        })
        .collect();
    assert_eq!(
        events,
        [
            "ask script",
            "start script",
            "nest script script.1",
            "ask script.1",
            "start script.1",
            "end script.1",
            "end script"
        ]
    );

    // The model gets one result: the result of its own call.
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    let results: Vec<_> = s
        .messages
        .iter()
        .filter(|message| message.role == Role::Tool)
        .collect();
    assert_eq!(results.len(), 1);
    assert!(matches!(
        &results[0].content[0],
        Content::ToolResult { call, .. } if call.0 == "script"
    ));
}

#[test]
fn the_result_message_of_a_call_lists_its_nested_calls() {
    let (mut s, parent) = script(1);
    // A call that ends, a call that ends with an error, a call that the
    // policy denies, and a call that does not start before the parent ends.
    nest(&mut s, &parent);
    let first = run_next(&mut s, true);
    assert!(s.tool_result(&first, done()).unwrap());
    nest(&mut s, &parent);
    let second = run_next(&mut s, true);
    assert!(s.tool_result(&second, failed()).unwrap());
    nest(&mut s, &parent);
    let grant = offer(&mut s, true);
    assert!(s
        .deny(&grant.authorization, &grant.policy_revision, "no".into())
        .unwrap());
    nest(&mut s, &parent);
    let recorded: Vec<Call> = s.nested.iter().map(|nested| nested.call.clone()).collect();
    assert!(s.tool_result(&parent, done()).unwrap());
    // No message has the list before the round pairs.
    assert!(s.messages.iter().all(|m| m.role != Role::Tool));
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));

    assert_eq!(
        listed(&s),
        [
            ("script.1".to_owned(), NestedEnd::Completed { error: false }),
            ("script.2".to_owned(), NestedEnd::Completed { error: true }),
            (
                "script.3".to_owned(),
                NestedEnd::Skipped(SkipCauseCode::PolicyDenied)
            ),
            (
                "script.4".to_owned(),
                NestedEnd::Skipped(SkipCauseCode::ParentEnded)
            ),
        ]
    );
    // Each entry has the complete call: the identity that the kernel made,
    // the name, and the arguments.
    let message = result_message(&s);
    let calls: Vec<Call> = nested_calls(message)
        .unwrap()
        .into_iter()
        .map(|nested| nested.call)
        .collect();
    assert_eq!(calls, recorded);
    // The stored form. It has no result value of a nested call.
    let stored = &message.metadata[NESTED_METADATA];
    assert_eq!(stored[0]["end"], json!({"completed": {"error": false}}));
    assert_eq!(stored[2]["end"], json!({"skipped": "policy_denied"}));
    assert!(!stored.to_string().contains("no file"));
    s.validate().unwrap();
}

#[test]
fn a_result_message_of_a_call_with_no_nested_call_has_no_list() {
    let (mut s, parent) = script(1);
    assert!(s.tool_result(&parent, done()).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    let message = result_message(&s);
    assert!(!message.metadata.contains_key(NESTED_METADATA));
    assert!(nested_calls(message).unwrap().is_empty());
}

#[test]
fn a_cancelled_call_keeps_the_list_of_its_nested_calls() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    nest(&mut s, &parent);
    admit(&mut s, "stop", ControlKind::Cancel);
    // The tools stop with an error result.
    assert!(s.tool_result(&child, failed()).unwrap());
    assert!(s.tool_result(&parent, failed()).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    let list = listed(&s);
    assert_eq!(
        list[0],
        ("script.1".to_owned(), NestedEnd::Completed { error: true })
    );
    assert_eq!(list[1].0, "script.2");
    assert!(matches!(list[1].1, NestedEnd::Skipped(_)));
    assert_eq!(list.len(), 2);
}

#[test]
fn a_list_that_the_kernel_did_not_write_is_refused() {
    let (mut s, parent) = script(1);
    assert!(s.tool_result(&parent, done()).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    let mut message = result_message(&s).clone();
    // The kernel writes no empty list.
    message.metadata.insert(NESTED_METADATA.into(), json!([]));
    assert!(nested_calls(&message).is_err());
    message
        .metadata
        .insert(NESTED_METADATA.into(), json!([{"call": "script.1"}]));
    assert!(nested_calls(&message).is_err());
}

#[test]
fn a_checkpoint_with_no_nested_call_has_the_version_18_fields() {
    let (mut s, parent) = script(1);
    let before = serde_json::to_value(&s.state).unwrap();
    assert!(before.get("nested").is_none());
    let tool = before["tools"][0].clone();
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    assert!(s.tool_result(&child, done()).unwrap());
    let after = serde_json::to_value(&s.state).unwrap();
    // The record of the model's call does not change when it makes a call.
    assert_eq!(after["tools"][0], tool);
    assert_eq!(after["nested"][0]["call"]["id"], "script.1");
    // A completed nested record has no value field. It says that the value
    // is not kept, so a reader cannot take it for a null result.
    assert_eq!(
        after["nested"][0]["state"],
        json!({"Completed": {"error": false, "value": "NotKept"}})
    );
    assert!(!after["nested"].to_string().contains("file text"));
    let read: Checkpoint = serde_json::from_value(after).unwrap();
    assert_eq!(read, s.state);
}

#[test]
fn a_denied_nested_call_never_runs() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    let grant = offer(&mut s, true);
    assert!(s
        .deny(&grant.authorization, &grant.policy_revision, "no".into())
        .unwrap());
    assert_eq!(
        nested(&s)[0].state,
        skipped(SuppressionCause::PolicyDenied("no".into()))
    );
    // A late grant for the same authorization changes nothing.
    assert!(!s.authorize(grant).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(nested(&s)[0].execution.is_none());
    assert_eq!(s.dispatched, 1);
    // The parent call continues, and it can end.
    assert!(s.tool_result(&parent, done()).unwrap());
    s.validate().unwrap();
}

#[test]
fn a_cancel_request_dismisses_the_approval_and_starts_no_nested_call() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    let grant = offer(&mut s, true);
    assert!(s
        .wait_approval(&grant.authorization, &grant.policy_revision)
        .unwrap());
    admit(&mut s, "stop", ControlKind::Cancel);
    // The answer of the user comes after the cancel request. It is not live.
    assert!(!s.authorize(grant).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    let cancelled = skipped(SuppressionCause::Cancel(Id("stop".into())));
    assert_eq!(nested(&s)[0].state, cancelled);
    // The kernel refuses a call after the cancel request with the cause of
    // that control. It records nothing, so a tool that continues to make
    // calls adds no record.
    let before = s.state.clone();
    for _ in 0..3 {
        assert_eq!(
            try_nest(&mut s, &parent),
            refused(SuppressionCause::Cancel(Id("stop".into())))
        );
    }
    assert_eq!(s.state, before);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert_eq!(s.dispatched, 1);
    s.validate().unwrap();
    assert!(s.tool_result(&parent, done()).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
}

#[test]
fn a_steer_barrier_suppresses_each_nested_call_that_did_not_start() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let running = run_next(&mut s, true);
    nest(&mut s, &parent);
    let prepared = offer(&mut s, true);
    assert!(s.authorize(prepared).unwrap());
    admit(&mut s, "turn", steer());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    let steered = skipped(SuppressionCause::Steer(Id("turn".into())));
    // A nested call that runs keeps its reservation, as a model call does.
    assert!(matches!(nested(&s)[0].state, NestedState::Running(_)));
    assert_eq!(nested(&s)[1].state, steered);
    // A later call of the tool is behind the same barrier.
    assert_eq!(
        try_nest(&mut s, &parent),
        refused(SuppressionCause::Steer(Id("turn".into())))
    );
    assert_eq!(nested(&s).len(), 2);
    assert!(s.tool_result(&running, done()).unwrap());
    assert!(s.tool_result(&parent, done()).unwrap());
    s.validate().unwrap();
}

#[test]
fn no_nested_call_starts_while_the_run_is_paused() {
    let (mut s, parent) = script(1);
    admit(&mut s, "pause", ControlKind::Pause);
    nest(&mut s, &parent);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert_eq!(nested(&s)[0].state, NestedState::Pending);
    admit(&mut s, "resume", ControlKind::Resume);
    let grant = offer(&mut s, true);
    assert!(s.authorize(grant).unwrap());
    // A granted call also waits for the end of a pause.
    admit(&mut s, "pause-2", ControlKind::Pause);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[0].state, NestedState::Prepared(_)));
    admit(&mut s, "resume-2", ControlKind::Resume);
    assert!(matches!(step(&mut s).unwrap(), Effect::Execute(_)));
}

#[test]
fn a_policy_change_returns_a_nested_call_to_authorization() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    let old = offer(&mut s, true);
    assert!(s.authorize(old.clone()).unwrap());
    assert!(s.change_policy_revision("next".into()).unwrap());
    assert_eq!(nested(&s)[0].state, NestedState::Pending);
    assert!(nested(&s)[0].authorization.is_none());
    assert!(!s.authorize(old.clone()).unwrap());
    let new = offer(&mut s, true);
    assert_eq!(new.policy_revision, "next");
    assert_ne!(new.authorization, old.authorization);
    // The parent call keeps its reservation.
    assert!(matches!(s.tools[0].state, ToolState::Running(_)));
}

#[test]
fn the_end_of_the_parent_suppresses_each_nested_call_that_did_not_start() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    let waiting = offer(&mut s, true);
    assert!(s
        .wait_approval(&waiting.authorization, &waiting.policy_revision)
        .unwrap());
    nest(&mut s, &parent);
    assert!(s.tool_result(&parent, done()).unwrap());
    let ended = skipped(SuppressionCause::ParentEnded);
    assert_eq!(nested(&s)[0].state, ended);
    assert_eq!(nested(&s)[1].state, ended);
    // The approval is not live, and the ended call takes no more calls.
    assert!(!s.authorize(waiting).unwrap());
    assert_eq!(
        try_nest(&mut s, &parent),
        refused(SuppressionCause::ParentEnded)
    );
    assert_eq!(nested(&s).len(), 2);
    assert_eq!(s.dispatched, 1);
    s.validate().unwrap();
}

#[test]
fn an_unknown_nested_result_is_an_unknown_result_of_the_parent() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    nest(&mut s, &parent);
    assert!(s.tool_result(&child, unknown()).unwrap());
    assert!(matches!(
        &nested(&s)[0].state,
        NestedState::Uncertain { dispatch, reason } if *dispatch == child && reason == "lost"
    ));
    // The tool of the parent still executes, so the parent still runs. Its
    // nested calls are at an end: the one that waited is suppressed, and the
    // kernel refuses a later one with no record.
    assert!(matches!(s.tools[0].state, ToolState::Running(_)));
    assert_eq!(
        nested(&s)[1].state,
        skipped(SuppressionCause::NestedUnknown)
    );
    assert_eq!(
        try_nest(&mut s, &parent),
        refused(SuppressionCause::NestedUnknown)
    );
    assert_eq!(nested(&s).len(), 2);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    // The recovery event of a call, with the call that made it.
    let required = |s: &OwnedCheckpoint| -> Vec<(String, Option<String>)> {
        s.events
            .iter()
            .filter_map(|event| match &event.kind {
                EventKind::RecoveryRequired { call, parent, .. } => {
                    Some((call.0.clone(), parent.as_ref().map(|id| id.0.clone())))
                }
                _ => None,
            })
            .collect()
    };
    // The unknown result of the nested call has its event. The event names
    // the parent call, which has no such event yet: its tool still runs.
    let nested_event = ("script.1".to_string(), Some("script".to_string()));
    assert_eq!(required(&s), std::slice::from_ref(&nested_event));
    s.validate().unwrap();

    // The tool of the parent ends with a result of its own. That result is
    // not a known result, because a part of its work has an unknown result.
    assert!(s.tool_result(&parent, done()).unwrap());
    let ToolState::Uncertain { dispatch, reason } = &s.tools[0].state else {
        panic!("the parent has an unknown result")
    };
    assert_eq!(*dispatch, parent);
    assert_eq!(reason, "nested call script.1 has an unknown result: lost");
    // The model's call has its own event, with no parent.
    assert_eq!(required(&s), [nested_event, ("script".to_string(), None)]);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.validate().unwrap();
}

#[test]
fn the_host_reconciles_a_nested_call_before_its_parent() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    nest(&mut s, &parent);
    let first = run_next(&mut s, true);
    let second = run_next(&mut s, true);
    // The second call ends first, with a known result. Then the first call
    // has an unknown result. A restart gives one more: none here.
    assert!(s.tool_result(&second, done()).unwrap());
    assert!(s.tool_result(&first, unknown()).unwrap());
    assert!(s.tool_result(&parent, done()).unwrap());
    assert!(matches!(s.tools[0].state, ToolState::Uncertain { .. }));
    // A known result for the parent would let its round pair. A reopen then
    // removes the round, and with it the record of the nested call. The
    // error names each nested call that the host must reconcile first.
    let before = s.state.clone();
    let refused = s.reconcile(&parent, done()).unwrap_err();
    assert_eq!(
        refused.to_string(),
        Error::Operation(
            "recovery of a call needs the recovery of its nested call with an unknown result first: script.1"
                .into()
        )
        .to_string()
    );
    assert_eq!(s.state, before);
    // An unknown outcome is no reconciliation.
    assert!(s.reconcile(&first, unknown()).is_err());
    assert_eq!(s.state, before);
    // The nested call first. Its record keeps no result value.
    s.reconcile(&first, done()).unwrap();
    assert_eq!(
        nested(&s)[0].state,
        NestedState::Completed {
            error: false,
            value: NestedValue::NotKept
        }
    );
    // The kernel held the result that the tool of the parent gave. The
    // reconciliation uses it, and not the outcome of the host.
    assert_eq!(s.tools[0].held, Some(done()));
    let host = ToolOutcome::Completed {
        value: json!("the outcome of the host"),
        error: true,
        terminate: false,
    };
    s.reconcile(&parent, host).unwrap();
    assert_eq!(s.tools[0].state, ToolState::Done(done()));
    assert_eq!(s.tools[0].held, None);
    s.validate().unwrap();
}

#[test]
fn a_restart_holds_no_result_and_the_host_gives_the_outcome() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    s.recover().unwrap();
    // The tool of the parent gave no result, so the record holds nothing.
    assert_eq!(s.tools[0].held, None);
    let stored = serde_json::to_value(&s.tools[0]).unwrap();
    assert!(stored.get("held").is_none(), "{stored}");
    s.reconcile(&child, done()).unwrap();
    let host = ToolOutcome::Completed {
        value: json!("the outcome of the host"),
        error: false,
        terminate: false,
    };
    s.reconcile(&parent, host.clone()).unwrap();
    assert_eq!(s.tools[0].state, ToolState::Done(host));
    s.validate().unwrap();
}

#[test]
fn a_nested_call_is_not_reconciled_while_its_parent_runs() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    assert!(s.tool_result(&child, unknown()).unwrap());
    // The parent runs. A known receipt for the nested call would undo the
    // rule for an unknown result: the parent could make a new call, and its
    // own result would commit as a known result.
    let before = s.state.clone();
    let error = s.reconcile(&child, done()).unwrap_err();
    assert!(
        matches!(&error, Error::Operation(text) if text.contains("while its parent call runs")),
        "{error:?}"
    );
    assert_eq!(s.state, before);
    assert_eq!(
        try_nest(&mut s, &parent),
        refused(SuppressionCause::NestedUnknown)
    );
    // After the end of the parent, the host reconciles the nested call.
    assert!(s.tool_result(&parent, done()).unwrap());
    assert!(matches!(s.tools[0].state, ToolState::Uncertain { .. }));
    s.reconcile(&child, done()).unwrap();
    s.reconcile(&parent, done()).unwrap();
    assert_eq!(s.tools[0].state, ToolState::Done(done()));
    s.validate().unwrap();
}

#[test]
fn the_reconcile_error_names_each_nested_call_with_an_unknown_result() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    nest(&mut s, &parent);
    let _first = run_next(&mut s, true);
    let _second = run_next(&mut s, true);
    // A restart: each nested call that ran has an unknown result.
    s.recover().unwrap();
    let Err(Error::Operation(text)) = s.reconcile(&parent, done()) else {
        panic!("the kernel refuses the parent")
    };
    assert!(text.ends_with("first: script.1, script.2"), "{text}");
}

#[test]
fn a_nested_call_starts_beside_a_model_call_with_an_unknown_result() {
    let (mut s, parent, other) = two_scripts(Limits {
        parallel: 2,
        ..Limits::default()
    });
    // The second call of the model ends with an unknown result. The first
    // call still runs, and it makes nested calls. They do not wait for the
    // recovery of the second call.
    assert!(s.tool_result(&other, unknown()).unwrap());
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    assert_eq!(child.grant.call.id, Id("script.1".into()));
    assert!(s.tool_result(&child, done()).unwrap());
    nest(&mut s, &parent);
    let waiting = offer(&mut s, true);
    assert!(s
        .deny(
            &waiting.authorization,
            &waiting.policy_revision,
            "no".into()
        )
        .unwrap());
    assert!(s.close_nested(&parent).unwrap());
    assert!(s.tool_result(&parent, done()).unwrap());
    // The run now waits for the recovery of the second call.
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(s.tools[1].state, ToolState::Uncertain { .. }));
    s.validate().unwrap();
}

#[test]
fn each_event_of_a_nested_call_names_its_parent_call() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let waiting = offer(&mut s, true);
    assert!(s
        .wait_approval(&waiting.authorization, &waiting.policy_revision)
        .unwrap());
    assert!(s.authorize(waiting).unwrap());
    let Effect::Execute(child) = step(&mut s).unwrap() else {
        panic!("dispatch of the nested call")
    };
    assert!(s.tool_result(&child, done()).unwrap());
    nest(&mut s, &parent);
    assert!(s.tool_result(&parent, done()).unwrap());
    let parents: Vec<_> = s
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::NestedCall { parent, call } => Some(("nest", call, Some(parent))),
            EventKind::AuthorizationIntent { call, parent, .. } => {
                Some(("ask", call, parent.as_ref()))
            }
            EventKind::ApprovalWaiting { call, parent } => Some(("wait", call, parent.as_ref())),
            EventKind::ToolIntent { call, parent, .. } => Some(("start", call, parent.as_ref())),
            EventKind::ToolResult { call, parent, .. } => Some(("end", call, parent.as_ref())),
            EventKind::Suppressed { call, parent, .. } => Some(("skip", call, parent.as_ref())),
            _ => None,
        })
        .map(|(kind, call, parent)| {
            let parent = parent.map_or("-", |id| id.0.as_str());
            format!("{kind} {} {parent}", call.0)
        })
        .collect();
    assert_eq!(
        parents,
        [
            "ask script -",
            "start script -",
            "nest script.1 script",
            "ask script.1 script",
            "wait script.1 script",
            "start script.1 script",
            "end script.1 script",
            "nest script.2 script",
            "skip script.2 script",
            "end script -",
        ]
    );
    // An event of a model call has no `parent` field in the stored form.
    let stored = serde_json::to_value(&s.events).unwrap();
    let rows = stored.as_array().unwrap();
    let with_parent = rows
        .iter()
        .filter(|row| row.to_string().contains("\"parent\""))
        .count();
    assert_eq!(with_parent, 7);
}

#[test]
fn a_successor_archives_a_nested_call_with_an_unknown_result() {
    let mut s = parallel(2);
    s.configure_execution_policy(sawyer_runtime::policy::ExecutionPolicy {
        successor: sawyer_runtime::policy::SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: sawyer_runtime::policy::UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    calls(&mut s, &["script"]);
    let parent = run_next(&mut s, true);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    assert!(s.tool_result(&child, unknown()).unwrap());
    assert!(s.tool_result(&parent, done()).unwrap());
    admit(&mut s, "stop", ControlKind::Cancel);
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    admit(
        &mut s,
        "next",
        ControlKind::FollowUp(
            Message {
                id: Id("next".into()),
                role: Role::User,
                content: vec![Content::Text("continue".into())],
                metadata: Default::default(),
            }
            .into(),
        ),
    );
    assert!(common::successor(&mut s).unwrap());
    // The records of the old run are gone. The archive keeps the identity of
    // the model's call and of the nested call that had the effect.
    assert!(s.tools.is_empty());
    assert!(s.nested.is_empty());
    let archived: Vec<_> = s
        .unknown_archive
        .iter()
        .map(|record| record.dispatch.grant.call.id.0.as_str())
        .collect();
    assert_eq!(archived, ["script", "script.1"]);
    assert_eq!(s.unknown_archive[1].dispatch, child);
    s.validate().unwrap();
}

#[test]
fn recovery_never_replays_a_nested_call() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    nest(&mut s, &parent);
    let waiting = offer(&mut s, true);
    assert!(s
        .wait_approval(&waiting.authorization, &waiting.policy_revision)
        .unwrap());
    nest(&mut s, &parent);
    assert!(s.needs_recovery());
    s.recover().unwrap();
    assert!(matches!(
        &s.tools[0].state,
        ToolState::Uncertain { dispatch, .. } if *dispatch == parent
    ));
    // The checkpoint shows which nested call ran.
    assert!(matches!(
        &nested(&s)[0].state,
        NestedState::Uncertain { dispatch, .. } if *dispatch == child
    ));
    let ended = skipped(SuppressionCause::ParentEnded);
    assert_eq!(nested(&s)[1].state, ended);
    assert_eq!(nested(&s)[2].state, ended);
    assert!(!s.needs_recovery());
    // The event stream closes the nested call that ran: its recovery event
    // names the parent call.
    assert!(s.events.iter().any(|event| matches!(
        &event.kind,
        EventKind::RecoveryRequired { dispatch, parent: Some(parent), .. }
            if **dispatch == child && parent.0 == "script"
    )));
    s.validate().unwrap();
    let again = s.state.clone();
    s.recover().unwrap();
    assert_eq!(s.state, again);
}

/// Two model calls that run at the same time. Each one can make nested calls.
fn two_scripts(limits: Limits) -> (OwnedCheckpoint, Dispatch, Dispatch) {
    let mut s = initial(limits);
    calls(&mut s, &["script", "other"]);
    let first = offer(&mut s, true);
    let second = offer(&mut s, true);
    assert!(s.authorize(first).unwrap());
    assert!(s.authorize(second).unwrap());
    let Effect::Execute(one) = step(&mut s).unwrap() else {
        panic!("dispatch of the first call")
    };
    let Effect::Execute(two) = step(&mut s).unwrap() else {
        panic!("dispatch of the second call")
    };
    (s, one, two)
}

#[test]
fn the_order_rule_and_the_parallel_rule_apply_between_nested_calls() {
    let (mut s, parent) = script(2);
    for _ in 0..3 {
        nest(&mut s, &parent);
    }
    // The parent holds its own capacity. Two nested calls can run with it.
    let first = run_next(&mut s, true);
    let _second = run_next(&mut s, true);
    let third = offer(&mut s, true);
    assert!(s.authorize(third).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&first, done()).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Execute(_)));
}

#[test]
fn a_nested_call_makes_no_nested_call() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    let before = s.state.clone();
    // The nested call runs. The cause is not the end of a parent.
    assert_eq!(
        try_nest(&mut s, &child),
        refused(SuppressionCause::NestedInNested)
    );
    assert_eq!(s.state, before);
    assert_eq!(
        SuppressionCause::NestedInNested.projection().0,
        SkipCauseCode::NestedInNested
    );
    // After its receipt, the nested call is no caller at all.
    assert!(s.tool_result(&child, done()).unwrap());
    assert_eq!(
        try_nest(&mut s, &child),
        refused(SuppressionCause::ParentEnded)
    );
}

#[test]
fn an_exclusive_nested_call_runs_alone_under_an_exclusive_parent() {
    let mut s = parallel(2);
    calls(&mut s, &["script", "other"]);
    // The parent has an exclusive grant, so it runs alone among the calls
    // of the model. The second call of the model waits.
    let parent = run_next(&mut s, false);
    nest(&mut s, &parent);
    nest(&mut s, &parent);
    let first = run_next(&mut s, true);
    // An exclusive nested call waits for each earlier nested call.
    let exclusive = offer(&mut s, false);
    assert!(s.authorize(exclusive).unwrap());
    assert!(matches!(nested(&s)[1].state, NestedState::Prepared(_)));
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Authorize { .. } | Effect::Wait
    ));
    assert!(matches!(nested(&s)[1].state, NestedState::Prepared(_)));
    assert!(s.tool_result(&first, done()).unwrap());
    // No nested call starts beside an exclusive one.
    nest(&mut s, &parent);
    let mut started = vec![];
    let mut offers = vec![];
    loop {
        match step(&mut s).unwrap() {
            Effect::Execute(dispatch) => started.push(dispatch),
            offer @ Effect::Authorize { .. } => {
                offers.push(support::grant(offer, EffectClass::NonIdempotent, true))
            }
            Effect::Wait => break,
            other => panic!("unexpected effect {other:?}"),
        }
    }
    assert_eq!(started.len(), 1, "only the exclusive nested call runs");
    assert_eq!(started[0].grant.call.id, nested(&s)[1].call.id);
    // The later nested call gets its grant, and it waits.
    let later = offers
        .into_iter()
        .find(|grant| grant.call.id == nested(&s)[2].call.id)
        .expect("the authorization of the later nested call");
    assert!(s.authorize(later).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[2].state, NestedState::Prepared(_)));
    assert!(s.tool_result(&started[0], done()).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Execute(_)));
    // The second call of the model did not start beside the exclusive parent.
    assert!(!matches!(s.tools[1].state, ToolState::Running(_)));
    s.validate().unwrap();
}

/// Two parallel parents run. Each one makes a nested call, and each call
/// gets an exclusive grant. The answer has the identities of the two calls
/// and the dispatches of the two parents.
fn two_writers() -> (OwnedCheckpoint, [Id; 2], [Dispatch; 2]) {
    let (mut s, one, two) = two_scripts(Limits {
        parallel: 2,
        ..Limits::default()
    });
    let first = nest(&mut s, &one);
    let second = nest(&mut s, &two);
    for id in [&first, &second] {
        let exclusive = offer(&mut s, false);
        assert_eq!(exclusive.call.id, *id);
        assert!(s.authorize(exclusive).unwrap());
    }
    (s, [first, second], [one, two])
}
/// The next effect is the dispatch of the call `id`.
fn starts(state: &mut OwnedCheckpoint, id: &Id) -> Dispatch {
    match step(state).unwrap() {
        Effect::Execute(dispatch) if dispatch.grant.call.id == *id => dispatch,
        other => panic!("the dispatch of {id:?}: {other:?}"),
    }
}

#[test]
fn an_exclusive_nested_call_of_a_parallel_parent_waits_for_a_call_that_works() {
    let (mut s, one, two) = two_scripts(Limits {
        parallel: 2,
        ..Limits::default()
    });
    let call = nest(&mut s, &one);
    let exclusive = offer(&mut s, false);
    assert!(s.authorize(exclusive).unwrap());
    // The kernel does not suppress the call. The other call of the model
    // works, so the call waits.
    assert!(matches!(nested(&s)[0].state, NestedState::Prepared(_)));
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[0].state, NestedState::Prepared(_)));
    // It starts after the end of that call.
    assert!(s.tool_result(&two, done()).unwrap());
    let running = starts(&mut s, &call);
    assert!(s.tool_result(&running, done()).unwrap());
    assert!(s.tool_result(&one, done()).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    s.validate().unwrap();
}

#[test]
fn two_parents_run_their_exclusive_nested_calls_in_the_order_of_the_records() {
    // Each parent waits for its exclusive nested call. The strict rule has
    // a deadlock here: each nested call waits for the end of the other
    // parent. A parent that waits does not count, so the first record starts.
    let (mut s, [first, second], [one, two]) = two_writers();
    let running = starts(&mut s, &first);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[1].state, NestedState::Prepared(_)));
    assert!(s.tool_result(&running, done()).unwrap());
    // The first parent works again, so the second call waits for it.
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    // The first parent asks again. Both parents wait, and the earlier
    // record starts: the call of the second parent.
    let third = nest(&mut s, &one);
    let again = offer(&mut s, false);
    assert_eq!(again.call.id, third);
    assert!(s.authorize(again).unwrap());
    let running = starts(&mut s, &second);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&running, done()).unwrap());
    // The second parent works again. The third call starts at its end.
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&two, done()).unwrap());
    starts(&mut s, &third);
    // The kernel wrote no suppression for the mode of a grant.
    assert!(nested(&s)
        .iter()
        .all(|record| !matches!(record.state, NestedState::Suppressed(_))));
    s.validate().unwrap();
}

#[test]
fn no_nested_call_starts_beside_an_exclusive_nested_call_of_a_different_parent() {
    let (mut s, one, two) = two_scripts(Limits {
        parallel: 2,
        ..Limits::default()
    });
    // The second parent makes a call of a parallel tool and then a call of
    // an exclusive tool. The first parent makes a call of an exclusive tool.
    let reader = nest(&mut s, &two);
    let writer = nest(&mut s, &two);
    let other = nest(&mut s, &one);
    let mut offers: Vec<_> = (0..3).map(|_| step(&mut s).unwrap()).collect();
    let mut grant = |state: &mut OwnedCheckpoint, id: &Id, parallel: bool| {
        let at = offers
            .iter()
            .position(|offer| matches!(offer, Effect::Authorize { call, .. } if call.id == *id))
            .expect("the authorization of the call");
        let grant = support::grant(offers.remove(at), EffectClass::NonIdempotent, parallel);
        assert!(state.authorize(grant).unwrap());
    };
    grant(&mut s, &writer, false);
    grant(&mut s, &other, false);
    // The second parent waits for its exclusive call, which waits for the
    // earlier call of that parent. Thus the call of the first parent starts.
    let running = starts(&mut s, &other);
    // No call starts beside it: runtime issue #9 for a parallel call.
    grant(&mut s, &reader, true);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[0].state, NestedState::Prepared(_)));
    assert!(s.tool_result(&running, done()).unwrap());
    let reading = starts(&mut s, &reader);
    // An exclusive call of the first parent does not start beside the
    // parallel call of the second parent.
    let late = nest(&mut s, &one);
    let exclusive = offer(&mut s, false);
    assert_eq!(exclusive.call.id, late);
    assert!(s.authorize(exclusive).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&reading, done()).unwrap());
    // Both parents wait. The earlier record starts, and it runs alone.
    let writing = starts(&mut s, &writer);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&writing, done()).unwrap());
    s.validate().unwrap();
}

#[test]
fn no_call_of_the_model_starts_while_an_exclusive_nested_call_runs() {
    let mut s = parallel(2);
    calls(&mut s, &["script", "other"]);
    let parent = run_next(&mut s, true);
    // The second call of the model has its grant.
    let other = offer(&mut s, true);
    assert!(s.authorize(other).unwrap());
    let call = nest(&mut s, &parent);
    let exclusive = offer(&mut s, false);
    assert_eq!(exclusive.call.id, call);
    assert!(s.authorize(exclusive).unwrap());
    // No other call of the model runs, so the exclusive nested call starts.
    let running = starts(&mut s, &call);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(s.tools[1].state, ToolState::Prepared(_)));
    assert!(s.tool_result(&running, done()).unwrap());
    starts(&mut s, &Id("other".into()));
    s.validate().unwrap();
}

#[test]
fn a_parent_whose_wait_ends_starts_no_nested_call_beside_an_exclusive_one() {
    let (mut s, [first, _], [_, two]) = two_writers();
    let running = starts(&mut s, &first);
    // A policy change returns the call of the second parent to
    // authorization, and the host denies it. The tool of the second parent
    // gets that answer and continues.
    assert!(s.change_policy_revision("next".into()).unwrap());
    let Effect::Authorize {
        operation,
        policy_revision,
        ..
    } = step(&mut s).unwrap()
    else {
        panic!("the second authorization of the call")
    };
    assert!(s.deny(&operation, &policy_revision, "no".into()).unwrap());
    assert_eq!(
        nested(&s)[1].state,
        skipped(SuppressionCause::PolicyDenied("no".into()))
    );
    assert!(matches!(s.tools[1].state, ToolState::Running(_)));
    // Its next nested call does not start until the exclusive call ends.
    let next = nest(&mut s, &two);
    let parallel = offer(&mut s, true);
    assert_eq!(parallel.call.id, next);
    assert!(s.authorize(parallel).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[2].state, NestedState::Prepared(_)));
    assert!(s.tool_result(&running, done()).unwrap());
    starts(&mut s, &next);
    s.validate().unwrap();
}

#[test]
fn a_cancel_suppresses_an_exclusive_nested_call_that_waits() {
    let (mut s, [first, _], [_, two]) = two_writers();
    let running = starts(&mut s, &first);
    admit(&mut s, "cancel", ControlKind::Cancel);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    // The call that runs continues. The call that waits has the cause of
    // the control, and the kernel records no later call of its parent.
    assert!(matches!(nested(&s)[0].state, NestedState::Running(_)));
    assert!(matches!(
        nested(&s)[1].state,
        NestedState::Suppressed(SuppressionCause::Cancel(_))
    ));
    assert!(matches!(
        try_nest(&mut s, &two),
        NestedAdmission::Refused(SuppressionCause::Cancel(_))
    ));
    assert!(s.tool_result(&running, done()).unwrap());
    s.validate().unwrap();
}

#[test]
fn a_parent_with_no_grant_for_its_exclusive_nested_call_does_not_wait() {
    // The exclusive call of the first parent waits for an approval. The
    // kernel does not know its mode, and the host can deny it. Thus the
    // first parent counts as a call that works, and the granted exclusive
    // call of the second parent does not start.
    let approval = || {
        let (mut s, one, two) = two_scripts(Limits {
            parallel: 2,
            ..Limits::default()
        });
        let first = nest(&mut s, &one);
        let second = nest(&mut s, &two);
        let waiting = offer(&mut s, false);
        assert!(s
            .wait_approval(&waiting.authorization, &waiting.policy_revision)
            .unwrap());
        let granted = offer(&mut s, false);
        assert_eq!(granted.call.id, second);
        assert!(s.authorize(granted).unwrap());
        assert_eq!(step(&mut s).unwrap(), Effect::Wait);
        assert!(matches!(nested(&s)[1].state, NestedState::Prepared(_)));
        (s, waiting, [first, second], one)
    };
    // The approval comes. Both parents wait, and the first record starts.
    let (mut s, waiting, [first, _], _) = approval();
    assert!(s.authorize(waiting).unwrap());
    starts(&mut s, &first);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.validate().unwrap();
    // The host denies the call. Its parent continues, so the second call
    // waits for the end of that parent.
    let (mut s, waiting, [_, second], one) = approval();
    assert!(s
        .deny(
            &waiting.authorization,
            &waiting.policy_revision,
            "no".into()
        )
        .unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&one, done()).unwrap());
    starts(&mut s, &second);
    s.validate().unwrap();
    // A cancel of the run suppresses both calls.
    let (mut s, _, _, _) = approval();
    admit(&mut s, "cancel", ControlKind::Cancel);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    for record in nested(&s) {
        assert!(matches!(
            record.state,
            NestedState::Suppressed(SuppressionCause::Cancel(_))
        ));
    }
    s.validate().unwrap();
}

#[test]
fn an_exclusive_nested_call_does_not_start_beside_a_parent_that_closed_its_calls() {
    // The second parent closed its nested calls, and its tool did not end.
    // It has no exclusive nested call that waits, so it counts as a call
    // that works. The exclusive call of the first parent waits for its end.
    let (mut s, one, two) = two_scripts(Limits {
        parallel: 2,
        ..Limits::default()
    });
    let call = nest(&mut s, &one);
    let exclusive = offer(&mut s, false);
    assert!(s.authorize(exclusive).unwrap());
    assert!(s.close_nested(&two).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[0].state, NestedState::Prepared(_)));
    assert!(s.tool_result(&two, done()).unwrap());
    starts(&mut s, &call);
    s.validate().unwrap();
    // The first parent closes its nested calls while its exclusive call
    // waits. The close suppresses that call, so the first parent waits no
    // more. The exclusive call of the second parent waits for its end.
    let (mut s, [_, second], [one, _]) = two_writers();
    assert!(s.close_nested(&one).unwrap());
    assert_eq!(nested(&s)[0].state, skipped(SuppressionCause::ParentEnded));
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[1].state, NestedState::Prepared(_)));
    assert!(s.tool_result(&one, done()).unwrap());
    starts(&mut s, &second);
    s.validate().unwrap();
}

#[test]
fn an_unknown_result_of_an_exclusive_nested_call_holds_later_starts() {
    // An exclusive nested call with an unknown result holds each later start
    // until the host reconciles it after the end of its parent.
    let (mut s, [first, second], [one, _]) = two_writers();
    let running = starts(&mut s, &first);
    assert!(s.tool_result(&running, unknown()).unwrap());
    assert!(matches!(nested(&s)[0].state, NestedState::Uncertain { .. }));
    // The first parent still runs, so the second call waits.
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    // The first parent ends with an unknown result. The exclusive call of
    // the second parent still waits because the first nested call is unknown.
    assert!(s.tool_result(&one, done()).unwrap());
    assert!(matches!(s.tools[0].state, ToolState::Uncertain { .. }));
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    let owner = s.token().unwrap();
    assert_eq!(s.reserve_nested_call(&owner, 1).unwrap(), None);
    assert!(matches!(nested(&s)[1].state, NestedState::Prepared(_)));
    // Reconciling the first nested call releases the hold for the second call.
    s.reconcile(&running, done()).unwrap();
    assert!(matches!(nested(&s)[0].state, NestedState::Completed { .. }));
    starts(&mut s, &second);
    s.validate().unwrap();

    // A call of the model waits beside a parent whose exclusive nested call
    // has an unknown result, until reconciliation releases the hold.
    let mut s = parallel(2);
    calls(&mut s, &["script", "other"]);
    let parent = run_next(&mut s, true);
    let other = offer(&mut s, true);
    assert!(s.authorize(other).unwrap());
    let call = nest(&mut s, &parent);
    let exclusive = offer(&mut s, false);
    assert!(s.authorize(exclusive).unwrap());
    let running = starts(&mut s, &call);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&running, unknown()).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    let owner = s.token().unwrap();
    assert_eq!(s.reserve_call(&owner, 1).unwrap(), None);
    assert!(matches!(s.tools[1].state, ToolState::Prepared(_)));
    // End the parent and reconcile both calls. The second model call then starts.
    assert!(s.tool_result(&parent, done()).unwrap());
    s.reconcile(&running, done()).unwrap();
    s.reconcile(&parent, done()).unwrap();
    starts(&mut s, &Id("other".into()));
    assert!(matches!(s.tools[1].state, ToolState::Running(_)));
    s.validate().unwrap();
}

#[test]
fn a_cancel_releases_a_nested_call_held_by_an_unknown_exclusive_call() {
    let (mut s, [first, _second], [one, two]) = two_writers();
    let running = starts(&mut s, &first);
    assert!(s.tool_result(&running, unknown()).unwrap());
    assert!(s.tool_result(&one, done()).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[1].state, NestedState::Prepared(_)));
    // A cancel suppresses the held nested call of the other parent while the
    // unknown exclusive nested call stays uncertain.
    admit(&mut s, "cancel", ControlKind::Cancel);
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(
        nested(&s)[1].state,
        NestedState::Suppressed(SuppressionCause::Cancel(_))
    ));
    assert!(matches!(nested(&s)[0].state, NestedState::Uncertain { .. }));
    assert!(s.tool_result(&two, done()).unwrap());
    s.validate().unwrap();
}

#[test]
fn an_unknown_exclusive_nested_call_holds_a_parallel_nested_call_until_reconcile() {
    let (mut s, [first, _second], [one, two]) = two_writers();
    let running = starts(&mut s, &first);
    // Deny the second parent's exclusive call so that parent continues and
    // makes a parallel nested call.
    assert!(s.change_policy_revision("p2".into()).unwrap());
    let Effect::Authorize { operation, .. } = step(&mut s).unwrap() else {
        panic!("expected authorization for the second parent's call");
    };
    assert!(s.deny(&operation, "p2", "no".into()).unwrap());
    assert!(s.tool_result(&running, unknown()).unwrap());
    let third = nest(&mut s, &two);
    let parallel_grant = offer(&mut s, true);
    assert!(s.authorize(parallel_grant).unwrap());
    // The parallel nested call of the second parent is held while the first
    // parent's exclusive nested call has an unknown result.
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    let owner = s.token().unwrap();
    assert_eq!(s.reserve_nested_call(&owner, 2).unwrap(), None);
    assert!(s.tool_result(&one, done()).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert_eq!(s.reserve_nested_call(&owner, 2).unwrap(), None);
    // Reconciling the first nested call releases the hold.
    s.reconcile(&running, done()).unwrap();
    starts(&mut s, &third);
    s.validate().unwrap();
}

/// The directory of tests/compat/check-v0.2.1-exclusive.sh, if that script
/// runs this test.
fn compat_sessions() -> Option<std::path::PathBuf> {
    std::env::var_os("EXCLUSIVE_SESSIONS").map(Into::into)
}

#[test]
fn a_waiting_exclusive_nested_call_has_the_stored_form_of_a_granted_call() {
    let (mut s, one, _two) = two_scripts(Limits {
        parallel: 2,
        ..Limits::default()
    });
    nest(&mut s, &one);
    let exclusive = offer(&mut s, false);
    assert!(s.authorize(exclusive).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    // The record has the state of each granted call. The kernel of an older
    // version did not write this state for an exclusive grant below a
    // parallel parent, and it reads the state: see the compat script.
    assert!(matches!(&nested(&s)[0].state, NestedState::Prepared(grant) if !grant.parallel));
    let stored = serde_json::to_vec(&s.state).unwrap();
    let read: Checkpoint = serde_json::from_slice(&stored).unwrap();
    assert_eq!(read, s.state);
    if let Some(directory) = compat_sessions() {
        std::fs::write(directory.join("waiting.json"), stored).unwrap();
    }
}

#[test]
fn a_checkpoint_with_the_cause_exclusive_nested_of_an_older_version_reads() {
    // This kernel does not write the cause `ExclusiveNested`. A session of
    // an older version can hold it: in a nested record, and in the list of
    // the nested calls in a result message.
    let old = compat_sessions()
        .map(|directory| directory.join("refused.json"))
        .filter(|file| file.exists());
    let cp: Checkpoint = match old {
        // The checkpoint that the kernel of the older tag wrote.
        Some(file) => serde_json::from_slice(&std::fs::read(file).unwrap()).unwrap(),
        // No older kernel here. Put the old state into the stored form of
        // the record, and let this kernel write the result message.
        None => {
            let (mut s, one, two) = two_scripts(Limits {
                parallel: 2,
                ..Limits::default()
            });
            nest(&mut s, &one);
            let exclusive = offer(&mut s, false);
            assert!(s.authorize(exclusive).unwrap());
            let mut stored = serde_json::to_value(&s.state).unwrap();
            stored["nested"][0]["state"] =
                serde_json::to_value(skipped(SuppressionCause::ExclusiveNested)).unwrap();
            s.state = serde_json::from_value(stored).unwrap();
            assert!(s.tool_result(&one, done()).unwrap());
            assert!(s.tool_result(&two, done()).unwrap());
            assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
            s.into_inner()
        }
    };
    cp.validate().unwrap();
    let code = SkipCauseCode::ExclusiveNested;
    assert_eq!(
        cp.nested[0].state,
        skipped(SuppressionCause::ExclusiveNested)
    );
    assert_eq!(cp.nested[0].end(), Some(NestedEnd::Skipped(code)));
    assert_eq!(
        listed(&cp),
        vec![("script.1".to_owned(), NestedEnd::Skipped(code))]
    );
    // The stored form does not change when this kernel writes it again.
    let again: Checkpoint = serde_json::from_slice(&serde_json::to_vec(&cp).unwrap()).unwrap();
    assert_eq!(again, cp);
}

#[test]
fn the_capacity_of_the_round_holds_for_the_nested_calls_of_all_parents() {
    let (mut s, one, two) = two_scripts(Limits {
        parallel: 2,
        ..Limits::default()
    });
    nest(&mut s, &one);
    nest(&mut s, &two);
    nest(&mut s, &two);
    let first = run_next(&mut s, true);
    let _second = run_next(&mut s, true);
    // Two nested calls run: one of each parent. The third one has its
    // grant, and it waits for the capacity of the round.
    let third = offer(&mut s, true);
    assert!(s.authorize(third).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(matches!(nested(&s)[2].state, NestedState::Prepared(_)));
    // The receipt of a nested call of the other parent frees the capacity.
    assert!(s.tool_result(&first, done()).unwrap());
    let Effect::Execute(third) = step(&mut s).unwrap() else {
        panic!("capacity is free")
    };
    assert_eq!(third.grant.call.id, nested(&s)[2].call.id);
    s.validate().unwrap();
}

#[test]
fn one_parent_makes_a_limited_number_of_nested_calls() {
    let (mut s, one, two) = two_scripts(Limits {
        parallel: 2,
        nested: 2,
        ..Limits::default()
    });
    nest(&mut s, &one);
    nest(&mut s, &one);
    // The policy denies each call, so the dispatch budget counts nothing.
    for _ in 0..2 {
        let denied = offer(&mut s, true);
        assert!(s
            .deny(&denied.authorization, &denied.policy_revision, "no".into())
            .unwrap());
    }
    let events = s.events.len();
    let before = s.state.clone();
    // The kernel refuses the next call of this parent, and it records nothing.
    assert_eq!(try_nest(&mut s, &one), refused(SuppressionCause::Budget));
    assert_eq!(s.state, before);
    assert_eq!(s.events.len(), events);
    assert_eq!(nested(&s).len(), 2);
    // The limit is for one parent. The other parent still makes its calls.
    nest(&mut s, &two);
    nest(&mut s, &two);
    assert_eq!(try_nest(&mut s, &two), refused(SuppressionCause::Budget));
    assert_eq!(nested(&s).len(), 4);
    s.validate().unwrap();
}

#[test]
fn a_checkpoint_before_the_nested_limit_gets_the_default_limit() {
    let mut stored = serde_json::to_value(Limits::default()).unwrap();
    assert_eq!(stored["nested"], json!(1000));
    stored.as_object_mut().unwrap().remove("nested");
    let limits: Limits = serde_json::from_value(stored).unwrap();
    assert_eq!(limits, Limits::default());
}

#[test]
fn a_nested_call_does_not_pass_an_earlier_call_that_waits_for_approval() {
    let (mut s, parent) = script(2);
    nest(&mut s, &parent);
    let waiting = offer(&mut s, true);
    assert!(s
        .wait_approval(&waiting.authorization, &waiting.policy_revision)
        .unwrap());
    nest(&mut s, &parent);
    let ready = offer(&mut s, true);
    assert!(s.authorize(ready).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s
        .deny(
            &waiting.authorization,
            &waiting.policy_revision,
            "no".into()
        )
        .unwrap());
    let Effect::Execute(dispatch) = step(&mut s).unwrap() else {
        panic!("the earlier call has an end")
    };
    assert_eq!(dispatch.grant.call.id, Id("script.2".into()));
}

#[test]
fn a_nested_dispatch_counts_in_the_tool_budget() {
    let mut s = initial(Limits {
        tools: 2,
        parallel: 2,
        ..Limits::default()
    });
    calls(&mut s, &["script"]);
    let parent = run_next(&mut s, true);
    nest(&mut s, &parent);
    let first = run_next(&mut s, true);
    nest(&mut s, &parent);
    let second = offer(&mut s, true);
    assert!(s.authorize(second).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert_eq!(nested(&s)[1].state, skipped(SuppressionCause::Budget));
    assert_eq!(s.dispatched, 2);
    assert!(s.tool_result(&first, done()).unwrap());
    assert!(s.tool_result(&parent, done()).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
}

#[test]
fn a_nested_identity_does_not_collide_with_a_call_of_the_model() {
    let mut s = parallel(2);
    calls(&mut s, &["a", "a.1"]);
    let parent = run_next(&mut s, true);
    assert_eq!(parent.grant.call.id, Id("a".into()));
    assert_eq!(nest(&mut s, &parent), Id("a.2".into()));
    assert_eq!(nest(&mut s, &parent), Id("a.3".into()));
    s.validate().unwrap();
}

#[test]
fn invalid_arguments_of_a_nested_call_are_a_suppression() {
    let (mut s, parent) = script(1);
    let id = s
        .nest_call(
            &parent,
            "read".into(),
            Arguments::Invalid {
                raw: "{".into(),
                reason: "not JSON".into(),
            },
        )
        .unwrap();
    assert_eq!(id, NestedAdmission::Recorded(Id("script.1".into())));
    assert_eq!(
        nested(&s)[0].state,
        skipped(SuppressionCause::InvalidArguments("not JSON".into()))
    );
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
}

#[test]
fn only_the_current_dispatch_of_a_running_call_makes_a_nested_call() {
    let (mut s, parent) = script(1);
    let mut other = parent.clone();
    other.operation.sequence += 100;
    let arguments = || Arguments::Complete(json!({}));
    let ended = refused(SuppressionCause::ParentEnded);
    assert_eq!(
        s.nest_call(&other, "read".into(), arguments()).unwrap(),
        ended
    );
    let mut changed = parent.clone();
    changed.grant.scope = "other".into();
    assert_eq!(
        s.nest_call(&changed, "read".into(), arguments()).unwrap(),
        ended
    );
    assert!(!s.close_nested(&changed).unwrap());
    let child = {
        nest(&mut s, &parent);
        run_next(&mut s, true)
    };
    // A nested call has no nested calls of its own.
    assert_eq!(
        s.nest_call(&child, "read".into(), arguments()).unwrap(),
        refused(SuppressionCause::NestedInNested)
    );
    assert_eq!(nested(&s).len(), 1);
}

#[test]
fn a_parent_with_an_unknown_result_waits_for_a_nested_call_that_runs() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    // The body of the parent ended with no known result. Its nested call
    // still runs, and its receipt can still come.
    assert!(s.tool_result(&parent, unknown()).unwrap());
    assert!(matches!(nested(&s)[0].state, NestedState::Running(_)));
    s.validate().unwrap();
    assert!(s.reconcile(&parent, done()).is_err());
    admit(&mut s, "stop", ControlKind::Cancel);
    // The run does not finish while a dispatch has no receipt.
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert!(s.tool_result(&child, done()).unwrap());
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    s.reconcile(&parent, done()).unwrap();
    assert!(matches!(s.tools[0].state, ToolState::Done(_)));
    s.validate().unwrap();
}

#[test]
fn a_checkpoint_with_an_impossible_nested_record_is_invalid() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    s.validate().unwrap();
    // A call that ended has no nested call that can still start.
    let mut ended = s.state.clone();
    ended.tools[0].state = ToolState::Done(done());
    assert!(ended.validate().is_err());
    // A nested call has the epoch of its parent.
    let mut moved = s.state.clone();
    moved.nested[0].epoch += 1;
    assert!(moved.validate().is_err());
    // A nested call names the dispatch of a call in the checkpoint.
    let mut orphan = s.state.clone();
    orphan.nested[0].parent.sequence += 100;
    assert!(orphan.validate().is_err());
    // A call that did not start has no nested call.
    let mut early = s.state.clone();
    early.tools[0].state = ToolState::Pending;
    assert!(early.validate().is_err());
    // One parent has one nested call for each identity.
    let mut twice = s.state.clone();
    let copy = twice.nested[0].clone();
    twice.nested.push(copy);
    assert!(twice.validate().is_err());
}

#[test]
fn a_nested_record_leaves_the_checkpoint_with_the_round_of_its_parent() {
    let (mut s, parent) = script(1);
    nest(&mut s, &parent);
    let child = run_next(&mut s, true);
    assert!(s.tool_result(&child, done()).unwrap());
    assert!(s.tool_result(&parent, done()).unwrap());
    // The round is paired at the next model request. The records stay for
    // the owned run.
    let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
        panic!("model")
    };
    assert_eq!(s.nested.len(), 1);
    s.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id("end".into()),
                role: Role::Assistant,
                content: vec![Content::Text("done".into())],
                metadata: Default::default(),
            },
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Completed));
    // The release of the owner removes the paired round and its nested calls.
    let mut cp = s.state.clone();
    let rounds = cp.tools.len();
    assert_eq!(rounds, 1);
    cp.recover().unwrap();
    let image = serde_json::to_value(&cp).unwrap();
    let runtime = sawyer_runtime::store::Runtime::open(
        serde_json::from_value(image).unwrap(),
        Box::new(sawyer_runtime::store::MemoryStore),
    )
    .unwrap();
    let opened = runtime.snapshot().unwrap();
    assert!(opened.tools.is_empty());
    assert!(opened.nested.is_empty());
    // The list of the nested calls stays in the result message.
    assert_eq!(
        listed(&opened),
        [("script.1".to_owned(), NestedEnd::Completed { error: false })]
    );
}

#[test]
fn a_not_run_receipt_has_its_own_state_and_stored_end() {
    let (mut s, parent) = script(2);
    let call = nest(&mut s, &parent);
    let grant = offer(&mut s, true);
    assert!(s.authorize(grant).unwrap());
    let child = starts(&mut s, &call);
    let outcome = ToolOutcome::NotRun {
        value: json!("not run text"),
        code: NotRunCode::ParentSealed,
    };
    assert!(s.tool_result(&child, outcome).unwrap());
    assert_eq!(
        nested(&s)[0].state,
        NestedState::NotRun(NotRunCode::ParentSealed)
    );
    assert_eq!(nested(&s)[0].state.name(), "not_run");
    assert_eq!(
        nested(&s)[0].end(),
        Some(NestedEnd::NotRun(NotRunCode::ParentSealed))
    );
    assert!(s.close_nested(&parent).unwrap());
    let closed = s.closed_nested(&parent).unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].end, NestedEnd::NotRun(NotRunCode::ParentSealed));
    assert!(s.tool_result(&parent, done()).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert_eq!(
        listed(&s),
        vec![(
            "script.1".to_owned(),
            NestedEnd::NotRun(NotRunCode::ParentSealed)
        )]
    );
    s.validate().unwrap();

    // A call of the model can also end with ToolOutcome::NotRun and pair cleanly.
    let mut s = parallel(2);
    calls(&mut s, &["only"]);
    let dispatch = run_next(&mut s, true);
    let not_run = ToolOutcome::NotRun {
        value: json!("The tool did not run because the tool list changed."),
        code: NotRunCode::ListChanged,
    };
    assert!(s.tool_result(&dispatch, not_run.clone()).unwrap());
    assert_eq!(s.tools[0].state, ToolState::Done(not_run));
    assert_eq!(s.tools[0].state.name(), "not_run");
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    let [Content::ToolResult { value, error, .. }] = s
        .messages
        .iter()
        .find(|m| m.role == Role::Tool)
        .unwrap()
        .content
        .as_slice()
    else {
        panic!("expected tool result message");
    };
    assert_eq!(
        *value,
        json!("The tool did not run because the tool list changed.")
    );
    assert!(*error);
    s.validate().unwrap();
}
