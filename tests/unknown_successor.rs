//! Real transition witnesses for the approved chat continuation policy.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::*, policy::*, protocol::*};
use serde_json::json;
mod common;
use common::{step, successor, OwnedCheckpoint};

fn message(id: &str) -> Message {
    Message {
        id: Id(id.into()),
        role: Role::User,
        content: vec![Content::Text(id.into())],
        metadata: Default::default(),
    }
}
fn state(chat: bool) -> OwnedCheckpoint {
    let mut s = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    if chat {
        s.configure_execution_policy(ExecutionPolicy {
            observation_continuation: true,
            successor: SuccessorPolicy {
                fresh_budget: true,
                unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
            },
            ..Default::default()
        })
        .unwrap();
    }
    s.into()
}
fn admit(s: &mut Checkpoint, id: &str, kind: ControlKind) {
    s.admit(
        AdmittedControl {
            id: Id(id.into()),
            lane: s.lane.clone(),
            scope: s.scope.clone(),
            principal: "operator".into(),
            kind,
        },
        Durability::RestartSafe,
    )
    .unwrap();
}
fn grant(effect: Effect) -> Grant {
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = effect
    else {
        panic!("expected authorize")
    };
    Grant {
        host: Default::default(),
        authorization: operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
        effect: EffectClass::NonIdempotent,
        parallel: false,
    }
}
fn dispatch(s: &mut OwnedCheckpoint) -> Dispatch {
    let g = grant(step(s).unwrap());
    assert!(s.authorize(g).unwrap());
    let Effect::Execute(d) = step(s).unwrap() else {
        panic!("expected dispatch")
    };
    d
}
fn mixed(chat: bool) -> (OwnedCheckpoint, Dispatch) {
    mixed_state(state(chat))
}
fn mixed_state(mut s: OwnedCheckpoint) -> (OwnedCheckpoint, Dispatch) {
    let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
        panic!("expected model")
    };
    s.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id("batch".into()),
                role: Role::Assistant,
                content: (0..3)
                    .map(|i| {
                        Content::ToolCall(Call {
                            id: Id(format!("call-{i}")),
                            name: "write".into(),
                            arguments: Arguments::Complete(json!({"index":i})),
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
    let done = dispatch(&mut s);
    s.tool_result(
        &done,
        ToolOutcome::Completed {
            value: json!({"saved":7}),
            error: false,
            terminate: false,
        },
    )
    .unwrap();
    let unknown = dispatch(&mut s);
    s.tool_result(
        &unknown,
        ToolOutcome::Uncertain {
            reason: "lost response".into(),
        },
    )
    .unwrap();
    (s, unknown)
}
fn close(s: &mut OwnedCheckpoint) {
    admit(s, "policy-cancel", ControlKind::Cancel);
    assert_eq!(step(s).unwrap(), Effect::Finished(Terminal::Cancelled));
}

#[test]
fn fresh_message_opens_chat_unknown_successor() {
    let (mut s, _) = mixed(true);
    admit(&mut s, "old", ControlKind::Steer(message("old").into()));
    close(&mut s);
    assert!(!successor(&mut s).unwrap());
    admit(&mut s, "old", ControlKind::Steer(message("old").into()));
    assert!(
        !successor(&mut s).unwrap(),
        "duplicate input cannot unlock continuation"
    );
    admit(&mut s, "new", ControlKind::Steer(message("new").into()));
    assert!(
        successor(&mut s).unwrap(),
        "new user message permits chat continuation"
    );
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    let results: Vec<_> = s
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|c| match c {
            Content::ToolResult { call, value, error } => Some((call.0.as_str(), value, *error)),
            _ => None,
        })
        .collect();
    assert_eq!(results.len(), 3);
    assert_eq!(results[0], ("call-0", &json!({"saved":7}), false));
    assert_eq!(results[1].0, "call-1");
    assert!(results[1].2);
    assert!(results[1].1.as_str().unwrap().contains("unknown"));
    assert_eq!(
        results[2],
        (
            "call-2",
            &json!(include_str!("../prompts/tool-skipped-steer.md").trim_end()),
            false
        )
    );
    let last_result = s
        .messages
        .iter()
        .rposition(|m| m.role == Role::Tool)
        .unwrap();
    let first_user = s
        .messages
        .iter()
        .position(|m| m.role == Role::User)
        .unwrap();
    assert!(last_result < first_user);
}
#[test]
fn strict_unknown_still_requires_resolution() {
    let (mut s, _) = mixed(false);
    close(&mut s);
    admit(&mut s, "new", ControlKind::Steer(message("new").into()));
    assert!(!successor(&mut s).unwrap());
}
#[test]
fn fresh_successor_budget_needs_no_renewal() {
    let mut s = state(true);
    s.limits.rounds = 1;
    let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
        panic!("expected model")
    };
    s.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id("answer".into()),
                role: Role::Assistant,
                content: vec![Content::Text("done".into())],
                metadata: Default::default(),
            },
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    admit(&mut s, "next", ControlKind::Steer(message("next").into()));
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
    assert!(
        successor(&mut s).unwrap(),
        "a new chat turn has a fresh budget"
    );
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
}

fn result_count(s: &Checkpoint) -> usize {
    s.messages
        .iter()
        .flat_map(|m| &m.content)
        .filter(|c| matches!(c, Content::ToolResult { .. }))
        .count()
}

#[test]
fn platform_acknowledged_message_and_unknown_archive_survive_two_reopens() {
    let (mut s, original) = mixed(true);
    close(&mut s);
    let directory = tempfile::tempdir().unwrap();
    let initial = s.into_inner();
    let runtime = canonical::open(directory.path(), initial.clone()).unwrap();
    let receipt = runtime
        .admit(AdmittedControl {
            id: Id("new".into()),
            lane: initial.lane.clone(),
            scope: initial.scope.clone(),
            principal: "operator".into(),
            kind: ControlKind::Steer(message("new").into()),
        })
        .unwrap();
    assert_eq!(receipt.durability, Durability::RestartSafe);
    drop(runtime);
    let runtime = canonical::open(directory.path(), initial.clone()).unwrap();
    assert!(runtime.snapshot().unwrap().has_runnable_continuation());
    let mut owner = runtime.claim().unwrap();
    assert!(owner.start_successor().unwrap());
    let projected = runtime.snapshot().unwrap();
    assert_eq!(
        projected.unknown_archive,
        vec![UnknownRecord {
            dispatch: original.clone(),
            reason: "lost response".into(),
            parent: None,
        }]
    );
    assert_eq!(result_count(&projected), 3);
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(directory.path(), initial).unwrap();
    let owner = runtime.claim().unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    let reopened = runtime.snapshot().unwrap();
    assert_eq!(reopened.unknown_archive, projected.unknown_archive);
    assert_eq!(result_count(&reopened), 3);
    assert_eq!(reopened.events.iter().filter(|e|matches!(&e.kind,EventKind::RecoveryRequired {dispatch,..} if **dispatch==original)).count(),1);
}

#[derive(Clone)]
struct FaultStore {
    saved: std::sync::Arc<std::sync::Mutex<Option<Checkpoint>>>,
    fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
}
impl sawyer_runtime::store::Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, s: &Checkpoint) -> Result<(), Error> {
        *self.saved.lock().unwrap() = Some(s.clone());
        if self.fail.swap(false, std::sync::atomic::Ordering::SeqCst) {
            Err(Error::Storage("lost commit answer".into()))
        } else {
            Ok(())
        }
    }
}
#[test]
fn lost_successor_commit_answer_never_duplicates_projection_or_archive() {
    use sawyer_runtime::store::Runtime;
    let (mut s, original) = mixed(true);
    close(&mut s);
    admit(&mut s, "new", ControlKind::Steer(message("new").into()));
    let store = FaultStore {
        saved: Default::default(),
        fail: Default::default(),
    };
    let runtime = Runtime::open(s.into_inner(), Box::new(store.clone())).unwrap();
    let mut owner = runtime.claim().unwrap();
    store.fail.store(true, std::sync::atomic::Ordering::SeqCst);
    assert!(matches!(owner.start_successor(), Err(Error::Storage(_))));
    assert!(runtime.snapshot().is_err());
    drop(owner);
    drop(runtime);
    let saved = store.saved.lock().unwrap().clone().unwrap();
    let runtime = Runtime::open(saved, Box::new(store)).unwrap();
    let owner = runtime.claim().unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    let restored = runtime.snapshot().unwrap();
    assert_eq!(result_count(&restored), 3);
    assert_eq!(
        restored.unknown_archive,
        vec![UnknownRecord {
            dispatch: original,
            reason: "lost response".into(),
            parent: None,
        }]
    );
}
#[test]
fn live_and_restart_unknown_have_one_common_recovery_event() {
    let (mut live, dispatch) = mixed(true);
    assert_eq!(live.events.iter().filter(|e|matches!(&e.kind,EventKind::RecoveryRequired {dispatch:d,reason,..} if **d==dispatch && reason=="lost response")).count(),1);
    live.recover().unwrap();
    live.recover().unwrap();
    assert_eq!(
        live.events
            .iter()
            .filter(
                |e| matches!(&e.kind,EventKind::RecoveryRequired {dispatch:d,..} if **d==dispatch)
            )
            .count(),
        1
    );
    let mut restarting = state(true);
    let Effect::Model { operation, .. } = step(&mut restarting).unwrap() else {
        panic!("expected model")
    };
    restarting
        .model_result(
            &operation,
            ModelResult {
                message: Message {
                    id: Id("batch".into()),
                    role: Role::Assistant,
                    content: vec![Content::ToolCall(dispatch.grant.call)],
                    metadata: Default::default(),
                },
                truncated: false,
                usage: json!({}),
            },
        )
        .unwrap();
    let original = crate::dispatch(&mut restarting);
    restarting.recover().unwrap();
    restarting.recover().unwrap();
    assert_eq!(
        restarting
            .events
            .iter()
            .filter(
                |e| matches!(&e.kind,EventKind::RecoveryRequired {dispatch:d,..} if **d==original)
            )
            .count(),
        1
    );
}
#[test]
fn original_execution_cannot_be_replayed_or_resolved_by_a_late_result() {
    let (mut s, original) = mixed(true);
    close(&mut s);
    admit(&mut s, "new", ControlKind::Steer(message("new").into()));
    assert!(successor(&mut s).unwrap());
    let Effect::Model { operation, .. } = step(&mut s).unwrap() else {
        panic!("expected model")
    };
    let mut call = original.grant.call.clone();
    call.id = Id("new-call".into());
    s.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id("new-batch".into()),
                role: Role::Assistant,
                content: vec![Content::ToolCall(call)],
                metadata: Default::default(),
            },
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    let fresh = dispatch(&mut s);
    assert_ne!(fresh.operation, original.operation);
    let before = s.unknown_archive.clone();
    assert!(!s
        .tool_result(
            &original,
            ToolOutcome::Completed {
                value: json!("late"),
                error: false,
                terminate: false
            }
        )
        .unwrap());
    assert_eq!(s.unknown_archive, before);
}
#[test]
fn archive_schema_does_not_accept_the_previous_format_silently() {
    let mut s = state(false);
    s.version = 9;
    assert!(matches!(s.validate(), Err(Error::Schema(9))));
}

#[test]
fn a_transferred_message_cannot_fund_repeated_fresh_budgets() {
    for no_rounds in [true, false] {
        let mut s = state(true);
        if no_rounds {
            s.limits.rounds = 0;
        } else {
            s.limits.tools = 0;
        }
        admit(&mut s, "one", ControlKind::Steer(message("one").into()));
        assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
        assert!(successor(&mut s).unwrap());
        assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
        assert!(
            !successor(&mut s).unwrap(),
            "a transferred, unapplied message cannot start unbounded turns"
        );
        admit(&mut s, "one", ControlKind::Steer(message("one").into()));
        assert!(
            !successor(&mut s).unwrap(),
            "redelivery is not a new instruction"
        );
        admit(&mut s, "two", ControlKind::Steer(message("two").into()));
        assert!(successor(&mut s).unwrap());
    }
}

#[test]
fn incomplete_closed_batch_refuses_successor_without_partial_commit() {
    use sawyer_runtime::store::{MemoryStore, Runtime};
    let (mut s, _) = mixed(true);
    close(&mut s);
    admit(&mut s, "new", ControlKind::Steer(message("new").into()));
    // Deliberately malformed persisted state: normal closure suppresses this
    // unstarted call. A future close path must not silently discard its pairing.
    s.tools[2].state = ToolState::Pending;
    let runtime = Runtime::open(s.into_inner(), Box::new(MemoryStore)).unwrap();
    let mut owner = runtime.claim().unwrap();
    let before = runtime.snapshot().unwrap();
    assert!(matches!(owner.start_successor(), Err(Error::Operation(_))));
    assert_eq!(runtime.snapshot().unwrap(), before);
}

#[test]
fn preparation_crashes_do_not_renew_a_transferred_message_forever() {
    use sawyer_runtime::context::ContextAnswer;
    let mut s = state(true);
    s.limits.model_retries = 0;
    s.configure_context(vec![], 0).unwrap();
    admit(&mut s, "one", ControlKind::Steer(message("one").into()));
    for run in 1..=2 {
        assert!(matches!(step(&mut s).unwrap(), Effect::PrepareContext(_)));
        s.recover().unwrap();
        assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Budget));
        assert_eq!(s.budget_reason, Some(BudgetReason::ContextPreparations));
        assert_eq!(successor(&mut s).unwrap(), run == 1);
    }
    assert_eq!(s.successor_blocker(), Some(SuccessorBlock::Budget));
    assert!(!s.has_runnable_continuation());
    assert!(!s.controls[0].applied);
    admit(&mut s, "two", ControlKind::Steer(message("two").into()));
    assert!(s.has_runnable_continuation());
    assert!(successor(&mut s).unwrap());
    let Effect::PrepareContext(request) = step(&mut s).unwrap() else {
        panic!("preparation required");
    };
    s.context_result(&request, ContextAnswer::Unchanged)
        .unwrap();
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert_eq!(
        s.messages
            .iter()
            .filter(|m| m.role == Role::User)
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>(),
        vec!["one", "two"]
    );
}

#[test]
fn lost_preparation_commit_answers_cannot_fund_unbounded_successors() {
    use sawyer_runtime::{context::ContextAnswer, store::Runtime};
    let mut s = state(true);
    s.limits.model_retries = 0;
    s.configure_context(vec![], 0).unwrap();
    admit(&mut s, "one", ControlKind::Steer(message("one").into()));
    let store = FaultStore {
        saved: Default::default(),
        fail: Default::default(),
    };
    let mut runtime = Runtime::open(s.into_inner(), Box::new(store.clone())).unwrap();
    let mut owner = runtime.claim().unwrap();
    for run in 1..=2 {
        store.fail.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(owner.advance(), Err(Error::Storage(_))));
        drop(owner);
        drop(runtime);
        let saved = store.saved.lock().unwrap().clone().unwrap();
        runtime = Runtime::open(saved, Box::new(store.clone())).unwrap();
        owner = runtime.claim().unwrap();
        assert_eq!(owner.advance().unwrap(), Effect::Finished(Terminal::Budget));
        assert_eq!(owner.start_successor().unwrap(), run == 1);
    }
    assert!(!runtime.snapshot().unwrap().has_runnable_continuation());
    runtime
        .admit(AdmittedControl {
            id: Id("two".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: ControlKind::Steer(message("two").into()),
        })
        .unwrap();
    assert!(owner.start_successor().unwrap());
    let Effect::PrepareContext(request) = owner.advance().unwrap() else {
        panic!("preparation required");
    };
    runtime
        .transaction(|s| s.context_result(&request, ContextAnswer::Unchanged))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    let snapshot = runtime.snapshot().unwrap();
    assert_eq!(
        snapshot
            .messages
            .iter()
            .filter(|m| m.role == Role::User)
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>(),
        vec!["one", "two"]
    );
}

fn mail() -> ControlKind {
    ControlKind::Observation(
        sawyer_runtime::input::external(
            Id("mail-message".into()),
            "agent".into(),
            "outside data".into(),
        )
        .into(),
    )
}

#[test]
fn new_chat_mail_continues_unknown_with_projection_and_no_replay() {
    let (mut s, unknown) = mixed(true);
    close(&mut s);
    admit(&mut s, "mail", mail());
    assert!(successor(&mut s).unwrap());
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert!(s.tools.is_empty());
    assert_eq!(s.unknown_archive.len(), 1);
    assert_eq!(s.unknown_archive[0].dispatch, unknown);
    let mail_index = s
        .messages
        .iter()
        .position(|m| m.id.0 == "mail-message")
        .unwrap();
    let results: Vec<_> = s.messages[..mail_index]
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|c| {
            if let Content::ToolResult { call, .. } = c {
                Some(call.0.as_str())
            } else {
                None
            }
        })
        .collect();
    assert_eq!(results, ["call-0", "call-1", "call-2"]);
    assert_eq!(s.messages.last().unwrap().id.0, "mail-message");
}

#[test]
fn duplicate_old_chat_mail_cannot_unlock_unknown_close() {
    let (mut s, _) = mixed(true);
    admit(&mut s, "mail", mail());
    close(&mut s);
    assert!(!successor(&mut s).unwrap());
    admit(&mut s, "mail", mail());
    assert!(!successor(&mut s).unwrap());
}

#[test]
fn strict_observation_cannot_unlock_unknown_even_with_new_message_policy() {
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    cp.configure_execution_policy(ExecutionPolicy {
        observation_continuation: false,
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    let (mut s, _) = mixed_state(cp.into());
    admit(&mut s, "old", ControlKind::FollowUp(message("old").into()));
    close(&mut s);
    admit(&mut s, "mail", mail());
    assert!(!successor(&mut s).unwrap());
    assert_eq!(s.successor_blocker(), Some(SuccessorBlock::UnresolvedTools));
}
