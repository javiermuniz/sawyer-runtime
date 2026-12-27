//! Cross-protocol regression: actual atomic Runtime transactions, an external
//! effect counter that survives restart, and serialized continuation. The disk
//! stand-in injects writes with ambiguous outcomes; the native repository has separate OS
//! durability/lease tests. No live tool is executed.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::{
    checkpoint::*,
    protocol::*,
    store::{Owner, Runtime, Store},
};
use serde_json::json;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};
#[derive(Default)]
struct World {
    writes: BTreeMap<OperationId, serde_json::Value>,
}
impl World {
    fn execute(&mut self, dispatch: &Dispatch) {
        assert!(
            self.writes
                .insert(dispatch.operation.clone(), json!("verified write"))
                .is_none(),
            "external write replayed"
        );
    }
    fn reconcile(&self, dispatch: &Dispatch) -> ToolOutcome {
        ToolOutcome::Completed {
            value: self.writes.get(&dispatch.operation).unwrap().clone(),
            error: false,
            terminate: false,
        }
    }
}
#[derive(Default)]
struct Disk {
    bytes: Vec<u8>,
    commit_error: bool,
    dead: bool,
}
struct FaultStore(Arc<Mutex<Disk>>);
impl Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, state: &Checkpoint) -> Result<(), Error> {
        let mut d = self.0.lock().unwrap();
        if d.dead {
            return Err(Error::Storage("crash".into()));
        }
        d.bytes = serde_json::to_vec(state).unwrap();
        if std::mem::take(&mut d.commit_error) {
            Err(Error::Storage("saved but reply lost".into()))
        } else {
            Ok(())
        }
    }
}
fn initial() -> Checkpoint {
    Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            rounds: 1,
            parallel: 2,
            ..Limits::default()
        },
    )
}
fn reopen(disk: &Arc<Mutex<Disk>>, runtime: Runtime, owner: Owner) -> Runtime {
    disk.lock().unwrap().dead = true;
    drop(owner);
    drop(runtime);
    disk.lock().unwrap().dead = false;
    let state = serde_json::from_slice(&disk.lock().unwrap().bytes).unwrap();
    Runtime::open(state, Box::new(FaultStore(disk.clone()))).unwrap()
}
fn control(id: &str, follow: bool) -> AdmittedControl {
    let message = Message {
        id: Id(id.into()),
        role: Role::User,
        content: vec![Content::Text(id.into())],
        metadata: Default::default(),
    };
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind: if follow {
            ControlKind::FollowUp(message.into())
        } else {
            ControlKind::Steer(message.into())
        },
    }
}
fn answer(calls: usize) -> ModelResult {
    ModelResult {
        message: Message {
            id: Id("assistant".into()),
            role: Role::Assistant,
            content: (0..calls)
                .map(|i| {
                    Content::ToolCall(Call {
                        id: Id(i.to_string()),
                        name: "write".into(),
                        arguments: Arguments::Complete(json!({"i":i})),
                        metadata: Default::default(),
                    })
                })
                .collect(),
            metadata: Default::default(),
        },
        truncated: false,
        usage: json!({}),
    }
}
fn model(effect: Effect) -> OperationId {
    let Effect::Model { operation, .. } = effect else {
        panic!("expected model: {effect:?}")
    };
    operation
}
#[test]
fn acknowledged_steer_crash_uncertainty_cancel_reconcile_and_budget_successor() {
    let disk = Arc::new(Mutex::new(Disk::default()));
    let runtime = Runtime::open(initial(), Box::new(FaultStore(disk.clone()))).unwrap();
    let owner = runtime.claim().unwrap();
    let request = model(owner.advance().unwrap());
    runtime
        .transaction(|s| s.model_result(&request, answer(2)))
        .unwrap();
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = owner.advance().unwrap()
    else {
        panic!("authorization")
    };
    let grant = Grant {
        host: Default::default(),
        authorization: operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
        effect: EffectClass::NonIdempotent,
        parallel: true,
    };
    runtime.transaction(|s| s.authorize(grant.clone())).unwrap();
    let Effect::Execute(dispatch) = owner.advance().unwrap() else {
        panic!("dispatch")
    };
    let mut world = World::default();
    world.execute(&dispatch); // The write completes, but the response is lost.
    let follow = control("follow", true);
    runtime.admit(follow.clone()).unwrap();
    let steer = control("steer", false);
    let accepted = runtime.admit(steer.clone()).unwrap();
    assert!(!accepted.applied);
    assert_eq!(accepted.durability, Durability::RestartSafe);
    let runtime = reopen(&disk, runtime, owner);
    let mut owner = runtime.claim().unwrap();
    assert_eq!(runtime.admit(steer.clone()).unwrap(), accepted);
    assert_eq!(owner.advance().unwrap(), Effect::Wait);
    assert!(matches!(
        runtime.snapshot().unwrap().tools[0].state,
        ToolState::Uncertain { .. }
    ));
    assert!(matches!(
        runtime.snapshot().unwrap().tools[1].state,
        ToolState::Suppressed(_)
    ));
    let before = runtime.snapshot().unwrap();
    runtime
        .transaction(|s| {
            s.model_result(&request, answer(2))?;
            assert!(!s.authorize(grant)?);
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
    let mut cancel = control("cancel", false);
    cancel.kind = ControlKind::Cancel;
    runtime.admit(cancel).unwrap();
    assert_eq!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    assert!(!owner.start_successor().unwrap());
    disk.lock().unwrap().commit_error = true;
    assert!(runtime
        .transaction(|s| s.reconcile(&dispatch, world.reconcile(&dispatch)))
        .is_err());
    assert!(runtime.snapshot().is_err());
    let runtime = reopen(&disk, runtime, owner);
    let mut owner = runtime.claim().unwrap();
    assert!(matches!(
        runtime.snapshot().unwrap().tools[0].state,
        ToolState::Done(_)
    ));
    assert!(owner.start_successor().unwrap());
    let request = model(owner.advance().unwrap());
    let snapshot = runtime.snapshot().unwrap();
    let paired: Vec<_> = snapshot
        .messages
        .iter()
        .flat_map(|m| &m.content)
        .filter_map(|c| match c {
            Content::ToolResult { call, .. } => Some(call.0.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        paired,
        vec!["0", "1"],
        "recovery must retain model call order"
    );
    assert!(runtime.admit(steer).unwrap().applied);
    assert!(!runtime.admit(follow.clone()).unwrap().applied);
    runtime
        .transaction(|s| s.model_result(&request, answer(0)))
        .unwrap();
    assert_eq!(owner.advance().unwrap(), Effect::Finished(Terminal::Budget));
    assert!(!owner.start_successor().unwrap());
    runtime
        .transaction(|s| {
            s.renew_budget(BudgetRenewal {
                id: Id("renew".into()),
                principal: "operator".into(),
                reason: "continue accepted follow-up".into(),
                limits: s.limits.clone(),
            })
        })
        .unwrap();
    assert!(owner.start_successor().unwrap());
    let request = model(owner.advance().unwrap());
    runtime
        .transaction(|s| s.model_result(&request, answer(0)))
        .unwrap();
    assert_eq!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Completed)
    );
    let final_state = runtime.snapshot().unwrap();
    for id in ["steer", "follow"] {
        assert_eq!(
            final_state
                .messages
                .iter()
                .filter(|m| m.role == Role::User && m.id.0 == id)
                .count(),
            1
        );
    }
    assert_eq!(
        final_state
            .events
            .iter()
            .filter(|e| matches!(e.kind, EventKind::ToolIntent { .. }))
            .count(),
        world.writes.len()
    );
    assert_eq!(world.writes.len(), 1);
}
