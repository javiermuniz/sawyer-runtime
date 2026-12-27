//! Branch-conflict recovery composes existing cancel/reconciliation with one
//! atomic dismissal. No runner, model transport or live tool is used here.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use proptest::prelude::*;
use sawyer_runtime::{checkpoint::*, protocol::*, store::*};
use serde_json::json;
use std::sync::{Arc, Mutex};

fn message(text: &str) -> Message {
    Message {
        id: Id(text.into()),
        role: Role::User,
        content: vec![Content::Text(text.into())],
        metadata: Default::default(),
    }
}
fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "original author".into(),
        kind,
    }
}
fn request() -> AdmittedDismissal {
    AdmittedDismissal {
        id: Id("resolution".into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "recovery operator".into(),
        control: Id("pending".into()),
        reason: "explicitly discarded at branch recovery".into(),
    }
}
fn initial() -> Checkpoint {
    Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![message("start")],
        Limits::default(),
    )
}
fn pending() -> AdmittedControl {
    control(
        "pending",
        ControlKind::FollowUp(message("do this later").into()),
    )
}
fn cancel(runtime: &Runtime) {
    runtime
        .admit(control("cancel", ControlKind::Cancel))
        .unwrap();
    let owner = runtime.claim().unwrap();
    assert_eq!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    drop(owner);
}
fn settled() -> Runtime {
    let runtime = Runtime::open(initial(), Box::new(MemoryStore)).unwrap();
    runtime.admit(pending()).unwrap();
    cancel(&runtime);
    runtime
}

#[test]
fn dismissal_retains_original_instruction_and_records_operator_without_applying() {
    let runtime = settled();
    let before = runtime.snapshot().unwrap();
    let mut expected = before.clone();
    expected.controls[0].closed = true;
    let record = runtime.dismiss_control(request()).unwrap();
    expected.next_event += 1;
    expected.events.push(Event {
        sequence: expected.next_event,
        run: expected.run,
        epoch: expected.epoch,
        kind: EventKind::ControlDismissed(record.clone()),
    });
    assert_eq!(runtime.snapshot().unwrap(), expected);
    assert_eq!(record.principal, "recovery operator");
    assert_eq!(record.receipt.durability, Durability::Volatile);
    assert!(record.receipt.closed);
    assert!(!record.receipt.applied);
    assert_eq!(runtime.admit(pending()).unwrap(), record.receipt);
    assert_eq!(runtime.dismiss_control(request()).unwrap(), record);
    assert_eq!(runtime.snapshot().unwrap(), expected);
    let mut owner = runtime.claim().unwrap();
    assert!(!owner.start_successor().unwrap());
    assert_eq!(runtime.dismiss_control(request()).unwrap(), record); // readonly duplicate
    drop(owner);
    let bytes = serde_json::to_vec(&runtime.snapshot().unwrap()).unwrap();
    let reopened = Runtime::open(
        serde_json::from_slice(&bytes).unwrap(),
        Box::new(MemoryStore),
    )
    .unwrap();
    assert_eq!(reopened.dismiss_control(request()).unwrap(), record);
    assert!(!reopened.snapshot().unwrap().has_runnable_continuation());
}

#[test]
fn dismissal_rejects_applied_closed_unknown_and_conflicting_requests() {
    let runtime = settled();
    for id in ["cancel", "absent"] {
        let before = runtime.snapshot().unwrap();
        let mut bad = request();
        bad.control = Id(id.into());
        assert!(runtime.dismiss_control(bad).is_err());
        assert_eq!(runtime.snapshot().unwrap(), before);
    }
    runtime.dismiss_control(request()).unwrap();
    for field in 0..4 {
        let before = runtime.snapshot().unwrap();
        let mut bad = request();
        match field {
            0 => bad.principal = "another operator".into(),
            1 => bad.reason = "another reason".into(),
            2 => bad.control = Id("cancel".into()),
            _ => bad.id = Id("another resolution".into()),
        }
        assert!(matches!(runtime.dismiss_control(bad), Err(Error::Conflict)));
        assert_eq!(runtime.snapshot().unwrap(), before);
    }
    let runtime = Runtime::open(initial(), Box::new(MemoryStore)).unwrap();
    runtime
        .admit(control(
            "pending",
            ControlKind::Steer(message("already read").into()),
        ))
        .unwrap();
    let owner = runtime.claim().unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    drop(owner); // recover the interrupted request, but application remains durable
    cancel(&runtime);
    assert!(matches!(
        runtime.dismiss_control(request()),
        Err(Error::Conflict)
    ));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_dismissal_authority_and_settlement_are_independent_guards(
        foreign_lane in any::<bool>(), foreign_scope in any::<bool>(),
        empty_principal in any::<bool>(), empty_reason in any::<bool>(),
        empty_id in any::<bool>(), active in any::<bool>(), open in any::<bool>()
    ) {
        let runtime = settled();
        let owner = active.then(|| runtime.claim().unwrap());
        if open { runtime.transaction(|state| {state.phase = Phase::Ready; Ok(())}).unwrap(); }
        let before = runtime.snapshot().unwrap();
        let mut input = request();
        if foreign_lane { input.lane = Id("other".into()); }
        if foreign_scope { input.scope = "other".into(); }
        if empty_principal { input.principal = " \t".into(); }
        if empty_reason { input.reason = " \n".into(); }
        if empty_id { input.id = Id(String::new()); }
        let result = runtime.dismiss_control(input);
        let allowed = !(foreign_lane || foreign_scope || empty_principal || empty_reason || empty_id || active || open);
        prop_assert_eq!(result.is_ok(), allowed);
        if !allowed { prop_assert_eq!(runtime.snapshot().unwrap(), before); }
        drop(owner);
    }
}

#[derive(Default)]
struct Disk {
    bytes: Vec<u8>,
    fault: u8,
}
struct FaultStore(Arc<Mutex<Disk>>);
impl Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, state: &Checkpoint) -> Result<(), Error> {
        let mut disk = self.0.lock().unwrap();
        let fault = std::mem::take(&mut disk.fault);
        if fault != 1 {
            disk.bytes = serde_json::to_vec(state).unwrap();
        }
        if fault == 0 {
            Ok(())
        } else {
            Err(Error::Storage("injected unknown commit".into()))
        }
    }
}
#[test]
fn dismissal_restart_after_ack_and_before_or_after_unknown_commit() {
    for fault in 0..=2 {
        let disk = Arc::new(Mutex::new(Disk::default()));
        let runtime = Runtime::open(initial(), Box::new(FaultStore(disk.clone()))).unwrap();
        runtime.admit(pending()).unwrap();
        cancel(&runtime);
        disk.lock().unwrap().fault = fault;
        let reply = runtime.dismiss_control(request());
        assert_eq!(reply.is_ok(), fault == 0);
        if fault != 0 {
            assert!(runtime.snapshot().is_err());
            assert!(runtime.claim().is_err());
            assert!(runtime.dismiss_control(request()).is_err());
        }
        drop(runtime);
        let state: Checkpoint = serde_json::from_slice(&disk.lock().unwrap().bytes).unwrap();
        assert_eq!(state.controls[0].closed, fault != 1);
        let runtime = Runtime::open(state, Box::new(FaultStore(disk.clone()))).unwrap();
        let recovered = runtime.dismiss_control(request()).unwrap();
        if let Ok(reply) = reply {
            assert_eq!(reply, recovered);
        }
        assert_eq!(recovered.receipt.durability, Durability::RestartSafe);
        assert_eq!(
            runtime
                .snapshot()
                .unwrap()
                .events
                .iter()
                .filter(|e| matches!(e.kind, EventKind::ControlDismissed(_)))
                .count(),
            1
        );
        drop(runtime);
        let state = serde_json::from_slice(&disk.lock().unwrap().bytes).unwrap();
        let runtime = Runtime::open(state, Box::new(FaultStore(disk))).unwrap();
        assert_eq!(runtime.dismiss_control(request()).unwrap(), recovered);
    }
}

#[test]
fn tools_phase_cancel_requires_no_model_or_tool_dispatch_and_uncertainty_blocks_dismissal() {
    for running in [false, true] {
        let runtime = Runtime::open(initial(), Box::new(MemoryStore)).unwrap();
        let owner = runtime.claim().unwrap();
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("model");
        };
        runtime
            .transaction(|state| {
                state.model_result(
                    &operation,
                    ModelResult {
                        message: Message {
                            id: Id("answer".into()),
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
            })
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
            panic!("authorize");
        };
        let dispatch = if running {
            runtime
                .transaction(|state| {
                    state.authorize(Grant {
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
                    })
                })
                .unwrap();
            let Effect::Execute(dispatch) = owner.advance().unwrap() else {
                panic!("dispatch");
            };
            Some(dispatch)
        } else {
            runtime
                .transaction(|state| state.wait_approval(&operation, &policy_revision))
                .unwrap();
            None
        };
        runtime.admit(pending()).unwrap();
        drop(owner); // recovered old lane: waiting approval -> Pending; Running -> Uncertain
        let before = runtime.snapshot().unwrap();
        cancel(&runtime);
        let after = runtime.snapshot().unwrap();
        assert_eq!(after.rounds, before.rounds);
        assert_eq!(after.dispatched, before.dispatched);
        assert!(after.events[before.events.len()..]
            .iter()
            .all(|e| !matches!(
                e.kind,
                EventKind::ModelIntent { .. }
                    | EventKind::ToolIntent { .. }
                    | EventKind::AuthorizationIntent { .. }
            )));
        if let Some(dispatch) = dispatch {
            assert!(runtime.dismiss_control(request()).is_err());
            runtime
                .transaction(|state| {
                    state.reconcile(
                        &dispatch,
                        ToolOutcome::Completed {
                            value: json!("status API confirms completed"),
                            error: false,
                            terminate: false,
                        },
                    )
                })
                .unwrap();
        }
        runtime.dismiss_control(request()).unwrap();
        assert!(!runtime.snapshot().unwrap().has_runnable_continuation());
    }
}

#[test]
fn corrupt_dismissal_receipt_is_rejected_on_reopen() {
    let runtime = settled();
    runtime.dismiss_control(request()).unwrap();
    let state = runtime.snapshot().unwrap();
    for corruption in 0..4 {
        let mut bad = state.clone();
        let EventKind::ControlDismissed(record) = &mut bad.events.last_mut().unwrap().kind else {
            panic!();
        };
        match corruption {
            0 => record.receipt.applied = true,
            1 => record.receipt.sequence += 1,
            2 => record.scope = "another scope".into(),
            _ => bad.controls[0].closed = false,
        }
        assert!(Runtime::open(bad, Box::new(MemoryStore)).is_err());
    }
}
