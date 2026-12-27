#![allow(clippy::unwrap_used, clippy::expect_used)]
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect, Phase},
    context::ContextAnswer,
    policy::ExecutionPolicy,
    protocol::*,
    store::{MemoryStore, Runtime},
};

fn initial(context: bool) -> Checkpoint {
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let mut policy = ExecutionPolicy::default();
    policy.successor.fresh_budget = true;
    cp.configure_execution_policy(policy).unwrap();
    if context {
        cp.configure_context(vec![], 1).unwrap();
    }
    cp
}
fn input(cp: &Checkpoint) -> AdmittedControl {
    AdmittedControl {
        id: Id(format!("next-{}", cp.run)),
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "user".into(),
        kind: ControlKind::Steer(
            Message {
                id: Id(format!("message-{}", cp.run)),
                role: Role::User,
                content: vec![Content::Text("next".into())],
                metadata: Default::default(),
            }
            .into(),
        ),
    }
}
fn answer(operation: &OperationId) -> ModelResult {
    ModelResult {
        message: Message {
            id: Id(format!("answer-{}-{}", operation.run, operation.sequence)),
            role: Role::Assistant,
            content: vec![Content::Text("done".into())],
            metadata: Default::default(),
        },
        truncated: false,
        usage: serde_json::Value::Null,
    }
}
fn close(runtime: &Runtime, owner: &sawyer_runtime::store::Owner) {
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    runtime
        .transaction(|cp| cp.model_result(&operation, answer(&operation)))
        .unwrap();
    assert!(matches!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Completed)
    ));
}

#[test]
fn new_configuration_cannot_change_an_open_run_but_is_atomic_with_its_successor() {
    let runtime = Runtime::open(initial(false), Box::new(MemoryStore)).unwrap();
    let mut owner = runtime.claim().unwrap();
    let old = runtime.snapshot().unwrap().limits;
    let lower = Limits {
        rounds: 1,
        tools: 1,
        parallel: 1,
        model_retries: 0,
        nested: 1,
    };
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    let before = runtime.snapshot().unwrap();
    assert!(runtime
        .transaction(|cp| cp.configure_run_limits(owner.token(), lower.clone()))
        .is_err());
    assert_eq!(runtime.snapshot().unwrap(), before);
    runtime
        .transaction(|cp| cp.model_result(&operation, answer(&operation)))
        .unwrap();
    assert_eq!(runtime.snapshot().unwrap().limits, old);
    assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
    runtime.admit(input(&runtime.snapshot().unwrap())).unwrap();
    let before = runtime.snapshot().unwrap();
    let token = owner.token().clone();
    assert!(owner
        .start_successor_with_limits(Limits {
            parallel: 0,
            ..lower.clone()
        })
        .is_err());
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(owner.token(), &token);
    assert!(owner.start_successor_with_limits(lower.clone()).unwrap());
    let successor = runtime.snapshot().unwrap();
    assert_eq!(successor.run, 2);
    assert_eq!(successor.limits, lower);
    assert_eq!(successor.rounds, 0);
    assert_eq!(successor.dispatched, 0);
    assert!(matches!(
        owner.advance().unwrap(),
        Effect::Model { round: 1, .. }
    ));
}

#[test]
fn no_pending_input_cannot_reconfigure_a_closed_run() {
    let runtime = Runtime::open(initial(false), Box::new(MemoryStore)).unwrap();
    let mut owner = runtime.claim().unwrap();
    close(&runtime, &owner);
    let before = runtime.snapshot().unwrap();
    assert!(!owner
        .start_successor_with_limits(Limits {
            rounds: 0,
            ..Limits::default()
        })
        .unwrap());
    assert_eq!(runtime.snapshot().unwrap(), before);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_only_fresh_reachable_run_states_can_change_limits(
        context in any::<bool>(), early_cancel in any::<bool>(),
        crashes in prop::collection::vec(any::<bool>(),1..20),
        rounds in 0u64..8,tools in 0u64..8,parallel in 0usize..4,retries in 0u32..8,
    ) {
        let mut cp=initial(context); let mut owner=cp.claim_owner().unwrap();
        let desired=Limits{rounds,tools,parallel,model_retries:retries,nested:rounds};
        // Independent oracle: once an effect was issued, the run cannot be
        // configured again. Reopening it does not erase that observed fact.
        let mut issued=false;
        if early_cancel {
            cp.admit(AdmittedControl{id:Id("stop".into()),lane:cp.lane.clone(),scope:cp.scope.clone(),principal:"user".into(),kind:ControlKind::Cancel},Durability::RestartSafe).unwrap();
            prop_assert!(matches!(cp.advance(&owner).unwrap(),Effect::Finished(Terminal::Cancelled)));
        }
        for crash in crashes {
            if crash {
                let stale=owner.clone();
                cp.recover().unwrap(); owner=cp.claim_owner().unwrap();
                let before=cp.clone();
                prop_assert!(cp.configure_run_limits(&stale,desired.clone()).is_err());
                prop_assert_eq!(&cp,&before);
            }
            let mut probe=cp.clone(); let before=probe.clone();
            let changed=probe.configure_run_limits(&owner,desired.clone());
            let expected=!issued && parallel>0 && !matches!(cp.phase,Phase::Terminal(_));
            prop_assert_eq!(changed.is_ok(),expected);
            if expected {prop_assert_eq!(probe.limits,desired.clone());}
            else {prop_assert_eq!(probe,before);}
            match cp.advance(&owner).unwrap() {
                Effect::PrepareContext(request)=>{issued=true;cp.context_result(&request,ContextAnswer::Unchanged).unwrap();},
                Effect::Model{operation,..}=>{issued=true;cp.model_result(&operation,answer(&operation)).unwrap();},
                Effect::Finished(_)=>{
                    cp.admit(input(&cp),Durability::RestartSafe).unwrap();
                    prop_assert!(cp.start_successor(&mut owner).unwrap()); issued=false;
                },
                other=>panic!("unexpected effect {other:?}"),
            }
        }
    }
}

#[test]
fn crashed_model_or_context_intent_does_not_make_the_run_fresh() {
    for context in [false, true] {
        let mut cp = initial(context);
        let owner = cp.claim_owner().unwrap();
        assert!(matches!(
            cp.advance(&owner).unwrap(),
            Effect::Model { .. } | Effect::PrepareContext(_)
        ));
        cp = serde_json::from_slice(&serde_json::to_vec(&cp).unwrap()).unwrap();
        cp.recover().unwrap();
        let owner = cp.claim_owner().unwrap();
        assert_eq!(cp.rounds, 0);
        let before = cp.clone();
        assert!(cp
            .configure_run_limits(
                &owner,
                Limits {
                    rounds: 1000,
                    ..Limits::default()
                }
            )
            .is_err());
        assert_eq!(cp, before);
    }
}

#[test]
fn only_a_fresh_child_receipt_funds_one_successor_budget() {
    for successor_rounds in [0, 1] {
        let mut cp = initial(false);
        let mut policy = cp.execution_policy().clone();
        policy.observation_continuation = false;
        cp.configure_execution_policy(policy).unwrap();
        cp.limits.rounds = 1;
        let runtime = Runtime::open(cp.clone(), Box::new(MemoryStore)).unwrap();
        let other = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        let children = runtime.child_continuations();
        assert!(matches!(
            other.claim().unwrap().use_child_continuations(&children),
            Err(Error::StaleOwner)
        ));
        let mut owner = runtime.claim().unwrap();
        owner.use_child_continuations(&children).unwrap();
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("first model")
        };
        children
            .deliver(|state| {
                Ok(Some(AdmittedControl {
                    id: Id("child-receipt".into()),
                    lane: state.lane.clone(),
                    scope: state.scope.clone(),
                    principal: "manager".into(),
                    kind: ControlKind::Observation(
                        sawyer_runtime::input::external(
                            Id("child-report".into()),
                            "subagent".into(),
                            "done".into(),
                        )
                        .into(),
                    ),
                }))
            })
            .unwrap();
        runtime
            .transaction(|cp| cp.model_result(&operation, answer(&operation)))
            .unwrap();
        assert!(matches!(
            owner.advance().unwrap(),
            Effect::Finished(Terminal::Budget)
        ));
        assert_eq!(
            runtime.snapshot().unwrap().successor_blocker(),
            Some(SuccessorBlock::Budget)
        );
        assert_eq!(children.successor_blocker().unwrap(), None);
        assert!(owner
            .start_successor_with_limits(Limits {
                rounds: successor_rounds,
                ..Limits::default()
            })
            .unwrap());
        if successor_rounds == 0 {
            assert!(matches!(
                owner.advance().unwrap(),
                Effect::Finished(Terminal::Budget)
            ));
            assert!(!runtime.snapshot().unwrap().controls[0].applied);
            assert_eq!(
                children.successor_blocker().unwrap(),
                Some(SuccessorBlock::Budget)
            );
        } else {
            close(&runtime, &owner);
            assert!(runtime.snapshot().unwrap().controls[0].applied);
            assert_eq!(
                children.successor_blocker().unwrap(),
                Some(SuccessorBlock::NoPendingMessage)
            );
        }
        assert!(!owner.start_successor().unwrap());
    }
}
