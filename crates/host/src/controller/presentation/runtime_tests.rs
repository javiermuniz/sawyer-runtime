//! Real transactional runner boundary, separate from the finite fact model.
use super::*;
use sawyer_runtime::{
    checkpoint::Effect,
    protocol::*,
    store::{Runtime, Store},
};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

struct CountCommits(Arc<AtomicUsize>);
impl Store for CountCommits {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        cp.validate()?;
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }
}
fn answer(run: u64, round: u64, n: usize) -> ModelResult {
    ModelResult {
        message: Message {
            id: Id(format!("{run}:{round}:assistant")),
            role: Role::Assistant,
            content: (0..n)
                .map(|i| {
                    Content::ToolCall(Call {
                        id: Id(format!("call-{i}")),
                        name: "tool".into(),
                        arguments: Arguments::Complete(json!({})),
                        metadata: Default::default(),
                    })
                })
                .collect(),
            metadata: Default::default(),
        },
        usage: Value::Null,
        truncated: false,
    }
}

#[test]
fn combined_completion_reserves_model_and_preserves_old_final_order() {
    let commits = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("combined".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 3,
                ..Default::default()
            },
        ),
        Box::new(CountCommits(commits.clone())),
    )
    .unwrap();
    let owner = runtime.claim().unwrap();
    let mut p = PresentationState::bind(&runtime.snapshot_shared().unwrap());
    let mut effect = owner.advance().unwrap();
    let mut dispatches = Vec::new();
    for _ in 0..12 {
        effect = match effect {
            Effect::Model {
                operation,
                run,
                round,
                ..
            } => owner
                .complete_and_advance(|cp| {
                    cp.model_result(&operation, answer(run, round, 3))?;
                    Ok(None)
                })
                .unwrap(),
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => owner
                .complete_and_advance(|cp| {
                    assert!(cp.authorize(Grant {
                        authorization: operation,
                        policy_revision,
                        run,
                        round,
                        epoch,
                        scope,
                        call,
                        effect: EffectClass::NonIdempotent,
                        parallel: true,
                        host: Value::Null
                    })?);
                    Ok(None)
                })
                .unwrap(),
            Effect::Execute(dispatch) => {
                dispatches.push(dispatch);
                if dispatches.len() == 3 {
                    break;
                }
                owner.advance().unwrap()
            }
            other => panic!("unexpected reservation: {other:?}"),
        };
    }
    assert_eq!(dispatches.len(), 3);
    let cp = runtime.snapshot_shared().unwrap();
    for i in 0..3 {
        assert_eq!(
            p.next_start(&cp, ToolExecutionMode::Parallel)
                .unwrap()
                .unwrap()
                .index,
            i
        );
    }
    for (i, dispatch) in dispatches.iter().enumerate() {
        let before = commits.load(Ordering::SeqCst);
        let next = owner
            .complete_and_advance(|cp| {
                assert!(cp.tool_result(
                    dispatch,
                    ToolOutcome::Completed {
                        value: json!({"call":i}),
                        error: false,
                        terminate: false
                    }
                )?);
                Ok(None)
            })
            .unwrap();
        assert_eq!(commits.load(Ordering::SeqCst), before + 1);
        if i < 2 {
            assert!(matches!(next, Effect::Wait));
        } else {
            assert!(matches!(next, Effect::Model { round: 2, .. }));
        }
    }
    let cp = runtime.snapshot_shared().unwrap();
    assert_eq!(cp.rounds, 2);
    assert!(matches!(cp.phase, Phase::Model { round: 2, .. }));
    assert!(cp.tools.iter().all(|t| t.paired));
    assert_eq!(p.current_round(&cp).unwrap(), 1);
    for i in 0..3 {
        assert_eq!(
            p.next_final(&cp, ToolExecutionMode::Parallel)
                .unwrap()
                .unwrap(),
            ToolPosition {
                run: 1,
                round: 1,
                index: i
            }
        );
    }
    assert!(p
        .next_final(&cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    assert_eq!(p.current_round(&cp).unwrap(), 2);
    let Phase::Model { operation, .. } = &cp.phase else {
        panic!("model");
    };
    let operation = operation.clone();
    owner
        .complete_and_advance(|cp| {
            cp.model_result(&operation, answer(1, 2, 1))?;
            Ok(None)
        })
        .unwrap();
    let cp = runtime.snapshot_shared().unwrap();
    assert_eq!(p.current_round(&cp).unwrap(), 2);
    assert!(cp.tools[3].execution.is_none());
    assert!(p
        .next_start(&cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    assert!(p
        .next_final(&cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
}
