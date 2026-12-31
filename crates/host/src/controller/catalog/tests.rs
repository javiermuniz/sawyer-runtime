use super::*;
use proptest::prelude::*;
use sawyer_runtime::{checkpoint::Effect, protocol::*};
use sawyer_runtime_interfaces::{
    AbortSignal, ToolCheck, ToolError, ToolEventStream, ToolInvocation,
};
use serde_json::{json, Value};
use std::sync::atomic::{AtomicUsize, Ordering};

struct StaticTool {
    name: String,
    definitions: Arc<AtomicUsize>,
}
impl Tool for StaticTool {
    fn definition(&self) -> ToolDefinition {
        self.definitions.fetch_add(1, Ordering::SeqCst);
        ToolDefinition {
            name: self.name.clone(),
            label: self.name.clone(),
            description: "fixture".into(),
            parameters: json!({"type":"object"}),
        }
    }
    fn check(&self, _: &Value) -> Result<ToolCheck, ToolError> {
        panic!("batch mode must not inspect arguments")
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("catalog must not execute effects")
    }
}
fn tool(name: &str, counter: &Arc<AtomicUsize>) -> Arc<dyn Tool> {
    Arc::new(StaticTool {
        name: name.into(),
        definitions: counter.clone(),
    })
}
fn catalog() -> ToolCatalog {
    let counter = Arc::new(AtomicUsize::new(0));
    ToolCatalog::new([
        (tool("parallel", &counter), ToolExecutionMode::Parallel),
        (tool("restricting", &counter), ToolExecutionMode::Sequential),
    ])
    .unwrap()
}

#[test]
fn immutable_definitions_keep_order_exact_names_and_one_capture() {
    let counter = Arc::new(AtomicUsize::new(0));
    let z = tool("team.list", &counter);
    let cat = ToolCatalog::new([
        (z.clone(), ToolExecutionMode::Parallel),
        (tool("Team.List", &counter), ToolExecutionMode::Sequential),
        (tool("a", &counter), ToolExecutionMode::Parallel),
    ])
    .unwrap();
    assert_eq!(counter.load(Ordering::SeqCst), 3);
    assert_eq!(
        cat.entries()
            .iter()
            .map(|e| e.definition.name.as_str())
            .collect::<Vec<_>>(),
        ["team.list", "Team.List", "a"]
    );
    for _ in 0..10 {
        assert!(Arc::ptr_eq(&cat.get("team.list").unwrap().tool, &z));
        assert_eq!(
            cat.get("Team.List").unwrap().mode,
            ToolExecutionMode::Sequential
        );
        assert!(cat.get("team_list").is_none());
    }
    assert_eq!(counter.load(Ordering::SeqCst), 3);
    let Err(error) = ToolCatalog::new([
        (tool("same", &counter), ToolExecutionMode::Parallel),
        (tool("same", &counter), ToolExecutionMode::Sequential),
    ]) else {
        panic!("duplicate catalog accepted")
    };
    assert_eq!(error, CatalogError::DuplicateName("same".into()));
}

#[test]
fn model_tools_are_reused_only_for_the_same_catalog() {
    let mut cat = catalog();
    cat.with_model_context(None, vec![], |outer| {
        let tools = outer.tools.as_ref().unwrap();
        assert_eq!(
            tools[0].parameters["required"],
            json!(["_call_description"])
        );
        assert_eq!(
            cat.entries()[0].definition.parameters,
            json!({"type":"object"})
        );
        cat.with_model_context(None, vec![], |inner| assert_eq!(inner.tools, outer.tools));
    });
    let (_, calls) = crate::test_allocations::count(|| {
        for _ in 0..16 {
            cat.with_model_context(None, vec![], |ctx| {
                assert_eq!(ctx.tools.as_ref().unwrap().len(), 2)
            });
        }
    });
    assert_eq!(calls, 0);
    let original = cat.clone();
    cat.insert(ToolRegistration::from((
        tool("extra", &Arc::default()),
        ToolExecutionMode::Parallel,
    )))
    .unwrap();
    cat.with_model_context(None, vec![], |ctx| {
        assert_eq!(ctx.tools.as_ref().unwrap()[2].name, "extra")
    });
    original.with_model_context(None, vec![], |ctx| {
        assert_eq!(ctx.tools.as_ref().unwrap().len(), 2)
    });
    ToolCatalog::new([])
        .unwrap()
        .with_model_context(None, vec![], |ctx| assert!(ctx.tools.is_none()));
}

/// Run the real kernel scheduler with held executions. Only completions unblock
/// a sequential successor; a parallel baseline must actually overlap, so this
/// does not pass with a fixture that always serializes its work.
fn dispatch_case(
    n: usize,
    restrict: Option<usize>,
    suppressed: u8,
    caller: ToolExecutionMode,
    unknown: bool,
) {
    let catalog = catalog();
    let mut cp = Checkpoint::new(
        Id("catalog".into()),
        "scope".into(),
        vec![],
        Limits {
            parallel: n,
            ..Default::default()
        },
    );
    let owner = cp.claim_owner().unwrap();
    let Effect::Model { operation, .. } = cp.request_model(&owner).unwrap() else {
        panic!("model")
    };
    cp.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id("assistant".into()),
                role: Role::Assistant,
                content: (0..n)
                    .map(|i| {
                        Content::ToolCall(Call {
                            id: Id(format!("call-{i}")),
                            name: if restrict == Some(i) {
                                "restricting"
                            } else if unknown {
                                "unknown"
                            } else {
                                "parallel"
                            }
                            .into(),
                            arguments: if restrict == Some(i) && suppressed == 1 {
                                Arguments::Invalid {
                                    raw: "malformed".into(),
                                    reason: "fixture".into(),
                                }
                            } else {
                                Arguments::Complete(json!({"position":i}))
                            },
                            metadata: Default::default(),
                        })
                    })
                    .collect(),
                metadata: Default::default(),
            },
            usage: Value::Null,
            truncated: false,
        },
    )
    .unwrap();
    let expected_parallel = restrict.is_none() && caller == ToolExecutionMode::Parallel;
    let mut in_flight = Vec::new();
    let mut peak = 0;
    let mut dispatched = Vec::new();
    let mut grants = 0;
    loop {
        match cp.advance(&owner).unwrap() {
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => {
                let mode = catalog.round_mode(&cp, round, caller);
                assert_eq!(mode == ToolExecutionMode::Parallel, expected_parallel);
                if suppressed == 2 && restrict.is_some_and(|i| call.id.0 == format!("call-{i}")) {
                    assert!(cp
                        .deny(&operation, &policy_revision, "fixture policy denial".into())
                        .unwrap());
                } else {
                    grants += 1;
                    assert!(cp
                        .authorize(Grant {
                            authorization: operation,
                            policy_revision,
                            run,
                            round,
                            epoch,
                            scope,
                            call,
                            effect: EffectClass::NonIdempotent,
                            parallel: mode == ToolExecutionMode::Parallel,
                            host: Value::Null,
                        })
                        .unwrap());
                }
            }
            Effect::Execute(dispatch) => {
                dispatched.push(dispatch.grant.call.id.0.clone());
                in_flight.push(dispatch);
                peak = peak.max(in_flight.len());
                if !expected_parallel {
                    assert_eq!(in_flight.len(), 1);
                }
            }
            Effect::Wait => {
                assert!(
                    !in_flight.is_empty(),
                    "scheduler stalled without a running tool"
                );
                let dispatch = in_flight.remove(0);
                assert!(cp
                    .tool_result(
                        &dispatch,
                        ToolOutcome::Completed {
                            value: json!("done"),
                            error: false,
                            terminate: false,
                        }
                    )
                    .unwrap());
            }
            Effect::Model { .. } => {
                assert!(in_flight.is_empty());
                break;
            }
            other => panic!("unexpected effect {other:?}"),
        }
        cp.validate().unwrap();
    }
    let expected: Vec<_> = (0..n)
        .filter(|&i| restrict != Some(i) || suppressed == 0)
        .map(|i| format!("call-{i}"))
        .collect();
    assert_eq!(dispatched, expected);
    assert_eq!(grants, expected.len());
    assert_eq!(peak, if expected_parallel { n } else { 1 });
    // The prior round still has its restriction; an empty next round does not.
    assert_eq!(
        catalog.round_mode(&cp, 1, caller) == ToolExecutionMode::Parallel,
        expected_parallel
    );
    assert_eq!(catalog.round_mode(&cp, 2, caller), caller);
}

#[test]
fn suppressed_final_call_still_serializes_earlier_executions() {
    for kind in [1, 2] {
        dispatch_case(3, Some(2), kind, ToolExecutionMode::Parallel, false);
    }
}

#[test]
fn released_history_rebinds_positions_without_losing_current_batch_restriction() {
    use crate::controller::{
        drain::{next_tool, ToolPlan},
        presentation::PresentationState,
    };
    use sawyer_runtime::store::{Runtime, Store};
    struct Memory;
    impl Store for Memory {
        fn durability(&self) -> Durability {
            Durability::Volatile
        }
        fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
            cp.validate()
        }
    }
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("rebind".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(Memory),
    )
    .unwrap();
    let owner = runtime.claim().unwrap();
    for names in [vec!["parallel"], vec!["parallel", "restricting"]] {
        let Effect::Model {
            operation, round, ..
        } = owner.advance().unwrap()
        else {
            panic!("model")
        };
        runtime
            .transaction(|cp| {
                cp.model_result(
                    &operation,
                    ModelResult {
                        message: Message {
                            id: Id(format!("answer:{round}")),
                            role: Role::Assistant,
                            content: names
                                .iter()
                                .enumerate()
                                .map(|(i, name)| {
                                    Content::ToolCall(Call {
                                        // Reused across rounds: positions must not be keyed by id.
                                        id: Id(format!("call:{i}")),
                                        name: (*name).into(),
                                        arguments: Arguments::Complete(json!({})),
                                        metadata: Default::default(),
                                    })
                                })
                                .collect(),
                            metadata: Default::default(),
                        },
                        truncated: false,
                        usage: Value::Null,
                    },
                )
            })
            .unwrap();
        if round == 1 {
            let Effect::Authorize {
                operation,
                policy_revision,
                ..
            } = owner.advance().unwrap()
            else {
                panic!("authorize")
            };
            runtime
                .transaction(|cp| {
                    assert!(cp.deny(&operation, &policy_revision, "fixture".into())?);
                    assert!(cp.pair_tools(owner.token())?);
                    Ok(())
                })
                .unwrap();
        }
    }
    let catalog = catalog();
    let old = runtime.snapshot_shared().unwrap();
    let old_value = serde_json::to_value(&*old).unwrap();
    let mut old_observer = PresentationState::bind(&old);
    let old_token = owner.token().clone();
    drop(owner);
    let owner = runtime.claim().unwrap();
    let new = runtime.snapshot_shared().unwrap();
    assert_eq!(old.tools.len(), 3);
    assert_eq!(new.tools.len(), 2);
    assert_eq!(new.messages, old.messages);
    assert_eq!(serde_json::to_value(&*old).unwrap(), old_value);
    let mut new_observer = PresentationState::bind(&new);
    for (snapshot, observer, expected_index, token) in [
        (&*old, &mut old_observer, 1, &old_token),
        (&*new, &mut new_observer, 0, owner.token()),
    ] {
        assert_eq!(
            catalog.round_mode(snapshot, 2, ToolExecutionMode::Parallel),
            ToolExecutionMode::Sequential
        );
        assert!(
            next_tool(observer, snapshot, &catalog, ToolExecutionMode::Parallel)
                .unwrap()
                .is_none()
        );
        let mut cp = snapshot.clone();
        let Some(Effect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        }) = cp.authorize_call(token, expected_index).unwrap()
        else {
            panic!("authorize")
        };
        cp.authorize(Grant {
            authorization: operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
            effect: EffectClass::NonIdempotent,
            parallel: false,
            host: Value::Null,
        })
        .unwrap();
        cp.reserve_call(token, expected_index).unwrap().unwrap();
        let snapshot = &cp;
        let Some(ToolPlan::Start(position)) =
            next_tool(observer, snapshot, &catalog, ToolExecutionMode::Parallel).unwrap()
        else {
            panic!("current call start")
        };
        assert_eq!((position.round, position.index), (2, expected_index));
        // The last restricting call still prevents starting its successor early.
        assert!(
            next_tool(observer, snapshot, &catalog, ToolExecutionMode::Parallel)
                .unwrap()
                .is_none()
        );
    }
    assert!(old_observer.current_round(&new).is_err());
    drop(owner);
}

proptest! {
    #[test]
    fn prop_restricting_call_at_every_position_controls_real_dispatch(n in 2usize..9, unknown in any::<bool>()) {
        for i in 0..n {
            for suppressed in 0..3 {
                dispatch_case(n, Some(i), suppressed, ToolExecutionMode::Parallel, unknown);
            }
        }
        dispatch_case(n, None, 0, ToolExecutionMode::Parallel, unknown);
        dispatch_case(n, None, 0, ToolExecutionMode::Sequential, unknown);
    }
}
