use super::*;
use futures::{executor::block_on, FutureExt};
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    protocol::*,
};
use sawyer_runtime_interfaces::ToolEffect;
use serde_json::json;
use std::sync::Mutex;

type Observed = (OperationId, String, u64, u64, u64, String, Call, ToolCheck);

struct Policy {
    decision: Mutex<Option<Decision>>,
    observed: Mutex<Option<Observed>>,
}
impl Authorizer for Policy {
    fn decide<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Decision> {
        let i = request.identity;
        *self.observed.lock().unwrap() = Some((
            i.operation.clone(),
            i.policy_revision.clone(),
            i.run,
            i.round,
            i.epoch,
            i.scope.clone(),
            i.call.clone(),
            request.check,
        ));
        futures::future::ready(self.decision.lock().unwrap().take().unwrap()).boxed()
    }
}
fn identity() -> (Checkpoint, Identity) {
    identity_arguments(Arguments::Complete(json!({"unchanged":"42"})))
}
fn identity_arguments(arguments: Arguments) -> (Checkpoint, Identity) {
    let mut cp = Checkpoint::new(
        Id("policy-lane".into()),
        "scope".into(),
        vec![],
        Limits::default(),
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
                content: vec![Content::ToolCall(Call {
                    id: Id("original-id".into()),
                    name: "original.name".into(),
                    arguments,
                    metadata: Default::default(),
                })],
                metadata: Default::default(),
            },
            usage: Value::Null,
            truncated: false,
        },
    )
    .unwrap();
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = cp.advance(&owner).unwrap()
    else {
        panic!("authorize")
    };
    (
        cp,
        Identity {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
            parent: None,
        },
    )
}
#[test]
fn trusted_policy_sees_original_fields_and_bound_grant_passes_real_kernel() {
    for caller_parallel in [false, true] {
        for policy_parallel in [false, true] {
            let (mut cp, identity) = identity();
            let expected = Grant {
                authorization: identity.operation.clone(),
                policy_revision: identity.policy_revision.clone(),
                run: identity.run,
                round: identity.round,
                epoch: identity.epoch,
                scope: identity.scope.clone(),
                call: identity.call.clone(),
                effect: EffectClass::NonIdempotent,
                parallel: caller_parallel && policy_parallel,
                host: json!({"authorization":"opaque"}),
            };
            let policy = Arc::new(Policy {
                decision: Mutex::new(Some(Decision::Allow {
                    effect: EffectClass::NonIdempotent,
                    parallel: policy_parallel,
                    host: expected.host.clone(),
                })),
                observed: Mutex::new(None),
            });
            let check = ToolCheck {
                effect: ToolEffect::ReadOnly,
            };
            let future = authorize(
                identity,
                check,
                if caller_parallel {
                    ToolExecutionMode::Parallel
                } else {
                    ToolExecutionMode::Sequential
                },
                policy.clone(),
            );
            assert!(policy.observed.lock().unwrap().is_none(), "lazy policy");
            let Authorization::Granted(grant) = block_on(future) else {
                panic!("grant")
            };
            assert_eq!(
                *grant, expected,
                "advisory ReadOnly cannot override explicit policy effect"
            );
            let observed = policy.observed.lock().unwrap();
            let (operation, revision, run, round, epoch, scope, call, observed_check) =
                observed.as_ref().unwrap();
            assert_eq!(
                (operation, revision, run, round, epoch, scope, call),
                (
                    &expected.authorization,
                    &expected.policy_revision,
                    &expected.run,
                    &expected.round,
                    &expected.epoch,
                    &expected.scope,
                    &expected.call
                )
            );
            assert_eq!(*observed_check, check);
            assert!(cp.authorize(*grant).unwrap());
            cp.validate().unwrap();
        }
    }
}
#[test]
fn actual_policy_wait_and_denial_do_not_manufacture_grants() {
    for decision in [
        Decision::Waiting,
        Decision::Deny("explicit policy denial".into()),
    ] {
        let waiting = matches!(decision, Decision::Waiting);
        let (_, identity) = identity();
        let policy = Arc::new(Policy {
            decision: Mutex::new(Some(decision)),
            observed: Mutex::new(None),
        });
        let result = block_on(authorize(
            identity,
            ToolCheck::default(),
            ToolExecutionMode::Parallel,
            policy,
        ));
        if waiting {
            assert!(matches!(result, Authorization::Waiting));
        } else {
            assert!(
                matches!(result,Authorization::Denied(reason) if reason=="explicit policy denial")
            );
        }
    }
}

struct CheckedTool {
    seen: std::sync::atomic::AtomicUsize,
}
impl sawyer_runtime_interfaces::Tool for CheckedTool {
    fn definition(&self) -> sawyer_runtime_interfaces::ToolDefinition {
        sawyer_runtime_interfaces::ToolDefinition {
            name: "original.name".into(),
            label: String::new(),
            description: String::new(),
            parameters: json!({"type":"object","properties":{"payload":{"type":"string"}},"required":["payload"]}),
        }
    }
    fn check(&self, arguments: &Value) -> Result<ToolCheck, sawyer_runtime_interfaces::ToolError> {
        self.seen.store(
            arguments["payload"].as_str().unwrap().len(),
            std::sync::atomic::Ordering::Relaxed,
        );
        Ok(ToolCheck::default())
    }
    fn execute(
        &self,
        _: sawyer_runtime_interfaces::ToolInvocation,
        _: sawyer_runtime_interfaces::AbortSignal,
    ) -> sawyer_runtime_interfaces::ToolEventStream<'_> {
        panic!("authorization cannot execute")
    }
}
struct WaitingPolicy {
    entered: std::sync::atomic::AtomicBool,
}
#[test]
fn complete_json_preflight_coerces_without_changing_the_stored_call_or_grant() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for arguments in [
        Arguments::Complete(json!({"payload":42})),
        Arguments::CompleteJson(JsonObjectText::new("{ \"payload\" : 42 }".into()).unwrap()),
    ] {
        let (mut cp, identity) = identity_arguments(arguments.clone());
        let old_messages = cp.messages.clone();
        let old_call = cp.tools[0].call.clone();
        let tool = Arc::new(CheckedTool {
            seen: AtomicUsize::new(0),
        });
        let catalog = Arc::new(
            crate::controller::catalog::ToolCatalog::new([(
                tool.clone() as Arc<dyn sawyer_runtime_interfaces::Tool>,
                ToolExecutionMode::Parallel,
            )])
            .unwrap(),
        );
        let policy = Arc::new(Policy {
            decision: Mutex::new(Some(Decision::Allow {
                effect: EffectClass::NonIdempotent,
                parallel: true,
                host: Value::Null,
            })),
            observed: Mutex::new(None),
        });
        let result = block_on(authorize_checked(
            identity,
            catalog,
            ToolExecutionMode::Parallel,
            false,
            policy.clone(),
        ));
        let Ok(Authorization::Granted(grant)) = result else {
            panic!("complete arguments require a policy decision")
        };
        assert_eq!(tool.seen.load(Ordering::Relaxed), 2);
        assert_eq!(grant.call, old_call);
        assert_eq!(
            policy.observed.lock().unwrap().as_ref().unwrap().6,
            old_call
        );
        assert!(cp.authorize(*grant).unwrap());
        cp.validate().unwrap();
        assert_eq!(cp.tools[0].call, old_call);
        assert_eq!(cp.messages, old_messages);
        assert_eq!(cp.tools[0].call.arguments, arguments);
    }
}
impl Authorizer for WaitingPolicy {
    fn decide<'a>(&'a self, _: Request<'a>) -> BoxFuture<'a, Decision> {
        self.entered
            .store(true, std::sync::atomic::Ordering::Relaxed);
        futures::future::pending().boxed()
    }
}
#[test]
fn coerced_argument_copy_is_gone_before_a_waiting_policy_is_polled() {
    use std::{
        sync::atomic::{AtomicBool, AtomicUsize, Ordering},
        task::{Context, Poll},
    };
    for (size, raw) in [
        (1 << 20, false),
        (10 << 20, false),
        (1 << 20, true),
        (10 << 20, true),
    ] {
        let (_, mut identity) = identity();
        identity.call.arguments = Arguments::Complete(json!({"payload":"x".repeat(size)}));
        if raw {
            identity.call.arguments = Arguments::CompleteJson(
                JsonObjectText::new(identity.call.arguments.json_text().unwrap().into_owned())
                    .unwrap(),
            );
        }
        let tool = Arc::new(CheckedTool {
            seen: AtomicUsize::new(0),
        });
        let catalog = Arc::new(
            crate::controller::catalog::ToolCatalog::new([(
                tool.clone() as Arc<dyn sawyer_runtime_interfaces::Tool>,
                ToolExecutionMode::Parallel,
            )])
            .unwrap(),
        );
        let policy = Arc::new(WaitingPolicy {
            entered: AtomicBool::new(false),
        });
        let mut future = authorize_checked(
            identity,
            catalog,
            ToolExecutionMode::Parallel,
            false,
            policy.clone(),
        );
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        let (poll, memory) = crate::test_allocations::memory(|| future.as_mut().poll(&mut cx));
        assert!(matches!(poll, Poll::Pending));
        assert!(policy.entered.load(Ordering::Relaxed));
        assert_eq!(tool.seen.load(Ordering::Relaxed), size);
        assert!(
            memory.peak >= size as i64,
            "coercion copy was measured: {memory:?}"
        );
        assert!(
            memory.peak <= size as i64 * if raw { 2 } else { 1 } + 65536,
            "coercion plus parsed raw value only: {memory:?}"
        );
        assert!(
            (0..65536).contains(&memory.live),
            "no coercion copy in policy wait: {memory:?}"
        );
        println!(
            "authorization payload={size}, raw={raw}, peak={}, live at policy wait={}",
            memory.peak, memory.live
        );
        drop(future);
    }
}
#[test]
fn preflight_errors_are_typed_data_and_never_call_the_policy() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    for case in 0..3 {
        let (_, mut identity) = identity();
        let tool = Arc::new(CheckedTool {
            seen: AtomicUsize::new(0),
        });
        let catalog = Arc::new(
            crate::controller::catalog::ToolCatalog::new([(
                tool.clone() as Arc<dyn sawyer_runtime_interfaces::Tool>,
                ToolExecutionMode::Parallel,
            )])
            .unwrap(),
        );
        match case {
            0 => identity.call.name = "unknown".into(),
            1 => {
                identity.call.arguments = Arguments::Invalid {
                    raw: "bad".into(),
                    reason: "fixture".into(),
                }
            }
            2 => identity.call.arguments = Arguments::Complete(json!({})),
            _ => unreachable!(),
        }
        let policy = Arc::new(Policy {
            decision: Mutex::new(Some(Decision::Waiting)),
            observed: Mutex::new(None),
        });
        let result = block_on(authorize_checked(
            identity,
            catalog,
            ToolExecutionMode::Parallel,
            false,
            policy.clone(),
        ));
        assert!(match (case, result) {
            (0, Err(PreflightFailure::UnknownTool))
            | (1, Err(PreflightFailure::InvalidArguments)) => true,
            (2, Err(PreflightFailure::Arguments(error))) => error.message.contains("original.name"),
            _ => false,
        });
        assert!(policy.observed.lock().unwrap().is_none());
        assert_eq!(tool.seen.load(Ordering::Relaxed), 0);
    }
}

struct RefusingCheck;
impl sawyer_runtime_interfaces::Tool for RefusingCheck {
    fn definition(&self) -> sawyer_runtime_interfaces::ToolDefinition {
        sawyer_runtime_interfaces::ToolDefinition {
            name: "original.name".into(),
            label: String::new(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }
    fn check(&self, _: &Value) -> Result<ToolCheck, sawyer_runtime_interfaces::ToolError> {
        Err(sawyer_runtime_interfaces::ToolError::new(
            "exact check refusal",
        ))
    }
    fn execute(
        &self,
        _: sawyer_runtime_interfaces::ToolInvocation,
        _: sawyer_runtime_interfaces::AbortSignal,
    ) -> sawyer_runtime_interfaces::ToolEventStream<'_> {
        panic!("no execute")
    }
}
#[test]
fn tool_check_error_is_preserved_without_calling_policy() {
    let (_, identity) = identity();
    let catalog = Arc::new(
        crate::controller::catalog::ToolCatalog::new([(
            Arc::new(RefusingCheck) as Arc<dyn sawyer_runtime_interfaces::Tool>,
            ToolExecutionMode::Parallel,
        )])
        .unwrap(),
    );
    let policy = Arc::new(Policy {
        decision: Mutex::new(Some(Decision::Waiting)),
        observed: Mutex::new(None),
    });
    let result = block_on(authorize_checked(
        identity,
        catalog,
        ToolExecutionMode::Parallel,
        false,
        policy.clone(),
    ));
    assert!(
        matches!(result,Err(PreflightFailure::Check(error)) if error.to_string()=="exact check refusal")
    );
    assert!(policy.observed.lock().unwrap().is_none());
}
