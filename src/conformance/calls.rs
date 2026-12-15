//! Test support for the steps of a tool call: the authorization, the grant,
//! the dispatch, a nested call, and the result. Each function calls the real
//! kernel. A test of this crate, of a workspace crate, or of a consumer uses
//! these functions, and does not write the sequence again.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use crate::{
    checkpoint::*,
    protocol::*,
    store::{Owner, Runtime},
};
use serde_json::{json, Value};

/// Where a test takes the steps of the kernel: a checkpoint with the token
/// of its owner, or a runtime with its owner.
pub trait Steps {
    /// The next effect of the scheduler.
    fn advance(&mut self) -> Effect;
    /// One committed transition.
    fn apply<T>(&mut self, transition: impl FnOnce(&mut Checkpoint) -> Result<T, Error>) -> T;
}

impl Steps for (&mut Checkpoint, &OwnerToken) {
    fn advance(&mut self) -> Effect {
        self.0.advance(self.1).unwrap()
    }
    fn apply<T>(&mut self, transition: impl FnOnce(&mut Checkpoint) -> Result<T, Error>) -> T {
        transition(self.0).unwrap()
    }
}

impl Steps for (&Runtime, &Owner) {
    fn advance(&mut self) -> Effect {
        self.1.advance().unwrap()
    }
    fn apply<T>(&mut self, transition: impl FnOnce(&mut Checkpoint) -> Result<T, Error>) -> T {
        self.0.transaction(transition).unwrap()
    }
}

/// A control of the operator for the fixture lane `lane` and scope `scope`.
pub fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    control_on("lane", id, kind)
}

/// A control of the operator for the lane `lane` and the scope `scope`.
pub fn control_on(lane: &str, id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id(lane.into()),
        principal: "operator".into(),
        scope: "scope".into(),
        kind,
    }
}

/// Counts the wakes of a task that a test polls.
#[derive(Default)]
pub struct WakeCount(std::sync::atomic::AtomicUsize);
impl WakeCount {
    /// A new counter, and the waker that adds to it.
    pub fn waker() -> (std::sync::Arc<Self>, std::task::Waker) {
        let count = std::sync::Arc::new(Self::default());
        (count.clone(), count.into())
    }
    /// The number of wakes.
    pub fn wakes(&self) -> usize {
        self.0.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// The number of wakes since the last call of this function.
    pub fn take(&self) -> usize {
        self.0.swap(0, std::sync::atomic::Ordering::SeqCst)
    }
}
impl std::task::Wake for WakeCount {
    fn wake(self: std::sync::Arc<Self>) {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

/// A call with complete arguments and no metadata.
pub fn call(id: &str, name: &str, arguments: Value) -> Call {
    Call {
        id: Id(id.into()),
        name: name.into(),
        arguments: Arguments::Complete(arguments),
        metadata: Default::default(),
    }
}

/// One message of the model with these calls, and with no part of a host
/// codec.
pub fn answer(id: &str, calls: impl IntoIterator<Item = Call>) -> Message {
    Message {
        id: Id(id.into()),
        role: Role::Assistant,
        content: calls.into_iter().map(Content::ToolCall).collect(),
        metadata: Default::default(),
    }
}

/// The answer of the model to the request `operation`: one message with
/// these calls.
pub fn model_calls(
    steps: &mut impl Steps,
    operation: &OperationId,
    message: &str,
    calls: impl IntoIterator<Item = Call>,
) {
    model_message(steps, operation, answer(message, calls));
}

/// The answer of the model to the request `operation`: this message. A
/// host gives the message of its own codec.
pub fn model_message(steps: &mut impl Steps, operation: &OperationId, message: Message) {
    steps.apply(|cp| {
        cp.model_result(
            operation,
            ModelResult {
                message,
                truncated: false,
                usage: json!({}),
            },
        )
    });
}

/// The grant that a host makes from the identity of an authorization effect.
pub fn grant(effect: Effect, class: EffectClass, parallel: bool) -> Grant {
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
        panic!("the scheduler offers an authorization: {effect:?}")
    };
    Grant {
        host: Default::default(),
        authorization: operation,
        run,
        round,
        epoch,
        scope,
        call,
        policy_revision,
        effect: class,
        parallel,
    }
}

/// Authorize the call that the scheduler offers, commit its grant, and
/// reserve its dispatch.
pub fn run_next(steps: &mut impl Steps, class: EffectClass, parallel: bool) -> Dispatch {
    run_with(steps, |effect| grant(effect, class, parallel))
}

/// As [`run_next`], but the caller makes the grant from the authorization
/// effect. Use this when the test reads the host value of the grant.
pub fn run_with(steps: &mut impl Steps, grant: impl FnOnce(Effect) -> Grant) -> Dispatch {
    let offer = grant(steps.advance());
    assert!(steps.apply(|cp| cp.authorize(offer.clone())));
    let effect = steps.advance();
    let Effect::Execute(dispatch) = effect else {
        panic!("the scheduler reserves the dispatch: {effect:?}")
    };
    assert_eq!(dispatch.grant, offer);
    dispatch
}

/// A new run in which the model makes the one call `script`, and that call
/// runs with a parallel grant. The answer has the checkpoint, the token of
/// its owner, and the dispatch of the call.
pub fn script_run(
    lane: &str,
    scope: &str,
    limits: Limits,
    script: Call,
    class: EffectClass,
) -> (Checkpoint, OwnerToken, Dispatch) {
    let mut cp = Checkpoint::new(Id(lane.into()), scope.into(), vec![], limits);
    let owner = cp.claim_owner().unwrap();
    let effect = cp.advance(&owner).unwrap();
    let Effect::Model { operation, .. } = effect else {
        panic!("the scheduler asks the model: {effect:?}")
    };
    let mut steps = (&mut cp, &owner);
    model_calls(&mut steps, &operation, "answer", [script]);
    let parent = run_next(&mut steps, class, true);
    (cp, owner, parent)
}

/// The call that runs with the dispatch `parent` makes one nested call, and
/// the nested call runs.
pub fn run_nested(
    steps: &mut impl Steps,
    parent: &Dispatch,
    nested: Call,
    class: EffectClass,
    parallel: bool,
) -> Dispatch {
    let Call {
        name, arguments, ..
    } = nested;
    let made = steps.apply(|cp| cp.nest_call(parent, name, arguments));
    assert!(matches!(made, NestedAdmission::Recorded(_)), "{made:?}");
    run_next(steps, class, parallel)
}

/// The identity of the unknown result of the dispatch `operation` is still
/// in the checkpoint: in the record of its call, in the archive, or in the
/// audit of an erased call.
pub fn keeps_unknown(cp: &Checkpoint, operation: &OperationId) -> bool {
    cp.unknown_calls()
        .any(|unknown| unknown.dispatch.operation == *operation)
        || cp
            .unknown_archive
            .iter()
            .any(|unknown| unknown.dispatch.operation == *operation)
        || cp
            .erased_unknown
            .iter()
            .any(|audit| audit.operation == *operation)
}

/// A known result of a tool.
pub fn known(value: Value) -> ToolOutcome {
    ToolOutcome::Completed {
        value,
        error: false,
        terminate: false,
    }
}

/// The nested call ends with an unknown result, and then the tool of its
/// parent gives the known result `"script result"`. The result of the parent
/// is then not known, and the kernel holds the result of the tool.
pub fn lose_nested(steps: &mut impl Steps, parent: &Dispatch, nested: &Dispatch, reason: &str) {
    let lost = ToolOutcome::Uncertain {
        reason: reason.into(),
    };
    assert!(steps.apply(|cp| cp.tool_result(nested, lost)));
    assert!(steps.apply(|cp| cp.tool_result(parent, known(json!("script result")))));
}
