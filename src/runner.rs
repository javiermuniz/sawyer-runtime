//! Shared async effect runner. Host streams implement exactly one operation.
//! They do not decide whether to request another model round or dispatch tools.
use crate::{
    checkpoint::{
        Checkpoint, Effect, NestedAdmission, NestedState, NextAction, OperationEffect, Phase,
    },
    context::ContextAnswer,
    protocol::*,
    store::{Owner, Runtime},
};
use futures::{channel::oneshot, stream::SelectAll, FutureExt, Stream, StreamExt};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

#[derive(Clone)]
#[non_exhaustive]
pub enum Authorization {
    Granted(Box<Grant>),
    Waiting,
    Denied(String),
    Refused(SuppressionCause),
}

#[derive(Clone)]
pub struct PreparationFailure {
    pub reason: String,
    pub continue_on_failure: bool,
}

#[derive(Clone)]
#[non_exhaustive]
pub enum Completion {
    Context(Result<ContextAnswer, PreparationFailure>),
    ModelOverflow(ModelFailure),
    Model(Result<ModelResult, ModelFailure>),
    Authorization(Authorization),
    Tool(ToolOutcome),
    StreamResolved,
    StreamResolutionFailed(String),
}

/// One call that a running tool makes. The runner commits it as a nested call
/// of the tool's own call. Then the nested call goes through the kernel as a
/// call of the model does: an Authorize effect, a committed grant, an Execute
/// effect, and a committed result.
pub struct NestedRequest {
    pub name: String,
    pub arguments: Arguments,
    /// The runner sends this notice after the kernel commits the dispatch of
    /// the nested call. That commit follows the committed grant, so the
    /// decision of the host is made. The runner drops the sender if the call
    /// ends with no dispatch: a denial, a refusal, or a suppression.
    pub started: oneshot::Sender<()>,
    /// The runner sends the end of the nested call after it commits. A
    /// dropped sender means that the run stopped first.
    pub reply: oneshot::Sender<NestedResult>,
}

/// The committed end of a nested call, for the tool that made the call.
///
/// Exhaustive by design: a wildcard arm can hide a new end that means an
/// effect can exist.
#[derive(Clone, Debug, PartialEq)]
pub enum NestedResult {
    /// The call ran. The checkpoint keeps the receipt, and only this value
    /// carries the result.
    Completed { value: Value, error: bool },
    /// The call received a dispatch reservation, and its tool did not run.
    NotRun { value: Value, code: NotRunCode },
    /// The call did not run.
    Skipped(SuppressionCause),
    /// The call started, and its result is not known. The kernel then records
    /// an unknown result for the tool's own call too.
    Unknown { reason: String },
}

#[non_exhaustive]
pub enum Frame<E> {
    /// Presentation-only delta/progress. Never used as model context or control.
    Output(E),
    /// Only the operation of an Execute effect can send this frame.
    Nested(Box<NestedRequest>),
    /// The tool makes no more nested calls. The runner suppresses each nested
    /// call that did not start, and it answers when each nested call has a
    /// known end. Send this frame before the completion of an Execute effect
    /// that made a nested call. Only an Execute operation can send it.
    ///
    /// A known completion with no close frame, while a nested call runs, is
    /// a close too. The runner holds that completion, and commits it after
    /// the receipt of each nested call. The host gets no abort request from
    /// the runner, so the host must end each nested execution.
    CloseNested(oneshot::Sender<()>),
    /// A close of the nested calls, as [`Frame::CloseNested`], for a tool
    /// that still runs and that needs the end of each nested call. The
    /// answer is the list of [`Checkpoint::closed_nested`]: the calls and
    /// the ends that the result message of the tool call keeps.
    ///
    /// The runner drops the sender, with no answer, if the tool call does
    /// not run when each nested call has an end. The host must end each
    /// nested execution: the answer waits for the receipt of each one.
    CloseNestedList(oneshot::Sender<Vec<NestedSummary>>),
    Complete(Box<Completion>),
}

impl<E> Frame<E> {
    pub fn complete(value: Completion) -> Self {
        Self::Complete(Box::new(value))
    }
}

/// Incrementally observes only output actually yielded by the model operation.
/// Snapshot once on interruption, rather than copying a growing prefix at each
/// delta. The partial is not a successful model result or executable tool call.
pub trait ModelProgress<E> {
    fn observe(&mut self, event: &E);
    fn interrupted(self) -> InterruptedOutput;
}

#[derive(Default)]
pub struct InterruptedOutput {
    pub output_started: bool,
    pub partial: Option<Message>,
    pub reset_supported: bool,
}
impl InterruptedOutput {
    fn failure(self, message: &str) -> ModelFailure {
        ModelFailure {
            message: message.into(),
            transient: false,
            output_started: self.output_started,
            partial: self.partial,
            reset_supported: self.reset_supported,
            retry_after_ms: 0,
        }
    }
}

/// Implementations preserve provider streaming and host-specific event shapes.
/// A blocking transport must run on its dedicated worker, not inside `poll_next`.
/// Context preparation may emit status events, but its summary stream remains
/// private until the committed ContextResult event. It is not a visible model
/// partial. Hosts must not expose speculative summary tokens.
pub trait Host {
    type Event;
    type Progress: ModelProgress<Self::Event>;
    fn model_progress(&self, operation: &OperationId) -> Self::Progress;
    type Operation: Stream<Item = Frame<Self::Event>>;
    type Delay: std::future::Future<Output = ()>;
    fn perform(&self, effect: Effect, snapshot: Arc<Checkpoint>) -> Self::Operation;
    fn delay(&self, milliseconds: u64) -> Self::Delay;
}

/// Internal trace seam for observing post-commit runner boundaries in tests.
/// Production code uses the zero-sized [`NoopObserver`].
pub(crate) trait RunnerObserver {
    fn after_completion_committed(&self, _runtime: &Runtime, _action: &NextAction) {}
}

#[derive(Clone, Copy, Default)]
struct NoopObserver;
impl RunnerObserver for NoopObserver {}

#[derive(Debug)]
#[non_exhaustive]
pub enum Output<E> {
    /// The claim is durable. This runner has not reserved an effect yet.
    /// Plain attribution only, never the execution token. Hosts may reconcile
    /// presentation before a recovered paused/uncertain lane waits.
    Started {
        owner_generation: u64,
        run: u64,
    },
    Host(E),
    Runtime(Event),
    Finished(Terminal),
    NoWork(SuccessorBlock),
    Error(Error),
}

enum OperationItem<E> {
    Output(E),
    Nested(Arc<Dispatch>, Box<NestedRequest>),
    CloseNested(Arc<Dispatch>, CloseReply),
    /// The host sent a frame that its operation cannot send.
    Misuse(&'static str),
    Complete(Box<OperationEffect>, Box<Completion>),
}

/// A tool that waits for the end of one nested call.
struct NestedWaiter {
    parent: OperationId,
    call: Id,
    /// Sent once, when the dispatch of the nested call is committed.
    started: Option<oneshot::Sender<()>>,
    execution: Option<OperationId>,
    reply: oneshot::Sender<NestedResult>,
    /// The result value from the completion. The checkpoint does not keep it.
    value: Option<Value>,
}

impl NestedWaiter {
    /// The committed end of the nested call, if it has one. A committed
    /// dispatch gives the "started" notice first.
    fn end(&mut self, state: &Checkpoint) -> Option<NestedResult> {
        let Some(record) = state
            .siblings(&self.parent)
            .find(|n| n.call.id == self.call)
        else {
            // The record left the checkpoint with the round of its parent.
            return Some(NestedResult::Skipped(SuppressionCause::ParentEnded));
        };
        if let Some(operation) = &record.execution {
            if let Some(started) = self.started.take() {
                self.execution = Some(operation.clone());
                let _ = started.send(());
            }
        }
        // `NestedRecord::end` has the rule for the states with an end. The
        // answer adds what the list of the parent does not keep: the value,
        // the reason, and the cause.
        Some(match (record.end()?, &record.state) {
            (NestedEnd::Completed { error }, _) => NestedResult::Completed {
                value: self.value.take().unwrap_or(Value::Null),
                error,
            },
            (NestedEnd::NotRun(code), _) => NestedResult::NotRun {
                value: self.value.take().unwrap_or(Value::Null),
                code,
            },
            (_, NestedState::Uncertain { reason, .. }) => NestedResult::Unknown {
                reason: reason.clone(),
            },
            (_, NestedState::Suppressed(cause)) => NestedResult::Skipped(cause.clone()),
            _ => return None,
        })
    }
}

/// The answer that a close frame waits for.
enum CloseReply {
    Done(oneshot::Sender<()>),
    List(oneshot::Sender<Vec<NestedSummary>>),
}

impl CloseReply {
    /// Each nested call of `parent` has an end in `state`. Give the answer.
    fn send(self, state: &Checkpoint, parent: &Dispatch) {
        match self {
            Self::Done(done) => {
                let _ = done.send(());
            }
            // A call that does not run has no list. The dropped sender
            // tells that to the tool.
            Self::List(list) => {
                if let Some(nested) = state.closed_nested(parent) {
                    let _ = list.send(nested);
                }
            }
        }
    }
}

#[derive(Default)]
struct NestedCalls {
    waiters: Vec<NestedWaiter>,
    closing: Vec<(Arc<Dispatch>, CloseReply)>,
    // Only a live parent can send a frame, so a close need not survive a restart.
    closed: BTreeSet<OperationId>,
    // A known parent result must wait for all running nested calls.
    held: Vec<(Dispatch, Completion)>,
}

impl NestedCalls {
    fn admit(
        &mut self,
        owner: &Owner,
        parent: &Dispatch,
        request: NestedRequest,
    ) -> Result<Option<NextAction>, Error> {
        let NestedRequest {
            name,
            arguments,
            started,
            reply,
        } = request;
        if self.closed.contains(&parent.operation) {
            drop(started);
            let _ = reply.send(NestedResult::Skipped(SuppressionCause::ParentEnded));
            return Ok(None);
        }
        let (admission, action) = owner.complete_and_advance_action(|state| {
            Ok((state.nest_call(parent, name, arguments)?, None))
        })?;
        match admission {
            NestedAdmission::Recorded(call) => self.waiters.push(NestedWaiter {
                parent: parent.operation.clone(),
                call,
                started: Some(started),
                execution: None,
                reply,
                value: None,
            }),
            NestedAdmission::Refused(cause) => {
                let _ = reply.send(NestedResult::Skipped(cause));
            }
        }
        Ok(Some(action))
    }

    fn close(
        &mut self,
        owner: &Owner,
        parent: Arc<Dispatch>,
        reply: CloseReply,
    ) -> Result<NextAction, Error> {
        let (_, action) =
            owner.complete_and_advance_action(|state| Ok((state.close_nested(&parent)?, None)))?;
        self.closed.insert(parent.operation.clone());
        self.closing.push((parent, reply));
        Ok(action)
    }

    fn answer(&mut self, snapshot: &Checkpoint) {
        for (waiter, end) in take_ready(&mut self.waiters, |waiter| waiter.end(snapshot)) {
            let _ = waiter.reply.send(end);
        }
        let closed = |(parent, _): &mut (Arc<Dispatch>, _)| {
            snapshot.nested_closed(&parent.operation).then_some(())
        };
        for ((parent, reply), ()) in take_ready(&mut self.closing, closed) {
            reply.send(snapshot, &parent);
        }
    }

    fn take_held(&mut self, snapshot: &Checkpoint) -> Option<(Dispatch, Completion)> {
        let index = self
            .held
            .iter()
            .position(|(parent, _)| snapshot.nested_closed(&parent.operation))?;
        Some(self.held.swap_remove(index))
    }
}

/// Keep changes to live operations private until the store accepts the receipt.
enum AfterCommit {
    Applied,
    Tool(OperationId, Option<Value>),
    Hold(Box<(Dispatch, Completion)>),
}

fn complete<O: RunnerObserver>(
    owner: &Owner,
    observer: &O,
    nested: &mut NestedCalls,
    effect: OperationEffect,
    completion: Completion,
) -> Result<NextAction, Error> {
    let (update, action) =
        owner.complete_and_advance_action(|state| apply_completion(state, effect, completion))?;
    match update {
        AfterCommit::Hold(result) => {
            nested.closed.insert(result.0.operation.clone());
            nested.held.push(*result);
            return Ok(action);
        }
        AfterCommit::Tool(operation, value) => {
            nested.closed.remove(&operation);
            if let Some(value) = value {
                if let Some(waiter) = nested
                    .waiters
                    .iter_mut()
                    .find(|w| w.execution.as_ref() == Some(&operation))
                {
                    waiter.value = Some(value);
                }
            }
        }
        AfterCommit::Applied => {}
    }
    observer.after_completion_committed(&owner.runtime(), &action);
    Ok(action)
}

/// Take each item that has an answer. The order of the items is not kept.
fn take_ready<T, R>(
    items: &mut Vec<T>,
    mut answer: impl FnMut(&mut T) -> Option<R>,
) -> Vec<(T, R)> {
    let mut ready = Vec::new();
    let mut index = 0;
    while index < items.len() {
        match answer(&mut items[index]) {
            Some(end) => ready.push((items.swap_remove(index), end)),
            None => index += 1,
        }
    }
    ready
}

struct ApprovalTicket {
    operation: OperationId,
    policy: String,
    runtime: Runtime,
    checked: u64,
}

impl ApprovalTicket {
    fn check(&mut self, state: &Checkpoint, revision: u64) -> bool {
        if self.checked == revision {
            return true;
        }
        if !state.authorization_live(&self.operation, &self.policy) {
            return false;
        }
        self.checked = revision;
        true
    }

    fn still_live(&mut self) -> bool {
        self.runtime.revision() == self.checked
            || self
                .runtime
                .snapshot_with_revision()
                .is_ok_and(|(state, revision)| self.check(&state, revision))
    }
}

struct Scheduled<S> {
    approval: Option<ApprovalTicket>,
    stream: Pin<Box<S>>,
}

impl<S: Stream> Stream for Scheduled<S> {
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(ticket) = &mut this.approval else {
            return this.stream.as_mut().poll_next(cx);
        };
        // Another host can commit a control within the same SelectAll poll.
        if !ticket.still_live() {
            return Poll::Ready(None);
        }
        let item = this.stream.as_mut().poll_next(cx);
        // A host can also commit during its own poll. An unchanged revision needs no lock.
        if matches!(item, Poll::Ready(Some(_))) && !ticket.still_live() {
            return Poll::Ready(None);
        }
        item
    }
}

/// Pull-driven streams bound buffering. The kernel bounds parallel work.
/// An exclusive owner is acquired before any operation. Controls use a cloned
/// Runtime handle, commit independently, and wake this runner at safe boundaries.
/// The claim occurs on first poll. Hosts that serialize branch/admission changes
/// must claim under that gate and pass the owner to [`run_owned`] instead.
pub fn run<H: Host>(runtime: Runtime, host: Arc<H>) -> impl Stream<Item = Output<H::Event>> {
    async_stream::stream! {
        let owner = match runtime.claim() {
            Ok(owner) => owner,
            Err(error) => {
                yield Output::Error(error);
                return;
            }
        };
        let stream = run_owned(owner, host);
        futures::pin_mut!(stream);
        while let Some(output) = stream.next().await {
            yield output;
        }
    }
}

/// Consume ownership claimed under the host's admission/branch gate. The gate
/// may be released before polling this stream. Dropping even an unpolled stream
/// releases the owner through the same durable transaction as a running stream.
/// Read the final snapshot at `Finished` or `NoWork`, before release prunes tool records.
/// Poll to EOF to release ownership and receive any release error.
pub fn run_owned<H: Host>(owner: Owner, host: Arc<H>) -> impl Stream<Item = Output<H::Event>> {
    run_owned_with_observer(owner, host, NoopObserver)
}

/// The runner, with a step of a test between two of its own steps: the
/// commit of a completion with the next action, and the read of the session
/// for that action. A test gives the order of a commit of the host in this
/// interval, with no timer.
#[cfg(feature = "test-support")]
pub fn run_owned_with_step<H: Host>(
    owner: Owner,
    host: Arc<H>,
    step: impl Fn(&Runtime, &NextAction),
) -> impl Stream<Item = Output<H::Event>> {
    struct Step<F>(F);
    impl<F: Fn(&Runtime, &NextAction)> RunnerObserver for Step<F> {
        fn after_completion_committed(&self, runtime: &Runtime, action: &NextAction) {
            (self.0)(runtime, action)
        }
    }
    run_owned_with_observer(owner, host, Step(step))
}

fn start(owner: &mut Owner, runtime: &Runtime) -> Result<(usize, Option<SuccessorBlock>), Error> {
    let initial = runtime.snapshot_shared()?;
    if !matches!(initial.phase, Phase::Terminal(_)) {
        return Ok((initial.events.len(), None));
    }
    // A crash between claim and successor must leave the accepted control intact.
    let reason = owner.start_successor_or_wait()?;
    Ok((runtime.snapshot_shared()?.events.len(), reason))
}

pub(crate) fn run_owned_with_observer<H: Host, O: RunnerObserver>(
    mut owner: Owner,
    host: Arc<H>,
    observer: O,
) -> impl Stream<Item = Output<H::Event>> {
    let runtime = owner.runtime();
    async_stream::try_stream! {
        let (mut cursor, no_work) = start(&mut owner, &runtime)?;
        yield Output::Started {
            owner_generation: owner.token().generation,
            run: owner.token().run,
        };
        if let Some(reason) = no_work {
            yield Output::NoWork(reason);
            owner.release()?;
            return;
        }
        let mut pending = SelectAll::<Scheduled<_>>::new();
        let mut nested = NestedCalls::default();
        let mut model_cancel: Option<oneshot::Sender<()>> = None;
        let mut scheduled_revision = None;
        let mut fill_capacity = true;
        let mut ready = None;
        loop {
            // Admission between the snapshot and the wait must still wake this owner.
            let revision = runtime.revision();
            if ready.is_some() || fill_capacity || scheduled_revision != Some(revision) {
                // A carried action covers its reservation, not subsequent control commits.
                let recheck = ready.is_some() && scheduled_revision != Some(revision);
                let action = match ready.take() {
                    Some(action) => action,
                    None => owner.advance_action()?,
                };
                let (snapshot, observed) = runtime.snapshot_with_revision()?;
                let live = |entry: &mut Scheduled<_>| {
                    entry.approval.as_mut().is_none_or(|ticket| ticket.check(&snapshot, observed))
                };
                if !pending.iter_mut().all(live) {
                    // A blocked host need not wake itself for retirement.
                    pending = pending
                        .into_iter()
                        .filter_map(|mut entry| live(&mut entry).then_some(entry))
                        .collect();
                }
                if snapshot.cancel_requested {
                    if let Some(sender) = model_cancel.take() {
                        let _ = sender.send(());
                    }
                }
                for event in snapshot.events.iter().skip(cursor) {
                    yield Output::Runtime(event.clone());
                }
                cursor = snapshot.events.len();
                nested.answer(&snapshot);
                fill_capacity = owner.has_ready_effect(&snapshot)? || recheck;
                scheduled_revision = Some(revision);
                match action {
                    NextAction::Finished(terminal) => {
                        yield Output::Finished(terminal);
                        break;
                    }
                    NextAction::Wait => {}
                    NextAction::Perform(effect) => {
                        let approval = match &effect {
                            OperationEffect::Authorize { operation, policy_revision, .. } => {
                                if !snapshot.authorization_live(operation, policy_revision) {
                                    continue;
                                }
                                Some(ApprovalTicket {
                                    operation: operation.clone(),
                                    policy: policy_revision.clone(),
                                    runtime: runtime.clone(),
                                    checked: observed,
                                })
                            }
                            _ => None,
                        };
                        let stream = schedule_operation(
                            host.clone(), effect, snapshot.clone(), &mut model_cancel,
                        );
                        pending.push(Scheduled { approval, stream: Box::pin(stream) });
                    }
                }
                // Queue the reserved action before committing any held parent result.
                if let Some((parent, result)) = nested.take_held(&snapshot) {
                    ready = Some(complete(
                        &owner, &observer, &mut nested, OperationEffect::Execute(parent), result,
                    )?);
                    continue;
                }
                if fill_capacity {
                    continue;
                }
            }
            let next = pending.next().fuse();
            let changed = runtime.changed(revision).fuse();
            futures::pin_mut!(next, changed);
            let item = futures::select_biased! {
                _ = changed => continue,
                item = next => item,
            };
            let Some(item) = item else {
                runtime.changed(revision).await;
                continue;
            };
            match item {
                OperationItem::Output(value) => yield Output::Host(value),
                OperationItem::Misuse(reason) => Err(Error::Operation(reason.into()))?,
                OperationItem::Nested(parent, request) => {
                    ready = nested.admit(&owner, &parent, *request)?;
                }
                OperationItem::CloseNested(parent, reply) => {
                    ready = Some(nested.close(&owner, parent, reply)?);
                }
                OperationItem::Complete(effect, completion) => {
                    if matches!(
                        *effect,
                        OperationEffect::Model { .. } | OperationEffect::PrepareContext(_)
                    ) {
                        model_cancel = None;
                    }
                    ready = Some(complete(&owner, &observer, &mut nested, *effect, *completion)?);
                }
            }
        }
        drop(pending);
        owner.release()?;
    }
    .map(|result: Result<_, Error>| result.unwrap_or_else(Output::Error))
}

fn keep_model_reservation(reserved: Option<NextAction>) -> Option<NextAction> {
    reserved.filter(|action| {
        matches!(
            action,
            NextAction::Perform(
                OperationEffect::Model { .. } | OperationEffect::ResolveStream { .. }
            )
        )
    })
}

/// Apply only the host's answer. Scheduling remains in Checkpoint::advance.
/// Model failure may itself reserve a retry or a stream-resolution ticket.
fn apply_completion(
    state: &mut Checkpoint,
    effect: OperationEffect,
    completion: Completion,
) -> Result<(AfterCommit, Option<NextAction>), Error> {
    if let OperationEffect::Authorize {
        operation,
        policy_revision,
        ..
    } = &effect
    {
        // A revision can commit while the host supplies its answer.
        if !state.authorization_live(operation, policy_revision) {
            return Ok((AfterCommit::Applied, None));
        }
    }
    match (effect, completion) {
        (OperationEffect::PrepareContext(request), Completion::Context(Ok(answer))) => {
            if !state.context_result(&request, answer)? {
                return Err(Error::Operation(
                    "host returned an invalid context answer".into(),
                ));
            }
        }
        (OperationEffect::PrepareContext(request), Completion::Context(Err(failure))) => {
            state.context_failure(&request, failure.reason, failure.continue_on_failure)?;
        }
        (OperationEffect::Model { operation, .. }, Completion::Model(Ok(result))) => {
            state.model_result(&operation, result)?;
        }
        (OperationEffect::Model { operation, .. }, Completion::Model(Err(failure))) => {
            let action = state.model_failure_action(&operation, failure)?;
            return Ok((AfterCommit::Applied, keep_model_reservation(action)));
        }
        (OperationEffect::Model { operation, .. }, Completion::ModelOverflow(failure)) => {
            let action = state.model_overflow_action(&operation, failure)?;
            return Ok((AfterCommit::Applied, keep_model_reservation(action)));
        }
        (
            OperationEffect::Authorize {
                operation,
                policy_revision,
                ..
            },
            Completion::Authorization(Authorization::Waiting),
        ) => {
            state.wait_approval(&operation, &policy_revision)?;
        }
        (
            OperationEffect::Authorize {
                operation,
                policy_revision,
                ..
            },
            Completion::Authorization(Authorization::Granted(grant)),
        ) => {
            if grant.authorization != operation || grant.policy_revision != policy_revision {
                return Err(Error::Operation(
                    "host returned a grant for another authorization".into(),
                ));
            }
            state.authorize(*grant)?;
        }
        (
            OperationEffect::Authorize {
                operation,
                policy_revision,
                ..
            },
            Completion::Authorization(Authorization::Denied(reason)),
        ) => {
            state.deny(&operation, &policy_revision, reason)?;
        }
        (
            OperationEffect::Authorize {
                operation,
                policy_revision,
                ..
            },
            Completion::Authorization(Authorization::Refused(cause)),
        ) => {
            state.refuse(&operation, &policy_revision, cause)?;
        }
        (OperationEffect::ResolveStream { .. }, Completion::StreamResolutionFailed(reason)) => {
            return Err(Error::Operation(reason))
        }
        (OperationEffect::ResolveStream { operation, .. }, Completion::StreamResolved) => {
            state.stream_resolved(&operation)?;
        }
        (OperationEffect::Execute(parent), Completion::Tool(outcome))
            if outcome.is_known() && state.has_running_nested(&parent.operation) =>
        {
            state.close_nested(&parent)?;
            return Ok((
                AfterCommit::Hold(Box::new((parent, Completion::Tool(outcome)))),
                None,
            ));
        }
        (OperationEffect::Execute(dispatch), Completion::Tool(result)) => {
            let (_, reply) = state.tool_result_with_reply(&dispatch, result)?;
            return Ok((AfterCommit::Tool(dispatch.operation, reply), None));
        }
        _ => {
            return Err(Error::Operation(
                "host returned the wrong effect completion".into(),
            ))
        }
    }
    Ok((AfterCommit::Applied, None))
}

fn schedule_operation<H: Host>(
    host: Arc<H>,
    effect: OperationEffect,
    snapshot: Arc<Checkpoint>,
    model_cancel: &mut Option<oneshot::Sender<()>>,
) -> impl Stream<Item = OperationItem<H::Event>> {
    let delay = match &effect {
        OperationEffect::Model { operation, .. } => snapshot
            .events
            .iter()
            .rev()
            .find_map(|event| match &event.kind {
                EventKind::ModelRetry {
                    operation: expected,
                    delay_ms,
                    ..
                } if expected == operation => Some(*delay_ms),
                _ => None,
            })
            .unwrap_or(0),
        _ => 0,
    };
    let cancel = if matches!(
        effect,
        OperationEffect::Model { .. } | OperationEffect::PrepareContext(_)
    ) {
        let (sender, receiver) = oneshot::channel();
        if snapshot.cancel_requested {
            let _ = sender.send(());
        } else {
            *model_cancel = Some(sender);
        }
        Some(receiver)
    } else {
        None
    };
    perform_operation(host, effect, snapshot, delay, cancel)
}

enum OperationEnd {
    Cancelled,
    Eof,
    Complete(Box<Completion>),
    Misuse,
}

fn perform_operation<H: Host>(
    host: Arc<H>,
    effect: OperationEffect,
    snapshot: Arc<Checkpoint>,
    delay: u64,
    cancel: Option<oneshot::Receiver<()>>,
) -> impl Stream<Item = OperationItem<H::Event>> {
    async_stream::stream! {
        let mut progress = match &effect {
            OperationEffect::Model { operation, .. } => Some(host.model_progress(operation)),
            _ => None,
        };
        let cancel = async move {
            if let Some(receiver) = cancel {
                if receiver.await.is_ok() {
                    return;
                }
            }
            futures::future::pending::<()>().await;
        }.fuse();
        futures::pin_mut!(cancel);
        // Keep the pinned provider in this scope. It must drop before any terminal item.
        let end = 'operation: {
            if delay != 0 {
                let wait = host.delay(delay).fuse();
                futures::pin_mut!(wait);
                futures::select_biased! {
                    _ = cancel => break 'operation OperationEnd::Cancelled,
                    _ = wait => {},
                }
            }
            // A Cancel after the intent commit can prevent host entry altogether.
            futures::select_biased! {
                _ = cancel => break 'operation OperationEnd::Cancelled,
                default => {},
            }
            let stream = host.perform(effect.clone().into(), snapshot);
            futures::pin_mut!(stream);
            let mut parent: Option<Arc<Dispatch>> = None;
            loop {
                let next = stream.next().fuse();
                futures::pin_mut!(next);
                let frame = futures::select_biased! {
                    _ = cancel => break 'operation OperationEnd::Cancelled,
                    frame = next => frame,
                };
                let Some(frame) = frame else {
                    break OperationEnd::Eof;
                };
                match frame {
                    Frame::Output(event) => {
                        if let Some(observer) = &mut progress {
                            observer.observe(&event);
                        }
                        yield OperationItem::Output(event);
                    }
                    Frame::Complete(completion) => break OperationEnd::Complete(completion),
                    nested => {
                        let OperationEffect::Execute(dispatch) = &effect else {
                            break OperationEnd::Misuse;
                        };
                        let parent = parent.get_or_insert_with(|| Arc::new(dispatch.clone())).clone();
                        match nested {
                            Frame::Nested(request) => yield OperationItem::Nested(parent, request),
                            Frame::CloseNested(done) => {
                                yield OperationItem::CloseNested(parent, CloseReply::Done(done));
                            }
                            Frame::CloseNestedList(list) => {
                                yield OperationItem::CloseNested(parent, CloseReply::List(list));
                            }
                            _ => break OperationEnd::Misuse,
                        }
                    }
                }
            }
        };
        let completion = match end {
            OperationEnd::Complete(completion) => {
                drop(progress);
                completion
            }
            OperationEnd::Misuse => {
                yield OperationItem::Misuse("only a tool execution can make a nested call");
                return;
            }
            OperationEnd::Cancelled | OperationEnd::Eof => {
                let partial = progress.map(ModelProgress::interrupted).unwrap_or_default();
                let cancelled = matches!(end, OperationEnd::Cancelled);
                Box::new(interrupted_completion(&effect, partial, cancelled))
            }
        };
        yield OperationItem::Complete(Box::new(effect), completion);
    }
}

fn interrupted_completion(
    effect: &OperationEffect,
    partial: InterruptedOutput,
    cancelled: bool,
) -> Completion {
    let reason = |eof| {
        if cancelled {
            "model operation cancelled"
        } else {
            eof
        }
    };
    match effect {
        OperationEffect::Model { .. } => Completion::Model(Err(
            partial.failure(reason("model stream ended without completion"))
        )),
        OperationEffect::PrepareContext(_) => Completion::Context(Err(PreparationFailure {
            reason: reason("context preparation ended without completion").into(),
            continue_on_failure: false,
        })),
        OperationEffect::Authorize { .. } => Completion::Authorization(Authorization::Refused(
            SuppressionCause::AuthorizationUnavailable,
        )),
        OperationEffect::Execute(_) => Completion::Tool(ToolOutcome::Uncertain {
            reason: "tool stream ended without a known outcome".into(),
        }),
        OperationEffect::ResolveStream { .. } => Completion::StreamResolutionFailed(
            "stream resolution ended without acknowledgment".into(),
        ),
    }
}

#[cfg(test)]
#[path = "runner_composition_tests.rs"]
mod composition_tests;
