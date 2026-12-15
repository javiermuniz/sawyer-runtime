//! Shared async effect runner. Host streams implement exactly one operation;
//! they do not decide whether to request another model round or dispatch tools.
use crate::{
    checkpoint::{Checkpoint, Effect, NestedAdmission, NestedState, NextAction, OperationEffect},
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
#[derive(Clone, Debug, PartialEq)]
pub enum NestedResult {
    /// The call ran. The checkpoint keeps the receipt, and only this value
    /// carries the result.
    Completed { value: Value, error: bool },
    /// The call did not run.
    Skipped(SuppressionCause),
    /// The call started, and its result is not known. The kernel then records
    /// an unknown result for the tool's own call too.
    Unknown { reason: String },
}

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
/// delta. The partial is never a successful model result or executable tool call.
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
/// partial; hosts must not expose speculative summary tokens.
pub trait Host {
    type Event;
    type Progress: ModelProgress<Self::Event>;
    fn model_progress(&self, operation: &OperationId) -> Self::Progress;
    type Operation: Stream<Item = Frame<Self::Event>>;
    type Delay: std::future::Future<Output = ()>;
    fn perform(&self, effect: Effect, snapshot: Checkpoint) -> Self::Operation;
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
pub enum Output<E> {
    /// The claim is durable; no effect has been reserved by this runner yet.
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
        if record.execution.is_some() {
            if let Some(started) = self.started.take() {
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

/// The tools that made their last nested call, up to their result.
#[derive(Default)]
struct Closes {
    /// The calls of the model that closed their nested calls. A close is
    /// final: the runner takes no later nested call from that call. The
    /// checkpoint does not store this fact. It does not need to: only the
    /// live operation of the call can send a frame, and a restart ends that
    /// operation and gives the call an unknown result.
    closed: BTreeSet<OperationId>,
    /// The known results that a tool gave while one of its nested calls
    /// ran. Such a result is a close with no close frame. It commits
    /// after the receipt of each nested call. A restart loses it, and
    /// the call then has an unknown result, as for each tool that ran.
    held: Vec<(Dispatch, Completion)>,
}

/// Commit the completion of an operation.
///
/// A known result of a tool, while one of its nested calls runs, closes the
/// nested calls of that tool, and `closes` holds the result. The kernel
/// refuses such a result, so a host that sends no close frame does not end
/// the run.
fn complete<O: RunnerObserver>(
    owner: &Owner,
    observer: &O,
    closes: &mut Closes,
    effect: OperationEffect,
    completion: Completion,
) -> Result<NextAction, Error> {
    let tool = match &effect {
        OperationEffect::Execute(dispatch) => Some(dispatch.operation.clone()),
        _ => None,
    };
    let mut kept = None;
    let action = owner.complete_and_advance_action(|s| match (effect, completion) {
        (
            OperationEffect::Execute(parent),
            result @ Completion::Tool(ToolOutcome::Completed { .. }),
        ) if s.has_running_nested(&parent.operation) => {
            s.close_nested(&parent)?;
            kept = Some((parent, result));
            Ok(None)
        }
        (effect, completion) => apply_completion(s, effect, completion),
    })?;
    match (kept, tool) {
        (Some(result), Some(tool)) => {
            closes.closed.insert(tool);
            closes.held.push(result);
        }
        (_, tool) => {
            if let Some(tool) = tool {
                closes.closed.remove(&tool);
            }
            observer.after_completion_committed(&owner.runtime(), &action);
        }
    }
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
    fn live(&self, state: &Checkpoint) -> bool {
        authorization_live(state, &self.operation, &self.policy)
    }

    fn still_live(&mut self) -> bool {
        let revision = self.runtime.revision();
        if revision == self.checked {
            return true;
        }
        self.checked = revision;
        self.runtime
            .snapshot_shared()
            .is_ok_and(|state| self.live(&state))
    }
}

struct Scheduled<S> {
    approval: Option<ApprovalTicket>,
    stream: Pin<Box<S>>,
}

impl<S: Stream> Stream for Scheduled<S> {
    type Item = S::Item;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        // Another host can commit a control within the same SelectAll poll.
        if self
            .approval
            .as_mut()
            .is_some_and(|ticket| !ticket.still_live())
        {
            return Poll::Ready(None);
        }
        let item = self.stream.as_mut().poll_next(cx);
        if item.is_ready()
            && self
                .approval
                .as_mut()
                .is_some_and(|ticket| !ticket.still_live())
        {
            return Poll::Ready(None);
        }
        item
    }
}

/// Pull-driven streams bound buffering; parallel work is bounded by the kernel.
/// An exclusive owner is acquired before any operation. Controls use a cloned
/// Runtime handle, commit independently, and wake this runner at safe boundaries.
/// The claim occurs on first poll. Hosts that serialize branch/admission changes
/// must claim under that gate and pass the owner to [`run_owned`] instead.
pub fn run<H: Host>(runtime: Runtime, host: Arc<H>) -> impl Stream<Item = Output<H::Event>> {
    async_stream::stream! {
        let owner = match runtime.claim() { Ok(owner) => owner, Err(e) => { yield Output::Error(e); return; } };
        let stream = run_owned(owner, host);
        futures::pin_mut!(stream);
        while let Some(output) = stream.next().await { yield output; }
    }
}

/// Consume ownership claimed under the host's admission/branch gate. The gate
/// may be released before polling this stream. Dropping even an unpolled stream
/// releases the owner through the same durable transaction as a running stream.
/// Claim and successor remain separate transactions; this is the sole loop.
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

pub(crate) fn run_owned_with_observer<H: Host, O: RunnerObserver>(
    mut owner: Owner,
    host: Arc<H>,
    observer: O,
) -> impl Stream<Item = Output<H::Event>> {
    let runtime = owner.runtime();
    async_stream::stream! {
        let initial = match runtime.snapshot_shared() { Ok(s) => s, Err(e) => { yield Output::Error(e); return; } };
        // Claim and successor are separate durable transactions, as in the lane
        // protocol. A crash between them leaves the accepted control intact.
        let no_work = if matches!(initial.phase, crate::checkpoint::Phase::Terminal(_)) {
            match owner.start_successor_or_wait() { Ok(reason) => reason, Err(e) => { yield Output::Error(e); return; } }
        } else {None};
        let initial = match runtime.snapshot_shared() { Ok(s) => s, Err(e) => { yield Output::Error(e); return; } };
        let mut cursor = initial.events.len();
        yield Output::Started { owner_generation: owner.token().generation, run: owner.token().run };
        if let Some(reason) = no_work {
            yield Output::NoWork(reason);
            return;
        }
        let mut pending = SelectAll::<Scheduled<_>>::new();
        let mut waiters: Vec<NestedWaiter> = Vec::new();
        let mut closing: Vec<(Arc<Dispatch>, CloseReply)> = Vec::new();
        let mut closes = Closes::default();
        let mut model_cancel = None;
        let mut scheduled_revision = None;
        let mut fill_capacity = true;
        let mut ready: Option<NextAction> = None;
        loop {
            // Register against the revision before observing state. Admission
            // between the snapshot and the wait must still wake this owner.
            let revision = runtime.revision();
            if ready.is_some() || fill_capacity || scheduled_revision != Some(revision) {
                // A carried action covers its reservation, not subsequent control commits.
                let recheck = ready.is_some() && scheduled_revision != Some(revision);
                let action = match ready.take().map(Ok).unwrap_or_else(|| owner.advance_action()) {
                    Ok(action) => action, Err(e) => { yield Output::Error(e); return; }
                };
                let snapshot = match runtime.snapshot_shared() { Ok(s) => s, Err(e) => { yield Output::Error(e); return; } };
                let live = |entry: &Scheduled<_>| entry.approval.as_ref().is_none_or(|ticket| ticket.live(&snapshot));
                if pending.iter().any(|entry| !live(entry)) {
                    // Rebuild only on retirement. A blocked host need not wake itself for removal.
                    pending = pending.into_iter().filter(live).collect();
                }
                if snapshot.cancel_requested {
                    if let Some(sender) = model_cancel.take() { let _ = oneshot::Sender::send(sender, ()); }
                }
                for event in snapshot.events.iter().skip(cursor) { yield Output::Runtime(event.clone()); }
                cursor = snapshot.events.len();
                // Each answer follows the commit of the end that it reports.
                for (waiter, end) in take_ready(&mut waiters, |waiter| waiter.end(&snapshot)) {
                    let _ = waiter.reply.send(end);
                }
                let closed = |(parent, _): &mut (Arc<Dispatch>, _)| snapshot.nested_closed(&parent.operation).then_some(());
                for ((parent, reply), ()) in take_ready(&mut closing, closed) {
                    reply.send(&snapshot, &parent);
                }
                fill_capacity = match owner.has_ready_effect(&snapshot) {
                    Ok(has_ready) => recheck || has_ready,
                    Err(e) => { yield Output::Error(e); return; }
                };
                scheduled_revision = Some(revision);
                match action {
                    NextAction::Finished(t) => { yield Output::Finished(t); return; }
                    NextAction::Wait => {}
                    NextAction::Perform(effect) => {
                        let delay = match &effect { OperationEffect::Model {operation,..} => snapshot.events.iter().rev().find_map(|e| match &e.kind { EventKind::ModelRetry {operation:expected,delay_ms,..} if expected==operation => Some(*delay_ms), _=>None }).unwrap_or(0), _=>0 };
                        let approval = match &effect {
                            OperationEffect::Authorize { operation, policy_revision, .. } => {
                                if !authorization_live(&snapshot, operation, policy_revision) { continue; }
                                Some(ApprovalTicket { operation: operation.clone(), policy: policy_revision.clone(), runtime: runtime.clone(), checked: revision })
                            }
                            _ => None,
                        };
                        let stream = Box::pin(schedule_operation(host.clone(), effect, (*snapshot).clone(), delay, &mut model_cancel));
                        pending.push(Scheduled { approval, stream });
                    },
                }
                // The action of this pass is in `pending` now, so the commit
                // below can carry its own action to the next pass.
                if let Some(index) = closes.held.iter().position(|(parent, _)| snapshot.nested_closed(&parent.operation)) {
                    let (parent, completion) = closes.held.swap_remove(index);
                    match complete(&owner, &observer, &mut closes, OperationEffect::Execute(parent), completion) {
                        Ok(action) => { ready = Some(action); continue; },
                        Err(e) => { yield Output::Error(e); return; }
                    }
                }
                // Each dispatch still has its own transaction barrier. Pure
                // presentation deltas do not copy or persist the checkpoint.
                if fill_capacity { continue; }
            }
            let next = pending.next().fuse();
            let changed = runtime.changed(revision).fuse();
            futures::pin_mut!(next, changed);
            let item = futures::select_biased! { _ = changed => { continue; }, item = next => item };
            let Some(item) = item else {
                runtime.changed(revision).await;
                continue;
            };
            match item {
                OperationItem::Output(value) => yield Output::Host(value),
                OperationItem::Misuse(reason) => { yield Output::Error(Error::Operation(reason.into())); return; }
                OperationItem::Nested(parent, request) => {
                    let NestedRequest { name, arguments, started, reply } = *request;
                    if closes.closed.contains(&parent.operation) {
                        // The kernel would record this call, because the
                        // parent still runs. Its result would then meet a
                        // nested call that runs.
                        drop(started);
                        let _ = reply.send(NestedResult::Skipped(SuppressionCause::ParentEnded));
                        continue;
                    }
                    let mut made = NestedAdmission::Refused(SuppressionCause::ParentEnded);
                    match owner.complete_and_advance_action(|s| { made = s.nest_call(&parent, name, arguments)?; Ok(None) }) {
                        Ok(action) => {
                            match made {
                                NestedAdmission::Recorded(call) => waiters.push(NestedWaiter { parent: parent.operation.clone(), call, started: Some(started), reply, value: None }),
                                NestedAdmission::Refused(cause) => { let _ = reply.send(NestedResult::Skipped(cause)); }
                            }
                            ready = Some(action);
                        },
                        Err(e) => { yield Output::Error(e); return; }
                    }
                }
                OperationItem::CloseNested(parent, reply) => {
                    match owner.complete_and_advance_action(|s| { s.close_nested(&parent)?; Ok(None) }) {
                        Ok(action) => {
                            closes.closed.insert(parent.operation.clone());
                            closing.push((parent, reply));
                            ready = Some(action);
                        },
                        Err(e) => { yield Output::Error(e); return; }
                    }
                }
                OperationItem::Complete(effect, mut completion) => {
                    let effect = *effect;
                    if matches!(effect, OperationEffect::Model { .. } | OperationEffect::PrepareContext(_)) { model_cancel.take(); }
                    if let (OperationEffect::Execute(dispatch), Completion::Tool(ToolOutcome::Completed { value, .. })) = (&effect, &mut *completion) {
                        // The kernel does not keep the result value of a nested call.
                        // Take the value only for a dispatch of a nested record.
                        if let Some(waiter) = waiters.iter_mut().find(|w| w.call == dispatch.grant.call.id) {
                            let nested = runtime.snapshot_shared().is_ok_and(|state| {
                                state.siblings(&waiter.parent).any(|n| n.execution.as_ref() == Some(&dispatch.operation))
                            });
                            if nested { waiter.value = Some(std::mem::take(value)); }
                        }
                    }
                    match complete(&owner, &observer, &mut closes, effect, *completion) {
                        Ok(action) => ready = Some(action),
                        Err(e) => { yield Output::Error(e); return; }
                    }
                }
            }
        }
    }
}

fn authorization_live(state: &Checkpoint, operation: &OperationId, revision: &str) -> bool {
    state.authorization_live(operation, revision)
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

/// Apply only the host's answer. Scheduling remains in Checkpoint::advance;
/// model failure may itself reserve a retry or a stream-resolution ticket.
fn apply_completion(
    state: &mut Checkpoint,
    effect: OperationEffect,
    completion: Completion,
) -> Result<Option<NextAction>, Error> {
    if let OperationEffect::Authorize {
        operation,
        policy_revision,
        ..
    } = &effect
    {
        // A revision can commit while the host supplies its answer.
        if !authorization_live(state, operation, policy_revision) {
            return Ok(None);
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
            return Ok(keep_model_reservation(
                state.model_failure_action(&operation, failure)?,
            ));
        }
        (OperationEffect::Model { operation, .. }, Completion::ModelOverflow(failure)) => {
            return Ok(keep_model_reservation(
                state.model_overflow_action(&operation, failure)?,
            ));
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
        (OperationEffect::Execute(dispatch), Completion::Tool(result)) => {
            state.tool_result(&dispatch, result)?;
        }
        _ => {
            return Err(Error::Operation(
                "host returned the wrong effect completion".into(),
            ))
        }
    }
    Ok(None)
}

fn schedule_operation<H: Host>(
    host: Arc<H>,
    effect: OperationEffect,
    snapshot: Checkpoint,
    delay: u64,
    model_cancel: &mut Option<oneshot::Sender<()>>,
) -> impl Stream<Item = OperationItem<H::Event>> {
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

fn perform_operation<H: Host>(
    host: Arc<H>,
    effect: OperationEffect,
    snapshot: Checkpoint,
    delay: u64,
    cancel: Option<oneshot::Receiver<()>>,
) -> impl Stream<Item = OperationItem<H::Event>> {
    async_stream::stream! {
        let mut progress = match &effect {
            OperationEffect::Model {operation,..} => Some(host.model_progress(operation)),
            _ => None,
        };
        let cancel = async move {
            match cancel {
                Some(receiver) => {
                    if receiver.await.is_err() { futures::future::pending::<()>().await; }
                }
                None => futures::future::pending::<()>().await,
            }
        }.fuse();
        futures::pin_mut!(cancel);
        if delay != 0 {
            let wait = host.delay(delay).fuse();
            futures::pin_mut!(wait);
            futures::select_biased! {
                _ = cancel => {
                    let partial = progress.take().map(ModelProgress::interrupted).unwrap_or_default();
                    let completion = interrupted_completion(&effect, partial, "model operation cancelled");
                    yield OperationItem::Complete(Box::new(effect), Box::new(completion));
                    return;
                },
                _ = wait => {},
            }
        }
        // A Cancel can arrive after intent commit but before the first poll.
        // Do not construct the host request in that case.
        futures::select_biased! {
            _ = cancel => {
                let partial = progress.take().map(ModelProgress::interrupted).unwrap_or_default();
                let completion = interrupted_completion(&effect, partial, "model operation cancelled");
                yield OperationItem::Complete(Box::new(effect), Box::new(completion));
                return;
            },
            default => {},
        }
        let mut stream = Box::pin(host.perform(effect.clone().into(), snapshot));
        // Made at the first nested frame. Most executions make no nested call.
        let mut parent: Option<Arc<Dispatch>> = None;
        loop {
            let next = stream.next().fuse();
            futures::pin_mut!(next);
            let frame = futures::select_biased! {
                _ = cancel => {
                    // Drop the provider stream before reporting cancellation.
                    // A blocking host can still drain its started request, but
                    // its late answer cannot enter this operation again.
                    drop(stream);
                    let partial = progress.take().map(ModelProgress::interrupted).unwrap_or_default();
                    let completion = interrupted_completion(&effect, partial, "model operation cancelled");
                    yield OperationItem::Complete(Box::new(effect), Box::new(completion));
                    return;
                },
                frame = next => frame,
            };
            let Some(frame) = frame else { break; };
            match frame {
                Frame::Output(event) => {
                    if let Some(observer) = &mut progress {
                        observer.observe(&event);
                    }
                    yield OperationItem::Output(event);
                }
                frame @ (Frame::Nested(_) | Frame::CloseNested(_) | Frame::CloseNestedList(_)) => {
                    let OperationEffect::Execute(dispatch) = &effect else {
                        drop(stream);
                        yield OperationItem::Misuse("only a tool execution can make a nested call");
                        return;
                    };
                    let parent = parent.get_or_insert_with(|| Arc::new(dispatch.clone())).clone();
                    match frame {
                        Frame::Nested(request) => yield OperationItem::Nested(parent, request),
                        Frame::CloseNested(done) => yield OperationItem::CloseNested(parent, CloseReply::Done(done)),
                        Frame::CloseNestedList(list) => yield OperationItem::CloseNested(parent, CloseReply::List(list)),
                        _ => {}
                    }
                }
                Frame::Complete(completion) => {
                    // A terminal receipt needs neither an interruption fold nor
                    // a host stream. Release both before committing the receipt
                    // and draining its events, not on a later poll.
                    drop(progress);
                    drop(stream);
                    yield OperationItem::Complete(Box::new(effect), completion);
                    return;
                }
            }
        }
        drop(stream);
        // Live host EOF produces one terminal receipt. A retired ticket ends outside this stream.
        let completion = match &effect {
            OperationEffect::Model { .. } => {
                let partial = progress.map(ModelProgress::interrupted).unwrap_or_default();
                Completion::Model(Err(partial.failure("model stream ended without completion")))
            },
            OperationEffect::PrepareContext(_) => Completion::Context(Err(PreparationFailure { reason: "context preparation ended without completion".into(), continue_on_failure: false })),
            OperationEffect::Authorize { .. } => Completion::Authorization(Authorization::Refused(SuppressionCause::AuthorizationUnavailable)),
            OperationEffect::Execute(_) => Completion::Tool(ToolOutcome::Uncertain { reason: "tool stream ended without a known outcome".into() }),
            OperationEffect::ResolveStream { .. } => Completion::StreamResolutionFailed("stream resolution ended without acknowledgment".into()),
        };
        yield OperationItem::Complete(Box::new(effect), Box::new(completion));
    }
}

fn interrupted_completion(
    effect: &OperationEffect,
    partial: InterruptedOutput,
    reason: &str,
) -> Completion {
    if matches!(effect, OperationEffect::PrepareContext(_)) {
        Completion::Context(Err(PreparationFailure {
            reason: reason.into(),
            continue_on_failure: false,
        }))
    } else {
        Completion::Model(Err(partial.failure(reason)))
    }
}

#[cfg(test)]
#[path = "runner_composition_tests.rs"]
mod composition_tests;
