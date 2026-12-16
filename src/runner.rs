//! Shared async effect runner. Host streams implement exactly one operation;
//! they do not decide whether to request another model round or dispatch tools.
use crate::{
    checkpoint::{Checkpoint, Effect, NextAction, OperationEffect},
    context::ContextAnswer,
    protocol::*,
    store::{Owner, Runtime},
};
use futures::{channel::oneshot, stream::SelectAll, FutureExt, Stream, StreamExt};
use std::{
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

pub enum Frame<E> {
    /// Presentation-only delta/progress. Never used as model context or control.
    Output(E),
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
    Complete(Box<OperationEffect>, Box<Completion>),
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
                OperationItem::Complete(effect, completion) => {
                    let effect = *effect;
                    if matches!(effect, OperationEffect::Model { .. } | OperationEffect::PrepareContext(_)) { model_cancel.take(); }
                    match owner.complete_and_advance_action(|s| apply_completion(s, effect, *completion)) {
                        Ok(action) => {
                            observer.after_completion_committed(&runtime, &action);
                            ready = Some(action);
                        },
                        Err(e) => { yield Output::Error(e); return; }
                    }
                }
            }
        }
    }
}

fn authorization_live(state: &Checkpoint, operation: &OperationId, revision: &str) -> bool {
    state.authorization_index(operation, revision).is_some()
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
