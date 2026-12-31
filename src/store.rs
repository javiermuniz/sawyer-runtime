//! Transaction boundary shared by admission, dispatch, completion and recovery.
use crate::{
    checkpoint::{Checkpoint, Effect, NextAction, OperationEffect, Phase},
    delta::CheckpointDelta,
    protocol::*,
};
use futures::task::AtomicWaker;
use std::collections::BTreeSet;
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering},
    Arc, Mutex, MutexGuard, Weak,
};

/// A host store commits atomically and durably before returning success. A
/// failure has an unknown commit outcome and fences this handle until reopen.
/// Hostile container mounts must use the host's confined storage implementation.
pub trait Store: Send {
    fn durability(&self) -> Durability;
    /// Check a host binding even when an operation would not write anything.
    /// This is a memory-only check under the runtime lock: no disk I/O and no
    /// reverse host-to-runtime lock acquisition. A refusal fences this handle.
    /// Stores without a separately revocable binding need no additional check.
    fn validate_access(&self) -> Result<(), Error> {
        Ok(())
    }
    fn commit(&mut self, checkpoint: &Checkpoint) -> Result<(), Error>;
    /// Retain the exact committed allocation when the host keeps an in-memory
    /// checkpoint too. Other stores keep their existing borrowed commit API.
    fn commit_shared(&mut self, checkpoint: &Arc<Checkpoint>) -> Result<(), Error> {
        self.commit(checkpoint)
    }
    /// Commit a deletion tombstone certified by a Cancel control in `checkpoint`.
    fn commit_delete(
        &mut self,
        _checkpoint: &Arc<Checkpoint>,
        _cancel_id: &Id,
    ) -> Result<(), Error> {
        Err(Error::Operation("store does not support delete".into()))
    }
}

/// Call and latency counters recorded by [`MeteredStore`].
#[cfg(any(test, feature = "test-support"))]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct StoreMetricsSnapshot {
    pub calls: u64,
    pub nanos: u64,
}

/// Decorator store that records commit count and elapsed time without globals.
#[cfg(any(test, feature = "test-support"))]
pub struct MeteredStore<S> {
    inner: S,
    calls: Arc<AtomicU64>,
    nanos: Arc<AtomicU64>,
}

#[cfg(any(test, feature = "test-support"))]
impl<S> MeteredStore<S> {
    pub fn new(inner: S) -> (Self, MeteredStoreHandle) {
        let calls = Arc::new(AtomicU64::new(0));
        let nanos = Arc::new(AtomicU64::new(0));
        (
            Self {
                inner,
                calls: calls.clone(),
                nanos: nanos.clone(),
            },
            MeteredStoreHandle { calls, nanos },
        )
    }

    fn record(&self, elapsed: std::time::Duration) {
        self.calls.fetch_add(1, Ordering::Relaxed);
        self.nanos.fetch_add(
            u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
    }
}

#[cfg(any(test, feature = "test-support"))]
#[derive(Clone)]
pub struct MeteredStoreHandle {
    calls: Arc<AtomicU64>,
    nanos: Arc<AtomicU64>,
}

#[cfg(any(test, feature = "test-support"))]
impl MeteredStoreHandle {
    pub fn snapshot(&self) -> StoreMetricsSnapshot {
        StoreMetricsSnapshot {
            calls: self.calls.load(Ordering::Relaxed),
            nanos: self.nanos.load(Ordering::Relaxed),
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl<S: Store> Store for MeteredStore<S> {
    fn durability(&self) -> Durability {
        self.inner.durability()
    }
    fn validate_access(&self) -> Result<(), Error> {
        self.inner.validate_access()
    }
    fn commit(&mut self, checkpoint: &Checkpoint) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let result = self.inner.commit(checkpoint);
        self.record(started.elapsed());
        result
    }
    fn commit_shared(&mut self, checkpoint: &Arc<Checkpoint>) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let result = self.inner.commit_shared(checkpoint);
        self.record(started.elapsed());
        result
    }
    fn commit_delete(&mut self, checkpoint: &Arc<Checkpoint>, cancel_id: &Id) -> Result<(), Error> {
        let started = std::time::Instant::now();
        let result = self.inner.commit_delete(checkpoint, cancel_id);
        self.record(started.elapsed());
        result
    }
}

/// Exclusive host-opened lane file. Explicit unlock matters on Unix: a child
/// between fork and exec can temporarily retain the same open-file description.
/// Closing only our descriptor would leave its lock alive until the child exits.
pub struct Lease(std::fs::File);

impl Lease {
    pub fn acquire(file: std::fs::File) -> Result<Self, Error> {
        file.try_lock().map_err(|e| match e {
            std::fs::TryLockError::WouldBlock => Error::Busy,
            std::fs::TryLockError::Error(e) => Error::Storage(e.to_string()),
        })?;
        Ok(Self(file))
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        let _ = self.0.unlock();
    }
}

struct Inner {
    checkpoint: Arc<Checkpoint>,
    store: Box<dyn Store>,
    fenced: bool,
}

enum Commit<'a> {
    IfChanged,
    Delete(Id),
    Deliver(&'a Mutex<BTreeSet<Id>>, Vec<Id>),
}

struct Shared {
    inner: Mutex<Inner>,
    owner: AtomicBool,
    revision: AtomicU64,
    wakers: Mutex<Vec<Weak<AtomicWaker>>>,
}

impl Shared {
    fn lock(&self) -> Result<MutexGuard<'_, Inner>, Error> {
        let mut inner = self
            .inner
            .lock()
            .map_err(|_| Error::Storage("poisoned lane".into()))?;
        if inner.fenced {
            return Err(Error::Storage(
                "runtime access failed; reopen required".into(),
            ));
        }
        if let Err(error) = inner.store.validate_access() {
            inner.fenced = true;
            self.publish(inner);
            return Err(error);
        }
        Ok(inner)
    }

    // A fence must also wake the owner. This revision is not a durable receipt.
    fn publish(&self, inner: MutexGuard<'_, Inner>) {
        self.revision.fetch_add(1, Ordering::SeqCst);
        drop(inner);
        self.notify();
    }

    fn transaction<'a, T>(
        &self,
        edit: impl FnOnce(
            &Checkpoint,
            &mut Checkpoint,
            Durability,
        ) -> Result<(T, Option<Commit<'a>>), Error>,
    ) -> Result<T, Error> {
        let mut inner = self.lock()?;
        let mut next = (*inner.checkpoint).clone();
        let (result, commit) = edit(&inner.checkpoint, &mut next, inner.store.durability())?;
        let Some(commit) = commit else {
            drop(inner);
            return Ok(result);
        };
        if matches!(commit, Commit::IfChanged) && next == *inner.checkpoint {
            drop(inner);
            return Ok(result);
        }
        next.validate()?;
        let next = Arc::new(next);
        let saved = match commit {
            Commit::Delete(cancel_id) => {
                if !next
                    .controls
                    .iter()
                    .any(|c| c.id == cancel_id && matches!(c.kind, ControlKind::Cancel))
                {
                    return Err(Error::Operation(
                        "deletion has no Cancel disposition".into(),
                    ));
                }
                inner.store.commit_delete(&next, &cancel_id)
            }
            Commit::Deliver(receipts, ids) => {
                // Lock the lane before the receipts. Never grant permission on a failed commit.
                let mut receipts = receipts
                    .lock()
                    .map_err(|_| Error::Storage("poisoned child receipts".into()))?;
                inner.store.commit_shared(&next).map(|()| {
                    receipts.extend(ids);
                })
            }
            Commit::IfChanged => inner.store.commit_shared(&next),
        };
        if let Err(error) = saved {
            inner.fenced = true;
            self.publish(inner);
            return Err(error);
        }
        let previous = std::mem::replace(&mut inner.checkpoint, next);
        self.publish(inner);
        drop(previous);
        Ok(result)
    }

    fn notify(&self) {
        let active: Vec<_> = {
            let mut registered = self.wakers.lock().unwrap_or_else(|e| e.into_inner());
            registered.retain(|waker| waker.strong_count() > 0);
            registered.iter().filter_map(Weak::upgrade).collect()
        };
        // Wake outside the notification mutex. A waiter can be polled/dropped
        // by its executor as soon as it is notified.
        for waker in active {
            waker.wake();
        }
    }
}

struct Listener<'a> {
    shared: &'a Shared,
    waker: Arc<AtomicWaker>,
}
impl Drop for Listener<'_> {
    fn drop(&mut self) {
        let identity = Arc::downgrade(&self.waker);
        self.shared
            .wakers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|waker| waker.strong_count() > 0 && !waker.ptr_eq(&identity));
    }
}

#[derive(Clone)]
pub struct Runtime(Arc<Shared>);

impl Runtime {
    /// Initialize a store with the supplied image, committing it before use.
    pub fn open(checkpoint: Checkpoint, store: Box<dyn Store>) -> Result<Self, Error> {
        Self::open_checkpoint(Arc::new(checkpoint), store, true)
    }

    /// Reopen a committed journal in a trace driver, under its exclusive lease.
    #[cfg(feature = "test-support")]
    pub fn reopen_for_test(checkpoint: Checkpoint, store: Box<dyn Store>) -> Result<Self, Error> {
        Self::open_checkpoint(Arc::new(checkpoint), store, false)
    }

    pub(crate) fn open_checkpoint(
        mut checkpoint: Arc<Checkpoint>,
        mut store: Box<dyn Store>,
        require_commit: bool,
    ) -> Result<Self, Error> {
        let recover = checkpoint.needs_recovery();
        if recover {
            Arc::make_mut(&mut checkpoint).recover()?;
        } else {
            checkpoint.validate()?;
        }
        let keep = checkpoint.retained_tool_rounds();
        if require_commit || recover || keep.is_some() {
            if let Some(keep) = keep {
                Arc::make_mut(&mut checkpoint).retain_tool_rounds(&keep);
            }
            store.commit_shared(&checkpoint)?;
        } else {
            store.validate_access()?;
        }
        Ok(Self(Arc::new(Shared {
            inner: Mutex::new(Inner {
                checkpoint,
                store,
                fenced: false,
            }),
            owner: AtomicBool::new(false),
            revision: AtomicU64::new(0),
            wakers: Mutex::new(Vec::new()),
        })))
    }

    pub fn snapshot(&self) -> Result<Checkpoint, Error> {
        self.snapshot_shared()
            .map(|checkpoint| (*checkpoint).clone())
    }

    /// An immutable view of the exact allocation held by the store and runtime.
    pub fn snapshot_shared(&self) -> Result<Arc<Checkpoint>, Error> {
        Ok(self.0.lock()?.checkpoint.clone())
    }

    /// Pair authorization checks with the exact revision of their snapshot.
    pub(crate) fn snapshot_with_revision(&self) -> Result<(Arc<Checkpoint>, u64), Error> {
        let inner = self.0.lock()?;
        Ok((inner.checkpoint.clone(), self.revision()))
    }

    pub fn transaction<T>(
        &self,
        f: impl FnOnce(&mut Checkpoint) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.transaction_with_durability(|state, _| f(state))
    }

    /// Run one atomic transaction with the store's durability contract under a single lock.
    pub fn transaction_with_durability<T>(
        &self,
        f: impl FnOnce(&mut Checkpoint, Durability) -> Result<T, Error>,
    ) -> Result<T, Error> {
        self.0
            .transaction(|_, next, durability| Ok((f(next, durability)?, Some(Commit::IfChanged))))
    }

    /// Commit a typed delete tombstone certified by a Cancel control in one transaction.
    pub(crate) fn transaction_delete(
        &self,
        f: impl FnOnce(&mut Checkpoint, Durability) -> Result<(Receipt, Id), Error>,
    ) -> Result<Receipt, Error> {
        self.0.transaction(|_, next, durability| {
            let (receipt, cancel_id) = f(next, durability)?;
            Ok((receipt, Some(Commit::Delete(cancel_id))))
        })
    }

    pub fn admit(&self, control: AdmittedControl) -> Result<Receipt, Error> {
        self.transaction_with_durability(|state, durability| state.admit(control, durability))
    }

    /// Host transactions that combine admission with their own durable facts
    /// must report the actual store contract, rather than mint stronger receipts.
    pub fn durability(&self) -> Result<Durability, Error> {
        Ok(self.0.lock()?.store.durability())
    }

    pub fn dismiss_control(&self, request: AdmittedDismissal) -> Result<DismissalRecord, Error> {
        self.transaction_with_durability(|state, durability| {
            state.dismiss_control(request, durability)
        })
    }

    /// Only the supervising host creates and retains this capability, once per
    /// supervisor. Separate calls create independent receipt sets.
    /// Volatile permission for the host supervising background work of this
    /// runtime. Another open, including one of the same lane, cannot reuse it.
    pub fn continuations(&self) -> Continuations {
        Continuations {
            runtime: Arc::downgrade(&self.0),
            receipts: Default::default(),
        }
    }

    /// Backwards-compatible alias for [`Self::continuations`].
    pub fn child_continuations(&self) -> ChildContinuations {
        self.continuations()
    }

    pub fn claim(&self) -> Result<Owner, Error> {
        self.0
            .owner
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .map_err(|_| Error::Busy)?;
        match self.transaction(Checkpoint::claim_owner) {
            Ok(token) => Ok(Owner {
                runtime: self.clone(),
                token,
                follow_up_pacing: None,
                children: None,
                released_follow_ups: BTreeSet::new(),
                released: false,
            }),
            Err(error) => {
                self.0.owner.store(false, Ordering::SeqCst);
                Err(error)
            }
        }
    }

    /// Drain an owned, cancelled lane to a terminal phase without external capabilities.
    ///
    /// This method releases `owner` before returning. It accepts only local kernel
    /// transitions and `StreamResolution::Keep` acknowledgments.
    pub fn settle_cancelled(
        &self,
        owner: Owner,
        policy_revision: Option<&str>,
    ) -> Result<Terminal, Error> {
        if !Arc::ptr_eq(&owner.runtime.0, &self.0) {
            return Err(Error::StaleOwner);
        }
        let terminal = owner.settle_cancelled(policy_revision)?;
        owner.release()?;
        Ok(terminal)
    }

    /// A fence is permanent for this handle. Hosts may reload the authoritative
    /// store only after its owner stops, then create a new Runtime.
    pub fn fenced(&self) -> bool {
        self.0.inner.lock().map_or(true, |inner| inner.fenced)
    }

    pub fn revision(&self) -> u64 {
        self.0.revision.load(Ordering::SeqCst)
    }

    /// Every waiter is notified independently. Register before rechecking the
    /// revision: a commit before the first poll also completes this wait.
    pub async fn changed(&self, revision: u64) {
        let listener = Listener {
            shared: &self.0,
            waker: Arc::new(AtomicWaker::new()),
        };
        {
            let mut registered = self.0.wakers.lock().unwrap_or_else(|e| e.into_inner());
            registered.retain(|waker| waker.strong_count() > 0);
            registered.push(Arc::downgrade(&listener.waker));
        }
        futures::future::poll_fn(|cx| {
            listener.waker.register(cx.waker());
            if self.revision() != revision {
                std::task::Poll::Ready(())
            } else {
                std::task::Poll::Pending
            }
        })
        .await
    }
}

/// A live host's preference for how many queued follow-ups enter the next
/// model request. One-at-a-time tightens the stored policy. Turning it off
/// restores the batch size allowed by that policy.
#[derive(Clone)]
pub struct FollowUpPacing(Arc<AtomicBool>);

impl FollowUpPacing {
    pub fn new(one_at_a_time: bool) -> Self {
        Self(Arc::new(AtomicBool::new(one_at_a_time)))
    }

    pub fn set_one_at_a_time(&self, enabled: bool) {
        self.0.store(enabled, Ordering::SeqCst);
    }

    pub fn one_at_a_time(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }
}

/// A receipt here can fund one continuation only while it is live, pending,
/// and eligible in the durable control log. Ordinary admission cannot add it.
#[derive(Clone)]
pub struct Continuations {
    runtime: Weak<Shared>,
    receipts: Arc<Mutex<BTreeSet<Id>>>,
}
/// Compatibility alias for [`Continuations`].
pub type ChildContinuations = Continuations;
impl Continuations {
    /// The supervising host verifies its child and records delivery with the
    /// observation in one transaction. A replay returns None and creates no
    /// permission. The model never calls this entry.
    pub fn deliver(
        &self,
        prepare: impl FnOnce(&mut Checkpoint) -> Result<Option<AdmittedControl>, Error>,
    ) -> Result<Option<Receipt>, Error> {
        let shared = self.runtime.upgrade().ok_or(Error::StaleOwner)?;
        shared.transaction(|_, next, durability| {
            let Some(control) = prepare(next)? else {
                return Ok((None, None));
            };
            if !matches!(control.kind, ControlKind::Observation(_))
                || next.controls.iter().any(|c| c.id == control.id)
            {
                return Err(Error::Admission);
            }
            let receipt = next.admit(control, durability)?;
            let commit = Commit::Deliver(&self.receipts, vec![receipt.id.clone()]);
            Ok((Some(receipt), Some(commit)))
        })
    }

    /// Commit a batch of observation controls in one atomic transaction.
    /// Each entry pairs an observation control with a flag that enables waking.
    pub fn deliver_batch<R>(
        &self,
        prepare: impl FnOnce(&mut Checkpoint) -> Result<(R, Vec<(AdmittedControl, bool)>), Error>,
    ) -> Result<(R, bool), Error> {
        let shared = self.runtime.upgrade().ok_or(Error::StaleOwner)?;
        shared.transaction(|current, next, durability| {
            let (result, controls) = prepare(next)?;
            let mut wake_ids = Vec::new();
            for (control, wake) in controls {
                if !matches!(control.kind, ControlKind::Observation(_))
                    || next.controls.iter().any(|c| c.id == control.id)
                {
                    return Err(Error::Admission);
                }
                let receipt = next.admit(control, durability.clone())?;
                if wake {
                    wake_ids.push(receipt.id);
                }
            }
            let woke = !wake_ids.is_empty();
            let commit = if woke {
                Some(Commit::Deliver(&self.receipts, wake_ids))
            } else if next != current {
                Some(Commit::IfChanged)
            } else {
                None
            };
            Ok(((result, woke), commit))
        })
    }

    /// The predictor and the subsequent claim recheck the same eligible ids.
    pub fn successor_blocker(&self) -> Result<Option<SuccessorBlock>, Error> {
        let runtime = Runtime(self.runtime.upgrade().ok_or(Error::StaleOwner)?);
        let image = runtime.snapshot_shared()?;
        let receipts = self
            .receipts
            .lock()
            .map_err(|_| Error::Storage("poisoned child receipts".into()))?;
        Ok(image.successor_blocker_with_children(&receipts))
    }
}

/// Exclusive execution ownership, independent of control admission.
pub struct Owner {
    runtime: Runtime,
    token: OwnerToken,
    follow_up_pacing: Option<FollowUpPacing>,
    children: Option<ChildContinuations>,
    released_follow_ups: BTreeSet<Id>,
    released: bool,
}
impl Owner {
    /// The admission handle for this exact owner. It carries no execution token;
    /// obtaining it cannot claim another runner while this owner remains live.
    pub fn runtime(&self) -> Runtime {
        self.runtime.clone()
    }

    pub fn token(&self) -> &OwnerToken {
        &self.token
    }

    /// Bind this owner to a process preference. A new claim starts with the
    /// stored policy. Changing the preference does not admit input or wake work.
    pub fn set_follow_up_pacing(&mut self, pacing: FollowUpPacing) {
        self.follow_up_pacing = Some(pacing);
    }

    pub fn use_continuations(&mut self, continuations: &Continuations) -> Result<(), Error> {
        if !continuations
            .runtime
            .ptr_eq(&Arc::downgrade(&self.runtime.0))
        {
            return Err(Error::StaleOwner);
        }
        self.children = Some(continuations.clone());
        Ok(())
    }

    pub fn use_child_continuations(&mut self, children: &ChildContinuations) -> Result<(), Error> {
        self.use_continuations(children)
    }

    fn with_child_receipts<T>(
        &self,
        state: &mut Checkpoint,
        f: impl FnOnce(&mut Checkpoint, &BTreeSet<Id>) -> Result<T, Error>,
    ) -> Result<T, Error> {
        let Some(children) = &self.children else {
            return f(state, &BTreeSet::new());
        };
        let mut receipts = children
            .receipts
            .lock()
            .map_err(|_| Error::Storage("poisoned child receipts".into()))?;
        receipts.retain(|id| {
            state
                .controls
                .iter()
                .any(|c| c.id == *id && !c.applied && !c.closed)
        });
        f(state, &receipts)
    }

    pub(crate) fn has_ready_effect(&self, state: &Checkpoint) -> Result<bool, Error> {
        state.has_ready_effect(&self.token)
    }

    pub(crate) fn advance_checkpoint(&self, state: &mut Checkpoint) -> Result<NextAction, Error> {
        let one = self
            .follow_up_pacing
            .as_ref()
            .is_some_and(FollowUpPacing::one_at_a_time);
        self.with_child_receipts(state, |state, children| {
            state.advance_with_pacing(&self.token, one, &self.released_follow_ups, children)
        })
    }

    pub fn advance(&self) -> Result<Effect, Error> {
        self.advance_action().map(Effect::from)
    }

    /// Advance this owned lane and return a typed [`NextAction`].
    pub fn advance_action(&self) -> Result<NextAction, Error> {
        self.runtime
            .transaction(|state| self.advance_checkpoint(state))
    }

    /// Commit one completion and its next reservation with no intervening actor.
    /// A completion that already reserves an effect returns it directly.
    /// If the next reservation fails, the completion still commits before the
    /// error returns. The intermediate state is never observed or persisted on
    /// success, and no external operation belongs inside this closure.
    pub fn complete_and_advance(
        &self,
        complete: impl FnOnce(&mut Checkpoint) -> Result<Option<Effect>, Error>,
    ) -> Result<Effect, Error> {
        self.complete_and_advance_action(|state| Ok(((), complete(state)?.map(NextAction::from))))
            .map(|((), action)| Effect::from(action))
    }

    /// Commit one completion and reserve the next typed [`NextAction`] atomically.
    /// Return the closure value only after the transaction succeeds.
    pub fn complete_and_advance_action<T>(
        &self,
        complete: impl FnOnce(&mut Checkpoint) -> Result<(T, Option<NextAction>), Error>,
    ) -> Result<(T, NextAction), Error> {
        self.runtime.0.transaction(|before, state, _| {
            if !state.owns(&self.token) {
                return Err(Error::StaleOwner);
            }
            let (value, reserved) = complete(state)?;
            if let Some(action) = reserved {
                return Ok((Ok((value, action)), Some(Commit::IfChanged)));
            }
            // Save only the completion changes. Rebuild the completion only if
            // reservation or validation fails after pairing results or applying controls.
            let completion = CheckpointDelta::between(before, state)?;
            let result = self.advance_checkpoint(state).and_then(|action| {
                state.validate()?;
                Ok((value, action))
            });
            if result.is_err() {
                *state = completion.apply(before)?;
            }
            Ok((result, Some(Commit::IfChanged)))
        })?
    }

    /// Drain a cancelled lane to a terminal phase while keeping ownership alive.
    /// Call [`Owner::release`] or [`Owner::release_with`] afterward to release ownership.
    pub fn settle_cancelled(&self, policy_revision: Option<&str>) -> Result<Terminal, Error> {
        let initial = self.runtime.snapshot_shared()?;
        if policy_revision.is_some_and(|revision| revision != initial.policy_revision) {
            return Err(Error::Operation(
                "policy revision does not match the session".into(),
            ));
        }
        if let Phase::Terminal(terminal) = &initial.phase {
            return Ok(terminal.clone());
        }
        if !initial.cancel_requested {
            return Err(Error::Operation(
                "settlement requires a cancelled lane".into(),
            ));
        }
        let mut next = self.advance_action()?;
        loop {
            match next {
                NextAction::Finished(terminal) => return Ok(terminal),
                NextAction::Perform(OperationEffect::ResolveStream {
                    operation,
                    resolution: StreamResolution::Keep,
                    ..
                }) => {
                    (_, next) = self.complete_and_advance_action(|state| {
                        Ok((state.stream_resolved(&operation)?, None))
                    })?;
                }
                NextAction::Perform(OperationEffect::ResolveStream {
                    resolution: StreamResolution::Reset,
                    ..
                }) => {
                    return Err(Error::Operation(
                        "stream reset is unsupported during settlement".into(),
                    ));
                }
                NextAction::Perform(_) => {
                    return Err(Error::Operation(
                        "settlement attempted external work".into(),
                    ));
                }
                NextAction::Wait => {
                    return Err(Error::Operation(
                        "cancelled lane could not settle without waiting".into(),
                    ));
                }
            }
        }
    }

    fn release_inner(&mut self) -> Result<(), Error> {
        if self.released {
            return Ok(());
        }
        self.released = true;
        struct ClearOwner<'a>(&'a AtomicBool);
        impl Drop for ClearOwner<'_> {
            fn drop(&mut self) {
                self.0.store(false, Ordering::SeqCst);
            }
        }
        let _clear = ClearOwner(&self.runtime.0.owner);
        self.runtime
            .transaction(|state| state.release_owner(&self.token))
    }

    /// Release ownership synchronously and return any store commit error.
    pub fn release(mut self) -> Result<(), Error> {
        self.release_inner()
    }

    /// Offload durable owner release to a caller-provided blocking runner.
    /// If the runner drops the work closure without running it, `Drop` still
    /// releases ownership.
    pub async fn release_with<F, Fut>(self, run_blocking: F) -> Result<(), Error>
    where
        F: FnOnce(Box<dyn FnOnce() -> Result<(), Error> + Send>) -> Fut,
        Fut: std::future::Future<Output = Result<(), Error>>,
    {
        run_blocking(Box::new(move || self.release())).await
    }

    pub fn start_successor(&mut self) -> Result<bool, Error> {
        self.start_successor_or_wait()
            .map(|reason| reason.is_none())
    }

    /// Start and configure one fresh successor atomically. A refusal or failed
    /// commit changes neither the durable run nor this owner's token.
    pub fn start_successor_with_limits(
        &mut self,
        limits: crate::protocol::Limits,
    ) -> Result<bool, Error> {
        self.start_successor_with_follow_ups(limits, BTreeSet::new())
    }

    /// Release the explicitly chosen, previously admitted follow-ups with the
    /// new prompt, in admission order. The choice lives only on this owner.
    pub fn start_successor_with_follow_ups(
        &mut self,
        limits: crate::protocol::Limits,
        follow_ups: BTreeSet<Id>,
    ) -> Result<bool, Error> {
        self.start_successor_configured(Some(limits), follow_ups, true)
            .map(|reason| reason.is_none())
    }

    /// Start from an explicit release of previously held messages. Selected
    /// follow-ups join this owner's first request in their admission order,
    /// even when the user did not supply a new prompt.
    pub fn start_successor_from_held(
        &mut self,
        limits: crate::protocol::Limits,
        follow_ups: BTreeSet<Id>,
    ) -> Result<bool, Error> {
        self.start_successor_configured(Some(limits), follow_ups, false)
            .map(|reason| reason.is_none())
    }

    /// Capture a refusal in the same transaction as the successor decision.
    /// Admission after this commit can change eligibility before another read.
    pub(crate) fn start_successor_or_wait(&mut self) -> Result<Option<SuccessorBlock>, Error> {
        self.start_successor_configured(None, BTreeSet::new(), false)
    }

    fn start_successor_configured(
        &mut self,
        limits: Option<crate::protocol::Limits>,
        follow_ups: BTreeSet<Id>,
        require_later_prompt: bool,
    ) -> Result<Option<SuccessorBlock>, Error> {
        let mut token = self.token.clone();
        let reason = self.runtime.transaction(|state| {
            self.with_child_receipts(state, |state, children| {
                if state.start_successor_with_children(&mut token, children)? {
                    if !follow_ups.is_empty() {
                        let mut matched = 0;
                        let mut prompt_after_selection = false;
                        for control in state
                            .controls
                            .iter()
                            .filter(|c| c.run == token.run && !c.closed && !c.applied)
                        {
                            match &control.kind {
                                ControlKind::FollowUp(_) if follow_ups.contains(&control.id) => {
                                    matched += 1
                                }
                                ControlKind::Steer(_) if matched == follow_ups.len() => {
                                    prompt_after_selection = true
                                }
                                _ => {}
                            }
                        }
                        if matched != follow_ups.len() {
                            return Err(Error::Operation(
                                "selected follow-up is not pending in this run".into(),
                            ));
                        }
                        if require_later_prompt && !prompt_after_selection {
                            return Err(Error::Operation(
                                "released follow-ups must precede a pending prompt".into(),
                            ));
                        }
                    }
                    if let Some(limits) = limits {
                        state.configure_run_limits(&token, limits)?;
                    }
                    Ok(None)
                } else {
                    state
                        .successor_blocker_with_children(children)
                        .map(Some)
                        .ok_or_else(|| Error::Operation("missing successor refusal".into()))
                }
            })
        })?;
        if reason.is_none() {
            self.token = token;
            self.released_follow_ups = follow_ups;
        }
        Ok(reason)
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        if !self.released {
            let _ = self.release_inner();
        }
    }
}

/// Test-only durability; receipts explicitly say `Volatile`.
#[derive(Default)]
pub struct MemoryStore;
impl Store for MemoryStore {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, _: &Checkpoint) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(test)]
#[path = "wake_tests.rs"]
mod wake_tests;

#[cfg(test)]
mod sharing_tests {
    use super::*;
    use serde_json::json;

    struct RetainingStore {
        saved: Arc<Mutex<Option<Arc<Checkpoint>>>>,
        fail: Arc<AtomicBool>,
    }
    impl Store for RetainingStore {
        fn durability(&self) -> Durability {
            Durability::Volatile
        }
        fn commit(&mut self, _: &Checkpoint) -> Result<(), Error> {
            panic!("runtime must use the shared allocation")
        }
        fn commit_shared(&mut self, cp: &Arc<Checkpoint>) -> Result<(), Error> {
            if self.fail.load(Ordering::SeqCst) {
                return Err(Error::Storage("injected failure".into()));
            }
            *self.saved.lock().unwrap() = Some(cp.clone());
            Ok(())
        }
    }
    #[test]
    fn store_and_runtime_share_each_commit_and_failed_candidate_cannot_mutate_readers() {
        let saved = Arc::new(Mutex::new(None));
        let fail = Arc::new(AtomicBool::new(false));
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(RetainingStore {
                saved: saved.clone(),
                fail: fail.clone(),
            }),
        )
        .unwrap();
        let first = runtime.snapshot_shared().unwrap();
        assert!(Arc::ptr_eq(&first, saved.lock().unwrap().as_ref().unwrap()));
        runtime
            .transaction(|cp| {
                *cp.host.inline_mut("seed").unwrap() = json!("old");
                Ok(())
            })
            .unwrap();
        let second = runtime.snapshot_shared().unwrap();
        assert!(Arc::ptr_eq(
            &second,
            saved.lock().unwrap().as_ref().unwrap()
        ));
        assert!(!Arc::ptr_eq(&first, &second));
        assert!(first.host.is_null());
        fail.store(true, Ordering::SeqCst);
        assert!(runtime
            .transaction(|cp| {
                *cp.host.inline_mut("seed").unwrap() = json!("uncommitted");
                Ok(())
            })
            .is_err());
        assert!(runtime.fenced());
        assert_eq!(*second.host.inline("seed").unwrap(), "old");
        assert!(Arc::ptr_eq(
            &second,
            saved.lock().unwrap().as_ref().unwrap()
        ));
        assert!(runtime.snapshot_shared().is_err());
    }

    #[test]
    fn explicit_release_and_release_with_commit_once_and_return_errors() {
        let (store, handle) = MeteredStore::new(MemoryStore);
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(store),
        )
        .unwrap();
        let owner = runtime.claim().unwrap();
        let before = handle.snapshot().calls;
        owner.release().unwrap();
        assert_eq!(handle.snapshot().calls, before + 1);
        assert!(!runtime.snapshot_shared().unwrap().owner_active);

        let owner = runtime.claim().unwrap();
        let before = handle.snapshot().calls;
        futures::executor::block_on(owner.release_with(|work| async move {
            std::thread::spawn(work)
                .join()
                .unwrap_or_else(|_| Err(Error::Storage("worker panic".into())))
        }))
        .unwrap();
        assert_eq!(handle.snapshot().calls, before + 1);
        assert!(!runtime.snapshot_shared().unwrap().owner_active);
    }

    #[test]
    fn settle_cancelled_drains_ready_tools_and_model_failed_keep_without_external_work() {
        // Case 1: Ready lane with Cancel admitted.
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(MemoryStore),
        )
        .unwrap();
        runtime
            .transaction_with_durability(|cp, durability| {
                cp.change_policy_revision("rev-2".into())?;
                cp.admit(
                    AdmittedControl {
                        id: Id("cancel-1".into()),
                        lane: cp.lane.clone(),
                        scope: cp.scope.clone(),
                        principal: "host".into(),
                        kind: ControlKind::Cancel,
                    },
                    durability,
                )?;
                Ok(())
            })
            .unwrap();
        let owner = runtime.claim().unwrap();
        let terminal = runtime.settle_cancelled(owner, Some("rev-2")).unwrap();
        assert_eq!(terminal, Terminal::Cancelled);
        let cp = runtime.snapshot_shared().unwrap();
        assert!(!cp.owner_active);
        assert_eq!(cp.phase, Phase::Terminal(Terminal::Cancelled));

        // Case 2: ModelFailed with visible partial output resolves via Keep and cancels.
        let mut cp = Checkpoint::new(
            Id("lane2".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        );
        let token = cp.claim_owner().unwrap();
        let NextAction::Perform(OperationEffect::Model { operation, .. }) =
            cp.advance_action(&token).unwrap()
        else {
            panic!("expected model effect");
        };
        let _ = cp
            .model_failure_action(
                &operation,
                ModelFailure {
                    message: "interrupted".into(),
                    transient: false,
                    output_started: true,
                    partial: Some(Message {
                        id: Id("partial".into()),
                        role: Role::Assistant,
                        content: vec![Content::Text("partial text".into())],
                        metadata: Default::default(),
                    }),
                    reset_supported: false,
                    retry_after_ms: 0,
                },
            )
            .unwrap();
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        runtime
            .admit(AdmittedControl {
                id: Id("cancel-2".into()),
                lane: Id("lane2".into()),
                scope: "scope".into(),
                principal: "host".into(),
                kind: ControlKind::Cancel,
            })
            .unwrap();
        let owner = runtime.claim().unwrap();
        let terminal = runtime.settle_cancelled(owner, None).unwrap();
        assert_eq!(terminal, Terminal::Cancelled);
        let cp = runtime.snapshot_shared().unwrap();
        assert!(!cp.owner_active);
        assert_eq!(cp.phase, Phase::Terminal(Terminal::Cancelled));
        assert_eq!(cp.interrupted.len(), 1);
    }
}
