//! Lock order is group, then owner, then request. No lock crosses an await.
//! The group gate covers Connect and permission to start a request. Retire only
//! needs the owner lock. It never acquires the group or changes a request.
use crate::http::{
    state::{Connection, Control, Phase, SendSlot, SendTarget, Shutdown},
    transport::Failure,
};
use futures::{stream::FuturesUnordered, StreamExt};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, Weak},
};
use tokio::{
    sync::{mpsc, Notify},
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LockPoisoned;

pub(crate) fn try_lock<T>(mutex: &Mutex<T>) -> Result<MutexGuard<'_, T>, LockPoisoned> {
    mutex.lock().map_err(|_| LockPoisoned)
}

/// Implemented by the request owner. These methods lock only that request.
/// Waking a task does not publish another result or hold a lock across await.
pub(crate) trait Managed: Send + Sync {
    fn key(&self) -> crate::http::state::Key;
    fn permit(&self, owner: &Connection) -> bool;
    fn close(&self, allow_cancel: bool, deadline: Instant) -> Option<SendSlot>;
    fn clear_sends(&self);
}

impl Control for Arc<dyn Managed> {
    fn key(&self) -> crate::http::state::Key {
        self.as_ref().key()
    }
    fn close(&mut self, allow_cancel: bool, deadline: Instant) -> Option<SendSlot> {
        self.as_ref().close(allow_cancel, deadline)
    }
    fn clear_sends(&mut self) {
        self.as_ref().clear_sends();
    }
}

#[derive(Default)]
struct GroupState {
    shutdown: Shutdown,
    next_owner: u64,
    owners: BTreeMap<u64, Weak<Owner>>,
}
#[derive(Default)]
pub(crate) struct Group(Mutex<GroupState>);
struct OwnerState {
    connection: Connection,
    requests: BTreeMap<u64, Weak<dyn Managed>>,
    pending_close: Vec<SendSlot>,
    send_tx: Option<mpsc::UnboundedSender<SendFuture>>,
    active_sends: usize,
    send_generation: u64,
}
pub(crate) struct Owner {
    group: Weak<Group>,
    state: Mutex<OwnerState>,
    sends_changed: Notify,
}
pub(crate) type Sends = Vec<(SendTarget, SendSlot)>;

type SendFuture = Pin<Box<dyn Future<Output = bool> + Send>>;

impl Group {
    /// The actual Connect path registers before its first network operation.
    /// Closing makes this fail even when no owner was previously connected.
    pub(crate) fn connect(self: &Arc<Self>) -> Result<Arc<Owner>, Failure> {
        let mut group = try_lock(&self.0).map_err(|_| Failure::LockPoisoned)?;
        if group.shutdown.closing() {
            return Err(Failure::NotSubmitted);
        }
        let id = group.next_owner;
        group.next_owner = id.checked_add(1).ok_or(Failure::NotSubmitted)?;
        group.owners.retain(|_, owner| owner.strong_count() != 0);
        let owner = Arc::new(Owner {
            group: Arc::downgrade(self),
            state: Mutex::new(OwnerState {
                connection: Connection::new(id),
                requests: BTreeMap::new(),
                pending_close: Vec::new(),
                send_tx: None,
                active_sends: 0,
                send_generation: 0,
            }),
            sends_changed: Notify::new(),
        });
        group.owners.insert(id, Arc::downgrade(&owner));
        Ok(owner)
    }
    pub(crate) fn begin_close(&self, deadline: Instant) -> Vec<(Arc<Owner>, Sends)> {
        // Declare both collections before the lock so that even unwinding releases it first.
        let mut owners = Vec::new();
        let mut requests = Vec::new();
        let Ok(mut group) = try_lock(&self.0) else {
            return owners;
        };
        let first = group
            .shutdown
            .begin(deadline, &mut [], &mut requests, |_, _| {});
        for owner in group.owners.values().filter_map(Weak::upgrade) {
            owners.push((owner, Vec::new()));
        }
        if first {
            for (owner, sends) in &mut owners {
                *sends = owner.begin_close_with(deadline, &mut requests);
            }
        }
        drop(group);
        owners
    }
    pub(crate) fn close_deadline(&self) -> Option<Instant> {
        try_lock(&self.0).ok()?.shutdown.deadline()
    }
    pub(crate) fn expire_close(&self) {
        let mut owners = Vec::new();
        let mut requests = Vec::new();
        let Ok(mut group) = try_lock(&self.0) else {
            return;
        };
        if !group.shutdown.expire(&mut [], &mut requests) {
            return;
        }
        owners.extend(group.owners.values().filter_map(Weak::upgrade));
        for owner in &owners {
            owner.expire_close_with(&mut requests);
        }
        drop(group);
    }
}
impl Drop for Group {
    fn drop(&mut self) {
        let Ok(group) = self.0.get_mut() else {
            return;
        };
        for owner in group.owners.values().filter_map(Weak::upgrade) {
            owner.stop();
        }
    }
}

impl OwnerState {
    // The caller keeps all upgrades until it releases the outermost lock.
    // Each connection sees only its own part of the shared collection.
    fn live_requests<'a>(
        &mut self,
        requests: &'a mut Vec<Arc<dyn Managed>>,
    ) -> &'a mut [Arc<dyn Managed>] {
        let start = requests.len();
        self.requests.retain(|_, weak| {
            let Some(request) = weak.upgrade() else {
                return false;
            };
            requests.push(request);
            true
        });
        &mut requests[start..]
    }
    fn clear_sends(&mut self) {
        for slot in self.pending_close.drain(..) {
            slot.finish();
        }
        self.send_tx = None;
        self.active_sends = 0;
        self.send_generation = self.send_generation.wrapping_add(1);
    }
}

async fn run_send_actor(
    weak: Weak<Owner>,
    mut rx: mpsc::UnboundedReceiver<SendFuture>,
    generation: u64,
) {
    let mut futures: FuturesUnordered<SendFuture> = FuturesUnordered::new();
    loop {
        if rx.is_closed() {
            futures.clear();
            return;
        }
        tokio::select! {
            biased;
            next_send = rx.recv() => match next_send {
                Some(future) => {
                    if rx.is_closed() {
                        drop(future);
                        futures.clear();
                        return;
                    }
                    futures.push(future);
                }
                None => {
                    futures.clear();
                    return;
                }
            },
            Some(retired) = futures.next(), if !futures.is_empty() => {
                if let Some(owner) = weak.upgrade() {
                    owner.finish_one_send(generation, retired);
                }
            }
        }
    }
}

impl Owner {
    /// One actor task owns FuturesUnordered directly and receives sends over a channel.
    /// The actor holds only a Weak owner, so owner drop or close expiry closes the
    /// channel and releases queued and active sends without polling under a lock.
    /// A true output is the observation of an attached-session POST 404.
    pub(crate) fn deliver(
        self: &Arc<Self>,
        slot: SendSlot,
        network: impl Future<Output = bool> + Send + 'static,
    ) {
        let delivery = crate::http::delivery::deliver(slot, network);
        self.send(async move { delivery.await.unwrap_or(false) });
    }
    // A send future performs only network work. It must not lock this owner.
    // The actor applies retirement after the future finishes.
    fn send(self: &Arc<Self>, future: impl Future<Output = bool> + Send + 'static) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            // Drop the eager delivery guard too. No runtime means no owned send can run.
            drop(future);
            self.sends_changed.notify_waiters();
            return;
        };
        let Ok(mut state) = try_lock(&self.state) else {
            drop(future);
            self.sends_changed.notify_waiters();
            return;
        };
        if state.connection.phase() == Phase::Closed {
            drop(state);
            drop(future);
            self.sends_changed.notify_waiters();
            return;
        }
        let mut boxed: SendFuture = Box::pin(future);
        if let Some(tx) = &state.send_tx {
            match tx.send(boxed) {
                Ok(()) => {
                    state.active_sends += 1;
                    return;
                }
                Err(returned) => {
                    boxed = returned.0;
                    state.send_tx = None;
                }
            }
        }
        let (tx, rx) = mpsc::unbounded_channel();
        let spawn = if tx.send(boxed).is_ok() {
            state.send_generation = state.send_generation.wrapping_add(1);
            let generation = state.send_generation;
            state.send_tx = Some(tx);
            state.active_sends += 1;
            Some((rx, generation))
        } else {
            None
        };
        drop(state);
        if let Some((rx, generation)) = spawn {
            runtime.spawn(run_send_actor(Arc::downgrade(self), rx, generation));
        } else {
            self.sends_changed.notify_waiters();
        }
    }
    fn finish_one_send(&self, generation: u64, retired: bool) {
        let notify = match try_lock(&self.state) {
            Ok(mut state) => {
                if retired {
                    state.connection.retire();
                }
                if state.send_generation == generation {
                    state.active_sends = state.active_sends.saturating_sub(1);
                    state.active_sends == 0
                } else {
                    false
                }
            }
            Err(_) => true,
        };
        if notify {
            self.sends_changed.notify_waiters();
        }
    }

    pub(crate) async fn wait_sends(&self) {
        loop {
            let changed = self.sends_changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let idle = match try_lock(&self.state) {
                Ok(mut owner) => {
                    owner.pending_close.retain(SendSlot::active);
                    owner.pending_close.is_empty() && owner.active_sends == 0
                }
                Err(_) => true,
            };
            if idle {
                return;
            }
            changed.await;
        }
    }

    /// Notify waiters after a registered send is queued or deliberately skipped.
    pub(crate) fn wake_send_waiters(&self) {
        self.sends_changed.notify_waiters();
    }

    /// The callback is synchronous and may lock the request, never the group.
    pub(crate) fn with_connection<T>(
        &self,
        action: impl FnOnce(&Connection) -> T,
    ) -> Result<T, LockPoisoned> {
        let owner = try_lock(&self.state)?;
        Ok(action(&owner.connection))
    }
    /// Used for reply registration, which the group Close gate also governs.
    pub(crate) fn with_live_group<T>(
        &self,
        action: impl FnOnce(&Connection) -> T,
    ) -> Result<Option<T>, LockPoisoned> {
        let Some(group) = self.group.upgrade() else {
            return Ok(None);
        };
        let group = try_lock(&group.0)?;
        if group.shutdown.closing() {
            return Ok(None);
        }
        let owner = try_lock(&self.state)?;
        Ok(Some(action(&owner.connection)))
    }
    pub(crate) fn register<T, P, N, H: Managed + 'static>(
        &self,
        cancellable: bool,
        build: impl FnOnce(crate::http::state::Request<T, P, N>) -> Arc<H>,
    ) -> Result<Arc<H>, Failure> {
        let Some(group) = self.group.upgrade() else {
            return Err(Failure::NotSubmitted);
        };
        let group = try_lock(&group.0).map_err(|_| Failure::LockPoisoned)?;
        if group.shutdown.closing() {
            return Err(Failure::NotSubmitted);
        }
        let mut owner = try_lock(&self.state).map_err(|_| Failure::LockPoisoned)?;
        let request = owner
            .connection
            .register_with_cancel(cancellable)
            .ok_or(Failure::NotSubmitted)?;
        let key = request.key();
        let handle = build(request);
        let weak = Arc::downgrade(&handle);
        owner
            .requests
            .retain(|_, request| request.strong_count() != 0);
        owner.requests.insert(key.id, weak);
        Ok(handle)
    }
    pub(crate) fn permit(&self, request: &dyn Managed) -> bool {
        let Some(group) = self.group.upgrade() else {
            return false;
        };
        let Ok(group) = try_lock(&group.0) else {
            return false;
        };
        if group.shutdown.closing() {
            return false;
        }
        let Ok(owner) = try_lock(&self.state) else {
            return false;
        };
        request.permit(&owner.connection)
    }
    pub(crate) fn retire(&self) {
        if let Ok(mut owner) = try_lock(&self.state) {
            owner.connection.retire();
        }
    }
    pub(crate) fn begin_close(&self, deadline: Instant) -> Sends {
        self.begin_close_with(deadline, &mut Vec::new())
    }
    fn begin_close_with(&self, deadline: Instant, requests: &mut Vec<Arc<dyn Managed>>) -> Sends {
        let Ok(mut owner) = try_lock(&self.state) else {
            return Vec::new();
        };
        let calls = owner.live_requests(requests);
        let mut sends = Vec::new();
        owner
            .connection
            .begin_close(deadline, calls, |target, slot| sends.push((target, slot)));
        owner.pending_close.retain(SendSlot::active);
        owner
            .pending_close
            .extend(sends.iter().map(|(_, slot)| slot.clone()));
        sends
    }
    pub(crate) fn expire_close(&self) {
        self.expire_close_with(&mut Vec::new());
    }
    fn expire_close_with(&self, requests: &mut Vec<Arc<dyn Managed>>) {
        if let Ok(mut owner) = try_lock(&self.state) {
            let calls = owner.live_requests(requests);
            owner.connection.expire_close(calls);
            owner.clear_sends();
        }
        self.sends_changed.notify_waiters();
    }
    fn stop(&self) {
        let mut requests = Vec::new();
        if let Ok(mut owner) = try_lock(&self.state) {
            let calls = owner.live_requests(&mut requests);
            owner.connection.drop_owner(Instant::now(), calls);
            owner.clear_sends();
        }
        self.sends_changed.notify_waiters();
    }
}
impl Drop for Owner {
    fn drop(&mut self) {
        self.stop();
    }
}

#[cfg(test)]
#[path = "owners_tests.rs"]
mod tests;
