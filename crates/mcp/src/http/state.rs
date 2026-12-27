//! Local ownership decisions. No network wait occurs in a transition.
//! Request owns the real future and result, so selecting an outcome releases
//! the future here, not in a second interpretation by the adapter.

use std::sync::{Arc, Mutex};
use tokio::{sync::Notify, time::Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Phase {
    Open,
    Retired,
    Closing,
    Closed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendPhase {
    None,
    Registered,
    Attempted,
}

#[derive(Debug)]
struct SendState {
    phase: SendPhase,
    deadline: Option<Instant>,
}

/// The connection can own this small record after a request surface is gone;
/// cloning it never retains the request, its arguments or its result.
#[derive(Clone, Debug)]
pub(crate) struct SendSlot(Arc<Mutex<SendState>>, Arc<Notify>);

impl Default for SendSlot {
    fn default() -> Self {
        Self(
            Arc::new(Mutex::new(SendState {
                phase: SendPhase::None,
                deadline: None,
            })),
            Arc::new(Notify::new()),
        )
    }
}
impl SendSlot {
    /// Initialization's acknowledged notification precedes the published
    /// connection (the model's Connect). It uses the same bounded send owner.
    pub(crate) fn initialization(deadline: Instant) -> Self {
        let slot = Self::default();
        slot.register(deadline);
        slot
    }
    pub(crate) fn phase(&self) -> SendPhase {
        // Fence a poisoned slot as inactive.
        self.0.lock().map_or(SendPhase::None, |slot| slot.phase)
    }
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.0.lock().ok().and_then(|slot| slot.deadline)
    }
    pub(crate) fn active(&self) -> bool {
        self.phase() != SendPhase::None
    }
    /// One delivery owner waits here. Notify retains a permit if the deadline
    /// changes between reading the slot and polling this future.
    pub(crate) async fn changed(&self) {
        self.1.notified().await;
    }
    fn register(&self, deadline: Instant) {
        if let Ok(mut slot) = self.0.lock() {
            if slot.phase == SendPhase::None {
                slot.phase = SendPhase::Registered;
            }
            slot.deadline = Some(slot.deadline.map_or(deadline, |old| old.min(deadline)));
        }
        self.1.notify_one();
    }
    fn shorten(&self, deadline: Instant) {
        if let Ok(mut slot) = self.0.lock() {
            if slot.phase != SendPhase::None {
                slot.deadline = Some(slot.deadline.map_or(deadline, |old| old.min(deadline)));
            }
        }
        self.1.notify_one();
    }
    pub(crate) fn attempt(&self) -> bool {
        let Ok(mut slot) = self.0.lock() else {
            return false;
        };
        if slot.phase != SendPhase::Registered {
            return false;
        }
        slot.phase = SendPhase::Attempted;
        true
    }
    pub(crate) fn finish(&self) {
        if let Ok(mut slot) = self.0.lock() {
            slot.phase = SendPhase::None;
            slot.deadline = None;
        }
        self.1.notify_one();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Selected {
    Known,
    NotSubmitted,
    Uncertain,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Outcome<T> {
    Known(T),
    NotSubmitted,
    Uncertain,
}

impl<T> Outcome<T> {
    fn kind(&self) -> Selected {
        match self {
            Self::Known(_) => Selected::Known,
            Self::NotSubmitted => Selected::NotSubmitted,
            Self::Uncertain => Selected::Uncertain,
        }
    }
}

/// Identity is allocated by the connection owner; a wire id alone is not a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Key {
    pub(crate) owner: u64,
    pub(crate) id: u64,
}

pub(crate) struct Request<T, P, N> {
    key: Key,
    cancellable: bool,
    permitted: bool,
    started: bool,
    network: Option<N>,
    selected: Option<Selected>,
    final_value: Option<Outcome<T>>,
    progress: Option<P>,
    live: bool,
    delivered: bool,
    cancel: SendSlot,
    reply: SendSlot,
}

impl<T, P, N> Request<T, P, N> {
    fn new(key: Key, open: bool, cancellable: bool) -> Self {
        let mut request = Self {
            key,
            cancellable,
            permitted: false,
            started: false,
            network: None,
            selected: None,
            final_value: None,
            progress: None,
            live: true,
            delivered: false,
            cancel: SendSlot::default(),
            reply: SendSlot::default(),
        };
        if !open {
            request.select(Outcome::NotSubmitted);
        }
        request
    }
    pub(crate) fn key(&self) -> Key {
        self.key
    }
    #[cfg(test)]
    pub(crate) fn permitted(&self) -> bool {
        self.permitted
    }
    #[cfg(test)]
    pub(crate) fn started(&self) -> bool {
        self.started
    }
    #[cfg(test)]
    pub(crate) fn selected(&self) -> Option<Selected> {
        self.selected
    }
    #[cfg(test)]
    pub(crate) fn live(&self) -> bool {
        self.live
    }
    pub(crate) fn delivered(&self) -> bool {
        self.delivered
    }
    #[cfg(test)]
    pub(crate) fn has_final(&self) -> bool {
        self.final_value.is_some()
    }
    #[cfg(test)]
    pub(crate) fn has_progress(&self) -> bool {
        self.progress.is_some()
    }
    #[cfg(test)]
    pub(crate) fn network(&mut self) -> Option<&mut N> {
        self.network.as_mut()
    }
    #[cfg(test)]
    pub(crate) fn owns_request(&self) -> bool {
        self.network.is_some()
    }
    #[cfg(test)]
    pub(crate) fn cancel(&self) -> &SendSlot {
        &self.cancel
    }
    pub(crate) fn reply(&self) -> &SendSlot {
        &self.reply
    }

    /// Caller holds the owner's registration lock through this decision.
    pub(crate) fn permit(&mut self, owner: &Connection) -> bool {
        if owner.id != self.key.owner
            || owner.phase != Phase::Open
            || self.selected.is_some()
            || self.permitted
        {
            return false;
        }
        self.permitted = true;
        true
    }
    /// Construction is lazy and occurs only once, after permission. The owner
    /// can retire after permission without turning this first POST into a retry.
    pub(crate) fn start(&mut self, make: impl FnOnce() -> N) -> bool {
        if !self.permitted || self.started || self.selected.is_some() {
            return false;
        }
        self.network = Some(make());
        self.started = true;
        true
    }
    fn select(&mut self, value: Outcome<T>) {
        if self.selected.is_some() {
            return;
        }
        self.selected = Some(value.kind());
        // Drop before the terminal can become observable. No body/future clone.
        self.network = None;
        self.progress = None;
        if self.live {
            self.final_value = Some(value);
        }
    }
    pub(crate) fn response(&mut self, peer: Key, value: T) {
        if !self.started {
            return;
        }
        self.select(if peer == self.key {
            Outcome::Known(value)
        } else {
            Outcome::Uncertain
        });
    }
    pub(crate) fn failure(&mut self) {
        if self.network.is_some() {
            self.select(Outcome::Uncertain);
        }
    }
    pub(crate) fn publish_progress(&mut self, peer: Key, value: P) {
        if self.network.is_some() && self.live && self.selected.is_none() && peer == self.key {
            self.progress = Some(value);
        }
    }
    pub(crate) fn take_progress(&mut self) -> Option<P> {
        self.progress.take()
    }
    pub(crate) fn terminal_enabled(&self) -> bool {
        self.live && !self.delivered && self.selected.is_some()
    }
    pub(crate) fn take_terminal(&mut self) -> Option<Outcome<T>> {
        if !self.terminal_enabled() {
            return None;
        }
        let result = self.final_value.take()?;
        self.delivered = true;
        self.progress = None;
        Some(result)
    }
    fn stop(&mut self, allow_cancel: bool, deadline: Instant) -> Option<SendSlot> {
        let cancel = self.cancellable && allow_cancel && self.started && self.selected.is_none();
        self.select(if self.permitted {
            Outcome::Uncertain
        } else {
            Outcome::NotSubmitted
        });
        if cancel {
            self.cancel.register(deadline);
            Some(self.cancel.clone())
        } else {
            None
        }
    }
    pub(crate) fn abort(&mut self, owner: &Connection, deadline: Instant) -> Option<SendSlot> {
        self.stop(
            owner.id == self.key.owner && matches!(owner.phase, Phase::Open | Phase::Retired),
            deadline,
        )
    }
    pub(crate) fn drop_surface(
        &mut self,
        owner: &Connection,
        deadline: Instant,
    ) -> Option<SendSlot> {
        let cancel = self.abort(owner, deadline);
        self.release_surface();
        cancel
    }
    pub(crate) fn release_surface(&mut self) {
        self.live = false;
        self.final_value = None;
        self.progress = None;
    }
    pub(crate) fn register_reply(&mut self, group_closing: bool, deadline: Instant) -> bool {
        if self.network.is_none() || self.reply.active() || group_closing {
            return false;
        }
        self.reply.register(deadline);
        true
    }
}

/// The owner registry holds weak controls, never a second copy of result data.
/// The HTTP layer serializes owner-before-request access; these synchronous
/// methods also serve the trace driver with real owned request futures.
pub(crate) trait Control {
    fn key(&self) -> Key;
    fn close(&mut self, allow_cancel: bool, deadline: Instant) -> Option<SendSlot>;
    fn clear_sends(&mut self);
}

// Replays borrow requests from their slots instead of moving them into the owner.
#[cfg(test)]
impl<C: Control + ?Sized> Control for &mut C {
    fn key(&self) -> Key {
        (**self).key()
    }
    fn close(&mut self, allow_cancel: bool, deadline: Instant) -> Option<SendSlot> {
        (**self).close(allow_cancel, deadline)
    }
    fn clear_sends(&mut self) {
        (**self).clear_sends();
    }
}

impl<T, P, N> Control for Request<T, P, N> {
    fn key(&self) -> Key {
        self.key
    }
    fn close(&mut self, allow_cancel: bool, deadline: Instant) -> Option<SendSlot> {
        let cancel = self.stop(allow_cancel, deadline);
        self.cancel.shorten(deadline);
        self.reply.shorten(deadline);
        cancel
    }
    fn clear_sends(&mut self) {
        self.cancel.finish();
        self.reply.finish();
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SendTarget {
    Cancel(Key),
    Delete(u64),
}

pub(crate) struct Connection {
    id: u64,
    phase: Phase,
    next_id: u64,
    delete: SendSlot,
}

impl Connection {
    pub(crate) fn new(id: u64) -> Self {
        Self {
            id,
            phase: Phase::Open,
            next_id: 0,
            delete: SendSlot::default(),
        }
    }
    pub(crate) fn phase(&self) -> Phase {
        self.phase
    }
    pub(crate) fn id(&self) -> u64 {
        self.id
    }
    #[cfg(test)]
    pub(crate) fn next_id(&self) -> u64 {
        self.next_id
    }
    #[cfg(test)]
    pub(crate) fn delete(&self) -> &SendSlot {
        &self.delete
    }
    #[cfg(test)]
    pub(crate) fn register<T, P, N>(&mut self) -> Option<Request<T, P, N>> {
        self.register_with_cancel(true)
    }
    pub(crate) fn register_with_cancel<T, P, N>(
        &mut self,
        cancellable: bool,
    ) -> Option<Request<T, P, N>> {
        let id = self.next_id;
        self.next_id = id.checked_add(1)?;
        Some(Request::new(
            Key { owner: self.id, id },
            self.phase == Phase::Open,
            cancellable,
        ))
    }
    pub(crate) fn retire(&mut self) -> bool {
        if self.phase != Phase::Open {
            return false;
        }
        self.phase = Phase::Retired;
        true
    }
    pub(crate) fn begin_close(
        &mut self,
        deadline: Instant,
        calls: &mut [impl Control],
        mut register: impl FnMut(SendTarget, SendSlot),
    ) {
        let first = matches!(self.phase, Phase::Open | Phase::Retired);
        if first {
            self.phase = Phase::Closing;
            self.delete.register(deadline);
            register(SendTarget::Delete(self.id), self.delete.clone());
        } else if self.phase == Phase::Closing {
            self.delete.shorten(deadline);
        }
        for call in calls.iter_mut().filter(|call| call.key().owner == self.id) {
            if let Some(slot) = call.close(first, deadline) {
                register(SendTarget::Cancel(call.key()), slot);
            }
        }
    }
    pub(crate) fn expire_close(&mut self, calls: &mut [impl Control]) {
        if self.phase != Phase::Closing {
            return;
        }
        self.phase = Phase::Closed;
        self.delete.finish();
        for call in calls.iter_mut().filter(|call| call.key().owner == self.id) {
            call.clear_sends();
        }
    }
    pub(crate) fn drop_owner(&mut self, now: Instant, calls: &mut [impl Control]) {
        self.phase = Phase::Closed;
        self.delete.finish();
        for call in calls.iter_mut().filter(|call| call.key().owner == self.id) {
            let _ = call.close(false, now);
            call.clear_sends();
        }
    }
}

#[derive(Default)]
pub(crate) struct Shutdown {
    deadline: Option<Instant>,
    expired: bool,
}

impl Shutdown {
    pub(crate) fn deadline(&self) -> Option<Instant> {
        self.deadline
    }
    pub(crate) fn closing(&self) -> bool {
        self.deadline.is_some()
    }
    #[cfg(test)]
    pub(crate) fn expired(&self) -> bool {
        self.expired
    }
    pub(crate) fn begin(
        &mut self,
        deadline: Instant,
        owners: &mut [Connection],
        calls: &mut [impl Control],
        mut register: impl FnMut(SendTarget, SendSlot),
    ) -> bool {
        if self.closing() {
            return false;
        }
        self.deadline = Some(deadline);
        for owner in owners {
            owner.begin_close(deadline, calls, &mut register);
        }
        true
    }
    pub(crate) fn expire(&mut self, owners: &mut [Connection], calls: &mut [impl Control]) -> bool {
        if !self.closing() || self.expired {
            return false;
        }
        self.expired = true;
        for owner in owners {
            owner.expire_close(calls);
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use crate::http::state::{Connection, SendPhase, SendSlot};
    use std::time::Duration;
    use tokio::time::Instant;

    #[test]
    fn exhausted_request_id_refuses_without_wrap_or_new_registration() {
        let mut owner = Connection::new(0);
        owner.next_id = u64::MAX;
        assert!(owner.register::<(), (), ()>().is_none());
        assert_eq!(owner.next_id(), u64::MAX);
    }

    #[test]
    fn poisoned_send_slot_fences_as_inactive() {
        let slot = SendSlot::initialization(Instant::now() + Duration::from_secs(1));
        let poisoned = slot.clone();
        let _ = std::thread::spawn(move || {
            let _guard = poisoned.0.lock().expect("lock slot");
            panic!("poison send slot");
        })
        .join();
        assert_eq!(slot.phase(), SendPhase::None);
        assert!(slot.deadline().is_none());
        assert!(!slot.active());
        assert!(!slot.attempt());
    }
}
