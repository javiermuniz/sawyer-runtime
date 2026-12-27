use crate::http::{
    owners::{try_lock, Group, Managed, Owner},
    state::{Connection, Control, Key, Outcome, Request, SendSlot, SendTarget},
    transport::Failure,
};
use std::{
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc, Mutex, MutexGuard, Weak,
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::{sync::Barrier, time::Instant};

fn test_lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    try_lock(mutex).expect("test lock")
}

struct Network {
    live: Arc<AtomicUsize>,
    polls: Arc<AtomicUsize>,
}
impl Network {
    fn new(live: Arc<AtomicUsize>) -> Self {
        Self {
            live,
            polls: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn with_polls(live: Arc<AtomicUsize>, polls: Arc<AtomicUsize>) -> Self {
        Self { live, polls }
    }
}
impl Future for Network {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        self.polls.fetch_add(1, Ordering::SeqCst);
        Poll::Pending
    }
}
impl Drop for Network {
    fn drop(&mut self) {
        self.live.fetch_sub(1, Ordering::SeqCst);
    }
}
struct Call {
    state: Mutex<Request<(), (), Network>>,
    live: Arc<AtomicUsize>,
}
impl Managed for Call {
    fn key(&self) -> Key {
        test_lock(&self.state).key()
    }
    fn permit(&self, owner: &Connection) -> bool {
        let mut request = test_lock(&self.state);
        if !request.permit(owner) {
            return false;
        }
        request.start(|| {
            self.live.fetch_add(1, Ordering::SeqCst);
            Network::new(self.live.clone())
        })
    }
    fn close(&self, allow: bool, deadline: Instant) -> Option<SendSlot> {
        test_lock(&self.state).close(allow, deadline)
    }
    fn clear_sends(&self) {
        test_lock(&self.state).clear_sends();
    }
}
fn register(owner: &Owner) -> Arc<Call> {
    owner
        .register(true, |state| {
            Arc::new(Call {
                state: Mutex::new(state),
                live: Arc::new(AtomicUsize::new(0)),
            })
        })
        .expect("registered")
}

#[tokio::test]
async fn shutdown_refuses_connect_even_without_an_earlier_connection() {
    let group = Arc::new(Group::default());
    let deadline = Instant::now() + Duration::from_secs(1);
    assert!(group.begin_close(deadline).is_empty());
    assert!(matches!(group.connect(), Err(Failure::NotSubmitted)));
    group.expire_close();
    assert!(matches!(group.connect(), Err(Failure::NotSubmitted)));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_races_retire_without_releasing_a_previously_permitted_request() {
    for _ in 0..64 {
        let group = Arc::new(Group::default());
        let owner = group.connect().expect("owner");
        let call = register(&owner);
        let barrier = Arc::new(Barrier::new(3));
        let task = {
            let (owner, call, barrier) = (owner.clone(), call.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                owner.permit(&*call)
            })
        };
        let retiring = {
            let (owner, barrier) = (owner.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                owner.retire();
            })
        };
        barrier.wait().await;
        let permitted = task.await.expect("permit task");
        retiring.await.expect("retire task");
        assert_eq!(call.live.load(Ordering::SeqCst), usize::from(permitted));
        let late = register(&owner);
        assert!(!owner.permit(&*late));
        assert_eq!(
            test_lock(&late.state).take_terminal(),
            Some(Outcome::NotSubmitted)
        );
        if permitted {
            let mut request = test_lock(&call.state);
            let key = request.key();
            request.response(key, ());
            assert_eq!(request.take_terminal(), Some(Outcome::Known(())));
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn permission_races_group_close_and_no_request_or_new_owner_survives() {
    for _ in 0..64 {
        let group = Arc::new(Group::default());
        let owner = group.connect().expect("owner");
        let call = register(&owner);
        let barrier = Arc::new(Barrier::new(3));
        let permitting = {
            let (owner, call, barrier) = (owner.clone(), call.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                owner.permit(&*call)
            })
        };
        let closing = {
            let (group, barrier) = (group.clone(), barrier.clone());
            tokio::spawn(async move {
                barrier.wait().await;
                group.begin_close(Instant::now() + Duration::from_secs(1))
            })
        };
        barrier.wait().await;
        let permitted = permitting.await.expect("permit task");
        let sends = closing.await.expect("close task");
        assert_eq!(call.live.load(Ordering::SeqCst), 0);
        assert_eq!(
            test_lock(&call.state).take_terminal(),
            Some(if permitted {
                Outcome::Uncertain
            } else {
                Outcome::NotSubmitted
            })
        );
        assert!(matches!(group.connect(), Err(Failure::NotSubmitted)));
        assert!(!owner.permit(&*call));
        assert!(matches!(
            owner.register::<(), (), Network, Call>(true, |_| panic!("closed registration")),
            Err(Failure::NotSubmitted)
        ));
        assert_eq!(
            sends
                .iter()
                .flat_map(|(_, sends)| sends)
                .filter(|(target, _)| matches!(target, SendTarget::Delete(_)))
                .count(),
            1
        );
        group.expire_close();
        assert!(sends
            .iter()
            .flat_map(|(_, sends)| sends)
            .all(|(_, slot)| !slot.active()));
    }
}

#[test]
fn last_request_drops_after_both_shutdown_locks_are_released() {
    struct Probe {
        key: Key,
        group: Arc<Group>,
        owner: Arc<Owner>,
        external: Weak<Mutex<Option<Arc<Probe>>>>,
    }
    impl Managed for Probe {
        fn key(&self) -> Key {
            self.key
        }
        fn permit(&self, _: &Connection) -> bool {
            unreachable!("this request never starts")
        }
        fn close(&self, _: bool, _: Instant) -> Option<SendSlot> {
            self.clear_sends();
            None
        }
        fn clear_sends(&self) {
            // Only the shutdown code holds a strong reference after this point.
            test_lock(&self.external.upgrade().expect("external slot")).take();
        }
    }
    impl Drop for Probe {
        fn drop(&mut self) {
            assert!(self.group.0.try_lock().is_ok());
            assert!(self.owner.state.try_lock().is_ok());
        }
    }

    #[derive(Debug)]
    enum Action {
        Begin,
        Expire,
        Stop,
    }
    for action in [Action::Begin, Action::Expire, Action::Stop] {
        let group = Arc::new(Group::default());
        let owner = group.connect().expect("owner");
        let external = Arc::new(Mutex::new(None));
        let probe = owner
            .register::<(), (), (), _>(true, |request| {
                Arc::new(Probe {
                    key: request.key(),
                    group: group.clone(),
                    owner: owner.clone(),
                    external: Arc::downgrade(&external),
                })
            })
            .expect("registered");
        let weak = Arc::downgrade(&probe);
        if matches!(action, Action::Expire) {
            group.begin_close(Instant::now());
        }
        *test_lock(&external) = Some(probe);
        match action {
            Action::Begin => drop(group.begin_close(Instant::now())),
            Action::Expire => group.expire_close(),
            Action::Stop => owner.stop(),
        }
        assert!(weak.upgrade().is_none(), "{action:?} retained the request");
    }
}

#[tokio::test]
async fn dropping_group_or_owner_drops_live_requests_without_new_cleanup_work() {
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let call = register(&owner);
    assert!(owner.permit(&*call));
    drop(owner);
    assert_eq!(call.live.load(Ordering::SeqCst), 0);
    assert!(!test_lock(&call.state).cancel().active());

    let owner = group.connect().expect("second owner");
    let call = register(&owner);
    assert!(owner.permit(&*call));
    drop(group);
    assert_eq!(call.live.load(Ordering::SeqCst), 0);
    assert!(!test_lock(&call.state).cancel().active());
    assert!(!owner.permit(&*call));
}

#[tokio::test(start_paused = true)]
async fn send_queue_polls_concurrently_and_owner_drop_releases_even_unpolled_sends() {
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let deadline = Instant::now() + Duration::from_secs(1);
    let mut slots = Vec::new();
    let mut lives = Vec::new();
    for _ in 0..3 {
        let call = register(&owner);
        assert!(owner.permit(&*call));
        let slot = call.close(true, deadline).expect("cancel slot");
        let live = Arc::new(AtomicUsize::new(1));
        let network = Network::new(live.clone());
        owner.deliver(slot.clone(), async move {
            network.await;
            false
        });
        slots.push(slot);
        lives.push(live);
    }
    tokio::task::yield_now().await;
    assert!(slots
        .iter()
        .all(|slot| slot.phase() == crate::http::state::SendPhase::Attempted));
    tokio::time::advance(Duration::from_secs(1)).await;
    tokio::task::yield_now().await;
    assert!(slots.iter().all(|slot| !slot.active()));
    assert!(lives.iter().all(|live| live.load(Ordering::SeqCst) == 0));

    let call = register(&owner);
    assert!(owner.permit(&*call));
    let slot = call
        .close(true, Instant::now() + Duration::from_secs(1))
        .expect("cancel");
    let live = Arc::new(AtomicUsize::new(1));
    let polls = Arc::new(AtomicUsize::new(0));
    let network = Network::with_polls(live.clone(), polls.clone());
    owner.deliver(slot.clone(), async move {
        network.await;
        false
    });
    // Drop before yielding so the channel still holds the unpolled send.
    // The actor holds only a Weak owner and drops queued sends without polling them.
    drop(owner);
    assert!(!slot.active());
    tokio::task::yield_now().await;
    assert_eq!(polls.load(Ordering::SeqCst), 0);
    assert_eq!(live.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn send_actor_polls_futures_without_holding_owner_state_lock() {
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let call = register(&owner);
    assert!(owner.permit(&*call));
    let slot = call
        .close(true, Instant::now() + Duration::from_secs(1))
        .expect("cancel");
    let unlocked_during_poll = Arc::new(AtomicBool::new(false));
    let check_owner = owner.clone();
    let flag = unlocked_during_poll.clone();
    owner.deliver(slot, async move {
        flag.store(check_owner.state.try_lock().is_ok(), Ordering::SeqCst);
        false
    });
    owner.wait_sends().await;
    assert!(unlocked_during_poll.load(Ordering::SeqCst));
}

#[tokio::test]
async fn delivery_404_retires_without_stopping_its_live_sibling() {
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let first = register(&owner);
    let sibling = register(&owner);
    assert!(owner.permit(&*first));
    assert!(owner.permit(&*sibling));
    let slot = first
        .close(true, Instant::now() + Duration::from_secs(1))
        .expect("cancel");
    owner.deliver(slot, async { true });
    tokio::task::yield_now().await;
    let late = register(&owner);
    assert_eq!(
        test_lock(&late.state).take_terminal(),
        Some(Outcome::NotSubmitted)
    );
    assert_eq!(sibling.live.load(Ordering::SeqCst), 1);
    let mut request = test_lock(&sibling.state);
    let key = request.key();
    request.response(key, ());
    assert_eq!(request.take_terminal(), Some(Outcome::Known(())));
}

#[tokio::test]
async fn close_wait_counts_registered_sends_before_their_network_future_is_queued() {
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let registered = group.begin_close(Instant::now() + Duration::from_secs(1));
    assert_eq!(registered.len(), 1);
    let mut wait = Box::pin(owner.wait_sends());
    assert!(
        futures::poll!(&mut wait).is_pending(),
        "registered cleanup is owned even before enqueue"
    );
    group.expire_close();
    wait.await;
}

#[tokio::test]
async fn poisoned_group_and_owner_locks_fence_instead_of_recovering() {
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let poisoned_owner = owner.clone();
    let _ = std::thread::spawn(move || {
        let _guard = poisoned_owner.state.lock().expect("lock owner");
        panic!("poison owner state");
    })
    .join();
    assert!(owner.with_connection(|c| c.id()).is_err());
    assert!(matches!(
        owner.register::<(), (), Network, Call>(true, |_| panic!("poisoned owner")),
        Err(Failure::LockPoisoned)
    ));
    owner.wait_sends().await;

    let poisoned_group = group.clone();
    let _ = std::thread::spawn(move || {
        let _guard = poisoned_group.0.lock().expect("lock group");
        panic!("poison group state");
    })
    .join();
    assert!(matches!(group.connect(), Err(Failure::LockPoisoned)));
    assert!(group.begin_close(Instant::now()).is_empty());
    assert!(group.close_deadline().is_none());
}
