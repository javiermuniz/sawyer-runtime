use super::*;
use futures::task::{waker, ArcWake};
use proptest::prelude::*;
use std::{future::Future, pin::Pin, sync::atomic::AtomicUsize, task::Context};

#[derive(Default)]
struct Count(AtomicUsize);
impl ArcWake for Count {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[test]
fn access_failure_notifies_once_without_the_lane_lock() {
    struct Revocable(Arc<AtomicBool>);
    impl Store for Revocable {
        fn durability(&self) -> Durability {
            Durability::Volatile
        }
        fn validate_access(&self) -> Result<(), Error> {
            if self.0.load(Ordering::SeqCst) {
                return Err(Error::Storage("revoked".into()));
            }
            Ok(())
        }
        fn commit(&mut self, _: &Checkpoint) -> Result<(), Error> {
            Ok(())
        }
    }
    struct CheckLock {
        shared: Arc<Shared>,
        wakes: AtomicUsize,
    }
    impl ArcWake for CheckLock {
        fn wake_by_ref(this: &Arc<Self>) {
            assert!(this.shared.inner.try_lock().unwrap().fenced);
            this.wakes.fetch_add(1, Ordering::SeqCst);
        }
    }
    let revoked = Arc::new(AtomicBool::new(false));
    let runtime = Runtime::open(
        Checkpoint::new(Id("wake".into()), "scope".into(), vec![], Limits::default()),
        Box::new(Revocable(revoked.clone())),
    )
    .unwrap();
    let revision = runtime.revision();
    let mut changed = Box::pin(runtime.changed(revision));
    let listener = Arc::new(CheckLock {
        shared: runtime.0.clone(),
        wakes: AtomicUsize::new(0),
    });
    let waker = waker(listener.clone());
    let mut cx = Context::from_waker(&waker);
    assert!(changed.as_mut().poll(&mut cx).is_pending());
    revoked.store(true, Ordering::SeqCst);
    assert!(runtime.snapshot_shared().is_err());
    assert!(changed.as_mut().poll(&mut cx).is_ready());
    assert!(runtime.durability().is_err());
    assert_eq!(runtime.revision(), revision + 1);
    assert_eq!(listener.wakes.load(Ordering::SeqCst), 1);
}

struct Waiting {
    future: Pin<Box<dyn Future<Output = ()>>>,
    count: Arc<Count>,
    revision: u64,
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_every_live_listener_wakes_and_cancelled_listeners_leave_no_registration(
        n in 2usize..=4,
        actions in prop::collection::vec((0u8..4, 0usize..4), 1..160),
    ) {
        let runtime = Runtime::open(Checkpoint::new(Id("wake".into()), "scope".into(), vec![], Limits::default()), Box::new(MemoryStore)).unwrap();
        let mut listeners: Vec<Option<Waiting>> = (0..n).map(|_| None).collect();
        for (action, id) in actions {
            let id = id % n;
            match action {
                0 => {
                    listeners[id] = None;
                    let count = Arc::new(Count::default());
                    let revision = runtime.revision();
                    let runtime_clone = runtime.clone();
                    let mut future = Box::pin(async move { runtime_clone.changed(revision).await });
                    prop_assert!(future.as_mut().poll(&mut Context::from_waker(&waker(count.clone()))).is_pending());
                    listeners[id] = Some(Waiting { future, count, revision });
                }
                1 => {
                    if let Some(wait) = &mut listeners[id] {
                        let ready = wait.future.as_mut().poll(&mut Context::from_waker(&waker(wait.count.clone()))).is_ready();
                        prop_assert_eq!(ready, wait.revision != runtime.revision());
                        if ready { listeners[id] = None; }
                    }
                }
                2 => { listeners[id] = None; }
                _ => {
                    let next = runtime.revision() + 1;
                    runtime.transaction(|cp| { cp.host = serde_json::json!(next).into(); Ok(()) }).unwrap();
                    // Notifications coalesce until a task polls again.
                    for wait in listeners.iter().flatten() {
                        prop_assert!(wait.count.0.load(Ordering::SeqCst) > 0);
                    }
                }
            }
            let registrations = runtime.0.wakers.lock().unwrap();
            prop_assert_eq!(registrations.len(), listeners.iter().flatten().count());
            prop_assert!(registrations.iter().all(|r| r.strong_count() > 0));
        }
        drop(listeners);
        prop_assert!(runtime.0.wakers.lock().unwrap().is_empty());
    }
}
