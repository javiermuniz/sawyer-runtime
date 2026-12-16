#![allow(clippy::unwrap_used)]
use futures::task::{waker, ArcWake};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Id, Limits},
    store::{MemoryStore, Runtime},
};
use std::{
    future::Future,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
};

#[derive(Default)]
struct Count(AtomicUsize);
impl ArcWake for Count {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn runtime() -> Runtime {
    Runtime::open(
        Checkpoint::new(Id("wake".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap()
}

#[test]
fn a_committed_revision_wakes_the_runner_and_each_waiting_authorizer() {
    let runtime = runtime();
    let revision = runtime.revision();
    let counts: Vec<_> = (0..3).map(|_| Arc::new(Count::default())).collect();
    let wakers: Vec<_> = counts.iter().cloned().map(waker).collect();
    let mut waiting: Vec<_> = (0..3)
        .map(|_| Box::pin(runtime.changed(revision)))
        .collect();
    for (wait, waker) in waiting.iter_mut().zip(&wakers) {
        assert_eq!(
            wait.as_mut().poll(&mut Context::from_waker(waker)),
            Poll::Pending
        );
    }
    runtime
        .transaction(|cp| {
            cp.host = serde_json::json!({"answer": "yes"}).into();
            Ok(())
        })
        .unwrap();
    for (i, count) in counts.iter().enumerate() {
        assert!(
            count.0.load(Ordering::SeqCst) > 0,
            "waiter {i} lost the committed revision"
        );
        assert_eq!(
            waiting[i]
                .as_mut()
                .poll(&mut Context::from_waker(&wakers[i])),
            Poll::Ready(())
        );
    }
}

#[test]
fn cancelling_one_waiter_does_not_remove_anothers_notification() {
    let runtime = runtime();
    let revision = runtime.revision();
    let live = Arc::new(Count::default());
    let dead = Arc::new(Count::default());
    let mut keep = Box::pin(runtime.changed(revision));
    let mut drop_me = Box::pin(runtime.changed(revision));
    assert!(keep
        .as_mut()
        .poll(&mut Context::from_waker(&waker(live.clone())))
        .is_pending());
    assert!(drop_me
        .as_mut()
        .poll(&mut Context::from_waker(&waker(dead)))
        .is_pending());
    drop(drop_me);
    runtime
        .transaction(|cp| {
            cp.host = serde_json::json!(1).into();
            Ok(())
        })
        .unwrap();
    assert!(live.0.load(Ordering::SeqCst) > 0);
    // A listener first polled after commit must not wait for another change.
    let mut late = Box::pin(runtime.changed(revision));
    assert!(late
        .as_mut()
        .poll(&mut Context::from_waker(&waker(live)))
        .is_ready());
}

#[test]
fn repeated_commits_coalesce_until_the_waiter_polls_again() {
    let runtime = runtime();
    let revision = runtime.revision();
    let count = Arc::new(Count::default());
    let waker = waker(count.clone());
    let mut wait = Box::pin(runtime.changed(revision));
    assert!(wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    for value in [1, 2] {
        runtime
            .transaction(|cp| {
                cp.host = serde_json::json!(value).into();
                Ok(())
            })
            .unwrap();
    }
    assert!(count.0.load(Ordering::SeqCst) > 0);
    assert!(wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_ready());
}

#[test]
fn a_failed_commit_wakes_every_waiter_even_without_a_new_checkpoint() {
    use sawyer_runtime::{
        protocol::{Durability, Error},
        store::Store,
    };
    use std::sync::atomic::AtomicBool;
    struct Failing(Arc<AtomicBool>);
    impl Store for Failing {
        fn durability(&self) -> Durability {
            Durability::RestartSafe
        }
        fn commit(&mut self, _: &Checkpoint) -> Result<(), Error> {
            if self.0.load(Ordering::SeqCst) {
                Err(Error::Storage("lost write answer".into()))
            } else {
                Ok(())
            }
        }
    }
    let fail = Arc::new(AtomicBool::new(false));
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("failed-wake".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(Failing(fail.clone())),
    )
    .unwrap();
    let revision = runtime.revision();
    let counts: Vec<_> = (0..3).map(|_| Arc::new(Count::default())).collect();
    let mut waits: Vec<_> = (0..3)
        .map(|_| Box::pin(runtime.changed(revision)))
        .collect();
    for (wait, count) in waits.iter_mut().zip(&counts) {
        assert!(wait
            .as_mut()
            .poll(&mut Context::from_waker(&waker(count.clone())))
            .is_pending());
    }
    fail.store(true, Ordering::SeqCst);
    assert!(runtime
        .transaction(|cp| {
            cp.host = serde_json::json!({"unconfirmed":true}).into();
            Ok(())
        })
        .is_err());
    for (wait, count) in waits.iter_mut().zip(&counts) {
        assert!(
            count.0.load(Ordering::SeqCst) > 0,
            "a fenced runtime must wake the owner, not strand its pending operation"
        );
        assert!(wait
            .as_mut()
            .poll(&mut Context::from_waker(&waker(count.clone())))
            .is_ready());
    }
    assert!(runtime.fenced());
    fail.store(false, Ordering::SeqCst);
    assert!(
        runtime.snapshot().is_err(),
        "a repaired backend cannot unfence the old handle"
    );
}

#[test]
fn revoked_access_wakes_waiters_without_attempting_a_commit() {
    use sawyer_runtime::{
        protocol::{Durability, Error},
        store::Store,
    };
    use std::sync::atomic::AtomicBool;
    struct Revocable {
        valid: Arc<AtomicBool>,
        commits: Arc<AtomicUsize>,
    }
    impl Store for Revocable {
        fn durability(&self) -> Durability {
            Durability::Volatile
        }
        fn validate_access(&self) -> Result<(), Error> {
            if self.valid.load(Ordering::SeqCst) {
                Ok(())
            } else {
                Err(Error::Storage("retired binding".into()))
            }
        }
        fn commit(&mut self, _: &Checkpoint) -> Result<(), Error> {
            self.commits.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    let valid = Arc::new(AtomicBool::new(true));
    let commits = Arc::new(AtomicUsize::new(0));
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("revoked".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(Revocable {
            valid: valid.clone(),
            commits: commits.clone(),
        }),
    )
    .unwrap();
    let writes = commits.load(Ordering::SeqCst);
    let revision = runtime.revision();
    let count = Arc::new(Count::default());
    let waker = waker(count.clone());
    let mut wait = Box::pin(runtime.changed(revision));
    assert!(wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    valid.store(false, Ordering::SeqCst);
    assert!(runtime.snapshot().is_err());
    assert!(runtime.fenced());
    assert!(
        count.0.load(Ordering::SeqCst) > 0,
        "executor was never notified"
    );
    assert!(wait
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_ready());
    assert_eq!(commits.load(Ordering::SeqCst), writes);
}
