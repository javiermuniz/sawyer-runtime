use futures::task::{waker, ArcWake};
use sawyer_runtime_interfaces::{AbortSignal, AbortWait};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

#[derive(Default)]
struct Count(AtomicUsize);
impl ArcWake for Count {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::SeqCst);
    }
}
fn poll(wait: &mut Pin<Box<AbortWait>>, count: &Arc<Count>) -> Poll<()> {
    wait.as_mut()
        .poll(&mut Context::from_waker(&waker(count.clone())))
}
#[test]
fn wait_outlives_own_handle_and_other_handle_can_abort() {
    let own = AbortSignal::new();
    let other = own.clone();
    let mut wait = Box::pin(own.wait());
    let count = Arc::new(Count::default());
    assert_eq!(poll(&mut wait, &count), Poll::Pending);
    drop(own);
    other.abort();
    assert!(count.0.load(Ordering::SeqCst) > 0);
    assert_eq!(poll(&mut wait, &count), Poll::Ready(()));
}
#[test]
fn dropping_last_signal_does_not_cancel_a_wait() {
    let signal = AbortSignal::new();
    let mut wait = Box::pin(signal.wait());
    let count = Arc::new(Count::default());
    assert_eq!(poll(&mut wait, &count), Poll::Pending);
    drop(signal);
    assert_eq!(count.0.load(Ordering::SeqCst), 0);
    assert_eq!(poll(&mut wait, &count), Poll::Pending);
}
#[test]
fn replacement_waker_is_notified_and_dropped_waiter_is_not_needed() {
    let signal = AbortSignal::new();
    let mut kept = Box::pin(signal.wait());
    let mut dropped = Box::pin(signal.wait());
    let old = Arc::new(Count::default());
    let current = Arc::new(Count::default());
    let removed = Arc::new(Count::default());
    assert_eq!(poll(&mut kept, &old), Poll::Pending);
    assert_eq!(poll(&mut kept, &current), Poll::Pending);
    assert_eq!(poll(&mut dropped, &removed), Poll::Pending);
    drop(dropped);
    signal.abort();
    assert!(current.0.load(Ordering::SeqCst) > 0);
    assert_eq!(poll(&mut kept, &current), Poll::Ready(()));
    // Readiness/required notification are the contract; no exact count or
    // absence of spurious wakes is required from a scheduler.
}
#[test]
fn wait_created_after_abort_and_repeated_ready_poll() {
    let signal = AbortSignal::new();
    signal.abort();
    let mut wait = Box::pin(signal.wait());
    let count = Arc::new(Count::default());
    assert_eq!(poll(&mut wait, &count), Poll::Ready(()));
    signal.clone().abort();
    assert_eq!(poll(&mut wait, &count), Poll::Ready(()));
    assert!(signal.aborted());
}
#[test]
fn abort_can_reenter_from_another_waiters_wake() {
    struct Reenter {
        signal: AbortSignal,
        calls: AtomicUsize,
    }
    impl ArcWake for Reenter {
        fn wake_by_ref(this: &Arc<Self>) {
            this.calls.fetch_add(1, Ordering::SeqCst);
            this.signal.abort();
        }
    }
    let signal = AbortSignal::new();
    let callback = Arc::new(Reenter {
        signal: signal.clone(),
        calls: AtomicUsize::new(0),
    });
    let mut first = Box::pin(signal.wait());
    let mut second = Box::pin(signal.wait());
    let count = Arc::new(Count::default());
    assert_eq!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&waker(callback.clone()))),
        Poll::Pending
    );
    assert_eq!(poll(&mut second, &count), Poll::Pending);
    signal.abort();
    assert!(callback.calls.load(Ordering::SeqCst) > 0);
    assert!(count.0.load(Ordering::SeqCst) > 0);
    assert_eq!(poll(&mut first, &count), Poll::Ready(()));
    assert_eq!(poll(&mut second, &count), Poll::Ready(()));
}
