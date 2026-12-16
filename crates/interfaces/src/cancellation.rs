//! Cooperative cancellation shared by model and tool tasks.
//!
//! Each wait owns its own Shared registration and keeps the sender alive.
//! Dropping the last external signal handle therefore does not cancel a wait.
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context as TaskContext, Poll};

use futures::channel::oneshot;
use futures::future::Shared;
use futures::FutureExt;

type Notification = Shared<oneshot::Receiver<()>>;

struct AbortInner {
    flag: AtomicBool,
    sender: Mutex<Option<oneshot::Sender<()>>>,
    notification: Notification,
}

impl Default for AbortInner {
    fn default() -> Self {
        let (sender, receiver) = oneshot::channel();
        Self {
            flag: AtomicBool::new(false),
            sender: Mutex::new(Some(sender)),
            notification: receiver.shared(),
        }
    }
}

impl std::fmt::Debug for AbortInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortInner")
            .field("aborted", &self.flag.load(Ordering::SeqCst))
            .finish_non_exhaustive()
    }
}

/// A sticky cooperative request shared by every clone and independent waiter.
/// Cancellation does not prove that a remote tool effect was not applied.
#[derive(Clone, Debug, Default)]
pub struct AbortSignal {
    inner: Arc<AbortInner>,
}

impl AbortSignal {
    pub fn new() -> Self {
        Self::default()
    }

    /// Request cancellation once and notify registered waiters.
    /// An overlapping repeat can return before the first caller finishes waking.
    pub fn abort(&self) {
        self.inner.flag.store(true, Ordering::SeqCst);
        let sender = {
            self.inner
                .sender
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .take()
        };
        // Release our mutex before any user waker can call abort again.
        if let Some(sender) = sender {
            let _ = sender.send(());
        }
    }

    pub fn aborted(&self) -> bool {
        self.inner.flag.load(Ordering::SeqCst)
    }

    pub fn wait(&self) -> AbortWait {
        AbortWait {
            inner: self.inner.clone(),
            notification: self.inner.notification.clone(),
        }
    }
}

/// A separately registered waiter that resolves when cancellation is requested.
pub struct AbortWait {
    inner: Arc<AbortInner>,
    notification: Notification,
}

impl std::fmt::Debug for AbortWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AbortWait")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl Future for AbortWait {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<()> {
        let this = self.get_mut();
        if this.inner.flag.load(Ordering::SeqCst) {
            return Poll::Ready(());
        }
        // If abort occurred after the flag read, polling the completed oneshot
        // returns Ready. Otherwise Shared registers this clone's own task waker.
        // The sticky fast path also permits another poll after completion.
        Pin::new(&mut this.notification).poll(cx).map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::future::{select, Either};
    use futures::FutureExt;

    #[test]
    fn wait_resolves_when_already_aborted() {
        let signal = AbortSignal::new();
        signal.abort();
        assert!(signal.aborted());
        // A pre-aborted signal's wait() is immediately ready.
        let resolved = signal.wait().now_or_never();
        assert_eq!(resolved, Some(()));
    }

    #[test]
    fn wait_is_pending_until_abort_then_wins_select() {
        let signal = AbortSignal::new();
        // Not yet aborted: wait() must not be ready.
        assert!(signal.wait().now_or_never().is_none());

        // Race a never-completing future against wait(); aborting first means
        // the abort branch wins deterministically.
        signal.abort();
        let outcome = futures::executor::block_on(async {
            let pending = std::future::pending::<()>();
            futures::pin_mut!(pending);
            match select(signal.wait(), pending).await {
                Either::Left(((), _)) => "aborted",
                Either::Right(_) => "other",
            }
        });
        assert_eq!(outcome, "aborted");
    }

    #[test]
    fn registered_independent_waiters_are_all_notified() {
        use futures::task::{waker, ArcWake};
        use std::sync::atomic::AtomicUsize;
        struct Count(AtomicUsize);
        impl ArcWake for Count {
            fn wake_by_ref(this: &Arc<Self>) {
                this.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let signal = AbortSignal::new();
        let clone = signal.clone();
        let mut first = std::pin::pin!(signal.wait());
        let mut second = std::pin::pin!(clone.wait());
        let first_count = Arc::new(Count(AtomicUsize::new(0)));
        let second_count = Arc::new(Count(AtomicUsize::new(0)));
        let first_waker = waker(first_count.clone());
        let second_waker = waker(second_count.clone());
        assert_eq!(
            first
                .as_mut()
                .poll(&mut TaskContext::from_waker(&first_waker)),
            Poll::Pending
        );
        assert_eq!(
            second
                .as_mut()
                .poll(&mut TaskContext::from_waker(&second_waker)),
            Poll::Pending
        );
        signal.abort();
        assert_eq!(
            first_count.0.load(Ordering::SeqCst),
            1,
            "first independent task was not notified"
        );
        assert_eq!(
            second_count.0.load(Ordering::SeqCst),
            1,
            "second independent task was not notified"
        );
    }
}
