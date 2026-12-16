//! One private cancellation signal per model or context operation. The runner
//! owns durable Cancel and drops that operation; this wrapper notifies its
//! provider before dropping the inner stream, without poisoning another call.
use super::frame::HostFrame;
use futures::{stream::BoxStream, Stream};
use sawyer_runtime::runner::Frame;
use sawyer_runtime_interfaces::AbortSignal;
use std::{
    pin::Pin,
    task::{Context, Poll},
};

struct Bound {
    inner: BoxStream<'static, Frame<HostFrame>>,
    signal: AbortSignal,
    armed: bool,
}
impl Stream for Bound {
    type Item = Frame<HostFrame>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let frame = this.inner.as_mut().poll_next(cx);
        if matches!(&frame, Poll::Ready(Some(Frame::Complete(_)))) {
            this.armed = false;
        }
        frame
    }
}
impl Drop for Bound {
    fn drop(&mut self) {
        // Drop runs before field destruction, so a provider's Drop observes
        // cancellation. A completed receipt does not request cancellation.
        if self.armed {
            self.signal.abort();
        }
    }
}
pub(crate) fn bind(
    build: impl FnOnce(AbortSignal) -> BoxStream<'static, Frame<HostFrame>>,
) -> BoxStream<'static, Frame<HostFrame>> {
    let signal = AbortSignal::new();
    Box::pin(Bound {
        inner: build(signal.clone()),
        signal,
        armed: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{executor::block_on, stream, StreamExt};
    use sawyer_runtime::runner::Completion;
    use std::sync::{Arc, Mutex};
    struct ProviderDrop {
        signal: AbortSignal,
        seen: Arc<Mutex<Option<bool>>>,
    }
    impl Drop for ProviderDrop {
        fn drop(&mut self) {
            *self.seen.lock().unwrap() = Some(self.signal.aborted());
        }
    }
    #[test]
    fn unfinished_drop_notifies_provider_before_its_drop_and_next_call_is_fresh() {
        let seen = Arc::new(Mutex::new(None));
        let mut captured = None;
        let mut stream = bind(|signal| {
            captured = Some(signal.clone());
            let drop = ProviderDrop {
                signal,
                seen: seen.clone(),
            };
            Box::pin(
                async_stream::stream! {let _drop=drop; futures::future::pending::<()>().await; yield Frame::complete(Completion::StreamResolved);},
            )
        });
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(stream.as_mut().poll_next(&mut cx).is_pending());
        assert!(!captured.as_ref().unwrap().aborted());
        drop(stream);
        assert_eq!(*seen.lock().unwrap(), Some(true));
        assert!(captured.unwrap().aborted());
        let next = bind(|signal| {
            assert!(!signal.aborted());
            Box::pin(stream::empty())
        });
        drop(next);
    }
    #[test]
    fn completion_disarms_cancellation_before_the_runner_drops_operation() {
        let mut captured = None;
        let mut stream = bind(|signal| {
            captured = Some(signal);
            Box::pin(stream::iter([Frame::complete(Completion::StreamResolved)]))
        });
        assert!(matches!(block_on(stream.next()), Some(Frame::Complete(_))));
        drop(stream);
        assert!(!captured.unwrap().aborted());
    }
}
