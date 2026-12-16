//! Ownership and observation boundary around the sole kernel runner. Typed
//! rendering drains the saved observation before polling this stream again.
use super::frame::HostFrame;
use futures::Stream;
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::Error,
    runner::{self, Host, Output},
    store::{Owner, Runtime},
};
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

type Inner = Pin<Box<dyn Stream<Item = Output<HostFrame>> + Send>>;

pub(crate) struct OwnedRunner {
    inner: Option<Inner>,
    runtime: Runtime,
    last: Option<Arc<Checkpoint>>,
    snapshot_reads: usize,
}
impl OwnedRunner {
    pub(crate) fn new<H>(owner: Owner, host: Arc<H>) -> Self
    where
        H: Host<Event = HostFrame> + Send + Sync + 'static,
        H::Progress: Send,
        H::Operation: Send,
        H::Delay: Send,
    {
        let runtime = owner.runtime();
        Self {
            // Construct before returning: even an unpolled wrapper owns the
            // claimed lane, and dropping it drops this captured Owner.
            inner: Some(Box::pin(runner::run_owned(owner, host))),
            runtime,
            last: None,
            snapshot_reads: 0,
        }
    }

    pub(crate) fn last_snapshot(&self) -> Option<&Arc<Checkpoint>> {
        self.last.as_ref()
    }

    pub(crate) fn snapshot_reads(&self) -> usize {
        self.snapshot_reads
    }

    fn failure(&mut self, error: Error) -> Poll<Option<Output<HostFrame>>> {
        // Release effects and ownership before the caller can render RunError.
        // The saved Arc survives; do not ask a possibly fenced store to read.
        self.inner = None;
        Poll::Ready(Some(Output::Error(error)))
    }
}
impl Stream for OwnedRunner {
    type Item = Output<HostFrame>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(inner) = &mut this.inner else {
            return Poll::Ready(None);
        };
        let output = match inner.as_mut().poll_next(cx) {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(Some(output)) => output,
            Poll::Ready(None) => {
                return this.failure(Error::Operation(
                    "execution stream ended without a terminal result".into(),
                ));
            }
        };
        match output {
            Output::Error(error) => this.failure(error),
            output @ (Output::Started { .. } | Output::Runtime(_) | Output::Finished(_)) => {
                this.snapshot_reads += 1;
                match this.runtime.snapshot_shared() {
                    Ok(snapshot) => this.last = Some(snapshot),
                    Err(error) => return this.failure(error),
                }
                if matches!(output, Output::Finished(_)) {
                    this.inner = None;
                }
                Poll::Ready(Some(output))
            }
            output @ Output::NoWork(_) => {
                this.inner = None;
                Poll::Ready(Some(output))
            }
            output @ Output::Host(_) => Poll::Ready(Some(output)),
        }
    }
}

#[cfg(test)]
#[path = "owned_tests.rs"]
mod tests;
