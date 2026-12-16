//! [`AssistantMessageEventStream`] wraps the streaming return type of every
//! provider as a `futures::Stream` of [`AssistantMessageEvent`].
//!
//! The terminal `Done` or `Error` event carries the completed [`AssistantMessage`].
//! Call [`AssistantMessageEventStream::into_message`] to drain the stream and
//! obtain that final message directly.
//!
//! Providers build streams from `async_stream::stream!` blocks, so polling drives
//! the producer without a dedicated background task.

use std::pin::Pin;
use std::task::{Context, Poll};

use futures::{Stream, StreamExt};

use crate::event::{AssistantMessageEvent, PartialAccumulator};
use crate::types::{AssistantMessage, StopReason};

/// Boxed, pinned event stream. `Send` so it can cross `.await` points and run
/// under a multi-threaded executor (the agent loop, M4).
pub type BoxEventStream = Pin<Box<dyn Stream<Item = AssistantMessageEvent> + Send>>;

/// The streaming result of a provider call.
pub struct AssistantMessageEventStream {
    inner: BoxEventStream,
}

impl AssistantMessageEventStream {
    /// Wrap any `Send` stream of events.
    pub fn new<S>(stream: S) -> Self
    where
        S: Stream<Item = AssistantMessageEvent> + Send + 'static,
    {
        Self {
            inner: Box::pin(stream),
        }
    }

    /// Drain the stream and return the final [`AssistantMessage`].
    ///
    /// Returns the message from the terminal `Done` or `Error` event.
    /// If the stream ends without a terminal event, builds an error message from
    /// the last partial state so callers always receive a message.
    pub async fn into_message(mut self) -> AssistantMessage {
        let mut so_far = PartialAccumulator::new();
        while let Some(event) = self.inner.next().await {
            if event.is_terminal() {
                return event.into_final_message().unwrap_or_default();
            }
            so_far.apply(&event);
        }
        let mut message = so_far.into_message();
        message.stop_reason = StopReason::Error;
        message.error_message = Some("stream ended without a terminal event".to_string());
        message
    }
}

impl Stream for AssistantMessageEventStream {
    type Item = AssistantMessageEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}
