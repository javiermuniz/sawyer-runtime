//! [`AgentEventStream`] wraps the `futures::Stream` of [`AgentEvent`] returned by a controller.
//!
//! The terminal `AgentEnd` event carries the messages of the run.
//! [`AgentEventStream::into_messages`] drains the stream and returns those messages.

use std::pin::Pin;
use std::task::{Context, Poll};

use futures::{Stream, StreamExt};

use sawyer_runtime_messages::Message;

use crate::events::AgentEvent;

pub type BoxAgentEventStream = Pin<Box<dyn Stream<Item = AgentEvent> + Send>>;

pub struct AgentEventStream {
    inner: BoxAgentEventStream,
}

impl AgentEventStream {
    pub fn new<S>(stream: S) -> Self
    where
        S: Stream<Item = AgentEvent> + Send + 'static,
    {
        Self {
            inner: Box::pin(stream),
        }
    }

    /// Drain the stream and return the messages from the terminal `AgentEnd`
    /// event (empty if the stream ends without one).
    pub async fn into_messages(mut self) -> Vec<Message> {
        let mut result = Vec::new();
        while let Some(event) = self.inner.next().await {
            if let AgentEvent::AgentEnd { messages } = event {
                result = messages;
            }
        }
        result
    }
}

impl Stream for AgentEventStream {
    type Item = AgentEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}
