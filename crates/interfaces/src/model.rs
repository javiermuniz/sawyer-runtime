//! The injected model provider seam, with no registry or transport.
use crate::options::{SimpleStreamOptions, StreamOptions};
use sawyer_runtime_messages::{AssistantMessageEventStream, Context, Model};

/// A provider for one backend `api`.
///
/// Once invoked, request and runtime failures appear as a terminal `Error` event in the returned stream instead of a panic.
///
/// Providers borrow the context to build the request.
/// The caller can drop the context before polling the stream.
pub trait ApiProvider: Send + Sync {
    /// The `api` string this provider serves (the registry key).
    fn api(&self) -> &str;

    fn stream(
        &self,
        model: &Model,
        context: &Context,
        options: StreamOptions,
    ) -> AssistantMessageEventStream;

    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream;
}
