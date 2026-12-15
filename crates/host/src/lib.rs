//! Typed-message projection and consumer-supplied context preparation.
pub mod event_stream;
pub mod events;
pub use event_stream::{AgentEventStream, BoxAgentEventStream};
pub use events::{AgentEvent, SkipCauseCode};

pub mod codec;
pub mod compaction;
pub mod context;
pub mod context_preparation;
pub mod projection;

pub mod controller;

#[cfg(test)]
mod test_allocations;
