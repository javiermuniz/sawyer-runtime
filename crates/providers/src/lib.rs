//! Clients for standard model wires, configured by their caller.
//! The Responses WebSocket transport currently supports only `ws://`, not
//! TLS (`wss://`). It is not yet a general secure WebSocket provider client.
pub use sawyer_runtime_interfaces::options;
#[cfg(test)]
use sawyer_runtime_messages::PartialAccumulator;
pub use sawyer_runtime_messages::{event, json_partial, stream, types};
pub mod anthropic;
pub mod openai_completions;
pub mod openai_responses;
mod sse;
