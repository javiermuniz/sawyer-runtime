mod catalog;
mod catalog_diagnosis;
mod client;
mod delivery;
mod operation;
mod owners;
mod state;
mod transport;
mod wire;

#[cfg(test)]
mod catalog_trace;
#[cfg(test)]
mod framing_tests;
#[cfg(test)]
mod lifecycle_trace;
#[cfg(test)]
mod state_tests;
/// The corpus functions of the trace tests, from the source file of
/// `sawyer-runtime`. This crate must not depend on `sawyer-runtime`, also
/// not for tests: see `tests/mcp_boundary.rs`. Thus the tests compile the
/// file as a module of their own.
#[cfg(test)]
#[allow(dead_code)]
#[path = "../../../../src/conformance/corpus.rs"]
mod trace_corpus;

pub use client::{Client, Config, Connection, Error};
pub(crate) use operation::{Call, CallToolParams, Event, McpMethod};
pub(crate) use state::Outcome;
pub use transport::CallTimeouts;
