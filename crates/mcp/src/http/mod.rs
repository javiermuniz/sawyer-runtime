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

pub use client::{Client, Config, Connection, Error};
pub(crate) use operation::{Call, CallToolParams, Event, McpMethod};
pub(crate) use state::Outcome;
pub use transport::CallTimeouts;
