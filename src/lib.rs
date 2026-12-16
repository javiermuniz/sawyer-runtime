//! One execution protocol for independently hosted agents.
//!
//! Hosts retain model transports, credentials, tool policies and transcripts.
//! The kernel owns ordering; a store commits each transition before its effect
//! or acknowledgment is returned. No external effect is part of a transaction.

pub mod checkpoint;
pub mod context;
pub mod delivery;
pub mod delta;
pub mod edits;
pub mod fork;
pub mod host_value;
pub mod input;
pub mod interrupted;
mod message_visit;
pub mod policy;
pub mod protocol;
pub mod records;
pub mod repository;

pub mod durable_file;
pub mod store;

pub mod runner;

#[cfg(feature = "test-support")]
pub mod conformance;
