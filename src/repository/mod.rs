//! One canonical native store, shared by hosts through a pure profile boundary.
//! Profiles describe metadata and legacy meaning; storage owns durability,
//! exclusion, framing, cleanup and failure fencing.
mod clock;
mod core;
pub mod envelope;
pub mod error;
pub mod file_codec;
pub mod footer;
pub mod migration;
pub mod native;
pub mod profile;
pub mod state;
pub use clock::Clock;
#[cfg(any(test, feature = "test-support"))]
pub use core::{
    import_cleanup_permitted, last_import_observer, ImportHarness, ImportObservation,
    ImportObserver, ImportStepper,
};
pub use core::{Backend, Repository, Slots};
pub use error::{CodecError, ProjectionError, RepositoryError};
pub use profile::{Format, JsonLegacySource, LegacySource, Profile};
pub use state::Mode;

#[cfg(any(test, feature = "test-support"))]
pub(crate) mod test_profile;

#[cfg(test)]
pub(crate) mod import_test_profile;
