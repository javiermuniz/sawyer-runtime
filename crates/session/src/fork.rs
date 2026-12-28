//! Pure whole-session fork conversion. Installation belongs to the caller's
//! destination lease; reading or converting a source never opens its Runtime.
use crate::{
    runtime_import::{Header, HEADER},
    runtime_profile::SawyerProfile,
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::Id,
    repository::{native, Profile},
};
use serde::Deserialize;

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ForkError {
    #[error("invalid fork source: {0}")]
    Source(String),
    #[error("invalid fork destination: {0}")]
    Destination(String),
    #[error(transparent)]
    Kernel(#[from] sawyer_runtime::fork::ForkError),
}

/// The caller supplies both new ids using its normal identity/control-id source.
/// Closed/applied controls and the complete tree remain source history. Only
/// pending input bodies are absent from the fork (J133). The returned checkpoint
/// still needs create-only installation under the destination's identity lease.
pub fn checkpoint(
    source: &Checkpoint,
    identity: &str,
    cancel_id: Id,
    principal: &str,
    profile: &SawyerProfile,
) -> Result<Checkpoint, ForkError> {
    native::check_identity(identity).map_err(|e| ForkError::Destination(e.to_string()))?;
    profile
        .validate_checkpoint(source, &source.lane.0)
        .map_err(ForkError::Source)?;
    // Create must not silently admit a forbidden source edit or erase its audit.
    profile
        .validate_commit(None, source, &source.lane.0)
        .map_err(ForkError::Source)?;
    let mut next = source.fork(Id(identity.into()), cancel_id, principal)?;
    let mut header = Header::deserialize(next.host.inline(HEADER).map_err(ForkError::Source)?)
        .map_err(|e| ForkError::Source(e.to_string()))?;
    header.id = identity.into();
    *next
        .host
        .inline_mut(HEADER)
        .map_err(ForkError::Destination)? =
        serde_json::to_value(header).map_err(|e| ForkError::Destination(e.to_string()))?;
    crate::runtime_archive::rebind_for_fork(&mut next, &source.lane)
        .map_err(|e| ForkError::Destination(e.to_string()))?;
    profile
        .validate_checkpoint(&next, identity)
        .map_err(ForkError::Destination)?;
    profile
        .validate_commit(None, &next, identity)
        .map_err(ForkError::Destination)?;
    Ok(next)
}

#[cfg(test)]
#[path = "fork_tests.rs"]
mod tests;
