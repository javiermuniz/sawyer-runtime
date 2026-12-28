//! Text-only skill loading. The runtime parses text; the host chooses the keys.
//! Filesystem loading belongs to a separate implementation of this interface.
use crate::AbortSignal;
use futures::future::BoxFuture;
use std::collections::BTreeSet;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SkillKey(pub String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkillDocument {
    pub text: String,
    /// Used only if parsed text supplies no usable name.
    pub fallback_name: String,
    /// Presentation only; this string grants no file or network access.
    pub display_location: Option<String>,
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
#[non_exhaustive]
pub enum SkillLoadError {
    #[error("unknown skill: {0}")]
    NotFound(String),
    #[error("skill load cancelled")]
    Cancelled,
    #[error("skill source failed: {0}")]
    Source(String),
}

/// Provisional seam consumed by runtime-skills. It neither discovers skills
/// nor replaces the controller's active list during a run.
pub trait SkillSource: Send + Sync {
    fn load(
        &self,
        key: SkillKey,
        signal: AbortSignal,
    ) -> BoxFuture<'_, Result<SkillDocument, SkillLoadError>>;

    /// An exclusive catalog source can discard data after metadata parsing.
    /// Subsequent loads need only return fresh text for the accepted keys.
    fn retain_for_open(&mut self, _accepted: &BTreeSet<SkillKey>) {}
}
