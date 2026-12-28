use super::error::RepositoryError;
use crate::{checkpoint::Checkpoint, protocol::Grant};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::any::Any;
use std::borrow::Cow;
use std::sync::Arc;

/// Parsed legacy source retained across decode, import, and validation.
/// Profiles can return a domain-typed implementation to avoid reparsing legacy bytes.
pub trait LegacySource: Send + Sync + 'static {
    fn is_complete(&self) -> bool {
        true
    }
    fn as_any(&self) -> &dyn Any;
}

/// JSON-backed [`LegacySource`] adapter for profiles that decode legacy data as JSON.
#[derive(Clone, Debug)]
pub struct JsonLegacySource {
    pub value: Value,
    pub complete: bool,
}

impl LegacySource for JsonLegacySource {
    fn is_complete(&self) -> bool {
        self.complete
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

/// A format identity, not a dispatcher: callers supply the matching profile.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Format {
    pub name: String,
    pub version: u32,
}

/// Source lifetime, physical retirement and erasure policy. RetryAtOpen keeps
/// a cleanup obligation and permits erasure only after that obligation clears.
/// ImportCallOnly retains surviving source bytes without a later obligation,
/// so it forbids Erase and Delete, including absent and damaged-image paths.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum SourceCleanup {
    RetryAtOpen,
    ImportCallOnly,
}

/// Pure host policies. Implementations must never perform I/O or acquire a
/// host/controller lock: these methods can run under the repository lock.
/// Opaque values are validated by their consumer before use or persistence.
pub trait Profile: Send + Sync {
    /// Derive an advisory count from validated content. A previous count was
    /// computed in this process for that exact checkpoint, never read from a
    /// footer. `before` is the live checkpoint, not the stored_checkpoint
    /// projection; its Record pointers are the ones previously given as `after`.
    /// Open/reload begins without one. No I/O or host locks are allowed.
    fn footer_count(
        &self,
        _before: Option<(&Checkpoint, super::footer::FooterCount)>,
        _after: &Checkpoint,
    ) -> Result<super::footer::FooterCount, String> {
        Ok(super::footer::FooterCount::default())
    }
    /// Keep validated text chunks on the open file instead of joining their strings.
    fn pin_text_namespace(&self, _key: &str) -> bool {
        false
    }
    fn source_cleanup(&self) -> SourceCleanup {
        SourceCleanup::RetryAtOpen
    }
    /// Use a new successful context compaction instead of tail size to schedule snapshots.
    fn snapshot_on_compaction(&self) -> bool {
        false
    }
    /// Allow a preserving clear in a delta when the list header stays valid.
    fn append_preserving_clear(&self) -> bool {
        false
    }
    fn format(&self) -> Format;
    /// Open/reload validation only; may inspect full history.
    fn validate_checkpoint(&self, checkpoint: &Checkpoint, identity: &str) -> Result<(), String>;
    /// Optional consumer validation before any staging mutation. `before` is
    /// the last validated live image, or None for create/import. Pure, with no
    /// I/O or locks. Consumers may reuse validation of pointer-identical opaque
    /// records, but must recheck bounds when their referenced history shrinks.
    /// The default preserves existing consumers' admission and metadata policy;
    /// it deliberately does not run full-history open validation on every turn.
    fn validate_commit(
        &self,
        _before: Option<&Checkpoint>,
        _after: &Checkpoint,
        _identity: &str,
    ) -> Result<(), String> {
        Ok(())
    }
    /// Called at each commit. Build only bounded consumer metadata.
    fn metadata(&self, checkpoint: &Checkpoint) -> Result<Value, String>;
    /// Called during commit and decode; validate only the bounded metadata.
    fn validate_metadata(&self, metadata: &Value, identity: &str) -> Result<(), String>;
    /// Called when a snapshot header is encoded or verified; keep it bounded.
    fn list_metadata(&self, metadata: &Value) -> Result<Value, String>;
    /// Commit-path snapshot policy; do not render or scan history.
    fn metadata_changed(&self, before: &Checkpoint, after: &Checkpoint) -> bool;

    /// Identity by default. Overrides need a host recovery-equivalence property.
    fn stored_checkpoint<'a>(&self, checkpoint: &'a Checkpoint) -> Cow<'a, Checkpoint> {
        Cow::Borrowed(checkpoint)
    }
    /// Decode legacy bytes into an opaque parsed source retained across import
    /// and validation. Override with [`Profile::checkpoint_for_legacy`] and
    /// [`Profile::validate_legacy_import`] to parse legacy bytes only once.
    fn decode_legacy_source(
        &self,
        bytes: &[u8],
        identity: &str,
    ) -> Result<Arc<dyn LegacySource>, RepositoryError> {
        let value = self
            .decode_legacy(bytes, identity)
            .map_err(RepositoryError::Profile)?;
        let complete = self.legacy_complete(&value);
        Ok(Arc::new(JsonLegacySource { value, complete }))
    }
    /// Take the native read buffer when the source retains the original bytes.
    fn decode_owned_legacy_source(
        &self,
        bytes: Vec<u8>,
        identity: &str,
    ) -> Result<Arc<dyn LegacySource>, RepositoryError> {
        self.decode_legacy_source(&bytes, identity)
    }
    /// Convert a previously decoded legacy source into a candidate checkpoint.
    fn checkpoint_for_legacy(
        &self,
        legacy: &dyn LegacySource,
    ) -> Result<Checkpoint, RepositoryError> {
        let json = legacy
            .as_any()
            .downcast_ref::<JsonLegacySource>()
            .ok_or_else(|| {
                RepositoryError::Profile(
                    "profile must override checkpoint_for_legacy for custom LegacySource".into(),
                )
            })?;
        self.checkpoint_for_import(&json.value)
            .map_err(RepositoryError::Profile)
    }
    /// Validate a candidate checkpoint against the previously decoded legacy source.
    fn validate_legacy_import(
        &self,
        legacy: &dyn LegacySource,
        checkpoint: &Checkpoint,
    ) -> Result<(), RepositoryError> {
        let json = legacy
            .as_any()
            .downcast_ref::<JsonLegacySource>()
            .ok_or_else(|| {
                RepositoryError::Profile(
                    "profile must override validate_legacy_import for custom LegacySource".into(),
                )
            })?;
        self.validate_import(&json.value, checkpoint)
            .map_err(RepositoryError::Profile)
    }
    fn decode_legacy(&self, _bytes: &[u8], _identity: &str) -> Result<Value, String> {
        Err("profile uses decode_legacy_source".into())
    }
    fn legacy_list_metadata(&self, first_line: &[u8], identity: &str) -> Result<Value, String>;
    /// True only when decoding consumed the entire selected source. A prefix
    /// importer derives this from its parsed source, never from the candidate.
    /// Full-document decoders (the default) reject any unconsumed bytes.
    fn legacy_complete(&self, _legacy: &Value) -> bool {
        true
    }
    fn checkpoint_for_import(&self, _legacy: &Value) -> Result<Checkpoint, String> {
        Err("profile uses checkpoint_for_legacy".into())
    }
    /// Independently compare all normalized legacy meaning with the candidate.
    fn validate_import(&self, _legacy: &Value, _checkpoint: &Checkpoint) -> Result<(), String> {
        Err("profile uses validate_legacy_import".into())
    }
    fn audit_tool(&self, grant: &Grant) -> String;
}
