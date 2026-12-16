//! Import-only consumer used by the scope and native regression fixtures.
use super::{profile::SourceCleanup, test_profile::TestProfile, Format, Profile};
use crate::{checkpoint::Checkpoint, protocol::Grant};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ImportFault {
    None,
    Convert,
    Validate,
    CommitBefore,
    CommitAfter,
    Cleanup,
    CleanupAfter,
    Temps,
    PanicConvert,
    PanicCommit,
}
pub(crate) struct ImportProfile(pub ImportFault);
impl Profile for ImportProfile {
    fn snapshot_on_compaction(&self) -> bool {
        true
    }
    fn source_cleanup(&self) -> SourceCleanup {
        SourceCleanup::ImportCallOnly
    }
    fn format(&self) -> Format {
        TestProfile.format()
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, id: &str) -> Result<(), String> {
        TestProfile.validate_checkpoint(cp, id)
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<Value, String> {
        TestProfile.metadata(cp)
    }
    fn validate_metadata(&self, value: &Value, id: &str) -> Result<(), String> {
        TestProfile.validate_metadata(value, id)
    }
    fn list_metadata(&self, value: &Value) -> Result<Value, String> {
        TestProfile.list_metadata(value)
    }
    fn metadata_changed(&self, a: &Checkpoint, b: &Checkpoint) -> bool {
        TestProfile.metadata_changed(a, b)
    }
    fn decode_legacy(&self, bytes: &[u8], id: &str) -> Result<Value, String> {
        let (prefix, complete) = bytes
            .strip_suffix(b"\nTORN")
            .map_or((bytes, true), |prefix| (prefix, false));
        Ok(
            serde_json::json!({"checkpoint":TestProfile.decode_legacy(prefix,id)?,"complete":complete}),
        )
    }
    fn legacy_list_metadata(&self, bytes: &[u8], id: &str) -> Result<Value, String> {
        TestProfile.legacy_list_metadata(bytes, id)
    }
    fn legacy_complete(&self, value: &Value) -> bool {
        value["complete"].as_bool() == Some(true)
    }
    fn checkpoint_for_import(&self, legacy: &Value) -> Result<Checkpoint, String> {
        if self.0 == ImportFault::PanicConvert {
            panic!("injected conversion panic");
        }
        if self.0 == ImportFault::Convert {
            return Err("injected conversion error".into());
        }
        TestProfile.checkpoint_for_import(&legacy["checkpoint"])
    }
    fn validate_import(&self, legacy: &Value, cp: &Checkpoint) -> Result<(), String> {
        if self.0 == ImportFault::Validate {
            return Err("injected comparison error".into());
        }
        TestProfile.validate_import(&legacy["checkpoint"], cp)
    }
    fn audit_tool(&self, grant: &Grant) -> String {
        TestProfile.audit_tool(grant)
    }
}
