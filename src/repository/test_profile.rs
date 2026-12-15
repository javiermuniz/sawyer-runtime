//! A consumer used only by repository tests. No application crate is needed.
use super::{Format, Profile};
use crate::{checkpoint::Checkpoint, protocol::Grant};
use serde_json::{json, Value};

pub struct TestProfile;
impl Profile for TestProfile {
    fn format(&self) -> Format {
        Format {
            name: "test.session".into(),
            version: 1,
        }
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, identity: &str) -> Result<(), String> {
        cp.validate().map_err(|e| e.to_string())?;
        self.validate_metadata(&self.metadata(cp)?, identity)
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<Value, String> {
        Ok(json!({"id":cp.scope.rsplit(':').next().unwrap_or_default()}))
    }
    fn validate_metadata(&self, metadata: &Value, identity: &str) -> Result<(), String> {
        if metadata.get("id").and_then(Value::as_str) != Some(identity) {
            return Err("test identity mismatch".into());
        }
        Ok(())
    }
    fn list_metadata(&self, metadata: &Value) -> Result<Value, String> {
        Ok(metadata.clone())
    }
    fn metadata_changed(&self, before: &Checkpoint, after: &Checkpoint) -> bool {
        before.host != after.host
    }
    fn decode_legacy(&self, bytes: &[u8], identity: &str) -> Result<Value, String> {
        let cp: Checkpoint = serde_json::from_slice(bytes).map_err(|e| e.to_string())?;
        self.validate_checkpoint(&cp, identity)?;
        serde_json::to_value(cp).map_err(|e| e.to_string())
    }
    fn legacy_list_metadata(&self, bytes: &[u8], identity: &str) -> Result<Value, String> {
        self.metadata(&self.checkpoint_for_import(&self.decode_legacy(bytes, identity)?)?)
    }
    fn checkpoint_for_import(&self, legacy: &Value) -> Result<Checkpoint, String> {
        serde_json::from_value(legacy.clone()).map_err(|e| e.to_string())
    }
    fn validate_import(&self, legacy: &Value, cp: &Checkpoint) -> Result<(), String> {
        if &self.checkpoint_for_import(legacy)? != cp {
            return Err("test import changed meaning".into());
        }
        Ok(())
    }
    fn audit_tool(&self, grant: &Grant) -> String {
        grant.call.name.clone()
    }
}
