//! The controller's live events, TurnEnd and AgentEnd use projection::decode,
//! the same typed reader as reloaded content. Explicit null is wire data.
use super::*;
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Grant, Id, Limits},
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        file_codec, Format, Profile,
    },
};
use serde_json::json;

fn stored(details: Option<Value>) -> rt::Message {
    let mut value = json!({"toolCallId":"call","toolName":"fixture","content":[{"type":"text","text":"done"}],"isError":false,"timestamp":123});
    if let Some(details) = details {
        value["details"] = details;
    }
    rt::Message {
        id: Id("1:1:call:result".into()),
        role: rt::Role::Tool,
        content: vec![rt::Content::ToolResult {
            call: Id("call".into()),
            value,
            error: false,
        }],
        metadata: Default::default(),
    }
}
fn value(message: &rt::Message) -> &Value {
    let [rt::Content::ToolResult { value, .. }] = message.content.as_slice() else {
        panic!("tool")
    };
    value
}
fn roundtrip(details: Option<Value>) {
    let stored = stored(details);
    let typed = decode(&stored).unwrap();
    let mut expected = value(&stored).clone();
    expected["role"] = json!("toolResult");
    assert_eq!(serde_json::to_value(&typed).unwrap(), expected);
    let encoded = encode(stored.id.clone(), &typed).unwrap();
    assert_eq!(value(&encoded), value(&stored));
}
#[test]
fn missing_details_stays_missing_in_both_directions() {
    roundtrip(None)
}
#[test]
fn null_details_stays_present_in_both_directions() {
    roundtrip(Some(Value::Null))
}
#[test]
fn object_details_stays_equal_in_both_directions() {
    roundtrip(Some(json!({"nested":[null,1,"data"]})))
}

struct TypedProfile;
impl Profile for TypedProfile {
    fn format(&self) -> Format {
        Format {
            name: "test.typed-result".into(),
            version: 1,
        }
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, identity: &str) -> Result<(), String> {
        cp.validate().map_err(|e| e.to_string())?;
        self.validate_metadata(&self.metadata(cp)?, identity)?;
        crate::codec::validate_checkpoint(None, cp)
    }
    fn validate_commit(
        &self,
        before: Option<&Checkpoint>,
        after: &Checkpoint,
        _: &str,
    ) -> Result<(), String> {
        crate::codec::validate_checkpoint(before, after)
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<Value, String> {
        Ok(json!({"id":cp.scope}))
    }
    fn validate_metadata(&self, metadata: &Value, identity: &str) -> Result<(), String> {
        if metadata["id"] == identity {
            Ok(())
        } else {
            Err("fixture identity mismatch".into())
        }
    }
    fn list_metadata(&self, metadata: &Value) -> Result<Value, String> {
        Ok(metadata.clone())
    }
    fn metadata_changed(&self, before: &Checkpoint, after: &Checkpoint) -> bool {
        before.scope != after.scope
    }
    fn decode_legacy(&self, _: &[u8], _: &str) -> Result<Value, String> {
        Err("no legacy fixture".into())
    }
    fn legacy_list_metadata(&self, _: &[u8], _: &str) -> Result<Value, String> {
        Err("no legacy fixture".into())
    }
    fn checkpoint_for_import(&self, _: &Value) -> Result<Checkpoint, String> {
        Err("no legacy fixture".into())
    }
    fn validate_import(&self, _: &Value, _: &Checkpoint) -> Result<(), String> {
        Err("no legacy fixture".into())
    }
    fn audit_tool(&self, grant: &Grant) -> String {
        grant.call.name.clone()
    }
}
#[path = "projection_migrated_tests.rs"]
mod migrated;
pub(crate) use migrated::reopened_v17;

#[test]
fn checksummed_session_reload_preserves_the_live_null_details_json() {
    let message = stored(Some(Value::Null));
    let live_wire = serde_json::to_value(decode(&message).unwrap()).unwrap();
    assert!(live_wire.get("details").is_some_and(Value::is_null));
    let cp = Checkpoint::new_closed(
        Id("lane".into()),
        "session".into(),
        vec![message],
        Limits::default(),
    );
    let display = TypedProfile.metadata(&cp).unwrap();
    let image = Envelope {
        changed_secs: 1,
        schema: SCHEMA,
        profile: TypedProfile.format(),
        identity: "session".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            checkpoint: cp.into(),
            display,
        })),
    };
    let bytes = image.encode(&TypedProfile).unwrap();
    let decoded = file_codec::decode_reader(std::io::Cursor::new(&bytes), &TypedProfile).unwrap();
    let Body::Live(live) = decoded.image.body else {
        panic!("live")
    };
    TypedProfile
        .validate_checkpoint(&live.checkpoint, "session")
        .unwrap();
    let reloaded = decode(&live.checkpoint.messages[0]).unwrap();
    assert_eq!(serde_json::to_value(&reloaded).unwrap(), live_wire);
    assert_eq!(
        value(&encode(Id("same".into()), &reloaded).unwrap()),
        value(&live.checkpoint.messages[0])
    );
}
