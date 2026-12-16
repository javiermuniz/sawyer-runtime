use super::*;
use sawyer_runtime::{
    checkpoint::Effect,
    protocol::*,
    repository::{migration::StoredCheckpoint, native},
};
use sawyer_runtime_messages::{AssistantMessage, ToolCall};
use std::{path::Path, sync::Arc};

// These logical v17 images contain the historical string disposition. Only new pairing adds metadata.
pub(crate) fn reopened_v17(paired: bool) -> Checkpoint {
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "session".into(),
        vec![],
        Limits::default(),
    );
    let owner = cp.claim_owner().unwrap();
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!("model")
    };
    let mut assistant = encode(
        Id("provider-assigned-id".into()),
        &sawyer_runtime_messages::Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::ToolCall(ToolCall {
                id: "id:with:colons".into(),
                name: "fixture".into(),
                arguments: json!({}),
                thought_signature: None,
            })],
            ..Default::default()
        }),
    )
    .unwrap();
    let Content::ToolCall(call) = &mut assistant.content[0] else {
        panic!("call")
    };
    call.arguments = Arguments::Invalid {
        raw: "{broken".into(),
        reason: "parser text".into(),
    };
    cp.model_result(
        &operation,
        ModelResult {
            message: assistant.clone(),
            usage: Value::Null,
            truncated: false,
        },
    )
    .unwrap();
    if paired {
        assert!(cp.pair_tools(&owner).unwrap());
        cp.messages[1].metadata.remove(SUPPRESSION_METADATA);
    }
    let mut old = serde_json::to_value(&cp).unwrap();
    old["version"] = json!(17);
    old["tools"][0]["state"] = json!({"Suppressed":"parser text"});
    // v17 model_result did not add an event when it classified malformed arguments.
    old["events"]
        .as_array_mut()
        .unwrap()
        .retain(|e| e["kind"].get("Suppressed").is_none());
    let image = StoredCheckpoint::decode(&serde_json::to_vec(&old).unwrap()).unwrap();
    assert!(image.requires_replace());
    let migrated = image.checkpoint().clone();
    assert_eq!(migrated.messages[0], assistant);
    let dir = std::env::temp_dir().join(format!(
        "sawyer-host-v17-{}-{}-{paired}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir(&dir).unwrap();
    let relative = Path::new("");
    {
        let repo =
            native::open_for_create(&dir, relative, "session", Arc::new(TypedProfile)).unwrap();
        repo.create(migrated).unwrap();
    }
    {
        let repo = native::open(&dir, relative, "session", Arc::new(TypedProfile)).unwrap();
        let runtime = repo.runtime().unwrap();
        let owner = runtime.claim().unwrap();
        if !paired {
            runtime
                .transaction(|cp| {
                    assert!(cp.pair_tools(owner.token())?);
                    Ok(())
                })
                .unwrap();
        }
        owner.release().unwrap();
    }
    let cp = {
        let repo = native::open(&dir, relative, "session", Arc::new(TypedProfile)).unwrap();
        let cp = repo.read_checkpoint().unwrap().unwrap();
        (*cp).clone()
    };
    std::fs::remove_dir_all(dir).unwrap();
    assert_eq!(cp.messages[0], assistant);
    assert_eq!(
        cp.messages[1].metadata.get(SUPPRESSION_METADATA).cloned(),
        (!paired).then(|| json!("legacy"))
    );
    let display = decode(&cp.messages[0]).unwrap();
    assert_eq!(
        serde_json::to_value(&display).unwrap()["content"][0]["arguments"],
        "{broken"
    );
    let replay = decode_context(&cp).unwrap();
    assert_eq!(
        serde_json::to_value(&replay[0]).unwrap()["content"][0]["arguments"],
        json!({})
    );
    assert!(encode(Id("repeat".into()), &display).is_err());
    assert!(encode(Id("repeat".into()), &replay[0]).is_err());
    cp
}
