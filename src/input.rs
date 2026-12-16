//! Control input shape and external attribution. Authentication stays with the
//! host's AdmittedControl; a provider role or metadata never grants authority.
use crate::protocol::{Content, ControlKind, Error, Id, Message, Role};
use serde::{Deserialize, Serialize};

pub const EXTERNAL_INPUT: &str = "runtime.external-input.v1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExternalSource {
    pub sender: String,
}

/// One text payload, framed by the host before admission. This constructor
/// grants no permission and does not authenticate its caller or sender.
pub fn external(id: Id, sender: String, text: String) -> Message {
    Message {
        id,
        role: Role::User,
        content: vec![Content::Text(text)],
        metadata: [(EXTERNAL_INPUT.into(), serde_json::json!({"sender": sender}))].into(),
    }
}

pub fn source(message: &Message) -> Option<ExternalSource> {
    let source: ExternalSource =
        serde_json::from_value(message.metadata.get(EXTERNAL_INPUT)?.clone()).ok()?;
    (!source.sender.trim().is_empty()).then_some(source)
}

pub(crate) fn validate_control(kind: &ControlKind) -> Result<(), Error> {
    let (message, observation) = match kind {
        ControlKind::Observation(message) => (message, true),
        ControlKind::Steer(message) | ControlKind::FollowUp(message) => (message, false),
        _ => return Ok(()),
    };
    if message.role != Role::User {
        return Err(Error::Operation(
            "input control requires a user message".into(),
        ));
    }
    if message.metadata.contains_key(crate::interrupted::NAMESPACE) {
        return Err(Error::Operation(
            "reserved interruption metadata in control".into(),
        ));
    }
    if observation {
        if message.id.0.is_empty()
            || source(message).is_none()
            || !matches!(message.content.as_slice(), [Content::Text(text)] if !text.trim().is_empty())
        {
            return Err(Error::Operation("invalid external input message".into()));
        }
    } else if message.metadata.contains_key(EXTERNAL_INPUT) {
        return Err(Error::Operation(
            "external provenance requires an observation control".into(),
        ));
    }
    Ok(())
}
