//! Visible interrupted output is history, never a successful tool plan. The
//! original partial remains available verbatim for presentation and audit.
use crate::protocol::*;
use serde_json::Value;

pub const NAMESPACE: &str = "runtime.interrupted.v1";

pub fn is_interrupted(message: &Message) -> bool {
    message.role == Role::Assistant && message.metadata.contains_key(NAMESPACE)
}

/// Hosts skip the raw extension when constructing provider input, and retain
/// the tag for display. Opaque replay for an unfinished response must not be
/// passed off as a successfully completed response.
pub fn visible_content(message: &Message) -> impl Iterator<Item = &Content> {
    message.content.iter().filter(|c| {
        matches!(c, Content::Image { .. })
            || matches!(c, Content::Text(text) if !text.trim().is_empty())
    })
}

pub(crate) fn projection(
    operation: &OperationId,
    partial: &Message,
) -> Result<Option<Message>, Error> {
    let mut content: Vec<_> = visible_content(partial).cloned().collect();
    if content.is_empty() {
        return Ok(None);
    }
    content.push(Content::Extension {
        namespace: NAMESPACE.into(),
        value: serde_json::to_value(partial).map_err(|e| Error::Operation(e.to_string()))?,
    });
    let provenance: Value =
        serde_json::to_value(operation).map_err(|e| Error::Operation(e.to_string()))?;
    Ok(Some(Message {
        id: Id(format!(
            "{}:{}:{}:interrupted",
            operation.lane.0, operation.run, operation.sequence
        )),
        role: Role::Assistant,
        content,
        metadata: [(NAMESPACE.into(), provenance)].into(),
    }))
}
