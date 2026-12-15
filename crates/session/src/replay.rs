//! Sawyer entry conversion shared by legacy replay and compaction.
use crate::session::SessionEntry;
pub use sawyer_runtime_host::compaction::user_text_message;
use sawyer_runtime_messages::{InputContent, Message, UserContent, UserMessage};
use serde::Deserialize;
use serde_json::Value;
/// Prefix and suffix applied when a compaction summary re-enters context as a user message.
pub const COMPACTION_SUMMARY_PREFIX: &str =
    "The conversation history before this point was compacted into the following summary:\n\n<summary>\n";
pub const COMPACTION_SUMMARY_SUFFIX: &str = "\n</summary>";

/// Prefix and suffix applied when a branch summary re-enters context.
pub const BRANCH_SUMMARY_PREFIX: &str =
    "The following is a summary of a branch that this conversation came back from:\n\n<summary>\n";
pub const BRANCH_SUMMARY_SUFFIX: &str = "</summary>";

/// Convert a session entry into the LLM message it contributes to context.
///
/// Summary entries are wrapped as user messages for both replay and compaction.
pub fn entry_to_message(entry: &SessionEntry, timestamp: i64) -> Option<Message> {
    match entry {
        SessionEntry::Message { message, .. } => Some(message.as_ref().clone()),
        SessionEntry::BranchSummary { summary, .. } if !summary.is_empty() => {
            Some(user_text_message(
                format!("{BRANCH_SUMMARY_PREFIX}{summary}{BRANCH_SUMMARY_SUFFIX}"),
                timestamp,
            ))
        }
        SessionEntry::CustomMessage { content, .. } => {
            custom_message_to_message(content, timestamp)
        }
        _ => None,
    }
}

/// Convert a `custom_message` entry's `content` into a replayable `user` message.
///
/// Supports both plain strings and arrays of `{ type: "text" | "image", ... }`
/// blocks so structured custom messages survive replay.
fn custom_message_to_message(content: &Value, timestamp: i64) -> Option<Message> {
    match content {
        Value::String(text) if !text.is_empty() => Some(user_text_message(text.clone(), timestamp)),
        Value::Array(items) => {
            let blocks: Vec<InputContent> = items
                .iter()
                .filter_map(|block| InputContent::deserialize(block).ok())
                .collect();
            if blocks.is_empty() {
                None
            } else {
                Some(Message::User(UserMessage {
                    content: UserContent::Blocks(blocks),
                    timestamp,
                }))
            }
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn custom_message_array_content_survives_replay() {
        let entry = SessionEntry::CustomMessage {
            id: "c1".to_string(),
            parent_id: None,
            timestamp: "t".to_string(),
            custom_type: "note".to_string(),
            content: serde_json::json!([
                { "type": "text", "text": "look at this" },
                { "type": "image", "data": "YWJj", "mimeType": "image/png" },
            ]),
            details: None,
            display: true,
        };
        let message = entry_to_message(&entry, 0).expect("array content becomes a message");
        match message {
            Message::User(UserMessage {
                content: UserContent::Blocks(blocks),
                ..
            }) => {
                assert_eq!(blocks.len(), 2);
                assert!(matches!(blocks[0], InputContent::Text(_)));
                assert!(matches!(blocks[1], InputContent::Image(_)));
            }
            other => panic!("expected blocks user message, got {other:?}"),
        }
    }
    #[test]
    fn custom_message_string_content_survives_replay() {
        let entry = SessionEntry::CustomMessage {
            id: "c1".to_string(),
            parent_id: None,
            timestamp: "t".to_string(),
            custom_type: "note".to_string(),
            content: serde_json::json!("a plain note"),
            details: None,
            display: true,
        };
        let message = entry_to_message(&entry, 0).expect("string content becomes a message");
        match message {
            Message::User(UserMessage {
                content: UserContent::Text(text),
                ..
            }) => assert_eq!(text, "a plain note"),
            other => panic!("expected text user message, got {other:?}"),
        }
    }
}
