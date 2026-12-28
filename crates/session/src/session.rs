//! Pure Sawyer session types, legacy parsing and branch replay.
use sawyer_runtime_messages::Message;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Borrow;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
#[path = "session_legacy.rs"]
pub mod legacy;
pub const SESSION_VERSION: u32 = 3;
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ReadError {
    #[error("session entry {0} not found")]
    NotFound(String),
    #[error("invalid session file {path}: {message}")]
    InvalidSession { path: String, message: String },
    #[error("session serialization error: {0}")]
    Serde(String),
}
impl ReadError {
    fn invalid(path: &Path, message: impl Into<String>) -> Self {
        Self::InvalidSession {
            path: path.display().to_string(),
            message: message.into(),
        }
    }
}
/// A `{ provider, modelId }` reference, as stored in the session context.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModelRef {
    pub provider: String,
    pub model_id: String,
}

/// State built by replaying one branch of the session tree.
///
/// Holds the conversation messages and the active model, thinking level, and
/// tool selections at the leaf. `thinking_level` is `None` when the branch
/// never recorded a change, so callers can distinguish unset from `"off"`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct SessionContext {
    pub messages: Vec<Message>,
    pub thinking_level: Option<String>,
    pub model: Option<ModelRef>,
    pub active_tool_names: Option<Vec<String>>,
}

/// Metadata about a session file.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionMetadata {
    /// Stable session id from the header.
    pub id: String,
    /// Header creation timestamp in ISO 8601 format.
    pub created_at: String,
    /// Working directory recorded at creation.
    pub cwd: String,
    /// Path to this session's `.jsonl` file.
    pub path: PathBuf,
    /// Path to the parent session, when this one was forked from another file.
    pub parent_session_path: Option<String>,
}

/// One node in the session tree.
///
/// Internally tagged on `type`, with `id`, `parentId`, and `timestamp` base fields.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum SessionEntry {
    /// A conversation message.
    #[serde(rename_all = "camelCase")]
    Message {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        /// Boxed: `Message` dominates the enum size otherwise. Serializes inline.
        message: Box<Message>,
    },
    /// The thinking level changed.
    #[serde(rename_all = "camelCase")]
    ThinkingLevelChange {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        thinking_level: String,
    },
    /// The active model changed.
    #[serde(rename_all = "camelCase")]
    ModelChange {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        provider: String,
        model_id: String,
    },
    /// The set of enabled tools changed.
    #[serde(rename_all = "camelCase")]
    ActiveToolsChange {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        active_tool_names: Vec<String>,
    },
    /// A compaction summary that replaces earlier history.
    #[serde(rename_all = "camelCase")]
    Compaction {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        summary: String,
        first_kept_entry_id: String,
        tokens_before: i64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from_hook: Option<bool>,
    },
    /// A summary of an abandoned branch.
    #[serde(rename_all = "camelCase")]
    BranchSummary {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        from_id: String,
        summary: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        from_hook: Option<bool>,
    },
    /// An opaque, non-message custom entry for extensions.
    #[serde(rename_all = "camelCase")]
    Custom {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        custom_type: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data: Option<Value>,
    },
    /// A custom entry that reconstructs into a user message during replay.
    #[serde(rename_all = "camelCase")]
    CustomMessage {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        custom_type: String,
        /// `string | (TextContent | ImageContent)[]` — kept opaque.
        content: Value,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        details: Option<Value>,
        display: bool,
    },
    /// A human label attached to another entry (empty/absent label clears it).
    #[serde(rename_all = "camelCase")]
    Label {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        target_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        label: Option<String>,
    },
    /// A session name (`session_info`).
    #[serde(rename_all = "camelCase")]
    SessionInfo {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        name: Option<String>,
    },
    /// Records the active leaf. Its `target_id` (possibly `null`) becomes the
    /// new leaf, which is how forking to an earlier point is persisted.
    #[serde(rename_all = "camelCase")]
    Leaf {
        id: String,
        parent_id: Option<String>,
        timestamp: String,
        /// Serialized explicitly as `null` when unset.
        target_id: Option<String>,
    },
}

impl SessionEntry {
    /// This entry's id.
    pub fn id(&self) -> &str {
        match self {
            SessionEntry::Message { id, .. }
            | SessionEntry::ThinkingLevelChange { id, .. }
            | SessionEntry::ModelChange { id, .. }
            | SessionEntry::ActiveToolsChange { id, .. }
            | SessionEntry::Compaction { id, .. }
            | SessionEntry::BranchSummary { id, .. }
            | SessionEntry::Custom { id, .. }
            | SessionEntry::CustomMessage { id, .. }
            | SessionEntry::Label { id, .. }
            | SessionEntry::SessionInfo { id, .. }
            | SessionEntry::Leaf { id, .. } => id,
        }
    }

    /// This entry's parent id, or `None` at the root.
    pub fn parent_id(&self) -> Option<&str> {
        let parent = match self {
            SessionEntry::Message { parent_id, .. }
            | SessionEntry::ThinkingLevelChange { parent_id, .. }
            | SessionEntry::ModelChange { parent_id, .. }
            | SessionEntry::ActiveToolsChange { parent_id, .. }
            | SessionEntry::Compaction { parent_id, .. }
            | SessionEntry::BranchSummary { parent_id, .. }
            | SessionEntry::Custom { parent_id, .. }
            | SessionEntry::CustomMessage { parent_id, .. }
            | SessionEntry::Label { parent_id, .. }
            | SessionEntry::SessionInfo { parent_id, .. }
            | SessionEntry::Leaf { parent_id, .. } => parent_id,
        };
        parent.as_deref()
    }
}

/// Return the active leaf id after appending `entry`.
///
/// A `leaf` entry redirects to its `target_id`. Any other entry becomes the leaf.
pub fn leaf_id_after_entry(entry: &SessionEntry) -> Option<String> {
    match entry {
        SessionEntry::Leaf { target_id, .. } => target_id.clone(),
        other => Some(other.id().to_string()),
    }
}

/// Replay one root-to-leaf branch into a [`SessionContext`].
///
/// When the branch contains a compaction entry, its summary replaces earlier
/// history before `first_kept_entry_id` as a wrapped `user` message.
/// Retained entries and later entries follow in order.
/// Branch-summary and custom-message entries also convert to `user` messages
/// via [`crate::replay::entry_to_message`].
/// Model, thinking level, and active tools reflect the last recorded change.
///
/// The path accepts owned entries or references to avoid unnecessary copies.
pub fn build_session_context<E: Borrow<SessionEntry>>(path: &[E]) -> SessionContext {
    let mut ctx = context_settings(path);
    visit_context_messages(path, |_, message| ctx.messages.push(message));
    ctx
}

fn context_settings<E: Borrow<SessionEntry>>(path: &[E]) -> SessionContext {
    let mut ctx = SessionContext::default();

    // State is cumulative regardless of compaction.
    for entry in path {
        match entry.borrow() {
            SessionEntry::ThinkingLevelChange { thinking_level, .. } => {
                ctx.thinking_level = Some(thinking_level.clone());
            }
            SessionEntry::ModelChange {
                provider, model_id, ..
            } => {
                ctx.model = Some(ModelRef {
                    provider: provider.clone(),
                    model_id: model_id.clone(),
                });
            }
            SessionEntry::ActiveToolsChange {
                active_tool_names, ..
            } => {
                ctx.active_tool_names = Some(active_tool_names.clone());
            }
            SessionEntry::Message { message, .. } => {
                if let Message::Assistant(assistant) = message.as_ref() {
                    ctx.model = Some(ModelRef {
                        provider: assistant.provider.clone(),
                        model_id: assistant.model.clone(),
                    });
                }
            }
            _ => {}
        }
    }

    ctx
}

/// One compaction-aware replay for both model context and durable seed binding.
/// The summary uses the compaction entry's identity, followed by the retained
/// range in chronological order. Settings are handled by build_session_context.
pub fn visit_context_messages<E: Borrow<SessionEntry>>(
    path: &[E],
    mut visit: impl FnMut(&str, Message),
) {
    for index in replay_indices(path) {
        let entry = path[index].borrow();
        if let Some(message) = replay_message(entry) {
            visit(entry.id(), message);
        }
    }
}

// Only the last compaction emits a summary, even if the retained range
// includes earlier compactions. Import uses the same order to index lines.
fn replay_indices<E: Borrow<SessionEntry>>(path: &[E]) -> impl Iterator<Item = usize> + '_ {
    let cut = path
        .iter()
        .enumerate()
        .rev()
        .find_map(|(i, entry)| match entry.borrow() {
            SessionEntry::Compaction {
                first_kept_entry_id,
                ..
            } => Some((i, first_kept_entry_id)),
            _ => None,
        });
    let start = cut.map_or(0, |(index, kept)| {
        path[..index]
            .iter()
            .position(|entry| entry.borrow().id() == kept)
            .unwrap_or(index)
    });
    cut.map(|(index, _)| index).into_iter().chain(
        (start..path.len())
            .filter(|&i| !matches!(path[i].borrow(), SessionEntry::Compaction { .. })),
    )
}

pub(crate) fn replay_message(entry: &SessionEntry) -> Option<Message> {
    use crate::replay::{
        entry_to_message, user_text_message, COMPACTION_SUMMARY_PREFIX, COMPACTION_SUMMARY_SUFFIX,
    };
    match entry {
        SessionEntry::Compaction { summary, .. } => Some(user_text_message(
            format!("{COMPACTION_SUMMARY_PREFIX}{summary}{COMPACTION_SUMMARY_SUFFIX}"),
            0,
        )),
        _ => entry_to_message(entry, 0),
    }
}

/// Header line for a JSONL session file.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHeader {
    #[serde(rename = "type")]
    pub kind: String,
    pub version: u32,
    pub id: String,
    pub timestamp: String,
    pub cwd: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_session: Option<String>,
}

pub fn validate_entry(entry: &SessionEntry, by_id: &HashMap<String, usize>) -> Result<(), String> {
    if by_id.contains_key(entry.id()) {
        return Err(format!("duplicate entry id {}", entry.id()));
    }
    if let Some(parent) = entry.parent_id() {
        if !by_id.contains_key(parent) {
            return Err(format!(
                "entry {} references missing or forward parent {parent}",
                entry.id()
            ));
        }
    }
    if let SessionEntry::Leaf {
        target_id: Some(target),
        ..
    } = entry
    {
        if !by_id.contains_key(target) {
            return Err(format!("leaf references missing target {target}"));
        }
    }
    Ok(())
}

pub fn header_to_metadata(header: &SessionHeader, path: &Path) -> SessionMetadata {
    SessionMetadata {
        id: header.id.clone(),
        created_at: header.timestamp.clone(),
        cwd: header.cwd.clone(),
        path: path.to_path_buf(),
        parent_session_path: header.parent_session.clone(),
    }
}

pub fn parse_header(line: &str, path: &Path) -> Result<SessionHeader, ReadError> {
    let header: SessionHeader = serde_json::from_str(line)
        .map_err(|e| ReadError::invalid(path, format!("invalid session header: {e}")))?;
    if header.kind != "session" {
        return Err(ReadError::invalid(
            path,
            "first line is not a session header",
        ));
    }
    if header.version != SESSION_VERSION {
        return Err(ReadError::invalid(
            path,
            format!("unsupported session version {}", header.version),
        ));
    }
    if header.id.is_empty() {
        return Err(ReadError::invalid(path, "session header is missing id"));
    }
    Ok(header)
}

#[cfg(test)]
#[path = "session_tests.rs"]
mod platform_tests;
