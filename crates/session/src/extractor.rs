//! Read-only history for indexing canonical session files.
//!
//! A shallow projection authenticates the prefix and locates the final rows.
//! Reads use the same open handle across appends and atomic replacements. As
//! with `read_only::capture_prefix`, writers must never rewrite accepted bytes
//! in place. This observation does not validate a checkpoint for execution.
//!
//! Space scales with ordinal and branch indexes, the largest row and the
//! codec's tool round cache. Each archived branch is parsed one message at
//! a time. Images and thinking blocks are omitted from the event stream.
use crate::{
    runtime_adapter, runtime_archive as archive, runtime_codec, runtime_profile::SawyerProfile,
};
use sawyer_runtime::{
    host_value::PinnedText,
    protocol as rt,
    repository::{
        file_codec::{
            self, DeltaMeta, Position, Projection, RecordVisitor, Slot, SnapshotMeta, VisitAction,
        },
        Profile,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{fs::File, path::Path};

pub use crate::runtime_archive::BranchIdentity;
pub use sawyer_runtime::{
    protocol::Role,
    repository::{CodecError, ProjectionError},
};

mod active;
mod branches;
mod plan;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Watermark {
    pub revision: u64,
    pub valid_bytes: usize,
}

impl From<Position> for Watermark {
    fn from(position: Position) -> Self {
        Self {
            revision: position.revision,
            valid_bytes: position.valid_bytes,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode {
    /// Replace all indexed rows for the session, including removed branches.
    Replace,
    /// Only messages added after the supplied watermark were emitted.
    Append,
    /// The watermark still identifies the last accepted frame.
    Unchanged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Scan {
    pub watermark: Watermark,
    pub torn_tail: bool,
    pub mode: Mode,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Kind {
    UserText,
    AssistantText,
    ToolCall,
    ToolResult,
    CompactionSummary,
}

#[derive(Debug, PartialEq)]
pub struct Event {
    pub session_id: String,
    pub branch_id: BranchIdentity,
    /// Zero-based message ordinal within this branch, including omitted messages.
    pub seq: usize,
    /// Content block ordinal. A tool result combines its text blocks.
    pub block: usize,
    /// Unix milliseconds, when recorded.
    pub timestamp: Option<i64>,
    pub role: Role,
    pub kind: Kind,
    pub tool_name: Option<String>,
    pub call_id: Option<String>,
    pub text: String,
    /// Parsed arguments for calls, error status for results.
    pub metadata: Option<Value>,
}

/// Visit kept branches in epoch order, then the active branch. Each branch
/// includes raw pre-cut history. A durable summary follows the messages
/// stored with it, before later appends.
/// Imported seeds use their selected source path to recover earlier turns.
///
/// Persist the watermark per session and commit the emitted rows only on
/// success, according to [`Scan::mode`]. An error can follow earlier callbacks.
/// Resume verifies the whole prefix, even when there is no new output.
pub fn read(
    path: &Path,
    session_id: &str,
    after: Option<Watermark>,
    mut emit: impl FnMut(Event) -> Result<(), ProjectionError>,
) -> Result<Scan, CodecError> {
    let file = File::open(path)?;
    let profile = SawyerProfile::new(String::new(), Default::default());
    let projected = file_codec::project_file(
        &file,
        &profile.format(),
        plan::Fold {
            id: session_id,
            after,
            profile: &profile,
            scope: String::new(),
            revision: 0,
            plan: plan::Plan::default(),
        },
        |key| profile.pin_text_namespace(key),
    )?;
    let plan = projected.output;
    let watermark = projected.position.into();
    let mode = if after == Some(watermark) {
        Mode::Unchanged
    } else if plan.resume.is_some() {
        Mode::Append
    } else {
        Mode::Replace
    };
    if mode != Mode::Unchanged {
        let mut output = Output {
            id: session_id,
            branch: BranchIdentity::Active,
            seq: 0,
            seed_len: 0,
            emit: &mut emit,
        };
        if mode == Mode::Replace {
            branches::stream(&plan, &mut output)?;
        }
        output.branch = BranchIdentity::Active;
        output.start(
            plan.seed.as_ref(),
            plan.legacy.as_ref(),
            plan.resume,
            plan.messages.len(),
        )?;
        active::stream(&file, &profile, projected.position, &plan, &mut output)?;
    }
    Ok(Scan {
        watermark,
        torn_tail: projected.torn,
        mode,
    })
}

struct Output<'a> {
    id: &'a str,
    branch: BranchIdentity,
    seq: usize,
    seed_len: usize,
    emit: &'a mut dyn FnMut(Event) -> Result<(), ProjectionError>,
}

// Extraction emits one text event per result. When every payload is a
// separate nonempty text block, join them while decoding the row. Validate
// all original blocks before discarding their boundaries. Mixed and small
// blocks use the ordinary projection below.
fn join_result(message: &mut rt::Message, marker: &str, count: usize) -> Option<u8> {
    if message.role != Role::Tool {
        return None;
    }
    runtime_adapter::decode(message).ok()?;
    let [rt::Content::ToolResult { value, .. }] = message.content.as_mut_slice() else {
        return None;
    };
    let parts = value.get_mut("content")?.as_array_mut()?;
    if parts.len() != count
        || !parts.iter().all(|part| {
            part.get("type").and_then(Value::as_str) == Some("text")
                && part.get("text").and_then(Value::as_str) == Some(marker)
        })
    {
        return None;
    }
    parts.truncate(1);
    Some(b'\n')
}

// Project the envelope and pairing with empty strings in place of the
// payloads. Preserve malformed fields for the normal decoder to reject.
fn take_result_text(message: &mut rt::Message) -> Option<String> {
    let [rt::Content::ToolResult { value, .. }] = message.content.as_mut_slice() else {
        return None;
    };
    if let Value::String(text) = value {
        return Some(std::mem::take(text));
    }
    let parts = value.get_mut("content")?.as_array_mut()?;
    // Compute the final size before changing any field. Non-object
    // encodings fall back to projection of the original message.
    let bytes = parts
        .iter()
        .try_fold(0usize, |len, part| match part.get("type")?.as_str()? {
            "text" => Some(len + usize::from(len != 0) + part.get("text")?.as_str()?.len()),
            "image" => Some(len),
            _ => None,
        })?;
    let mut texts = parts.iter_mut().filter_map(|part| {
        let image = part.get("type")?.as_str()? == "image";
        if let Some(Value::String(signature)) = part.get_mut("textSignature") {
            *signature = String::new();
        }
        let Value::String(payload) = part.get_mut(if image { "data" } else { "text" })? else {
            return None;
        };
        let payload = std::mem::take(payload);
        (!image).then_some(payload)
    });
    // Images and leading empty blocks contribute no separators. Once text
    // begins, even an empty block contributes a newline.
    let mut joined = texts.find(|text| !text.is_empty()).unwrap_or_default();
    joined.reserve_exact(bytes - joined.len());
    for text in texts {
        joined.push('\n');
        joined.push_str(&text);
    }
    // Details are opaque and omitted from events.
    if let Some(details) = value.get_mut("details") {
        *details = Value::Null;
    }
    Some(joined)
}

impl Output<'_> {
    fn stored(&mut self, mut message: rt::Message, summary: bool) -> Result<(), ProjectionError> {
        let timestamp = runtime_codec::timestamp(&message);
        if message.role == Role::Tool {
            let text = take_result_text(&mut message);
            let sawyer_runtime_messages::Message::ToolResult(result) =
                runtime_adapter::decode(&message)?
            else {
                return Err("expected a tool result".into());
            };
            let mut event = self.event(Role::Tool, timestamp, 0, Kind::ToolResult);
            event.tool_name = Some(result.tool_name);
            event.call_id = Some(result.tool_call_id);
            event.metadata = Some(serde_json::json!({"is_error":result.is_error}));
            if let Some(text) = text {
                event.text = text;
            } else {
                for part in result.content {
                    if let sawyer_runtime_messages::InputContent::Text(t) = part {
                        if !event.text.is_empty() {
                            event.text.push('\n');
                        }
                        event.text.push_str(&t.text);
                    }
                }
            }
            (self.emit)(event)?;
            self.seq += 1;
            return Ok(());
        }
        let summary = summary || message.metadata.contains_key(runtime_codec::COMPACTION);
        let kind = if summary {
            Kind::CompactionSummary
        } else if message.role == Role::Assistant {
            Kind::AssistantText
        } else {
            Kind::UserText
        };
        for (block, part) in message.content.into_iter().enumerate() {
            let mut event = self.event(message.role, timestamp, block, kind);
            match part {
                rt::Content::Text(text) => event.text = text,
                rt::Content::ToolCall(call) => {
                    event.kind = Kind::ToolCall;
                    event.call_id = Some(call.id.0);
                    event.tool_name = Some(call.name);
                    event.metadata = call.arguments.parsed().map(|args| args.into_owned());
                    event.text = match call.arguments {
                        rt::Arguments::Invalid { raw, .. } => raw,
                        _ => event
                            .metadata
                            .as_ref()
                            .map(Value::to_string)
                            .unwrap_or_default(),
                    };
                }
                _ => continue,
            }
            (self.emit)(event)?;
        }
        self.seq += 1;
        Ok(())
    }

    fn event(&self, role: Role, timestamp: Option<i64>, block: usize, kind: Kind) -> Event {
        Event {
            session_id: self.id.into(),
            branch_id: self.branch.clone(),
            seq: self.seq,
            block,
            timestamp,
            role,
            kind,
            tool_name: None,
            call_id: None,
            text: String::new(),
            metadata: None,
        }
    }
}

// Skip image data while parsing stored rows. Keep the block position even
// for ignored content so that calls retain their original ordinal.
#[derive(Deserialize)]
struct Stored {
    id: rt::Id,
    role: Role,
    content: Vec<Block>,
    metadata: rt::MessageMetadata,
}

#[derive(Deserialize)]
enum Block {
    Text(String),
    ToolCall(rt::Call),
    ToolResult {
        call: rt::Id,
        value: Value,
        error: bool,
    },
    Image(serde::de::IgnoredAny),
    Extension(serde::de::IgnoredAny),
}

impl Stored {
    fn into_message(self) -> rt::Message {
        rt::Message {
            id: self.id,
            role: self.role,
            metadata: self.metadata,
            content: self
                .content
                .into_iter()
                .map(|part| match part {
                    Block::Text(t) => rt::Content::Text(t),
                    Block::ToolCall(call) => rt::Content::ToolCall(call),
                    Block::ToolResult { call, value, error } => {
                        rt::Content::ToolResult { call, value, error }
                    }
                    Block::Image(_) | Block::Extension(_) => rt::Content::Image {
                        mime: String::new(),
                        source: Value::Null,
                    },
                })
                .collect(),
        }
    }
}
