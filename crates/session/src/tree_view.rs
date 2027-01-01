//! Read-only rows for the interactive session tree. Kept branches are decoded
//! individually. The returned graph owns previews and local row positions.
use crate::{
    runtime_archive::{self as archive, ArchiveError, BranchIdentity, TreeEntry, TreeParent},
    session::{
        legacy::{header_metadata, LegacyDocument},
        SessionEntry,
    },
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Content, Message, Role},
};
use sawyer_runtime_messages::{AssistantContent, Message as NativeMessage, UserContent};
use std::collections::{BTreeMap, HashMap};

const PREVIEW_MAX: usize = 56;

pub struct Row {
    pub parent: Option<usize>,
    pub head: bool,
    pub tag: &'static str,
    pub preview: String,
    pub message: bool,
}

#[derive(Default)]
pub struct Section {
    pub kept: bool,
    pub rows: Vec<Row>,
    pub queued: Vec<String>,
}

/// Keep at most one extra visible character, even for a multi-megabyte reply.
fn preview(parts: impl Iterator<Item = char>, collapse_spaces: bool) -> String {
    let mut text = String::new();
    let mut count = 0;
    let mut space = false;
    for c in parts {
        if collapse_spaces && c.is_whitespace() {
            space = !text.is_empty();
            continue;
        }
        if space && count < PREVIEW_MAX {
            text.push(' ');
            count += 1;
        }
        if count == PREVIEW_MAX {
            text.push('…');
            break;
        }
        text.push(c);
        count += 1;
        space = false;
    }
    text
}

fn record_label(entry: &SessionEntry) -> (&'static str, String) {
    match entry {
        SessionEntry::Message { message, .. } => match message.as_ref() {
            NativeMessage::User(u) => (
                "user",
                match &u.content {
                    UserContent::Text(text) => preview(text.chars(), true),
                    UserContent::Blocks(_) => "[blocks]".into(),
                },
            ),
            NativeMessage::Assistant(a) => (
                "asst",
                preview(
                    a.content
                        .iter()
                        .filter_map(|part| match part {
                            AssistantContent::Text(t) => Some(t.text.chars()),
                            _ => None,
                        })
                        .flatten(),
                    true,
                ),
            ),
            NativeMessage::ToolResult(_) => ("tool", String::new()),
            _ => ("unknown", String::new()),
        },
        SessionEntry::ModelChange { model_id, .. } => ("model", model_id.clone()),
        SessionEntry::ThinkingLevelChange { thinking_level, .. } => {
            ("think", thinking_level.clone())
        }
        SessionEntry::ActiveToolsChange {
            active_tool_names, ..
        } => ("tools", active_tool_names.join(", ")),
        SessionEntry::Compaction { summary, .. } => ("compact", preview(summary.chars(), false)),
        SessionEntry::BranchSummary { summary, .. } => ("branch", preview(summary.chars(), false)),
        SessionEntry::SessionInfo { name, .. } => ("name", name.clone().unwrap_or_default()),
        SessionEntry::Label { label, .. } => (
            "label",
            preview(label.as_deref().unwrap_or_default().chars(), false),
        ),
        SessionEntry::Custom { custom_type, .. }
        | SessionEntry::CustomMessage { custom_type, .. } => ("custom", custom_type.clone()),
        SessionEntry::Leaf { target_id, .. } => (
            "leaf",
            target_id
                .as_ref()
                .map(|id| id.chars().take(8).collect())
                .unwrap_or_else(|| "root".into()),
        ),
    }
}

fn message_label(message: &Message) -> (&'static str, String) {
    if sawyer_runtime::protocol::is_job_observation_message(message) {
        let text = message
            .content
            .iter()
            .filter_map(|part| match part {
                Content::Text(s) => Some(s.chars()),
                _ => None,
            })
            .flatten();
        return ("job", preview(text, true));
    }
    match message.role {
        Role::Tool => ("tool", String::new()),
        Role::User => (
            "user",
            crate::runtime_codec::user_text(message)
                .map(|t| preview(t.chars(), true))
                .unwrap_or_else(|| "[blocks]".into()),
        ),
        Role::Assistant | Role::System => {
            let text = message
                .content
                .iter()
                .filter_map(|part| match part {
                    Content::Text(s) => Some(s.chars()),
                    _ => None,
                })
                .flatten();
            (
                if message.role == Role::Assistant {
                    "asst"
                } else {
                    "system"
                },
                preview(text, true),
            )
        }
        _ => ("unknown", String::new()),
    }
}

/// Legacy users and callers observing a JSONL file see the original graph.
pub fn legacy(entries: &[SessionEntry], leaf: Option<&str>) -> Section {
    let positions: HashMap<_, _> = entries
        .iter()
        .enumerate()
        .map(|(i, e)| (e.id(), i))
        .collect();
    let rows = entries
        .iter()
        .map(|entry| {
            let (tag, preview) = record_label(entry);
            Row {
                parent: entry.parent_id().and_then(|id| positions.get(id).copied()),
                head: leaf == Some(entry.id()),
                tag,
                preview,
                message: matches!(entry, SessionEntry::Message { .. }),
            }
        })
        .collect();
    Section {
        rows,
        ..Section::default()
    }
}

fn section(
    doc: Option<&LegacyDocument<'_>>,
    messages: &sawyer_runtime::records::Records<Message>,
    tree: &archive::TreeMetadata,
    branch: BranchIdentity,
    pending: &[archive::PendingInput],
) -> Result<Section, ArchiveError> {
    let kept = matches!(branch, BranchIdentity::Archive(_));
    let head = archive::display_leaf(messages, tree, branch.clone())?;
    let nodes = if let Some(doc) = doc.filter(|_| tree.legacy.is_some()) {
        let mut original = archive::project_legacy(doc);
        original.extend(archive::project_imported_tree(messages, tree, branch, doc)?);
        original
    } else {
        archive::project_tree(messages, tree, branch)?
    };
    let mut positions = BTreeMap::new();
    let mut rows = Vec::with_capacity(nodes.len());
    for node in nodes {
        let parent =
            match node.parent {
                TreeParent::Chain(id) => Some(*positions.get(&id).ok_or_else(|| {
                    ArchiveError::InvalidMetadata("tree parent is missing".into())
                })?),
                TreeParent::Root | TreeParent::Source(_) => None,
            };
        let (tag, preview) = match node.entry {
            TreeEntry::Message(m) => message_label(m),
            TreeEntry::Record(entry) => record_label(entry),
        };
        let message = matches!(
            node.entry,
            TreeEntry::Message(_) | TreeEntry::Record(SessionEntry::Message { .. })
        );
        let current = !kept && head.as_ref() == Some(&node.id);
        positions.insert(node.id, rows.len());
        rows.push(Row {
            parent,
            tag,
            preview,
            head: current,
            message,
        });
    }
    let queued = pending
        .iter()
        .map(|input| {
            let mut parts = input
                .message
                .content
                .iter()
                .filter_map(|part| match part {
                    Content::Text(text) => Some(text.as_str()),
                    _ => None,
                })
                .peekable();
            if parts.peek().is_none() {
                return "[blocks]".into();
            }
            preview(
                parts.flat_map(|text| text.chars().chain(std::iter::once(' '))),
                true,
            )
        })
        .collect();
    Ok(Section { kept, rows, queued })
}

pub fn snapshot(cp: &Checkpoint) -> Result<Vec<Section>, ArchiveError> {
    let source = archive::legacy_text(cp)?;
    let doc = source
        .as_deref()
        .map(|text| {
            let bytes = text.as_bytes();
            let header = header_metadata(bytes)
                .ok_or_else(|| ArchiveError::InvalidMetadata("invalid legacy header".into()))?;
            LegacyDocument::borrowed(bytes, &header.id)
                .map_err(|error| ArchiveError::InvalidMetadata(error.to_string()))
        })
        .transpose()?;
    let mut sections = Vec::new();
    for summary in archive::index(cp)?.branches {
        let kept = archive::read_branch(cp, &summary.namespace)?;
        sections.push(section(
            doc.as_ref(),
            &kept.messages,
            &kept.tree,
            BranchIdentity::Archive(summary.namespace),
            &kept.pending_inputs,
        )?);
    }
    sections.push(section(
        doc.as_ref(),
        &cp.messages,
        &archive::active_tree(cp)?,
        BranchIdentity::Active,
        &[],
    )?);
    Ok(sections)
}
