//! Full source parsing with only ancestry and replay facts retained between lines.
use super::*;
use crate::count::{LegacyCount, RULE};

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct LegacyFacts {
    pub complete: bool,
    pub leaf: Option<usize>,
    pub count: LegacyCount,
    pub preview: Option<usize>,
}

struct Fact {
    parent: Option<usize>,
    counted: bool,
    preview: bool,
    replay: bool,
    compaction: Option<Option<usize>>,
}

impl Fact {
    fn from_entry(entry: &SessionEntry, positions: &HashMap<String, usize>) -> Self {
        let mut fact = Self {
            parent: entry.parent_id().and_then(|id| positions.get(id).copied()),
            counted: false,
            preview: false,
            replay: false,
            compaction: None,
        };
        match entry {
            SessionEntry::Message { message, .. } => {
                fact.replay = true;
                fact.counted = crate::count::legacy_message(message);
                if let Message::User(sawyer_runtime_messages::UserMessage {
                    content: sawyer_runtime_messages::UserContent::Text(text),
                    ..
                }) = message.as_ref()
                {
                    fact.preview = crate::preview::eligible_line(text).is_some();
                }
            }
            SessionEntry::Compaction {
                first_kept_entry_id,
                ..
            } => {
                fact.compaction = Some(positions.get(first_kept_entry_id).copied());
            }
            SessionEntry::BranchSummary { summary, .. } => fact.replay = !summary.is_empty(),
            SessionEntry::CustomMessage { .. } => {
                fact.replay = crate::replay::entry_to_message(entry, 0).is_some();
            }
            SessionEntry::ThinkingLevelChange { .. }
            | SessionEntry::ModelChange { .. }
            | SessionEntry::ActiveToolsChange { .. }
            | SessionEntry::Custom { .. }
            | SessionEntry::Label { .. }
            | SessionEntry::Leaf { .. }
            | SessionEntry::SessionInfo { .. } => (),
        }
        fact
    }
}

impl LegacyFacts {
    pub fn decode(
        reader: impl std::io::BufRead,
        identity: Option<&str>,
    ) -> Result<Self, ReadError> {
        Self::decode_with_path(reader, identity).map(|(facts, _)| facts)
    }

    /// Also return the selected ancestry for indexing pre-compaction turns.
    pub(crate) fn decode_with_path(
        reader: impl std::io::BufRead,
        identity: Option<&str>,
    ) -> Result<(Self, Vec<usize>), ReadError> {
        let mut facts = Vec::new();
        let parsed = read_entries(reader, identity, |entry, positions| {
            facts.push(Fact::from_entry(&entry, positions));
        })?;
        let leaf = parsed
            .leaf_id
            .as_ref()
            .map(|id| {
                parsed.by_id.get(id).copied().ok_or_else(|| {
                    ReadError::invalid(
                        Path::new("<legacy input>"),
                        format!("missing selected entry {id}"),
                    )
                })
            })
            .transpose()?;
        let mut path = Vec::new();
        let mut next = leaf;
        while let Some(index) = next {
            path.push(index);
            next = facts[index].parent;
        }
        path.reverse();
        let mut count = 0u64;
        for &index in &path {
            count = count
                .checked_add(u64::from(facts[index].counted))
                .ok_or_else(|| {
                    ReadError::invalid(Path::new("<legacy input>"), "session turn count overflow")
                })?;
        }
        let mut preview = None;
        let cut = path.iter().rposition(|&i| facts[i].compaction.is_some());
        let start = cut.map_or(0, |cut| {
            facts[path[cut]]
                .compaction
                .flatten()
                .and_then(|kept| path[..cut].iter().position(|i| *i == kept))
                .unwrap_or(cut)
        });
        // The last compaction contributes one synthetic summary, even empty.
        let mut ordinal = usize::from(cut.is_some());
        for (position, &index) in path.iter().enumerate().skip(start) {
            if Some(position) == cut {
                continue;
            }
            let fact = &facts[index];
            if fact.replay {
                if preview.is_none() && fact.preview {
                    preview = Some(ordinal);
                }
                ordinal += 1;
            }
        }
        Ok((
            Self {
                complete: parsed.complete,
                leaf,
                count: LegacyCount {
                    rule: RULE,
                    value: count,
                },
                preview,
            },
            path,
        ))
    }
}

#[cfg(test)]
#[path = "session_legacy_facts_tests.rs"]
mod tests;
