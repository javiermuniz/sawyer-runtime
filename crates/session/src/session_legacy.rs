//! Pure legacy input for one-time import. Typed values are derived views;
//! only the original valid prefix is retained as source provenance.
use super::{
    build_session_context, header_to_metadata, leaf_id_after_entry, parse_header, validate_entry,
    visit_context_messages, Message, ReadError, SessionContext, SessionEntry, SessionHeader,
    SessionMetadata,
};
use sawyer_runtime::records::Record;
use serde_json::Value;
use std::{collections::HashMap, path::Path};

// The owned prefix can go directly into the immutable host namespace.
enum SourceText<'a> {
    Borrowed(&'a str),
    Shared(Record<Value>),
}

pub struct LegacyDocument<'a> {
    text: SourceText<'a>,
    complete: bool,
    header: SessionHeader,
    entries: Vec<SessionEntry>,
    leaf: Option<usize>,
    path: Vec<usize>,
}

impl LegacyDocument<'static> {
    /// The caller obtains identity before the lease; this parse checks it again
    /// against the bytes actually read under that lease. No I/O occurs here.
    pub fn decode(bytes: &[u8], identity: &str) -> Result<Self, ReadError> {
        Self::decode_owned(bytes.to_vec(), identity)
    }

    pub(crate) fn decode_owned(mut bytes: Vec<u8>, identity: &str) -> Result<Self, ReadError> {
        let doc = LegacyDocument::borrowed(&bytes, identity)?;
        let valid = doc.text().len();
        let LegacyDocument {
            text: _,
            complete,
            header,
            entries,
            leaf,
            path,
        } = doc;
        if !complete {
            bytes.truncate(valid);
            bytes.shrink_to_fit();
        }
        let text = String::from_utf8(bytes)
            .map_err(|e| ReadError::invalid(Path::new("<legacy input>"), e.to_string()))?;
        Ok(Self {
            text: SourceText::Shared(Value::String(text).into()),
            complete,
            header,
            entries,
            leaf,
            path,
        })
    }
}

impl<'a> LegacyDocument<'a> {
    /// Full validation of an existing immutable source without duplicating its
    /// text. This is the same parser used by the owned import/read constructor.
    pub(crate) fn borrowed(bytes: &'a [u8], identity: &str) -> Result<Self, ReadError> {
        let mut entries = Vec::new();
        let ParsedSource {
            valid_bytes,
            complete,
            header,
            by_id,
            leaf_id,
        } = read_entries(bytes, Some(identity), |entry, _| entries.push(entry))?;
        let text = std::str::from_utf8(&bytes[..valid_bytes])
            .map_err(|e| ReadError::invalid(Path::new("<legacy input>"), e.to_string()))?;
        let diagnostic_path = Path::new("<legacy input>");
        let lookup = |id: &str| {
            by_id.get(id).copied().ok_or_else(|| {
                ReadError::invalid(diagnostic_path, format!("missing selected entry {id}"))
            })
        };
        let leaf = leaf_id.as_deref().map(lookup).transpose()?;
        let mut path = Vec::new();
        let mut next = leaf;
        while let Some(ordinal) = next {
            path.push(ordinal);
            next = entries[ordinal].parent_id().map(lookup).transpose()?;
        }
        path.reverse();
        Ok(Self {
            text: SourceText::Borrowed(text),
            complete,
            header,
            entries,
            leaf,
            path,
        })
    }

    pub fn text(&self) -> &str {
        match &self.text {
            SourceText::Borrowed(text) => text,
            SourceText::Shared(value) => match &**value {
                Value::String(text) => text,
                _ => unreachable!("a shared source is always text"),
            },
        }
    }
    pub(crate) fn source_record(&self) -> Record<Value> {
        match &self.text {
            SourceText::Borrowed(text) => Value::String((*text).into()).into(),
            SourceText::Shared(value) => value.clone(),
        }
    }
    pub fn complete(&self) -> bool {
        self.complete
    }
    pub(crate) fn settings(&self) -> SessionContext {
        super::context_settings(&self.path_refs())
    }

    pub(crate) fn replay_ordinals(&self) -> Vec<usize> {
        let path = self.path_refs();
        super::replay_indices(&path)
            .filter(|&i| {
                matches!(path[i], SessionEntry::Message { .. })
                    || super::replay_message(path[i]).is_some()
            })
            .map(|i| self.path[i])
            .collect()
    }

    /// Provenance only: the selected native path is deliberately absent.
    pub fn metadata(&self) -> SessionMetadata {
        header_to_metadata(&self.header, Path::new(""))
    }
    pub fn entries(&self) -> &[SessionEntry] {
        &self.entries
    }
    pub fn leaf_ordinal(&self) -> Option<usize> {
        self.leaf
    }
    pub fn path_ordinals(&self) -> &[usize] {
        &self.path
    }
    fn path_refs(&self) -> Vec<&SessionEntry> {
        self.path
            .iter()
            .map(|ordinal| &self.entries[*ordinal])
            .collect()
    }
    /// Current legacy replay defines import meaning. Independent replay
    /// properties belong to the converter, not to this delegation.
    pub fn context(&self) -> SessionContext {
        build_session_context(&self.path_refs())
    }
    /// Ordinal in the replay seed, proved against source entry kinds. Synthetic
    /// summaries and custom messages never become canonical list previews.
    /// Used at import/full validation; ordinary commits retain the immutable
    /// seed metadata and do not replay the legacy document again.
    pub fn preview_message(&self) -> Option<usize> {
        self.preview_in(&self.replay_ordinals())
    }
    pub(crate) fn preview_in(&self, replay: &[usize]) -> Option<usize> {
        use sawyer_runtime_messages::{UserContent, UserMessage};
        replay.iter().position(|&i| {
            let SessionEntry::Message { message, .. } = &self.entries[i] else {
                return false;
            };
            matches!(message.as_ref(), Message::User(UserMessage {
                content: UserContent::Text(text), ..
            }) if crate::preview::eligible_line(text).is_some())
        })
    }
    pub fn context_messages(&self) -> Vec<(String, Message)> {
        let mut messages = Vec::new();
        visit_context_messages(&self.path_refs(), |id, message| {
            messages.push((id.to_owned(), message));
        });
        messages
    }
}

fn decode_header(bytes: &[u8]) -> Result<SessionHeader, ReadError> {
    let path = Path::new("<legacy input>");
    let text = std::str::from_utf8(bytes)
        .map_err(|error| ReadError::invalid(path, format!("header: {error}")))?;
    parse_header(text, path)
}

/// Discovery's pure filter. A malformed/headerless file contributes no row;
/// canonical precedence and filesystem discovery are the caller's obligations.
pub fn header_metadata(bytes: &[u8]) -> Option<SessionMetadata> {
    let first = bytes.split_inclusive(|b| *b == b'\n').next()?;
    decode_header(first)
        .ok()
        .map(|header| header_to_metadata(&header, Path::new("")))
}

#[cfg(test)]
#[path = "session_legacy_tests.rs"]
mod platform_tests;

struct ParsedSource {
    valid_bytes: usize,
    complete: bool,
    header: SessionHeader,
    by_id: HashMap<String, usize>,
    leaf_id: Option<String>,
}

fn read_entries(
    mut reader: impl std::io::BufRead,
    identity: Option<&str>,
    mut visit: impl FnMut(SessionEntry, &HashMap<String, usize>),
) -> Result<ParsedSource, ReadError> {
    let diagnostic_path = Path::new("<legacy input>");
    let mut line = Vec::new();
    let mut read_line = |line: &mut Vec<u8>| {
        line.clear();
        reader
            .read_until(b'\n', line)
            .map_err(|e| ReadError::invalid(diagnostic_path, e.to_string()))
    };
    let mut valid_bytes = read_line(&mut line)?;
    if valid_bytes == 0 {
        return Err(ReadError::invalid(
            diagnostic_path,
            "missing session header",
        ));
    }
    let header = decode_header(&line)?;
    if identity.is_some_and(|id| header.id != id) {
        return Err(ReadError::invalid(
            diagnostic_path,
            "session header identity differs from the selected identity",
        ));
    }
    let mut complete = true;
    let mut by_id = HashMap::new();
    let mut leaf_id = None;
    while read_line(&mut line)? != 0 {
        let line_number = by_id.len() + 1;
        let entry: SessionEntry = match serde_json::from_slice(&line) {
            Ok(entry) => entry,
            Err(error) if !line.ends_with(b"\n") && error.is_eof() => {
                complete = false;
                break;
            }
            Err(error) => {
                return Err(ReadError::invalid(
                    diagnostic_path,
                    format!("line {}: {error}", line_number + 1),
                ));
            }
        };
        std::str::from_utf8(&line)
            .map_err(|e| ReadError::invalid(diagnostic_path, e.to_string()))?;
        validate_entry(&entry, &by_id).map_err(|error| {
            ReadError::invalid(
                diagnostic_path,
                format!("line {}: {error}", line_number + 1),
            )
        })?;
        leaf_id = leaf_id_after_entry(&entry);
        by_id.insert(entry.id().to_owned(), by_id.len());
        visit(entry, &by_id);
        valid_bytes += line.len();
    }
    Ok(ParsedSource {
        valid_bytes,
        complete,
        header,
        by_id,
        leaf_id,
    })
}

/// Checks every validated entry, including entries outside the selected branch.
/// The reader retains the IDs needed for link validation and drops each body.
pub(crate) fn contains_entry_id(
    reader: impl std::io::BufRead,
    identity: Option<&str>,
    id: &str,
) -> Result<bool, ReadError> {
    let source = read_entries(reader, identity, |_, _| {})?;
    Ok(source.by_id.contains_key(id))
}

#[path = "session_legacy_facts.rs"]
mod facts;
pub(crate) use facts::LegacyFacts;
