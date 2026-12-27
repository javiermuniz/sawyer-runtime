//! Pure legacy conversion and independent validation of the selected replay.
use crate::{
    runtime_adapter::decode,
    runtime_archive::{self as archive, LegacySeed, TreeMetadata},
    runtime_codec::{encode_import as encode, matches_import},
    session::{legacy::LegacyDocument, ModelRef, SessionEntry},
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    host_value::NamespaceRecord,
    protocol::{Id, Limits},
    records::Record,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeSet, ops::Range};

pub const HEADER: &str = "sawyer.header.v1";

/// Current header, shared by imported and newly created sessions. Original
/// provenance survives separately in the immutable legacy source namespace.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Header {
    pub id: String,
    pub created_at: String,
    pub updated_at: String,
    pub cwd: String,
    pub name: Option<String>,
    pub parent_id: Option<String>,
    pub parent_session_path: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub model: Option<ModelRef>,
    pub thinking_level: Option<String>,
    pub active_tool_names: Option<Vec<String>>,
}

/// If the first replay message came from a legacy compaction, report whether
/// that entry is still the leaf. A user can quote the summary delimiters.
pub fn imported_summary_leaf(cp: &Checkpoint) -> Result<Option<bool>, String> {
    #[derive(Deserialize)]
    struct SourceEntry<'a> {
        #[serde(borrow)]
        id: std::borrow::Cow<'a, str>,
        #[serde(rename = "type", borrow)]
        kind: std::borrow::Cow<'a, str>,
    }
    let Some(first) = cp.messages.first() else {
        return Ok(None);
    };
    let tree = archive::active_tree(cp).map_err(err)?;
    let Some(seed) = tree.legacy else {
        return Ok(None);
    };
    if seed.seed_len == 0 {
        return Ok(None);
    }
    let Some(record) = archive::source_record(cp) else {
        return Ok(None);
    };
    // The immutable source has already passed validation. Read just the
    // discriminant and identity, and leave message bodies in their source.
    archive::scan_legacy(record, |source| {
        source.skip_until(b'\n').map_err(err)?;
        let mut line = Vec::new();
        let mut ordinal = 0;
        while source.read_until(b'\n', &mut line).map_err(err)? != 0 {
            let entry: SourceEntry<'_> = serde_json::from_slice(&line).map_err(err)?;
            if entry.id == first.id.0 {
                return Ok((entry.kind == "compaction").then_some(
                    seed.leaf_ordinal == Some(ordinal)
                        && cp.messages.len() == seed.seed_len
                        && tree.records.is_empty(),
                ));
            }
            ordinal += 1;
            line.clear();
        }
        Ok(None)
    })
}

pub(crate) fn header(doc: &LegacyDocument) -> Header {
    let metadata = doc.metadata();
    Header {
        id: metadata.id,
        updated_at: doc
            .entries()
            .last()
            .map(archive::record_timestamp)
            .unwrap_or(&metadata.created_at)
            .to_owned(),
        created_at: metadata.created_at,
        cwd: metadata.cwd,
        name: doc.entries().iter().rev().find_map(|entry| match entry {
            SessionEntry::SessionInfo { name, .. } => name
                .as_ref()
                .map(|name| name.trim())
                .filter(|name| !name.is_empty())
                .map(str::to_owned),
            _ => None,
        }),
        parent_id: None,
        parent_session_path: metadata.parent_session_path,
    }
}
fn settings(doc: &LegacyDocument) -> Settings {
    let context = doc.settings();
    Settings {
        model: context.model,
        thinking_level: context.thinking_level,
        active_tool_names: context.active_tool_names,
    }
}
fn err(error: impl ToString) -> String {
    error.to_string()
}

pub fn convert(doc: &LegacyDocument, scope: &str, limits: Limits) -> Result<Checkpoint, String> {
    ImportPlan::new(doc)?.convert(scope, limits)
}

pub fn validate_import(
    doc: &LegacyDocument,
    cp: &Checkpoint,
    scope: &str,
    limits: &Limits,
) -> Result<(), String> {
    ImportPlan::new(doc)?.validate(cp, scope, limits)
}

/// Keep the checked source and its selection, not a second tree of message bodies.
/// The native path drops the parsed document before it builds the checkpoint.
pub(crate) struct ImportPlan {
    source: Record<Value>,
    replay: Vec<Range<usize>>,
    pub header: Header,
    settings: Settings,
    seed: LegacySeed,
}

impl ImportPlan {
    pub fn new(doc: &LegacyDocument) -> Result<Self, String> {
        let mut offset = 0;
        let lines: Vec<_> = doc
            .text()
            .split_inclusive('\n')
            .map(|line| {
                let start = offset;
                offset += line.len();
                start..offset
            })
            .skip(1)
            .collect();
        let selected = doc.replay_ordinals();
        let preview_message = doc.preview_in(&selected);
        let replay: Vec<_> = selected.into_iter().map(|i| lines[i].clone()).collect();
        Ok(Self {
            source: doc.source_record(),
            seed: LegacySeed {
                seed_len: replay.len(),
                leaf_ordinal: doc.leaf_ordinal(),
                preview_message,
                count: crate::count::LegacyCount::from_document(doc).map_err(err)?,
            },
            replay,
            header: header(doc),
            settings: settings(doc),
        })
    }

    fn replay(
        &self,
    ) -> impl Iterator<Item = Result<(String, sawyer_runtime_messages::Message), String>> + '_ {
        self.replay.iter().map(|range| {
            let text = self.source.as_str().ok_or("legacy source is not text")?;
            let entry: SessionEntry = serde_json::from_str(&text[range.clone()]).map_err(err)?;
            match entry {
                SessionEntry::Message { id, message, .. } => Ok((id, *message)),
                other => crate::session::replay_message(&other)
                    .map(|message| (other.id().to_owned(), message))
                    .ok_or_else(|| "invalid selected replay entry".into()),
            }
        })
    }

    pub fn convert(&self, scope: &str, limits: Limits) -> Result<Checkpoint, String> {
        let mut ids = BTreeSet::new();
        let mut cp =
            Checkpoint::new_closed(Id(self.header.id.clone()), scope.into(), vec![], limits);
        for item in self.replay() {
            let (id, message) = item?;
            if !ids.insert(id.clone()) {
                return Err("duplicate legacy replay id".into());
            }
            cp.messages.push(encode(Id(id), &message).map_err(err)?);
        }
        cp.configure_execution_policy(crate::execution_policy::sawyer())
            .map_err(err)?;
        crate::execution_policy::configure_context(&mut cp).map_err(err)?;
        *cp.host.inline_mut(HEADER)? = serde_json::to_value(&self.header).map_err(err)?;
        *cp.host.inline_mut(archive::SETTINGS)? =
            serde_json::to_value(&self.settings).map_err(err)?;
        cp.host
            .as_object_mut()
            .ok_or("import host is not an object")?
            .insert_shared(
                archive::LEGACY.into(),
                NamespaceRecord::Json(self.source.clone()),
            );
        *cp.host.inline_mut(archive::TREE)? = serde_json::to_value(TreeMetadata {
            legacy: Some(self.seed.clone()),
            ..Default::default()
        })
        .map_err(err)?;
        cp.validate().map_err(err)?;
        Ok(cp)
    }

    /// Read each candidate field directly. Derive each expected message from
    /// the selected source line, never from the converter or its output.
    pub fn validate(&self, cp: &Checkpoint, scope: &str, limits: &Limits) -> Result<(), String> {
        cp.validate().map_err(err)?;
        let object = cp.host.as_object().ok_or("import host is not an object")?;
        let keys: BTreeSet<_> = object.records().keys().map(String::as_str).collect();
        if keys != BTreeSet::from([HEADER, archive::SETTINGS, archive::LEGACY, archive::TREE]) {
            return Err("unexpected import host namespaces".into());
        }
        let source = archive::source_record(cp).ok_or("missing import source")?;
        if !source
            .same_content(&NamespaceRecord::Json(self.source.clone()))
            .map_err(err)?
        {
            return Err("import changes the original source bytes".into());
        }
        let candidate_header = Header::deserialize(cp.host.inline(HEADER)?).map_err(err)?;
        if candidate_header != self.header || cp.lane.0 != self.header.id {
            return Err("import changes the session header or identity".into());
        }
        let candidate_settings =
            Settings::deserialize(cp.host.inline(archive::SETTINGS)?).map_err(err)?;
        if candidate_settings != self.settings {
            return Err("import changes effective settings".into());
        }
        let tree = archive::active_tree(cp).map_err(err)?;
        if tree.legacy.as_ref() != Some(&self.seed)
            || !tree.records.is_empty()
            || !tree.parents.is_empty()
            || !tree.timestamps.is_empty()
        {
            return Err("import changes the selected tree".into());
        }
        if self.replay.len() != cp.messages.len() {
            return Err("import changes replay length".into());
        }
        let mut ids = BTreeSet::new();
        for (item, candidate) in self.replay().zip(cp.messages.iter()) {
            let (id, original) = item?;
            if !ids.insert(&candidate.id.0)
                || candidate.id.0 != id
                || decode(candidate)? != original
                || !matches_import(candidate, &original).map_err(err)?
            {
                return Err("import changes a replay message or source identity".into());
            }
        }
        // Equality includes future execution fields. Only previously checked payload
        // records are reused; no converter call or deep message copy supplies the
        // expected state, and imported input-turn provenance stays empty.
        let mut initial =
            Checkpoint::new_closed(cp.lane.clone(), scope.into(), vec![], limits.clone());
        initial
            .configure_execution_policy(crate::execution_policy::sawyer())
            .map_err(err)?;
        initial.messages = cp.messages.clone();
        crate::execution_policy::configure_context(&mut initial).map_err(err)?;
        initial.host = cp.host.clone();
        if cp != &initial {
            return Err("import installs noninitial execution state".into());
        }
        archive::validate_active(cp).map_err(err)
    }
}

/// Mutable name and time share the same namespace as immutable identity,
/// creation cwd, and origin linkage. Fork is an initial image, not an exception.
pub fn validate_header_commit(
    before: Option<&Checkpoint>,
    after: &Checkpoint,
) -> Result<(), String> {
    validate_header_commit_hosts(before.map(|cp| &cp.host), &after.host, &after.lane.0)
}

pub(crate) fn validate_header_commit_hosts(
    before: Option<&sawyer_runtime::host_value::HostValue>,
    after: &sawyer_runtime::host_value::HostValue,
    lane: &str,
) -> Result<(), String> {
    let current = Header::deserialize(after.inline(HEADER)?).map_err(err)?;
    if current.id.is_empty() || current.id != lane {
        return Err("header identity differs from lane".into());
    }
    if let Some(before) = before {
        let old = Header::deserialize(before.inline(HEADER)?).map_err(err)?;
        if old.id != current.id
            || old.created_at != current.created_at
            || old.cwd != current.cwd
            || old.parent_id != current.parent_id
            || old.parent_session_path != current.parent_session_path
        {
            return Err("immutable session header changed".into());
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "runtime_import_tests.rs"]
mod platform_tests;
