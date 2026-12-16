//! Pure legacy conversion. No file access and no production caller yet.
use crate::{
    runtime_adapter::decode,
    runtime_archive::{self as archive, LegacySeed, TreeMetadata},
    runtime_codec::{encode_import as encode, matches_import},
    session::{legacy::LegacyDocument, ModelRef, SessionEntry},
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Id, Limits},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeSet;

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
    let context = doc.context();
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
    let mut ids = BTreeSet::new();
    let messages = doc
        .context_messages()
        .into_iter()
        .map(|(id, message)| {
            if !ids.insert(id.clone()) {
                return Err("duplicate legacy replay id".into());
            }
            encode(Id(id), &message).map_err(err)
        })
        .collect::<Result<Vec<_>, String>>()?;
    let header = header(doc);
    let seed = LegacySeed {
        seed_len: messages.len(),
        leaf_ordinal: doc.leaf_ordinal(),
        preview_message: doc.preview_message(),
        count: crate::count::LegacyCount::from_document(doc).map_err(err)?,
    };
    let mut cp = Checkpoint::new_closed(Id(header.id.clone()), scope.into(), messages, limits);
    cp.configure_execution_policy(crate::execution_policy::sawyer())
        .map_err(err)?;
    crate::execution_policy::configure_context(&mut cp).map_err(err)?;
    *cp.host.inline_mut(HEADER)? = serde_json::to_value(header).map_err(err)?;
    *cp.host.inline_mut(archive::SETTINGS)? = serde_json::to_value(settings(doc)).map_err(err)?;
    *cp.host.inline_mut(archive::LEGACY)? = Value::String(doc.text().into());
    *cp.host.inline_mut(archive::TREE)? = serde_json::to_value(TreeMetadata {
        legacy: Some(seed),
        ..Default::default()
    })
    .map_err(err)?;
    cp.validate().map_err(err)?;
    Ok(cp)
}

/// Read candidate fields directly; never obtain the expected image by calling
/// convert. Old replay defines meaning; independent replay properties test it.
pub fn validate_import(
    doc: &LegacyDocument,
    cp: &Checkpoint,
    scope: &str,
    limits: &Limits,
) -> Result<(), String> {
    cp.validate().map_err(err)?;
    let object = cp.host.as_object().ok_or("import host is not an object")?;
    let keys: BTreeSet<_> = object.records().keys().map(String::as_str).collect();
    if keys != BTreeSet::from([HEADER, archive::SETTINGS, archive::LEGACY, archive::TREE]) {
        return Err("unexpected import host namespaces".into());
    }
    if archive::legacy_text(cp).map_err(err)?.as_deref() != Some(doc.text()) {
        return Err("import changes the original source bytes".into());
    }
    let candidate_header = Header::deserialize(cp.host.inline(HEADER)?).map_err(err)?;
    if candidate_header != header(doc) || cp.lane.0 != doc.metadata().id {
        return Err("import changes the session header or identity".into());
    }
    let candidate_settings =
        Settings::deserialize(cp.host.inline(archive::SETTINGS)?).map_err(err)?;
    if candidate_settings != settings(doc) {
        return Err("import changes effective settings".into());
    }
    let tree = archive::active_tree(cp).map_err(err)?;
    let expected_seed = LegacySeed {
        seed_len: cp.messages.len(),
        leaf_ordinal: doc.leaf_ordinal(),
        preview_message: doc.preview_message(),
        count: crate::count::LegacyCount::from_document(doc).map_err(err)?,
    };
    if tree.legacy != Some(expected_seed)
        || !tree.records.is_empty()
        || !tree.parents.is_empty()
        || !tree.timestamps.is_empty()
    {
        return Err("import changes the selected tree".into());
    }
    let replay = doc.context_messages();
    if replay.len() != cp.messages.len() {
        return Err("import changes replay length".into());
    }
    let mut ids = BTreeSet::new();
    for ((id, original), candidate) in replay.iter().zip(cp.messages.iter()) {
        if !ids.insert(id)
            || candidate.id.0 != *id
            || decode(candidate)? != *original
            || !matches_import(candidate, original).map_err(err)?
        {
            return Err("import changes a replay message or source identity".into());
        }
    }
    // Equality includes future execution fields. Only previously checked payload
    // records are reused; no converter call or deep message copy supplies the
    // expected state, and imported input-turn provenance stays empty.
    let mut initial = Checkpoint::new_closed(cp.lane.clone(), scope.into(), vec![], limits.clone());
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
