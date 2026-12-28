//! Imported source provenance and its projection. Pinned sources use the open file.
use super::*;
use crate::session::legacy::{LegacyDocument, LegacyFacts};

use sawyer_runtime::host_value::NamespaceRecord;
use std::borrow::Cow;
use std::io::{self, BufRead};

pub(crate) fn source_record(cp: &Checkpoint) -> Option<&NamespaceRecord> {
    source_record_from_host(&cp.host)
}

fn source_record_from_host(
    host: &sawyer_runtime::host_value::HostValue,
) -> Option<&NamespaceRecord> {
    host.as_object()?.records().get(LEGACY)
}

pub(crate) fn scan_legacy<T>(
    record: &NamespaceRecord,
    scan: impl FnOnce(&mut dyn BufRead) -> Result<T, String>,
) -> Result<T, String> {
    match record {
        NamespaceRecord::Json(value) => scan(
            &mut value
                .as_str()
                .ok_or("legacy source is not text")?
                .as_bytes(),
        ),
        NamespaceRecord::Pinned(text) => {
            let mut source = text.decoded_reader();
            let result = scan(&mut source)?;
            // A scan may find its answer early. EOF verifies the pinned digest.
            io::copy(&mut source, &mut io::sink()).map_err(|e| e.to_string())?;
            Ok(result)
        }
        _ => Err("unsupported namespace record variant".into()),
    }
}

pub(crate) fn legacy_text(cp: &Checkpoint) -> Result<Option<Cow<'_, str>>, ArchiveError> {
    source_record(cp)
        .map(|record| match record {
            NamespaceRecord::Json(value) => value
                .as_str()
                .map(Cow::Borrowed)
                .ok_or_else(|| invalid("legacy source is not text")),
            NamespaceRecord::Pinned(text) => text
                .read()
                .map(Cow::Owned)
                .map_err(|e| invalid(e.to_string())),
            _ => Err(invalid("unsupported namespace record variant")),
        })
        .transpose()
}

fn document(cp: &Checkpoint) -> Result<Option<LegacyFacts>, ArchiveError> {
    let Some(record) = source_record(cp) else {
        return Ok(None);
    };
    #[cfg(test)]
    LEGACY_DECODES.with(|n| n.set(n.get() + 1));
    // A fork has a fresh canonical identity but retains the source identity.
    let doc = scan_legacy(record, |source| {
        LegacyFacts::decode(source, None).map_err(|error| error.to_string())
    })
    .map_err(invalid)?;
    if !doc.complete {
        return Err(invalid("stored legacy source has a torn tail"));
    }
    Ok(Some(doc))
}

fn check_seed(seed: Option<&LegacySeed>, doc: Option<&LegacyFacts>) -> Result<(), ArchiveError> {
    if let Some(seed) = seed {
        seed.count.validate().map_err(|e| invalid(e.to_string()))?;
        let doc = doc.ok_or_else(|| invalid("legacy seed without source"))?;
        if seed.count != doc.count {
            return Err(invalid("legacy seed count differs from source path"));
        }
        if seed.preview_message != doc.preview {
            return Err(invalid("legacy seed preview differs from source replay"));
        }
        if seed.leaf_ordinal != doc.leaf {
            return Err(invalid("legacy seed selected leaf differs"));
        }
    }
    Ok(())
}

fn seed(cp: &Checkpoint) -> Result<Option<LegacySeed>, ArchiveError> {
    seed_from_host(&cp.host)
}

fn seed_from_host(
    host: &sawyer_runtime::host_value::HostValue,
) -> Result<Option<LegacySeed>, ArchiveError> {
    let value = host
        .get_inline(TREE)
        .and_then(|tree| tree.get("legacy"))
        .map(|value| Option::<LegacySeed>::deserialize(value).map_err(json_error))
        .transpose()?
        .flatten();
    Ok(value)
}

pub(super) fn validate_open(cp: &Checkpoint) -> Result<(), ArchiveError> {
    let doc = document(cp)?;
    let seed = seed(cp)?;
    check_seed(seed.as_ref(), doc.as_ref())?;
    // Kept payloads were checked when sealed and cannot change. Readers check
    // their seed when decoding for display; open never scans archived payloads.
    Ok(())
}

/// Read pinned bytes only when the stored representations differ.
pub(super) fn same_record_content(
    old: Option<&NamespaceRecord>,
    new: Option<&NamespaceRecord>,
) -> Result<bool, ArchiveError> {
    if old == new {
        return Ok(true);
    }
    match (old, new) {
        (Some(a), Some(b)) => a.same_content(b).map_err(|e| invalid(e.to_string())),
        _ => Ok(false),
    }
}

pub(super) fn validate_commit_hosts(
    before: Option<&sawyer_runtime::host_value::HostValue>,
    after: &Checkpoint,
) -> Result<(), ArchiveError> {
    let Some(before) = before else {
        return validate_open(after);
    };
    let has_seed = |host: &sawyer_runtime::host_value::HostValue| {
        host.get_inline(TREE)
            .and_then(|tree| tree.get("legacy"))
            .is_some_and(|v| !v.is_null())
    };
    if source_record_from_host(before).is_none()
        && source_record(after).is_none()
        && !has_seed(before)
        && !has_seed(&after.host)
    {
        return Ok(());
    }
    let old_record = source_record_from_host(before);
    let new_record = source_record(after);
    // No later installation, removal or mutation of source provenance.
    if !same_record_content(old_record, new_record)? {
        return Err(invalid("legacy source changed"));
    }
    let old = seed_from_host(before)?;
    let new = seed(after)?;
    let pointer_equal = match (old_record, new_record) {
        (Some(a), Some(b)) => a.ptr_eq(b),
        (None, None) => true,
        _ => false,
    };
    // TREE changes on ordinary appends. Shared source allocation and equal seed
    // metadata avoid replaying the complete legacy file at each such commit.
    if !pointer_equal || old != new {
        let doc = document(after)?;
        check_seed(new.as_ref(), doc.as_ref())?;
    }
    match (&old, &new) {
        (None, None) => Ok(()),
        (Some(a), Some(b)) if a == b => Ok(()),
        (Some(seed), None) => {
            let old_count = index_from_host(before)?.branches.len();
            let current = index(after)?;
            for summary in current.branches.iter().skip(old_count) {
                let branch = read_indexed_branch(after, &summary.namespace)?;
                if branch.tree.legacy.as_ref() == Some(seed)
                    && branch.messages.len() >= seed.seed_len
                {
                    return Ok(());
                }
            }
            Err(invalid("legacy seed removed without a kept branch"))
        }
        _ => Err(invalid("legacy seed changed or installed after import")),
    }
}

/// Render each original entry once. Only the unique IDs in this validated
/// legacy document resolve its edges; runtime source IDs never enter this map.
pub fn project_legacy<'a>(doc: &'a LegacyDocument<'_>) -> Vec<TreeNode<'a>> {
    let positions: BTreeMap<_, _> = doc
        .entries()
        .iter()
        .enumerate()
        .map(|(ordinal, entry)| (entry.id(), ordinal))
        .collect();
    doc.entries()
        .iter()
        .enumerate()
        .map(|(ordinal, entry)| TreeNode {
            id: PresentationId {
                branch: BranchIdentity::Legacy,
                ordinal,
            },
            source_id: entry.id(),
            parent: entry
                .parent_id()
                .and_then(|id| positions.get(id))
                .map(|ordinal| {
                    TreeParent::Chain(PresentationId {
                        branch: BranchIdentity::Legacy,
                        ordinal: *ordinal,
                    })
                })
                .unwrap_or(TreeParent::Root),
            timestamp: Some(TreeTimestamp::Iso(record_timestamp(entry).into())),
            entry: TreeEntry::Record(entry),
        })
        .collect()
}

/// The archive index uses stored ordinals. A branch with only hidden replay
/// messages has a legacy display leaf, even when its stored leaf is non-null.
pub fn display_leaf(
    messages: &Records<Message>,
    tree: &TreeMetadata,
    branch: BranchIdentity,
) -> Result<Option<PresentationId>, ArchiveError> {
    tree.validate(messages.len())?;
    let seed_len = tree.legacy.as_ref().map_or(0, |seed| seed.seed_len);
    if messages.len() > seed_len || !tree.records.is_empty() {
        return Ok(Some(PresentationId {
            branch,
            ordinal: messages.len() + tree.records.len() - 1,
        }));
    }
    Ok(tree
        .legacy
        .as_ref()
        .and_then(|seed| seed.leaf_ordinal)
        .map(|ordinal| PresentationId {
            branch: BranchIdentity::Legacy,
            ordinal,
        }))
}

#[cfg(test)]
thread_local! { pub(super) static LEGACY_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Resolve explicit source overrides only in the declared imported document.
/// The ordinary projection keeps these annotations for branches without import.
pub fn project_imported_tree<'a>(
    messages: &'a Records<Message>,
    tree: &'a TreeMetadata,
    branch: BranchIdentity,
    doc: &LegacyDocument,
) -> Result<Vec<TreeNode<'a>>, ArchiveError> {
    if tree.legacy.is_none() {
        // Later branches have their own runtime provenance. A coincident source
        // ID must not attach them to the original imported tree.
        return project_tree(messages, tree, branch);
    }
    let facts = LegacyFacts {
        complete: doc.complete(),
        leaf: doc.leaf_ordinal(),
        count: crate::count::LegacyCount::from_document(doc).map_err(|e| invalid(e.to_string()))?,
        preview: doc.preview_message(),
    };
    check_seed(tree.legacy.as_ref(), Some(&facts))?;
    let positions: BTreeMap<_, _> = doc
        .entries()
        .iter()
        .enumerate()
        .map(|(ordinal, entry)| (entry.id(), ordinal))
        .collect();
    let mut nodes = project_tree(messages, tree, branch)?;
    for node in &mut nodes {
        if let TreeParent::Source(source) = node.parent {
            node.parent = match source {
                None => TreeParent::Root,
                Some(id) => TreeParent::Chain(PresentationId {
                    branch: BranchIdentity::Legacy,
                    ordinal: *positions.get(id).ok_or_else(|| {
                        invalid("source parent outside declared legacy provenance")
                    })?,
                }),
            };
        }
    }
    Ok(nodes)
}
