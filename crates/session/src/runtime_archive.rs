//! View-only Sawyer branch archives prepared inside a kernel edit transaction.
//!
//! Each archive captures an immutable snapshot of branch history and metadata.
//! Saved operation identities record provenance only and never grant execution authority.
use crate::session::SessionEntry;
use sawyer_runtime::{
    checkpoint::Checkpoint,
    context::ContextView,
    edits::{AdmittedEdit, EditKind},
    protocol::{self as rt, *},
    records::{Record, Records},
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

pub const LEGACY: &str = "sawyer.legacy.v1";
pub const TREE: &str = "sawyer.tree.v1";
pub const SETTINGS: &str = "sawyer.settings.v1";
pub const INDEX: &str = "sawyer.archives.v1";
pub(crate) const PREFIX: &str = "sawyer.archive.v1:";
/// The version of a branch that this code seals. Version 5 added
/// `UnknownOperation::parent`. A reader of version 4 refuses unknown fields,
/// so a branch with that field needs a version that such a reader refuses
/// by its number.
pub(crate) const VERSION: u32 = 5;
/// The oldest branch version that this code reads. A session that an older
/// release sealed keeps its version 4 branches: a checkpoint migration cannot
/// see inside a branch.
pub(crate) const OLDEST_VERSION: u32 = 4;
/// The version of the branch index. Version 5 of a branch did not change it.
const INDEX_VERSION: u32 = 4;

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ArchiveError {
    #[error("unsupported Sawyer archive version {0}")]
    UnsupportedVersion(u32),
    #[error("invalid Sawyer archive metadata: {0}")]
    InvalidMetadata(String),
    #[error("Sawyer archive namespace collision: {0}")]
    NamespaceCollision(String),
    #[error("cannot read Sawyer branch {namespace}: {source}")]
    InvalidBranch {
        namespace: String,
        source: Box<ArchiveError>,
    },
}
impl From<ArchiveError> for rt::Error {
    fn from(error: ArchiveError) -> Self {
        Self::Operation(error.to_string())
    }
}
fn invalid(reason: impl Into<String>) -> ArchiveError {
    ArchiveError::InvalidMetadata(reason.into())
}
fn json_error(error: serde_json::Error) -> ArchiveError {
    invalid(error.to_string())
}

/// Optional import metadata. Message positions, not message IDs, are keys.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TreeMetadata {
    pub records: Vec<PlacedEntry>,
    pub timestamps: BTreeMap<usize, String>,
    pub parents: BTreeMap<usize, Option<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy: Option<LegacySeed>,
}

/// The imported replay prefix is hidden in the tree, whose source entries live
/// once in LEGACY. Ordinals refer to entries, excluding the JSONL header.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacySeed {
    pub seed_len: usize,
    pub leaf_ordinal: Option<usize>,
    /// First genuine eligible user in the replay seed; never a synthetic summary.
    pub preview_message: Option<usize>,
    pub count: crate::count::LegacyCount,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PlacedEntry {
    pub before_message: usize,
    pub parent: RecordParent,
    pub entry: SessionEntry,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RecordParent {
    Chain,
    Source,
}
impl TreeMetadata {
    pub fn validate(&self, length: usize) -> Result<(), ArchiveError> {
        if let Some(seed) = &self.legacy {
            seed.count.validate().map_err(|e| invalid(e.to_string()))?;
        }
        let seed_len = self.legacy.as_ref().map_or(0, |seed| seed.seed_len);
        if seed_len > length
            || self.legacy.as_ref().is_some_and(|seed| {
                (seed.leaf_ordinal.is_none() && seed.seed_len != 0)
                    || seed
                        .preview_message
                        .is_some_and(|ordinal| ordinal >= seed.seed_len)
            })
            || self
                .timestamps
                .keys()
                .chain(self.parents.keys())
                .any(|i| *i < seed_len || *i >= length)
            || self.records.iter().any(|r| {
                r.before_message < seed_len
                    || r.before_message > length
                    || matches!(r.entry, SessionEntry::Message { .. })
                    || (r.parent == RecordParent::Chain && r.entry.parent_id().is_some())
            })
            || self
                .records
                .windows(2)
                .any(|p| p[0].before_message > p[1].before_message)
        {
            return Err(invalid("tree position or record kind"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchivedContext {
    pub pinned: Records<Message>,
    pub durable: ContextView,
    pub view: ContextView,
    pub frontier: usize,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UnknownOperation {
    pub operation: OperationId,
    pub call: Call,
    pub reason: String,
    /// The call that made this call, for a nested call: a call that a
    /// running tool made. A reader does not take it from the call identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<Id>,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum PendingKind {
    Steer,
    FollowUp,
    ChildResult,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PendingInput {
    pub id: Id,
    pub sequence: u64,
    pub admission_run: u64,
    pub run: u64,
    pub principal: String,
    pub scope: String,
    pub kind: PendingKind,
    pub message: Message,
}

/// Deliberately not a Checkpoint: this type has no path back to execution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Branch {
    pub version: u32,
    /// Lane that sealed this branch: provenance, which can differ from the
    /// containing image's lane after a whole-session fork.
    pub lane: Id,
    pub run: u64,
    pub epoch: u64,
    pub messages: Records<Message>,
    pub input_turns: Vec<usize>,
    pub tree: TreeMetadata,
    pub settings: Value,
    pub interrupted: Records<InterruptedModel>,
    pub pending_interruption: Option<Record<PendingInterruption>>,
    pub context: Option<ArchivedContext>,
    pub historical_unknown: Vec<UnknownOperation>,
    pub current_unknown: Vec<UnknownOperation>,
    pub pending_inputs: Vec<PendingInput>,
}
impl Branch {
    pub fn validate(&self) -> Result<(), ArchiveError> {
        if !(OLDEST_VERSION..=VERSION).contains(&self.version) {
            return Err(ArchiveError::UnsupportedVersion(self.version));
        }
        if self.version < 5
            && self
                .historical_unknown
                .iter()
                .chain(&self.current_unknown)
                .any(|unknown| unknown.parent.is_some())
        {
            return Err(invalid("a version 4 branch names the parent of a call"));
        }
        self.tree.validate(self.messages.len())?;
        for message in self
            .messages
            .iter()
            .chain(self.interrupted.iter().map(|r| &r.message))
            .chain(
                self.pending_interruption
                    .iter()
                    .filter_map(|p| p.message.as_ref()),
            )
            .chain(self.pending_inputs.iter().map(|p| &p.message))
        {
            crate::runtime_codec::validate(message).map_err(invalid)?;
        }
        if let Some(context) = &self.context {
            for message in context
                .pinned
                .iter()
                .chain(context.durable.summary.iter())
                .chain(context.view.summary.iter())
            {
                crate::runtime_codec::validate(message).map_err(invalid)?;
            }
        }

        // The same position/role contract as ImportedHistory, without copying
        // complete message payloads just to validate positions.
        if self.input_turns.windows(2).any(|p| p[0] >= p[1])
            || self
                .input_turns
                .iter()
                .any(|i| self.messages.get(*i).is_none_or(|m| m.role != Role::User))
        {
            return Err(invalid("input turn position"));
        }
        if self.context.as_ref().is_some_and(|c| {
            c.durable.cut > c.view.cut
                || c.view.cut > c.frontier
                || c.frontier > self.messages.len()
        }) || self
            .interrupted
            .iter()
            .any(|r| r.message_count > self.messages.len())
            || self
                .pending_interruption
                .as_ref()
                .is_some_and(|p| !self.interrupted.iter().any(|r| r.operation == p.operation))
        {
            return Err(invalid("context or interruption reference"));
        }
        let mut ids = BTreeSet::new();
        if self
            .pending_inputs
            .iter()
            .any(|p| p.sequence == 0 || !ids.insert(&p.id) || p.message.role != Role::User)
            || self
                .pending_inputs
                .windows(2)
                .any(|p| p[0].sequence >= p[1].sequence)
        {
            return Err(invalid("pending input order or identity"));
        }
        Ok(())
    }

    /// Full wire form: never decode/re-encode a provider message on this path.
    pub fn encode(&self) -> Result<String, ArchiveError> {
        self.validate()?;
        serde_json::to_string(self).map_err(json_error)
    }
    pub fn decode(value: &str) -> Result<Self, ArchiveError> {
        #[cfg(test)]
        BRANCH_DECODES.with(|n| n.set(n.get() + 1));
        let branch: Self = serde_json::from_str(value).map_err(json_error)?;
        branch.validate()?;
        Ok(branch)
    }

    /// The durable context, not a discarded frozen provider request cache.
    pub fn durable_context(&self) -> Result<Records<Message>, ArchiveError> {
        self.validate()?;
        let Some(context) = &self.context else {
            return Ok(self.messages.clone());
        };
        let mut messages = context.pinned.clone();
        messages.extend_shared(context.durable.summary.records());
        messages.extend_shared(&self.messages.records()[context.durable.cut..]);
        Ok(messages)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveSummary {
    pub namespace: String,
    pub run: u64,
    pub epoch: u64,
    pub leaf_ordinal: Option<usize>,
    pub messages: usize,
    pub records: usize,
    pub pending_inputs: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ArchiveIndex {
    pub version: u32,
    pub branches: Vec<ArchiveSummary>,
}
impl Default for ArchiveIndex {
    fn default() -> Self {
        Self {
            version: INDEX_VERSION,
            branches: vec![],
        }
    }
}
pub fn namespace(lane: &Id, epoch: u64) -> String {
    format!("{PREFIX}{}:{epoch}", lane.0)
}

/// Rebind archive addresses after a fork, sharing every sealed payload as-is.
/// The caller has rebound the checkpoint lane but not its archive index yet.
/// Failure leaves the checkpoint unchanged.
pub fn rebind_for_fork(cp: &mut Checkpoint, source_lane: &Id) -> Result<(), ArchiveError> {
    if source_lane == &cp.lane {
        return Err(invalid("fork requires a fresh lane"));
    }
    let mut index = index(cp)?;
    let mut renames = BTreeMap::new();
    for entry in &mut index.branches {
        let target = namespace(&cp.lane, entry.epoch);
        if contains_namespace(cp, &target) {
            return Err(ArchiveError::NamespaceCollision(target));
        }
        renames.insert(entry.namespace.clone(), target.clone());
        entry.namespace = target;
    }
    validate_index_for_lane(cp, source_lane)?;
    let old = cp
        .host
        .as_object()
        .ok_or_else(|| invalid("host is not an object"))?;
    let mut next = sawyer_runtime::host_value::Namespaces::default();
    // Old and new addresses cannot overlap: the last colon separates the lane
    // from a decimal epoch, and a fork requires distinct lanes.
    for (key, record) in old.records() {
        let target = renames.get(key).unwrap_or(key).clone();
        if next.records().contains_key(&target) {
            return Err(ArchiveError::NamespaceCollision(target));
        }
        if key == INDEX {
            next.insert(target, serde_json::to_value(&index).map_err(json_error)?);
        } else {
            next.insert_shared(target, record.clone());
        }
    }
    cp.host = sawyer_runtime::host_value::HostValue::Object(next);
    Ok(())
}
pub fn index(cp: &Checkpoint) -> Result<ArchiveIndex, ArchiveError> {
    index_from_host(&cp.host)
}
pub(super) fn index_from_host(
    host: &sawyer_runtime::host_value::HostValue,
) -> Result<ArchiveIndex, ArchiveError> {
    host.get_inline(INDEX)
        .map(|v| ArchiveIndex::deserialize(v).map_err(json_error))
        .transpose()
        .map(|v| v.unwrap_or_default())
}

/// Decode only the selected kept branch. Opening an active session does not
/// decode its archive payloads; a failed archived read cannot change that session.
pub fn read_branch(cp: &Checkpoint, namespace: &str) -> Result<Branch, ArchiveError> {
    if !index(cp)
        .map_err(|source| branch_error(namespace, source))?
        .branches
        .iter()
        .any(|entry| entry.namespace == namespace)
    {
        return Err(branch_error(namespace, invalid("branch is not indexed")));
    }
    read_indexed_branch(cp, namespace)
}

fn read_indexed_branch(cp: &Checkpoint, namespace: &str) -> Result<Branch, ArchiveError> {
    cp.host
        .read_text(namespace)
        .map_err(|error| invalid(error.to_string()))
        .and_then(|value| {
            let text = value.ok_or_else(|| invalid("branch payload is absent"))?;
            Branch::decode(&text)
        })
        .map_err(|source| branch_error(namespace, source))
}

fn branch_error(namespace: &str, source: ArchiveError) -> ArchiveError {
    ArchiveError::InvalidBranch {
        namespace: namespace.into(),
        source: Box::new(source),
    }
}
pub fn active_tree(cp: &Checkpoint) -> Result<TreeMetadata, ArchiveError> {
    cp.host
        .get_inline(TREE)
        .map(|v| {
            #[cfg(test)]
            TREE_DECODES.with(|n| n.set(n.get() + 1));
            TreeMetadata::deserialize(v).map_err(json_error)
        })
        .transpose()
        .map(|v| v.unwrap_or_default())
}

#[cfg(test)]
thread_local! { static BRANCH_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

#[cfg(test)]
thread_local! { static TREE_DECODES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) }; }

/// Full active-data validation for the U3 Profile's open/reload boundary.
pub fn validate_active(cp: &Checkpoint) -> Result<(), ArchiveError> {
    active_tree(cp)?.validate(cp.messages.len())?;
    validate_index(cp)?;
    legacy::validate_open(cp)
}

/// Commit-side consumer validation. `before` must have passed the Profile's
/// open/create/import validation. Pointer equality proves equal content; the
/// reverse is not assumed. Shrinking history always rechecks reference bounds.
pub fn validate_commit(
    before: Option<&Checkpoint>,
    after: &Checkpoint,
) -> Result<(), ArchiveError> {
    validate_commit_hosts(before.map(|cp| (&cp.host, cp.messages.len())), after)
}

pub(crate) fn validate_commit_hosts(
    before: Option<(&sawyer_runtime::host_value::HostValue, usize)>,
    after: &Checkpoint,
) -> Result<(), ArchiveError> {
    let unchanged = before.is_some_and(|(before_host, before_messages)| {
        if after.messages.len() < before_messages {
            return false;
        }
        match (
            before_host.as_object().and_then(|o| o.records().get(TREE)),
            after.host.as_object().and_then(|o| o.records().get(TREE)),
        ) {
            (None, None) => true,
            (Some(a), Some(b)) => a.ptr_eq(b),
            _ => false,
        }
    });
    if !unchanged {
        active_tree(after)?.validate(after.messages.len())?;
    }
    let after_index = validate_index(after)?;
    if let Some((before_host, _)) = before {
        let before_index = index_from_host(before_host)?;
        if !after_index.branches.starts_with(&before_index.branches) {
            return Err(invalid("kept branch index changed"));
        }
        for branch in before_index.branches {
            let old = before_host
                .as_object()
                .and_then(|o| o.records().get(&branch.namespace));
            let new = after
                .host
                .as_object()
                .and_then(|o| o.records().get(&branch.namespace));
            // Record equality checks its pointer first, then the exact string.
            // An independent decode can have equal bytes at a new allocation.
            if old.is_none() || old != new {
                return Err(invalid("kept branch payload changed"));
            }
        }
    }
    legacy::validate_commit_hosts(before.map(|(host, _)| host), after)
}

fn contains_namespace(cp: &Checkpoint, key: &str) -> bool {
    cp.host
        .as_object()
        .is_some_and(|object| object.records().contains_key(key))
}

/// Index and namespace names only: never decode or clone an old payload.
fn validate_index(cp: &Checkpoint) -> Result<ArchiveIndex, ArchiveError> {
    validate_index_for_lane(cp, &cp.lane)
}

fn validate_index_for_lane(cp: &Checkpoint, lane: &Id) -> Result<ArchiveIndex, ArchiveError> {
    if !cp.host.is_null() && !cp.host.is_object() {
        return Err(invalid("host is not an object"));
    }
    let current = namespace(lane, cp.epoch);
    if contains_namespace(cp, &current) {
        return Err(ArchiveError::NamespaceCollision(current));
    }
    let index = index(cp)?;
    if index.version != INDEX_VERSION {
        return Err(ArchiveError::UnsupportedVersion(index.version));
    }
    let mut names = BTreeSet::new();
    for b in &index.branches {
        let nodes = b
            .messages
            .checked_add(b.records)
            .ok_or_else(|| invalid("node count overflow"))?;
        if b.epoch >= cp.epoch
            || b.run > cp.run
            || b.namespace != namespace(lane, b.epoch)
            || !names.insert(b.namespace.as_str())
            || !cp
                .host
                .as_object()
                .and_then(|object| object.records().get(&b.namespace))
                .is_some_and(|record| match record {
                    sawyer_runtime::host_value::NamespaceRecord::Json(value) => value.is_string(),
                    sawyer_runtime::host_value::NamespaceRecord::Pinned(_) => true,
                })
            || b.leaf_ordinal != nodes.checked_sub(1)
        {
            return Err(invalid("archive index reference"));
        }
    }
    if index.branches.windows(2).any(|p| p[0].epoch >= p[1].epoch) {
        return Err(invalid("archive index order"));
    }
    if let Some(object) = cp.host.as_object() {
        if object
            .records()
            .keys()
            .any(|k| k.starts_with(PREFIX) && !names.contains(k.as_str()))
        {
            return Err(invalid("unindexed archive"));
        }
    }
    Ok(index)
}

fn has_branch_data(cp: &Checkpoint, tree: &TreeMetadata) -> bool {
    tree.legacy
        .as_ref()
        .is_some_and(|seed| seed.leaf_ordinal.is_some())
        || !cp.messages.is_empty()
        || !tree.records.is_empty()
        || !cp.interrupted.is_empty()
        || cp.pending_interruption.is_some()
        || !cp.unknown_archive.is_empty()
        || cp.unknown_calls().next().is_some()
        || cp.controls.iter().any(|c| {
            !c.applied
                && !c.closed
                && matches!(c.kind, ControlKind::Steer(_) | ControlKind::FollowUp(_))
        })
        || cp.context.as_ref().is_some_and(|c| {
            !c.pinned.is_empty() || !c.durable.summary.is_empty() || !c.view.summary.is_empty()
        })
}
fn unknown(dispatch: &Dispatch, reason: &str, parent: Option<Id>) -> UnknownOperation {
    UnknownOperation {
        operation: dispatch.operation.clone(),
        call: dispatch.grant.call.clone(),
        reason: reason.into(),
        parent,
    }
}

/// Called with the current locked checkpoint by Repository::edit_prepared.
/// Pure: no I/O, locks, callback, or access to an earlier caller snapshot.
pub fn prepare(cp: &Checkpoint, principal: &str) -> Result<AdmittedEdit, ArchiveError> {
    let mut index = validate_index(cp)?;
    let tree = active_tree(cp)?;
    tree.validate(cp.messages.len())?;
    let mut host = cp.host.clone();
    let mut sealed_inputs = Vec::new();
    let reports = crate::child_record::pending_reports(cp);
    crate::child_record::retire_unfinished(cp, &mut host);
    if !reports.is_empty() || has_branch_data(cp, &tree) {
        let pending_inputs = cp
            .controls
            .iter()
            .filter_map(|c| {
                if c.applied || c.closed {
                    return None;
                }
                let (kind, message) = match &c.kind {
                    ControlKind::Steer(m) => (PendingKind::Steer, m),
                    ControlKind::FollowUp(m) => (PendingKind::FollowUp, m),
                    ControlKind::Observation(m) if reports.contains(&c.id) => {
                        (PendingKind::ChildResult, m)
                    }
                    ControlKind::Observation(_)
                    | ControlKind::Retry(_)
                    | ControlKind::Erased(_)
                    | ControlKind::Pause
                    | ControlKind::Resume
                    | ControlKind::Cancel => return None,
                };
                Some(PendingInput {
                    id: c.id.clone(),
                    sequence: c.sequence,
                    admission_run: c.admission_run,
                    run: c.run,
                    principal: c.principal.clone(),
                    scope: c.scope.clone(),
                    kind,
                    message: message.clone(),
                })
            })
            .collect();
        sealed_inputs = seal(cp, tree, pending_inputs, &mut index, &mut host)?;
        if let Some(object) = host.as_object_mut() {
            object.remove(TREE);
        }
    }
    Ok(AdmittedEdit {
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: principal.into(),
        target: cp.edit_target(),
        kind: EditKind::Clear {
            disposition: HistoryDisposition::Preserve,
            sealed_inputs,
            branch_observations: reports.into_iter().cloned().collect(),
        },
        host,
    })
}

/// Prepare a retract that loses nothing: the active branch becomes a kept
/// branch, then the answers after the last input are dropped, and a retry
/// asks for them again. `settings` describe the retry for display only.
///
/// Refused while a person input waits, because the runtime keeps such a
/// retract as a no-op, and when the last input is inside an imported
/// legacy prefix. Pending child results stay pending on the active branch.
pub fn prepare_retract(
    cp: &Checkpoint,
    settings: Value,
    principal: &str,
) -> Result<AdmittedEdit, ArchiveError> {
    let mut index = validate_index(cp)?;
    let tree = active_tree(cp)?;
    tree.validate(cp.messages.len())?;
    if cp.controls.iter().any(|c| {
        !c.applied
            && !c.closed
            && matches!(
                c.kind,
                ControlKind::Steer(_) | ControlKind::FollowUp(_) | ControlKind::Retry(_)
            )
    }) {
        return Err(invalid("an input waits; send or remove it first"));
    }
    let cut = cp
        .input_turns()
        .last()
        .map(|turn| turn + 1)
        .ok_or_else(|| invalid("no input to answer again"))?;
    if tree.legacy.as_ref().is_some_and(|seed| seed.seed_len > cut) {
        return Err(invalid("the last input is in an imported prefix"));
    }
    let mut host = cp.host.clone();
    let mut kept = tree.clone();
    seal(cp, tree, vec![], &mut index, &mut host)?;
    kept.records.retain(|r| r.before_message <= cut);
    kept.timestamps.retain(|position, _| *position < cut);
    kept.parents.retain(|position, _| *position < cut);
    *host.inline_mut(TREE).map_err(invalid)? = serde_json::to_value(kept).map_err(json_error)?;
    Ok(AdmittedEdit {
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: principal.into(),
        target: cp.edit_target(),
        kind: EditKind::Retract { settings },
        host,
    })
}

/// Whether a commit from `before` to `after` keeps the branch that `before`
/// shows: the commit adds exactly one kept branch, of the epoch and length
/// of `before`. A retract in Sawyer is valid only with this branch.
pub fn kept_branch_of(before: &Checkpoint, after: &Checkpoint) -> Result<bool, ArchiveError> {
    let old = index(before)?;
    let new = index(after)?;
    Ok(new.branches.len() == old.branches.len() + 1
        && new.branches.last().is_some_and(|kept| {
            kept.epoch == before.epoch
                && kept.run == before.run
                && kept.messages == before.messages.len()
                && kept.namespace == namespace(&after.lane, before.epoch)
        }))
}

/// Whether `cp` keeps a branch of `epoch`.
pub fn kept_branch_at(cp: &Checkpoint, epoch: Option<u64>) -> Result<bool, ArchiveError> {
    Ok(epoch
        .is_some_and(|epoch| index(cp).is_ok_and(|i| i.branches.iter().any(|b| b.epoch == epoch))))
}

/// Encode the active branch of `cp` as a kept branch into `host` and its
/// index. Returns the IDs of the pending inputs that the branch seals.
fn seal(
    cp: &Checkpoint,
    tree: TreeMetadata,
    pending_inputs: Vec<PendingInput>,
    index: &mut ArchiveIndex,
    host: &mut sawyer_runtime::host_value::HostValue,
) -> Result<Vec<Id>, ArchiveError> {
    let branch = Branch {
        version: VERSION,
        lane: cp.lane.clone(),
        run: cp.run,
        epoch: cp.epoch,
        messages: cp.messages.clone(),
        input_turns: cp.input_turns().to_vec(),
        tree,
        settings: cp.host.get_inline(SETTINGS).cloned().unwrap_or(Value::Null),
        interrupted: cp.interrupted.clone(),
        pending_interruption: cp.pending_interruption.clone(),
        context: cp.context.as_ref().map(|c| ArchivedContext {
            pinned: c.pinned.clone(),
            durable: c.durable.clone(),
            view: c.view.clone(),
            frontier: c.frontier,
        }),
        historical_unknown: cp
            .unknown_archive
            .iter()
            .map(|u| unknown(&u.dispatch, &u.reason, u.parent.clone()))
            .collect(),
        // The calls of the model, and then their nested calls. A nested
        // call has an effect of its own.
        current_unknown: cp
            .unknown_calls()
            .map(|u| unknown(&u.dispatch, &u.reason, u.parent))
            .collect(),
        pending_inputs,
    };
    let key = namespace(&cp.lane, cp.epoch);
    let encoded = branch.encode()?;
    index.branches.push(ArchiveSummary {
        namespace: key.clone(),
        run: cp.run,
        epoch: cp.epoch,
        leaf_ordinal: (branch.messages.len() + branch.tree.records.len()).checked_sub(1),
        messages: branch.messages.len(),
        records: branch.tree.records.len(),
        pending_inputs: branch.pending_inputs.len(),
    });
    *host.inline_mut(&key).map_err(invalid)? = Value::String(encoded);
    *host.inline_mut(INDEX).map_err(invalid)? =
        serde_json::to_value(&*index).map_err(json_error)?;
    Ok(branch.pending_inputs.iter().map(|p| p.id.clone()).collect())
}

/// Session-local, ephemeral identities. Never serialize these as source IDs.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum BranchIdentity {
    /// One immutable imported tree shared by active and kept branches.
    Legacy,
    Active,
    Archive(String),
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PresentationId {
    pub branch: BranchIdentity,
    pub ordinal: usize,
}
#[derive(Clone, Debug, PartialEq)]
pub enum TreeParent<'a> {
    Chain(PresentationId),
    /// An explicit source reference, including an explicit root. Resolving
    /// cross-branch import references belongs to U3, never a global ID map here.
    Source(Option<&'a str>),
    Root,
}
#[derive(Clone, Debug, PartialEq)]
pub enum TreeEntry<'a> {
    Message(&'a Message),
    Record(&'a SessionEntry),
}
/// Recorded timestamp of a tree node. Imported strings stay verbatim, and
/// Sawyer message timestamps are milliseconds since the Unix epoch.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum TreeTimestamp {
    Iso(String),
    UnixMillis(i64),
}

#[derive(Clone, Debug, PartialEq)]
pub struct TreeNode<'a> {
    pub id: PresentationId,
    pub source_id: &'a str,
    pub parent: TreeParent<'a>,
    /// None means no timestamp was recorded. Readers must not invent one.
    pub timestamp: Option<TreeTimestamp>,
    pub entry: TreeEntry<'a>,
}

/// One interleaved chain; duplicated source IDs remain separate occurrences.
/// The last node is the leaf. Does not decode a provider message or prior branch.
pub fn project_tree<'a>(
    messages: &'a Records<Message>,
    tree: &'a TreeMetadata,
    branch: BranchIdentity,
) -> Result<Vec<TreeNode<'a>>, ArchiveError> {
    tree.validate(messages.len())?;
    let seed_len = tree.legacy.as_ref().map_or(0, |seed| seed.seed_len);
    let origin = tree
        .legacy
        .as_ref()
        .and_then(|seed| seed.leaf_ordinal)
        .map(|ordinal| {
            TreeParent::Chain(PresentationId {
                branch: BranchIdentity::Legacy,
                ordinal,
            })
        })
        .unwrap_or(TreeParent::Root);
    let mut nodes = Vec::with_capacity(messages.len() - seed_len + tree.records.len());
    let mut records = tree.records.iter().peekable();
    for position in seed_len..=messages.len() {
        while records.peek().is_some_and(|r| r.before_message == position) {
            if let Some(record) = records.next() {
                nodes.push(TreeNode {
                    id: PresentationId {
                        branch: branch.clone(),
                        ordinal: seed_len + nodes.len(),
                    },
                    source_id: record.entry.id(),
                    parent: match record.parent {
                        RecordParent::Source => TreeParent::Source(record.entry.parent_id()),
                        RecordParent::Chain => nodes
                            .last()
                            .map(|n: &TreeNode<'_>| TreeParent::Chain(n.id.clone()))
                            .unwrap_or_else(|| origin.clone()),
                    },
                    timestamp: Some(TreeTimestamp::Iso(record_timestamp(&record.entry).into())),
                    entry: TreeEntry::Record(&record.entry),
                });
            }
        }
        if let Some(message) = messages.get(position) {
            let parent = match tree.parents.get(&position) {
                Some(source) => TreeParent::Source(source.as_deref()),
                None => nodes
                    .last()
                    .map(|n| TreeParent::Chain(n.id.clone()))
                    .unwrap_or_else(|| origin.clone()),
            };
            let timestamp = tree
                .timestamps
                .get(&position)
                .map(|v| TreeTimestamp::Iso(v.clone()))
                .or_else(|| {
                    crate::runtime_codec::timestamp(message).map(TreeTimestamp::UnixMillis)
                });
            nodes.push(TreeNode {
                id: PresentationId {
                    branch: branch.clone(),
                    ordinal: seed_len + nodes.len(),
                },
                source_id: &message.id.0,
                parent,
                timestamp,
                entry: TreeEntry::Message(message),
            });
        }
    }
    Ok(nodes)
}
pub(crate) fn record_timestamp(entry: &SessionEntry) -> &str {
    match entry {
        SessionEntry::Message { timestamp, .. }
        | SessionEntry::ThinkingLevelChange { timestamp, .. }
        | SessionEntry::ModelChange { timestamp, .. }
        | SessionEntry::ActiveToolsChange { timestamp, .. }
        | SessionEntry::Compaction { timestamp, .. }
        | SessionEntry::BranchSummary { timestamp, .. }
        | SessionEntry::Custom { timestamp, .. }
        | SessionEntry::CustomMessage { timestamp, .. }
        | SessionEntry::Label { timestamp, .. }
        | SessionEntry::SessionInfo { timestamp, .. }
        | SessionEntry::Leaf { timestamp, .. } => timestamp,
    }
}

#[path = "runtime_archive_legacy.rs"]
mod legacy;
pub use legacy::{display_leaf, project_imported_tree, project_legacy};
pub(crate) use legacy::{legacy_text, scan_legacy, source_record};

#[cfg(test)]
#[path = "runtime_archive_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "runtime_archive_legacy_tests.rs"]
mod platform_legacy_tests;
