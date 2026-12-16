//! Stored Sawyer subagent registrations and their links to parent observations.
use crate::runtime_import::{Header, HEADER};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{ControlKind, ControlRecord, EventKind, Id},
};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub const WORKTREE_NOTE: &str = "sawyer.child-worktree.v1";
pub const CHILD_MANAGER: &str = "sawyer:child-manager";
pub const RECEIPT_PREFIX: &str = "child-result:";
pub const WRAP_UP_PREFIX: &str = "child-wrap-up:";
pub const RESULT_DETAILS_KIND: &str = "subagent_result";
const NAMESPACE: &str = "sawyer.child.v1:";

/// Display labels and ordering stored for a pending child report.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildReportMeta {
    pub display: String,
    pub kind: String,
    pub description: String,
    #[serde(default)]
    pub soft_turns: Option<usize>,
    #[serde(default)]
    pub order: u64,
}

/// Parent registration record for one launched child session.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildRegistration {
    pub parent: String,
    pub scope: String,
    pub branch: u64,
    #[serde(default)]
    pub receipt: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<ChildReportMeta>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub retired: bool,
}

impl ChildRegistration {
    /// Return true if this registration still awaits a report on the active branch.
    pub fn is_pending(&self, cp: &Checkpoint, active_branch: u64) -> bool {
        !self.retired
            && self.parent == cp.lane.0
            && self.scope == cp.scope
            && self.branch == active_branch
            && self.receipt.is_none()
    }
}

/// Structured details stored on a `get_subagent_result` tool receipt.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChildResultReceipt {
    pub kind: String,
    pub agent_id: String,
    pub terminal: bool,
}

impl ChildResultReceipt {
    /// Build structured receipt details for one `get_subagent_result` call.
    pub fn new(agent_id: impl Into<String>, terminal: bool) -> Self {
        Self {
            kind: RESULT_DETAILS_KIND.into(),
            agent_id: agent_id.into(),
            terminal,
        }
    }

    /// Return true if this receipt belongs to `id` and reports a terminal state.
    pub fn is_terminal_for(&self, id: &str) -> bool {
        self.kind == RESULT_DETAILS_KIND && self.agent_id == id && self.terminal
    }
}

/// Return true if `control` is a structured wrap-up steer from the first child run.
pub fn is_wrap_up_control(control: &ControlRecord) -> bool {
    control.run == 1
        && matches!(control.kind, ControlKind::Steer(_))
        && control
            .id
            .0
            .strip_prefix(WRAP_UP_PREFIX)
            .is_some_and(|suffix| uuid::Uuid::parse_str(suffix).is_ok())
}

pub fn registered_id(key: &str) -> Option<&str> {
    let id = key.strip_prefix(NAMESPACE)?;
    valid_id(id).then_some(id)
}

fn valid_id(id: &str) -> bool {
    id.len() == 12
        && id
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn key(id: &str) -> String {
    format!("{NAMESPACE}{id}")
}

pub fn branch(cp: &Checkpoint) -> u64 {
    cp.events
        .iter()
        .rev()
        .find(|e| matches!(e.kind, EventKind::HistoryEdited { .. }))
        .map_or(0, |e| e.sequence)
}

fn is_pending_report(control: &ControlRecord) -> bool {
    let ControlKind::Observation(message) = &control.kind else {
        return false;
    };
    let Some(suffix) = control.id.0.strip_prefix(RECEIPT_PREFIX) else {
        return false;
    };
    !control.closed
        && !control.applied
        && control.principal == CHILD_MANAGER
        && uuid::Uuid::parse_str(suffix).is_ok()
        && message.id.0.strip_prefix("child-message:") == Some(suffix)
}

/// Require both the typed control and its registration. A group has one
/// control even when several registered children name the same receipt.
pub fn pending_reports(cp: &Checkpoint) -> BTreeSet<&Id> {
    let mut candidates = cp
        .controls
        .iter()
        .filter(|c| is_pending_report(c))
        .peekable();
    if candidates.peek().is_none() {
        return BTreeSet::new();
    }
    let Some(host) = cp.host.as_object() else {
        return BTreeSet::new();
    };
    let linked: BTreeSet<String> = host
        .records()
        .iter()
        .filter_map(|(key, row)| {
            let sawyer_runtime::host_value::NamespaceRecord::Json(row) = row else {
                return None;
            };
            if !key.starts_with(NAMESPACE) {
                return None;
            }
            let registration = ChildRegistration::deserialize(&**row).ok()?;
            if registration.parent == cp.lane.0 && registration.scope == cp.scope {
                registration.receipt
            } else {
                None
            }
        })
        .collect();
    candidates
        .filter(|c| linked.contains(c.id.0.as_str()))
        .map(|c| &c.id)
        .collect()
}

/// Clearing a branch also retires unfinished registrations. This changes
/// even an otherwise empty image, so a late callback cannot revive it.
pub(crate) fn retire_unfinished(cp: &Checkpoint, host: &mut sawyer_runtime::host_value::HostValue) {
    if let (Some(source), Some(dest)) = (cp.host.as_object(), host.as_object_mut()) {
        for (key, row) in source.records() {
            let sawyer_runtime::host_value::NamespaceRecord::Json(row) = row else {
                continue;
            };
            if !key.starts_with(NAMESPACE) {
                continue;
            }
            let Ok(registration) = ChildRegistration::deserialize(&**row) else {
                continue;
            };
            if registration.parent == cp.lane.0
                && registration.scope == cp.scope
                && registration.receipt.is_none()
            {
                dest.remove(key);
            }
        }
    }
}

/// Inspect a registered child under its nonblocking identity lease. Owning
/// opens may use this operation. It never imports, settles or repairs a child.
pub fn inspect(
    root: &std::path::Path,
    parent_folder: &std::path::Path,
    child: &str,
    parent_id: &str,
    profile: &crate::runtime_profile::SawyerProfile,
) -> Result<Option<crate::read_only::CanonicalView>, String> {
    use crate::{location, read_only};
    use sawyer_runtime::{protocol::Error, repository::native};
    if !location::is_session_folder(parent_folder) || !valid_id(child) {
        return Err("invalid registered child location".into());
    }
    let folder = location::child_folder(parent_folder);
    let path = location::image_path(&root.join(&folder), child);
    if !path.try_exists().map_err(|e| e.to_string())? {
        return Ok(None);
    }
    let lease = match native::acquire_location(root, &folder, child) {
        Ok(lease) => lease,
        Err(Error::Busy) => return Ok(None),
        Err(error) => return Err(error.to_string()),
    };
    let view = match read_only::read_canonical(lease.image_path(), child, profile) {
        Ok(view) => view,
        Err(read_only::ViewError::Deleted) => return Ok(None),
        Err(read_only::ViewError::Io { source, .. })
            if source.kind() == std::io::ErrorKind::NotFound =>
        {
            return Ok(None)
        }
        Err(error) => return Err(error.to_string()),
    };
    let header = Header::deserialize(view.checkpoint.host.inline(HEADER)?)
        .map_err(|error| error.to_string())?;
    Ok((header.parent_id.as_deref() == Some(parent_id) && header.id == child).then_some(view))
}
