//! The archive code of `sawyer-runtime-session` as the host of the edit model.
//!
//! `sawyer_runtime::conformance::edits` replays `specs/kernel/edits.qnt` on
//! the real kernel, and a host gives the code that seals a branch. The two
//! functions below are that code for a host that seals with the session
//! crate: [`prepare`] and [`branches`] of an `EditFixture`. The tests of this
//! crate use them, and so does the trace test of a consumer.
//!
//! The session crate must not depend on the trace support of the kernel, so
//! this code is not in the session crate. This crate is for tests only, and
//! it is not published.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::{
    checkpoint::Checkpoint,
    conformance::edits::{self, Branch},
    edits::AdmittedEdit,
    protocol::Error,
};
use sawyer_runtime_session::{runtime_archive as archive, session::SessionEntry};
use serde_json::json;
use std::collections::BTreeSet;

/// The edit that seals the current branch, from the real archive preparation.
pub fn prepare(cp: &Checkpoint) -> Result<Option<AdmittedEdit>, Error> {
    // The presentation seed of the shared fixture stands for imported
    // records. Translate facts of the checkpoint only.
    let mut prepared = cp.clone();
    let prior: BTreeSet<i64> =
        serde_json::from_value(cp.host.inline("messages").unwrap().clone()).unwrap();
    if !prior.is_empty() {
        let tree = archive::TreeMetadata {
            records: prior
                .into_iter()
                .map(|id| archive::PlacedEntry {
                    parent: archive::RecordParent::Source,
                    before_message: 0,
                    entry: SessionEntry::Custom {
                        id: id.to_string(),
                        parent_id: None,
                        timestamp: "fixture".into(),
                        custom_type: "trace.presentation".into(),
                        data: Some(json!(id)),
                    },
                })
                .collect(),
            ..Default::default()
        };
        *prepared.host.inline_mut(archive::TREE).unwrap() = serde_json::to_value(tree).unwrap();
    }
    let mut edit = archive::prepare(&prepared, "operator")?;
    *edit.host.inline_mut("messages").unwrap() = json!([]);
    Ok(Some(edit))
}

/// Each sealed branch of the checkpoint, as the model sees it.
pub fn branches(cp: &Checkpoint) -> Vec<Branch> {
    let index = archive::index(cp).unwrap();
    index
        .branches
        .into_iter()
        .map(|summary| {
            let text = cp.host.read_text(&summary.namespace).unwrap().unwrap();
            let b = archive::Branch::decode(&text).unwrap();
            // The sealed entry of a nested call names its parent.
            let unknown = b
                .current_unknown
                .iter()
                .chain(&b.historical_unknown)
                .map(|unknown| edits::unknown_number(unknown.parent.as_ref()))
                .collect();
            Branch {
                messages: b
                    .messages
                    .iter()
                    .map(|m| edits::message_number(&m.id))
                    .collect(),
                pending: b
                    .pending_inputs
                    .iter()
                    .map(|c| c.message.id.0.parse().unwrap())
                    .collect(),
                host: b
                    .tree
                    .records
                    .iter()
                    .map(|r| match &r.entry {
                        SessionEntry::Custom { data: Some(id), .. } => id.as_i64().unwrap(),
                        _ => panic!("trace record"),
                    })
                    .collect(),
                summary: BTreeSet::new(),
                unknown,
                cut: 0,
            }
        })
        .collect()
}
