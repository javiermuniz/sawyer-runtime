//! First pass. Keep the source revision of each surviving ordinal and a
//! handle to each sealed branch. No message body survives a row callback.
use super::*;
use crate::runtime_import::HEADER;
use sawyer_runtime::repository::file_codec::NamespaceValueKind;
use serde::de::IgnoredAny;
use std::collections::BTreeMap;

#[derive(Default)]
pub(super) struct Plan {
    pub messages: Vec<u64>,
    pub summaries: Vec<u64>,
    // Place a summary after the history stored with it. Later appends can
    // then extend the branch without moving any previously indexed record.
    pub summary_at: usize,
    pub archives: BTreeMap<String, PinnedText>,
    pub index: archive::ArchiveIndex,
    pub seed: Option<archive::LegacySeed>,
    pub legacy: Option<PinnedText>,
    pub resume: Option<usize>,
    header: Option<String>,
}

pub(super) struct Fold<'a> {
    pub id: &'a str,
    pub after: Option<Watermark>,
    pub profile: &'a SawyerProfile,
    pub scope: String,
    pub revision: u64,
    pub plan: Plan,
}

#[derive(Default)]
pub(super) struct Stage {
    snapshot: bool,
    messages: Rows,
    summaries: Rows,
    replace: bool,
    changes: Vec<Change>,
}

enum Change {
    Header(String),
    Tree(Option<archive::LegacySeed>),
    Index(archive::ArchiveIndex),
    Pin(String, PinnedText),
    Remove(String),
}

#[derive(Default)]
struct Rows {
    full: Option<usize>,
    length: Option<usize>,
    indices: Vec<usize>,
}

impl Rows {
    fn apply(self, revisions: &mut Vec<u64>, revision: u64) -> Result<(), ProjectionError> {
        if let Some(count) = self.full {
            revisions.clear();
            revisions.resize(count, revision);
        } else if let Some(length) = self.length {
            revisions.truncate(length);
            let mut previous = None;
            for i in self.indices {
                if i >= length || i > revisions.len() || previous.is_some_and(|p| p >= i) {
                    return Err("invalid message patch".into());
                }
                if i == revisions.len() {
                    revisions.push(revision);
                } else {
                    revisions[i] = revision;
                }
                previous = Some(i);
            }
            if revisions.len() != length {
                return Err("incomplete message patch".into());
            }
        }
        Ok(())
    }
}

#[derive(Deserialize)]
pub(super) struct Tree {
    pub legacy: Option<archive::LegacySeed>,
}

impl RecordVisitor for Stage {
    fn on_durable_summary(
        &mut self,
        replacement: bool,
        length: usize,
    ) -> Result<(), ProjectionError> {
        if replacement {
            self.summaries.full = Some(0);
        } else {
            self.summaries.length = Some(length);
        }
        Ok(())
    }

    fn section_action(&mut self, slot: Slot, rows: usize) -> Result<VisitAction, ProjectionError> {
        let target = match slot {
            Slot::Messages => &mut self.messages,
            Slot::ContextDurable => &mut self.summaries,
            _ => return Ok(VisitAction::Skip),
        };
        if self.snapshot || target.full.is_some() {
            target.full = Some(rows);
            Ok(VisitAction::Skip)
        } else if target.length.is_some() {
            Ok(VisitAction::Read)
        } else {
            Err("unexpected replacement section".into())
        }
    }

    fn on_compact_row(&mut self, slot: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
        self.on_section_row(slot, raw)
    }

    fn on_section_row(&mut self, slot: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
        let (index, _): (usize, IgnoredAny) = serde_json::from_slice(raw)?;
        let rows = if slot == Slot::Messages {
            &mut self.messages
        } else {
            &mut self.summaries
        };
        rows.indices.push(index);
        Ok(())
    }

    fn on_host_replace(&mut self) -> Result<(), ProjectionError> {
        self.replace = true;
        Ok(())
    }

    fn on_namespace_removed(&mut self, key: &str) -> Result<(), ProjectionError> {
        self.changes.push(Change::Remove(key.into()));
        Ok(())
    }

    fn namespace_action(
        &mut self,
        key: &str,
        kind: NamespaceValueKind,
    ) -> Result<VisitAction, ProjectionError> {
        if matches!(key, HEADER | archive::INDEX | archive::TREE) {
            if kind != NamespaceValueKind::Json {
                return Err("expected session metadata".into());
            }
            Ok(VisitAction::Read)
        } else if key.starts_with(archive::PREFIX) || key == archive::LEGACY {
            Err("expected chunked session text".into())
        } else {
            Ok(VisitAction::Skip)
        }
    }

    fn on_namespace_json(&mut self, key: &str, raw: &[u8]) -> Result<(), ProjectionError> {
        self.changes.push(match key {
            HEADER => {
                Change::Header(serde_json::from_slice::<crate::runtime_import::Header>(raw)?.id)
            }
            archive::TREE => Change::Tree(serde_json::from_slice::<Tree>(raw)?.legacy),
            archive::INDEX => Change::Index(serde_json::from_slice(raw)?),
            _ => return Ok(()),
        });
        Ok(())
    }

    fn on_pinned_text(&mut self, key: &str, text: PinnedText) -> Result<(), ProjectionError> {
        self.changes.push(Change::Pin(key.into(), text));
        Ok(())
    }
}

impl Projection for Fold<'_> {
    const EXPAND_TOOL_BODIES: bool = false;
    type Snapshot = Stage;
    type Delta = Stage;
    type Output = Plan;

    fn begin_snapshot(&mut self, meta: &SnapshotMeta<'_>) -> Result<Stage, ProjectionError> {
        let live = meta.live.as_ref().ok_or("deleted session")?;
        if meta.identity != self.id
            || meta.header.identity != self.id
            || live.lane != self.id
            || live.scope.is_empty()
            || meta.revision != meta.header.revision
            || meta.profile != &meta.header.profile
            || meta.schema != meta.header.schema
            || Some(self.profile.list_metadata(live.display)?) != meta.header.display
        {
            return Err("session header and snapshot disagree".into());
        }
        self.profile.validate_metadata(live.display, self.id)?;
        self.scope = live.scope.into();
        self.revision = meta.revision;
        Ok(Stage {
            snapshot: true,
            ..Stage::default()
        })
    }

    fn apply_snapshot(&mut self, stage: Stage) -> Result<(), ProjectionError> {
        if stage.messages.full.is_none() {
            return Err("missing message section".into());
        }
        self.apply_delta(stage, self.revision)
    }

    fn begin_delta(&mut self, meta: &DeltaMeta<'_>) -> Result<Stage, ProjectionError> {
        if meta.schema != 1 || meta.lane != self.id || meta.scope != self.scope {
            return Err("invalid session delta".into());
        }
        Ok(Stage {
            messages: Rows {
                length: meta.messages_length,
                ..Rows::default()
            },
            ..Stage::default()
        })
    }

    fn apply_delta(&mut self, stage: Stage, revision: u64) -> Result<(), ProjectionError> {
        let plan = &mut self.plan;
        // An append can be indexed independently. An edit of the indexed prefix
        // requires rebuilding it to remove obsolete records.
        if let Some(start) = plan.resume {
            if stage.replace
                || stage.summaries.full.is_some()
                || stage.summaries.length.is_some()
                || stage.messages.length.is_some_and(|len| len < start)
                || stage.messages.indices.iter().any(|&i| i < start)
            {
                plan.resume = None;
            }
        }
        stage.messages.apply(&mut plan.messages, revision)?;
        if stage.summaries.full.is_some() || stage.summaries.length.is_some() {
            plan.summary_at = plan.messages.len();
        }
        plan.summary_at = plan.summary_at.min(plan.messages.len());
        stage.summaries.apply(&mut plan.summaries, revision)?;
        if stage.replace {
            plan.header = None;
            plan.index = Default::default();
            plan.archives.clear();
            plan.seed = None;
            plan.legacy = None;
        }
        for change in stage.changes {
            match change {
                Change::Header(id) => plan.header = Some(id),
                Change::Tree(seed) => {
                    if plan.seed != seed {
                        plan.resume = None;
                        plan.seed = seed;
                    }
                }
                Change::Index(index) => {
                    plan.resume = None;
                    plan.index = index;
                }
                Change::Pin(key, text) => {
                    plan.resume = None;
                    if key == archive::LEGACY {
                        plan.legacy = Some(text);
                    } else {
                        plan.archives.insert(key, text);
                    }
                }
                Change::Remove(key) => {
                    match key.as_str() {
                        HEADER => plan.header = None,
                        archive::INDEX => plan.index = Default::default(),
                        archive::TREE => plan.seed = None,
                        archive::LEGACY => plan.legacy = None,
                        _ if key.starts_with(archive::PREFIX) => {
                            plan.archives.remove(&key);
                        }
                        _ => continue,
                    }
                    plan.resume = None;
                }
            }
        }
        if plan.header.as_deref() != Some(self.id) {
            return Err("missing or mismatched session identity".into());
        }
        Ok(())
    }

    fn on_position(&mut self, position: Position) {
        if self.after == Some(position.into()) {
            self.plan.resume = Some(self.plan.messages.len());
        }
    }

    fn finish(self) -> Result<Plan, ProjectionError> {
        let index = &self.plan.index;
        let lane = rt::Id(self.id.into());
        if index.version != archive::ArchiveIndex::default().version
            || index.branches.len() != self.plan.archives.len()
            || index
                .branches
                .windows(2)
                .any(|pair| pair[0].epoch >= pair[1].epoch)
            || index.branches.iter().any(|b| {
                b.namespace != archive::namespace(&lane, b.epoch)
                    || !self.plan.archives.contains_key(&b.namespace)
            })
        {
            return Err("invalid archive index".into());
        }
        Ok(self.plan)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn positional_patch_rejects_reordering_holes_and_untrusted_lengths() {
        for (length, indices) in [
            (2, vec![1, 0]),
            (2, vec![1, 1]),
            (4, vec![3]),
            (2, vec![2]),
            (usize::MAX, vec![]),
        ] {
            let rows = Rows {
                length: Some(length),
                indices,
                ..Rows::default()
            };
            assert!(rows.apply(&mut vec![5, 5], 6).is_err());
        }
    }
}
