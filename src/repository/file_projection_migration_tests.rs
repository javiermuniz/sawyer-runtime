use super::*;
use crate::checkpoint::{ToolRecord, ToolState};
use crate::repository::migration::StoredCheckpoint;

#[derive(Default)]
struct Fold(usize);
struct Stage {
    version: u32,
    delta: bool,
    count: usize,
}
impl RecordVisitor for Stage {
    fn section_action(&mut self, slot: Slot, _: usize) -> Result<VisitAction, ProjectionError> {
        Ok(if matches!(slot, Slot::Tools | Slot::Events) {
            VisitAction::Read
        } else {
            VisitAction::Skip
        })
    }
    fn on_section_row(&mut self, slot: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
        let error = |e: CodecError| ProjectionError::Invalid(e.to_string());
        let suppressed = match slot {
            Slot::Tools => {
                let record: ToolRecord = if self.delta {
                    slot.decode_delta_row::<(usize, ToolRecord)>(self.version, raw)
                        .map_err(error)?
                        .1
                } else {
                    slot.decode_snapshot_row(self.version, raw).map_err(error)?
                };
                matches!(
                    record.state,
                    ToolState::Suppressed(SuppressionCause::Legacy(_))
                )
            }
            Slot::Events => {
                let event: Event = if self.delta {
                    slot.decode_delta_row::<(usize, Event)>(self.version, raw)
                        .map_err(error)?
                        .1
                } else {
                    slot.decode_snapshot_row(self.version, raw).map_err(error)?
                };
                matches!(
                    event.kind,
                    EventKind::Suppressed {
                        reason: SuppressionCause::Legacy(_),
                        ..
                    }
                )
            }
            _ => unreachable!(),
        };
        self.count += usize::from(suppressed);
        Ok(())
    }
}
impl Projection for Fold {
    type Snapshot = Stage;
    type Delta = Stage;
    type Output = usize;
    fn begin_snapshot(&mut self, meta: &SnapshotMeta<'_>) -> Result<Stage, ProjectionError> {
        Ok(Stage {
            version: meta.live.as_ref().unwrap().version,
            delta: false,
            count: 0,
        })
    }
    fn begin_delta(&mut self, meta: &DeltaMeta<'_>) -> Result<Stage, ProjectionError> {
        Ok(Stage {
            version: meta.version,
            delta: true,
            count: 0,
        })
    }
    fn apply_snapshot(&mut self, stage: Stage) -> Result<(), ProjectionError> {
        self.0 = stage.count;
        Ok(())
    }
    fn apply_delta(&mut self, stage: Stage, _: u64) -> Result<(), ProjectionError> {
        self.0 += stage.count;
        Ok(())
    }
    fn finish(self) -> Result<usize, ProjectionError> {
        Ok(self.0)
    }
}

#[test]
fn typed_projection_reads_suppressed_tools_and_events_from_both_versions() {
    for bytes in [
        include_bytes!("fixtures/v17.session").as_slice(),
        include_bytes!("fixtures/v17-final.session").as_slice(),
    ] {
        let image = decode(bytes).unwrap().image;
        for file in [bytes, &snapshot(&image).unwrap()] {
            assert_eq!(
                project(file, &TestProfile.format(), Fold::default())
                    .unwrap()
                    .output,
                4
            );
        }
    }
}

#[test]
fn v17_rejects_refused_answers_and_unknown_snapshot_versions() {
    let base = include_bytes!("fixtures/v17.session");
    let prefix = 12 + u32::from_le_bytes(base[8..12].try_into().unwrap()) as usize + 32;
    let (start, end, _) = snapshot_extent(prefix, &base[prefix..prefix + 40]).unwrap();
    let original = std::str::from_utf8(&base[start..end]).unwrap();
    for (from, to) in [
        ("\"Granted\"", "\"Refused\""),
        ("\"version\":17", "\"version\":99"),
    ] {
        let mut bytes = base.to_vec();
        let changed = original.replace(from, to);
        assert_ne!(changed, original);
        bytes[start..end].copy_from_slice(changed.as_bytes());
        bytes[prefix + 8..start].copy_from_slice(&Sha256::digest(changed.as_bytes()));
        assert!(decode(&bytes).is_err());
        assert!(decode_reader(Cursor::new(&bytes), &TestProfile).is_err());
        assert!(project(bytes.as_slice(), &TestProfile.format(), Fold::default()).is_err());
        let logical = include_str!("fixtures/v17-snapshot.json").replace(from, to);
        assert!(StoredCheckpoint::decode(logical.as_bytes()).is_err());
    }
}
