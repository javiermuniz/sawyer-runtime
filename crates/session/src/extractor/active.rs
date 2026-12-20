//! Read the already authenticated prefix again for the selected rows.
//! The codec expands cross-frame tool references using its round cache.
use super::*;
use std::io::{Read, Seek};

pub(super) fn stream(
    mut file: &File,
    profile: &SawyerProfile,
    position: Position,
    plan: &plan::Plan,
    output: &mut Output<'_>,
) -> Result<(), CodecError> {
    let start = plan.resume.unwrap_or(output.seed_len);
    let mut next = start;
    let summaries = if plan.resume.is_some() {
        &[][..]
    } else {
        &plan.summaries
    };
    if plan.resume.is_some() {
        output.seq += plan.summaries.len();
    }
    let mut summary = 0;
    // Ordinals normally follow wire order. A replacement can put a lower
    // ordinal in a later frame. Rewind at each inversion instead of retaining
    // the intervening payloads in memory.
    while next < plan.messages.len() || summary < summaries.len() {
        let before = (next, summary);
        file.rewind()?;
        let rows = Rows {
            messages: &plan.messages,
            summaries,
            summary_at: plan.summary_at.max(output.seed_len),
            next,
            summary,
            revision: 0,
            row: 0,
            output,
        };
        let result = file_codec::project(
            file.take(position.valid_bytes as u64),
            &profile.format(),
            Replay(Some(rows)),
        )?;
        (next, summary) = result.output;
        if result.position != position || result.torn || before == (next, summary) {
            return Err(CodecError::format(
                "session prefix changed during extraction",
            ));
        }
    }
    Ok(())
}

struct Rows<'a, 'b> {
    output: &'a mut Output<'b>,
    messages: &'a [u64],
    summaries: &'a [u64],
    summary_at: usize,
    next: usize,
    summary: usize,
    revision: u64,
    row: usize,
}

impl Rows<'_, '_> {
    fn summary_due(&self) -> bool {
        self.next == self.summary_at && self.summary < self.summaries.len()
    }

    fn visit(
        &mut self,
        slot: Slot,
        decode: impl FnOnce() -> Result<(Option<usize>, rt::Message), ProjectionError>,
    ) -> Result<(), ProjectionError> {
        let summary = slot == Slot::ContextDurable;
        if !summary && self.summary_due() {
            return Ok(());
        }
        let (next, origins) = if summary {
            (&mut self.summary, self.summaries)
        } else {
            (&mut self.next, self.messages)
        };
        let row = self.row;
        self.row += 1;
        if origins.get(*next) != Some(&self.revision) {
            return Ok(());
        }
        let (index, message) = decode()?;
        if index.unwrap_or(row) != *next {
            return Ok(());
        }
        self.output.stored(message, summary)?;
        *next += 1;
        Ok(())
    }
}

impl RecordVisitor for Rows<'_, '_> {
    fn section_action(&mut self, slot: Slot, _: usize) -> Result<VisitAction, ProjectionError> {
        self.row = 0;
        let origin = match slot {
            Slot::Messages if !self.summary_due() => self.messages.get(self.next),
            Slot::ContextDurable if self.summary_due() => self.summaries.get(self.summary),
            _ => None,
        };
        Ok(if origin == Some(&self.revision) {
            VisitAction::Read
        } else {
            VisitAction::Skip
        })
    }

    fn wants_owned_messages(&self) -> bool {
        true
    }

    fn join_large_payloads(
        &self,
        message: &mut rt::Message,
        marker: &str,
        count: usize,
    ) -> Option<u8> {
        join_result(message, marker, count)
    }

    fn on_large_message(
        &mut self,
        slot: Slot,
        index: Option<usize>,
        message: rt::Message,
    ) -> Result<(), ProjectionError> {
        self.visit(slot, || Ok((index, message)))
    }

    fn on_section_row(&mut self, slot: Slot, raw: &[u8]) -> Result<(), ProjectionError> {
        self.visit(slot, || {
            if raw.starts_with(b"[") {
                let (index, message): (usize, Stored) = serde_json::from_slice(raw)?;
                Ok((Some(index), message.into_message()))
            } else {
                let message: Stored = serde_json::from_slice(raw)?;
                Ok((None, message.into_message()))
            }
        })
    }
}

// Transfer the callback into the current record visitor and take it back
// when the record ends. Only bytes certified by the first pass reach it.
struct Replay<'a, 'b>(Option<Rows<'a, 'b>>);

impl<'a, 'b> Projection for Replay<'a, 'b> {
    type Snapshot = Rows<'a, 'b>;
    type Delta = Rows<'a, 'b>;
    type Output = (usize, usize);

    fn begin_snapshot(
        &mut self,
        meta: &SnapshotMeta<'_>,
    ) -> Result<Self::Snapshot, ProjectionError> {
        let mut rows = self.0.take().ok_or("missing row reader")?;
        rows.revision = meta.revision;
        Ok(rows)
    }

    fn apply_snapshot(&mut self, rows: Self::Snapshot) -> Result<(), ProjectionError> {
        self.0 = Some(rows);
        Ok(())
    }

    fn begin_delta(&mut self, _: &DeltaMeta<'_>) -> Result<Self::Delta, ProjectionError> {
        let mut rows = self.0.take().ok_or("missing row reader")?;
        rows.revision += 1;
        Ok(rows)
    }

    fn apply_delta(&mut self, rows: Self::Delta, _: u64) -> Result<(), ProjectionError> {
        self.apply_snapshot(rows)
    }

    fn finish(self) -> Result<Self::Output, ProjectionError> {
        let rows = self.0.ok_or("missing row reader")?;
        Ok((rows.next, rows.summary))
    }
}
