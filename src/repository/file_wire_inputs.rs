//! An input link belongs to one section list. Both numbers are row offsets,
//! not message IDs or positions in a previous checkpoint.
use super::*;
use crate::{protocol::*, records::Record};
use std::collections::{BTreeMap, BTreeSet};

pub(super) type Links = Vec<(usize, usize)>;

// A linked row cannot decode as a payload-free receipt if its link is missing.
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Linked<T> {
    pub input: T,
}

fn invalid() -> CodecError {
    CodecError::format("invalid applied input link")
}

// Only link records that already share a body. A detached record must keep
// its own value, even when it has the same message ID.
pub(super) fn compact<'a>(
    messages: impl Iterator<Item = (usize, &'a Record<Message>)>,
    controls: impl Iterator<Item = &'a Record<ControlRecord>>,
) -> Links {
    let mut positions: BTreeMap<_, _> = messages
        .filter_map(|(i, m)| m.input_owner().map(|owner| (owner.sequence, (i, owner))))
        .collect();
    let mut links = Vec::new();
    for (row, c) in controls.enumerate() {
        if !c.applied || c.closed {
            continue;
        }
        let Some((position, owner)) = positions.remove(&c.sequence) else {
            continue;
        };
        if !std::ptr::eq(owner, &**c) {
            continue;
        }
        links.push((row, position));
    }
    links
}

// Only the wire row uses the class placeholder. The control still owns
// the original message when we write its linked receipt.
pub(super) fn receipt(c: &ControlRecord) -> impl Serialize + '_ {
    #[derive(Serialize)]
    struct Receipt<'a> {
        #[serde(skip_serializing_if = "Option::is_none")]
        barrier_epoch: Option<u64>,
        #[serde(skip_serializing_if = "std::ops::Not::not")]
        run_bound: bool,
        id: &'a Id,
        admission_run: u64,
        closed: bool,
        run: u64,
        sequence: u64,
        principal: &'a str,
        scope: &'a str,
        kind: ControlKind,
        applied: bool,
    }
    let ControlRecord {
        barrier_epoch,
        run_bound,
        id,
        admission_run,
        closed,
        run,
        sequence,
        principal,
        scope,
        kind,
        applied,
    } = c;
    Receipt {
        barrier_epoch: *barrier_epoch,
        run_bound: *run_bound,
        id,
        admission_run: *admission_run,
        closed: *closed,
        run: *run,
        sequence: *sequence,
        principal,
        scope,
        kind: ControlKind::Erased(kind.class()),
        applied: *applied,
    }
}

pub(super) fn links(
    sections: &[sections::Section],
    version: Option<u32>,
) -> Result<&[(usize, usize)], CodecError> {
    let mut links = &[][..];
    for section in sections.iter().filter(|s| !s.inputs.is_empty()) {
        if section.slot != Slot::Controls || !links.is_empty() || version != Some(SCHEMA_VERSION) {
            return Err(invalid());
        }
        let count = sections
            .iter()
            .find(|s| s.slot == Slot::Messages)
            .ok_or_else(invalid)?
            .rows;
        let mut used = BTreeSet::new();
        let mut previous = None;
        for &(row, message) in &section.inputs {
            if row >= section.rows
                || message >= count
                || !used.insert(message)
                || previous.is_some_and(|p| p >= row)
            {
                return Err(invalid());
            }
            previous = Some(row);
        }
        links = &section.inputs;
    }
    Ok(links)
}

fn attach(c: &mut ControlRecord, message: Message) -> Result<(), CodecError> {
    if !c.applied || c.closed || message.role != Role::User {
        return Err(invalid());
    }
    c.kind = match c.kind {
        ControlKind::Erased(ControlClass::Steer) => ControlKind::Steer(message),
        ControlKind::Erased(ControlClass::FollowUp) => ControlKind::FollowUp(message),
        ControlKind::Erased(ControlClass::Observation) => ControlKind::Observation(message),
        _ => return Err(invalid()),
    };
    Ok(())
}

// Only a projection that reads controls needs to retain linked messages.
// Ask for its decision before the first message passes the streaming reader.
#[derive(Default)]
pub(super) struct ProjectedInputs {
    controls: Option<VisitAction>,
    needed: BTreeMap<usize, usize>,
    bodies: BTreeMap<usize, Message>,
    patch: bool,
}
impl ProjectedInputs {
    pub(super) fn new(
        sections: &[sections::Section],
        version: Option<u32>,
        patch: bool,
        visitor: &mut impl RecordVisitor,
    ) -> Result<Self, CodecError> {
        let links = links(sections, version)?;
        let mut state = Self {
            patch,
            ..Self::default()
        };
        if !links.is_empty() {
            let section = sections
                .iter()
                .find(|s| s.slot == Slot::Controls)
                .ok_or_else(invalid)?;
            let action = visitor.section_action(Slot::Controls, section.rows)?;
            state.controls = Some(action);
            if action == VisitAction::Read {
                state
                    .needed
                    .extend(links.iter().map(|&(row, message)| (message, row)));
            }
        }
        Ok(state)
    }
    pub(super) fn action(
        &self,
        section: &sections::Section,
        visitor: &mut impl RecordVisitor,
    ) -> Result<VisitAction, CodecError> {
        if section.slot == Slot::Controls {
            if let Some(action) = self.controls {
                return Ok(action);
            }
        }
        Ok(visitor.section_action(section.slot, section.rows)?)
    }
    pub(super) fn needs(&self, slot: Slot, row: usize) -> bool {
        slot == Slot::Messages && self.needed.contains_key(&row)
    }
    pub(super) fn expand<'a>(
        &mut self,
        slot: Slot,
        row: usize,
        raw: &'a [u8],
    ) -> Result<Cow<'a, [u8]>, CodecError> {
        if slot == Slot::Messages {
            if let Some(control) = self.needed.remove(&row) {
                let body = if self.patch {
                    serde_json::from_slice::<(usize, Message)>(raw)?.1
                } else {
                    serde_json::from_slice(raw)?
                };
                self.bodies.insert(control, body);
            }
        } else if slot == Slot::Controls {
            if let Some(message) = self.bodies.remove(&row) {
                let expanded = if self.patch {
                    let mut record =
                        serde_json::from_slice::<Linked<(usize, ControlRecord)>>(raw)?.input;
                    attach(&mut record.1, message)?;
                    serde_json::to_vec(&record)?
                } else {
                    let mut record = serde_json::from_slice::<Linked<ControlRecord>>(raw)?.input;
                    attach(&mut record, message)?;
                    serde_json::to_vec(&record)?
                };
                return Ok(Cow::Owned(expanded));
            }
        }
        Ok(Cow::Borrowed(raw))
    }
}

pub(super) fn restore<M, C>(
    links: &[(usize, usize)],
    messages: &mut [M],
    controls: &mut [C],
    message: fn(&mut M) -> &mut Record<Message>,
    control: fn(&mut C) -> &mut Record<ControlRecord>,
) -> Result<(), CodecError> {
    for &(row, position) in links {
        let c = control(controls.get_mut(row).ok_or_else(invalid)?);
        let m = message(messages.get_mut(position).ok_or_else(invalid)?);
        let body = Message {
            id: Id(std::mem::take(&mut m.id.0)),
            role: m.role,
            content: std::mem::take(&mut m.content),
            metadata: std::mem::take(&mut m.metadata),
        };
        attach(c, body)?;
        *m = c.applied_input().ok_or_else(invalid)?;
    }
    Ok(())
}
