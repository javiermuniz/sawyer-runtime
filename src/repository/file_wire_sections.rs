//! Fixed typed storage slots. No JSON paths and no alternate delta algebra.
use super::*;
use crate::{
    checkpoint::{Checkpoint, NestedRecord, ToolRecord},
    context::{ContextRequest, ContextState, ContextView},
    delta::{Changed, ContextPatch, RecordPatch, ViewPatch},
    edits::UnknownAudit,
    protocol::*,
    records::{Record, Records},
};
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Slot {
    Messages,
    InputTurns,
    Controls,
    Tools,
    /// The records of nested tool calls. A snapshot has this section only if
    /// it holds such a record. A reader before checkpoint version 19 does not
    /// know the section.
    Nested,
    UnknownArchive,
    ErasedUnknown,
    Interrupted,
    Events,
    ContextPinned,
    ContextView,
    ContextDurable,
    ContextModelRequest,
    ContextActive,
    DeletedUnknown,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Section {
    pub slot: Slot,
    pub rows: usize,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub inputs: inputs::Links,
}
impl Section {
    fn linked(&self, row: usize) -> bool {
        self.inputs
            .binary_search_by_key(&row, |link| link.0)
            .is_ok()
    }
    fn read<T: DeserializeOwned>(
        &self,
        row: usize,
        bytes: &[u8],
        version: Option<u32>,
        patch: bool,
    ) -> Result<T, CodecError> {
        if self.linked(row) {
            Ok(serde_json::from_slice::<inputs::Linked<T>>(bytes)?.input)
        } else {
            decode_row(bytes, self.slot, version, patch)
        }
    }
    fn write(
        &self,
        out: &mut impl std::io::Write,
        row: usize,
        value: &impl Serialize,
    ) -> Result<(), CodecError> {
        if self.linked(row) {
            write(out, &inputs::Linked { input: value })
        } else {
            write(out, value)
        }
    }
}
impl Slot {
    /// Decode a raw snapshot row with the checkpoint version from `SnapshotMeta.live`.
    pub fn decode_snapshot_row<T: DeserializeOwned>(
        self,
        version: u32,
        bytes: &[u8],
    ) -> Result<T, CodecError> {
        crate::repository::migration::check_version(version)?;
        decode_row(bytes, self, Some(version), false)
    }
    /// Decode a raw replacement with the checkpoint version from `DeltaMeta.version`.
    pub fn decode_delta_row<T: DeserializeOwned>(
        self,
        version: u32,
        bytes: &[u8],
    ) -> Result<T, CodecError> {
        crate::repository::migration::check_version(version)?;
        decode_row(bytes, self, Some(version), true)
    }
}
fn decode_row<T: DeserializeOwned>(
    bytes: &[u8],
    slot: Slot,
    version: Option<u32>,
    patch: bool,
) -> Result<T, CodecError> {
    if version == Some(crate::repository::migration::LEGACY)
        && matches!(slot, Slot::Controls | Slot::Tools | Slot::Events)
    {
        let mut row: Value = serde_json::from_slice(bytes)?;
        let item = if patch {
            row.get_mut(1)
                .ok_or_else(|| CodecError::format("invalid v17 replacement"))?
        } else {
            &mut row
        };
        crate::repository::migration::upgrade_row(slot, item)?;
        return Ok(serde_json::from_value(row)?);
    }
    Ok(serde_json::from_slice(bytes)?)
}
macro_rules! targets {
 ($($variant:ident: $collection:ty => $row:ty),* $(,)?) => {
  enum Target<'a> { $($variant(&'a mut $collection)),* }
  pub(super) enum Rows { $($variant($collection)),* }
  impl Target<'_> {
   fn take(self)->Rows {match self {$(Self::$variant(v)=>Rows::$variant(std::mem::take(v))),*}}
   fn empty(&self)->bool {match self {$(Self::$variant(v)=>v.is_empty()),*}}
   fn read(self,lines:&mut dyn LineSource,section: Section,version:Option<u32>,patch:bool)->Result<(),CodecError>{match self {$(Self::$variant(v)=>{for row in 0..section.rows {v.push(section.read::<$row>(row,lines.document()?, version, patch)?);}Ok(())}),*}}
  }
  impl Rows {
   fn len(&self)->usize {match self {$(Self::$variant(v)=>v.len()),*}}
   pub fn write(&self,out:&mut impl std::io::Write,section:&Section)->Result<(),CodecError>{match self {$(Self::$variant(v)=>{for (i,row) in v.into_iter().enumerate() {section.write(out,i,row)?;}Ok(())}),*}}
  }
 }
}
targets! {
 Messages:Records<Message> =>Message, Indices:Vec<usize> =>usize,
 Controls:Records<ControlRecord> =>ControlRecord, Tools:Records<ToolRecord> =>ToolRecord,
 Nested:Records<NestedRecord> =>NestedRecord,
 Unknown:Records<UnknownRecord> =>UnknownRecord, Audit:Vec<UnknownAudit> =>UnknownAudit,
 Interrupted:Records<InterruptedModel> =>InterruptedModel, Events:Records<Event> =>Event,
 MessagePatch:Vec<(usize,Record<Message>)> =>(usize,Record<Message>),
 ControlPatch:Vec<(usize,Record<ControlRecord>)> =>(usize,Record<ControlRecord>),
 ToolPatch:Vec<(usize,Record<ToolRecord>)> =>(usize,Record<ToolRecord>),
 NestedPatch:Vec<(usize,Record<NestedRecord>)> =>(usize,Record<NestedRecord>),
 UnknownPatch:Vec<(usize,Record<UnknownRecord>)> =>(usize,Record<UnknownRecord>),
 InterruptedPatch:Vec<(usize,Record<InterruptedModel>)> =>(usize,Record<InterruptedModel>),
 EventPatch:Vec<(usize,Record<Event>)> =>(usize,Record<Event>),
}
type Targets<'a> = Vec<(Slot, Target<'a>)>;
fn view(v: &mut ContextView) -> &mut Records<Message> {
    let ContextView {
        cut: _,
        summary,
        kind: _,
        stamp: _,
    } = v;
    summary
}
fn request(v: &mut ContextRequest) -> &mut Records<Message> {
    let ContextRequest {
        operation: _,
        length: _,
        frontier: _,
        overflow: _,
        finishing: _,
        start: _,
        summary,
    } = v;
    summary
}
fn context<'a>(v: &'a mut ContextState, out: &mut Targets<'a>) {
    let ContextState {
        pinned,
        frontier: _,
        view: v,
        durable,
        active,
        prepared: _,
        preparations_started: _,
        overflow_retries: _,
        overflow_used: _,
        needs_overflow: _,
        model_request,
    } = v;
    out.push((Slot::ContextPinned, Target::Messages(pinned)));
    out.push((Slot::ContextView, Target::Messages(view(v))));
    out.push((Slot::ContextDurable, Target::Messages(view(durable))));
    out.push((Slot::ContextModelRequest, Target::Messages(model_request)));
    if let Some(v) = active {
        out.push((Slot::ContextActive, Target::Messages(request(v))))
    }
}
/// `nested_section` says whether the image has the section of the nested
/// records. A writer makes it only for a nonempty list. A reader takes the
/// answer from the section list of the file.
fn checkpoint(cp: &mut Checkpoint, nested_section: bool) -> Targets<'_> {
    let Checkpoint {
        version: _,
        lane: _,
        scope: _,
        run: _,
        owner_generation: _,
        owner_active: _,
        next_operation: _,
        next_control: _,
        next_event: _,
        policy_revision: _,
        epoch: _,
        phase: _,
        limits: _,
        execution_policy: _,
        rounds: _,
        dispatched: _,
        retry_context: _,
        paused: _,
        cancel_requested: _,
        budget_blocked: _,
        budget_reason: _,
        model_budget: _,
        messages,
        input_turns,
        context: c,
        controls,
        tools,
        nested,
        unknown_archive,
        erased_unknown,
        interrupted,
        pending_interruption: _,
        events,
        host: _,
    } = cp;
    let mut out = vec![
        (Slot::Messages, Target::Messages(messages)),
        (Slot::InputTurns, Target::Indices(input_turns)),
        (Slot::Controls, Target::Controls(controls)),
        (Slot::Tools, Target::Tools(tools)),
    ];
    if nested_section {
        out.push((Slot::Nested, Target::Nested(nested)));
    }
    out.extend([
        (Slot::UnknownArchive, Target::Unknown(unknown_archive)),
        (Slot::ErasedUnknown, Target::Audit(erased_unknown)),
        (Slot::Interrupted, Target::Interrupted(interrupted)),
        (Slot::Events, Target::Events(events)),
    ]);
    if let Some(c) = c {
        context(c, &mut out)
    }
    out
}
fn image(v: &mut Envelope, nested_section: bool) -> Targets<'_> {
    match &mut v.body {
        Body::Live(v) => checkpoint(&mut v.checkpoint, nested_section),
        Body::Deleted(v) => {
            let crate::repository::envelope::Audit {
                unknown,
                unavailable: _,
            } = v;
            vec![(Slot::DeletedUnknown, Target::Audit(unknown))]
        }
    }
}
fn replacements<T>(v: &mut RecordPatch<T>) -> &mut Vec<(usize, Record<T>)> {
    let RecordPatch {
        length: _,
        replacements,
    } = v;
    replacements
}
fn changed<T>(v: &mut Changed<T>) -> &mut T {
    let Changed { value } = v;
    value
}
fn view_patch(v: &mut ViewPatch) -> Option<&mut Vec<(usize, Record<Message>)>> {
    let ViewPatch {
        cut: _,
        kind: _,
        stamp: _,
        summary,
    } = v;
    summary.as_mut().map(replacements)
}
fn context_patch<'a>(v: &'a mut ContextPatch, out: &mut Targets<'a>) {
    match v {
        ContextPatch::Replace(v) => {
            if let Some(v) = v {
                context(v, out)
            }
        }
        ContextPatch::Update {
            pinned,
            frontier: _,
            view: v,
            durable,
            active,
            prepared: _,
            preparations_started: _,
            overflow_retries: _,
            overflow_used: _,
            needs_overflow: _,
            model_request,
        } => {
            if let Some(p) = pinned {
                out.push((Slot::ContextPinned, Target::MessagePatch(replacements(p))))
            }
            if let Some(p) = view_patch(v) {
                out.push((Slot::ContextView, Target::MessagePatch(p)))
            }
            if let Some(p) = view_patch(durable) {
                out.push((Slot::ContextDurable, Target::MessagePatch(p)))
            }
            if let Some(p) = model_request {
                out.push((
                    Slot::ContextModelRequest,
                    Target::MessagePatch(replacements(p)),
                ))
            }
            if let Some(p) = active {
                if let Some(p) = changed(p) {
                    out.push((Slot::ContextActive, Target::Messages(request(p))))
                }
            }
        }
    }
}
fn delta(v: &mut CheckpointDelta) -> Targets<'_> {
    let CheckpointDelta {
        schema: _,
        version: _,
        lane: _,
        scope: _,
        run: _,
        owner_generation: _,
        owner_active: _,
        next_operation: _,
        next_control: _,
        next_event: _,
        policy_revision: _,
        epoch: _,
        phase: _,
        limits: _,
        execution_policy: _,
        rounds: _,
        dispatched: _,
        retry_context: _,
        paused: _,
        cancel_requested: _,
        budget_blocked: _,
        budget_reason: _,
        model_budget: _,
        input_turns,
        erased_unknown,
        pending_interruption: _,
        messages,
        controls,
        tools,
        nested,
        unknown_archive,
        interrupted,
        events,
        context: c,
        host: _,
    } = v;
    let mut out = Vec::new();
    if let Some(p) = messages {
        out.push((Slot::Messages, Target::MessagePatch(replacements(p))))
    }
    if let Some(p) = input_turns {
        out.push((Slot::InputTurns, Target::Indices(changed(p))))
    }
    if let Some(p) = controls {
        out.push((Slot::Controls, Target::ControlPatch(replacements(p))))
    }
    if let Some(p) = tools {
        out.push((Slot::Tools, Target::ToolPatch(replacements(p))))
    }
    if let Some(p) = nested {
        out.push((Slot::Nested, Target::NestedPatch(replacements(p))))
    }
    if let Some(p) = unknown_archive {
        out.push((Slot::UnknownArchive, Target::UnknownPatch(replacements(p))))
    }
    if let Some(p) = erased_unknown {
        out.push((Slot::ErasedUnknown, Target::Audit(changed(p))))
    }
    if let Some(p) = interrupted {
        out.push((Slot::Interrupted, Target::InterruptedPatch(replacements(p))))
    }
    if let Some(p) = events {
        out.push((Slot::Events, Target::EventPatch(replacements(p))))
    }
    if let Some(c) = c {
        context_patch(c, &mut out)
    }
    out
}
fn split(targets: Targets<'_>, mut links: inputs::Links) -> (Vec<Section>, Vec<Rows>) {
    let mut sections = Vec::new();
    let mut rows = Vec::new();
    for (slot, target) in targets {
        let data = target.take();
        sections.push(Section {
            slot,
            rows: data.len(),
            inputs: if slot == Slot::Controls {
                std::mem::take(&mut links)
            } else {
                Vec::new()
            },
        });
        rows.push(data)
    }
    (sections, rows)
}
fn join(
    targets: Targets<'_>,
    sections: Vec<Section>,
    lines: &mut dyn LineSource,
    version: Option<u32>,
    patch: bool,
) -> Result<(), CodecError> {
    if targets.len() != sections.len()
        || targets
            .iter()
            .zip(&sections)
            .any(|((slot, target), section)| *slot != section.slot || !target.empty())
    {
        return Err(CodecError::Format(
            "invalid session record sections or nonempty skeleton".into(),
        ));
    }
    for ((_, target), section) in targets.into_iter().zip(sections) {
        match target {
            Target::Messages(messages) => {
                for row in 0..section.rows {
                    let message = match lines.message_row()? {
                        MessageRow::Raw(raw) => section.read(row, raw, version, patch)?,
                        MessageRow::Owned(None, message) => message,
                        _ => return Err(CodecError::format("indexed message in full section")),
                    };
                    messages.push(message);
                }
            }
            Target::MessagePatch(messages) => {
                for row in 0..section.rows {
                    let row = match lines.message_row()? {
                        MessageRow::Raw(raw) => section.read(row, raw, version, patch)?,
                        MessageRow::Owned(Some(index), message) => (index, message.into()),
                        _ => return Err(CodecError::format("missing message patch index")),
                    };
                    messages.push(row);
                }
            }
            _ => target.read(lines, section, version, patch)?,
        }
    }
    Ok(())
}
pub(super) fn split_image(v: &mut Envelope) -> (Vec<Section>, Vec<Rows>) {
    let nested_section = match &v.body {
        Body::Live(live) => !live.checkpoint.nested.is_empty(),
        Body::Deleted(_) => false,
    };
    let links = match &mut v.body {
        Body::Live(live) if live.checkpoint.version == SCHEMA_VERSION => {
            let cp = &mut *live.checkpoint;
            inputs::compact(
                cp.input_turns
                    .iter()
                    .filter_map(|&i| cp.messages.records().get(i).map(|m| (i, m))),
                cp.controls.records_mut().iter_mut(),
            )
        }
        _ => Vec::new(),
    };
    split(image(v, nested_section), links)
}
pub(super) fn join_image(
    v: &mut Envelope,
    s: Vec<Section>,
    r: &mut dyn LineSource,
) -> Result<(), CodecError> {
    let version = match &v.body {
        Body::Live(live) => {
            crate::repository::migration::check_version(live.checkpoint.version)?;
            Some(live.checkpoint.version)
        }
        Body::Deleted(_) => None,
    };
    let nested_section = s.iter().any(|section| section.slot == Slot::Nested);
    let links = inputs::links(&s, version)?.to_vec();
    join(image(v, nested_section), s, r, version, false)?;
    if let Body::Live(live) = &mut v.body {
        let cp = &mut *live.checkpoint;
        if links
            .iter()
            .any(|&(_, i)| cp.input_turns.binary_search(&i).is_err())
        {
            return Err(CodecError::format("applied input lacks an input turn"));
        }
        inputs::restore(
            &links,
            cp.messages.records_mut(),
            cp.controls.records_mut(),
            |r| r,
            |r| r,
        )?;
        cp.share_applied_inputs();
    }
    Ok(())
}
pub(super) fn split_delta(v: &mut CheckpointDelta) -> (Vec<Section>, Vec<Rows>) {
    let links = match (&v.messages, &mut v.controls, &v.input_turns) {
        (Some(m), Some(c), Some(turns)) if v.version == SCHEMA_VERSION => inputs::compact(
            m.replacements
                .iter()
                .enumerate()
                .filter_map(|(row, (i, m))| turns.value.binary_search(i).ok().map(|_| (row, m))),
            c.replacements.iter_mut().map(|r| &mut r.1),
        ),
        _ => Vec::new(),
    };
    split(delta(v), links)
}
pub(super) fn join_delta(
    v: &mut CheckpointDelta,
    s: Vec<Section>,
    r: &mut dyn LineSource,
) -> Result<(), CodecError> {
    let version = v.version;
    crate::repository::migration::check_version(version)?;
    let links = inputs::links(&s, Some(version))?.to_vec();
    join(delta(v), s, r, Some(version), true)?;
    if !links.is_empty() {
        let (Some(m), Some(c), Some(turns)) = (&mut v.messages, &mut v.controls, &v.input_turns)
        else {
            return Err(CodecError::format("missing applied input patch"));
        };
        if links
            .iter()
            .any(|&(_, i)| turns.value.binary_search(&m.replacements[i].0).is_err())
        {
            return Err(CodecError::format("applied input lacks an input turn"));
        }
        inputs::restore(
            &links,
            &mut m.replacements,
            &mut c.replacements,
            |r| &mut r.1,
            |r| &mut r.1,
        )?;
    }
    Ok(())
}
