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
use serde::{ser::SerializeMap, Serializer};
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum Slot {
    Messages,
    InputTurns,
    Controls,
    Tools,
    /// The records of nested tool calls. A snapshot has this section only if
    /// it holds such a record. A reader before checkpoint version 19 does not
    /// know the section.
    Nested,
    /// Durable background job records. A snapshot has this section only if it
    /// holds a job record.
    Jobs,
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
        enum Rows<'a> { $($variant(&'a $collection)),* }

        impl Target<'_> {
            fn empty(&self) -> bool {
                match self { $(Self::$variant(v) => v.is_empty()),* }
            }
            fn read(self, lines: &mut dyn LineSource, section: &Section,
                    version: Option<u32>, patch: bool) -> Result<(), CodecError> {
                match self { $(Self::$variant(v) => {
                    for row in 0..section.rows {
                        v.push(section.read::<$row>(row, lines.document()?, version, patch)?);
                    }
                }),* }
                Ok(())
            }
        }
        impl Rows<'_> {
            fn len(&self) -> usize {
                match self { $(Self::$variant(v) => v.len()),* }
            }
            fn write_plain(&self, out: &mut impl Write) -> Result<(), CodecError> {
                match self { $(Self::$variant(rows) => {
                    for row in rows.iter() { write(out, row)?; }
                }),* }
                Ok(())
            }
        }
    }
}
targets! {
 Messages:Records<Message> =>Message, Indices:Vec<usize> =>usize,
 Controls:Records<ControlRecord> =>ControlRecord, Tools:Records<ToolRecord> =>ToolRecord,
 Nested:Records<NestedRecord> =>NestedRecord,
 Jobs:Records<JobRecord> =>JobRecord,
 Unknown:Records<UnknownRecord> =>UnknownRecord, Audit:Vec<UnknownAudit> =>UnknownAudit,
 Interrupted:Records<InterruptedModel> =>InterruptedModel, Events:Records<Event> =>Event,
 MessagePatch:Vec<(usize,Record<Message>)> =>(usize,Record<Message>),
 ControlPatch:Vec<(usize,Record<ControlRecord>)> =>(usize,Record<ControlRecord>),
 ToolPatch:Vec<(usize,Record<ToolRecord>)> =>(usize,Record<ToolRecord>),
 NestedPatch:Vec<(usize,Record<NestedRecord>)> =>(usize,Record<NestedRecord>),
 JobsPatch:Vec<(usize,Record<JobRecord>)> =>(usize,Record<JobRecord>),
 UnknownPatch:Vec<(usize,Record<UnknownRecord>)> =>(usize,Record<UnknownRecord>),
 InterruptedPatch:Vec<(usize,Record<InterruptedModel>)> =>(usize,Record<InterruptedModel>),
 EventPatch:Vec<(usize,Record<Event>)> =>(usize,Record<Event>),
}
impl Rows<'_> {
    fn write(&self, out: &mut impl Write, section: &Section) -> Result<(), CodecError> {
        if section.inputs.is_empty() {
            return self.write_plain(out);
        }
        match self {
            Self::Controls(rows) => {
                for (row, control) in rows.iter().enumerate() {
                    if section.linked(row) {
                        write(
                            out,
                            &inputs::Linked {
                                input: inputs::receipt(control),
                            },
                        )?;
                    } else {
                        write(out, control)?;
                    }
                }
            }
            Self::ControlPatch(rows) => {
                for (row, (index, control)) in rows.iter().enumerate() {
                    if section.linked(row) {
                        write(
                            out,
                            &inputs::Linked {
                                input: (index, inputs::receipt(control)),
                            },
                        )?;
                    } else {
                        write(out, &(index, control))?;
                    }
                }
            }
            _ => {
                return Err(CodecError::format(
                    "input links outside the control section",
                ))
            }
        }
        Ok(())
    }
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
/// The reader takes the presence of optional sections from the file.
fn checkpoint(cp: &mut Checkpoint, nested_section: bool, jobs_section: bool) -> Targets<'_> {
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
        jobs,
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
    if jobs_section {
        out.push((Slot::Jobs, Target::Jobs(jobs)));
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
fn image(v: &mut Envelope, nested_section: bool, jobs_section: bool) -> Targets<'_> {
    match &mut v.body {
        Body::Live(v) => checkpoint(&mut v.checkpoint, nested_section, jobs_section),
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
        jobs,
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
    if let Some(p) = jobs {
        out.push((Slot::Jobs, Target::JobsPatch(replacements(p))))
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
fn join(
    targets: Targets<'_>,
    sections: &[Section],
    lines: &mut dyn LineSource,
    version: Option<u32>,
    patch: bool,
) -> Result<(), CodecError> {
    if targets.len() != sections.len()
        || targets
            .iter()
            .zip(sections)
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
// Version 19 writes empty lists in place of section rows. A full checkpoint
// has a null host and no nested field. A delta omits the host entirely.
pub(super) struct Skeleton<'a, T>(pub &'a T);
const EMPTY: [(); 0] = [];

// Keep these patterns exhaustive. A new field needs an explicit placement
// in the head, a section or the host payload.
impl Serialize for Skeleton<'_, Checkpoint> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let Checkpoint {
            version,
            lane,
            scope,
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget,
            messages: _,
            input_turns: _,
            context,
            controls: _,
            tools: _,
            nested: _,
            jobs: _,
            unknown_archive: _,
            erased_unknown: _,
            interrupted: _,
            pending_interruption,
            events: _,
            host: _,
        } = self.0;
        let mut map = serializer.serialize_map(None)?;
        macro_rules! fields {
            ($($name:ident),*) => { $(map.serialize_entry(stringify!($name), $name)?;)* };
        }
        fields!(
            version,
            lane,
            scope,
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget
        );
        map.serialize_entry("messages", &EMPTY)?;
        map.serialize_entry("input_turns", &EMPTY)?;
        map.serialize_entry("context", &context.as_ref().map(Skeleton))?;
        for name in [
            "controls",
            "tools",
            "unknown_archive",
            "erased_unknown",
            "interrupted",
        ] {
            map.serialize_entry(name, &EMPTY)?;
        }
        fields!(pending_interruption);
        map.serialize_entry("events", &EMPTY)?;
        map.serialize_entry("host", &())?;
        map.end()
    }
}

impl Serialize for Skeleton<'_, CheckpointDelta> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let CheckpointDelta {
            schema,
            version,
            lane,
            scope,
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget,
            input_turns,
            erased_unknown,
            pending_interruption,
            messages,
            controls,
            tools,
            nested,
            jobs,
            unknown_archive,
            interrupted,
            events,
            context,
            host: _,
        } = self.0;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("schema", schema)?;
        map.serialize_entry("version", version)?;
        map.serialize_entry("lane", lane)?;
        map.serialize_entry("scope", scope)?;
        macro_rules! changed {
            ($($name:ident),*) => { $(if let Some(value) = $name {
                map.serialize_entry(stringify!($name), value)?;
            })* };
        }
        changed!(
            run,
            owner_generation,
            owner_active,
            next_operation,
            next_control,
            next_event,
            policy_revision,
            epoch,
            phase,
            limits,
            execution_policy,
            rounds,
            dispatched,
            retry_context,
            paused,
            cancel_requested,
            budget_blocked,
            budget_reason,
            model_budget
        );
        if input_turns.is_some() {
            map.serialize_entry("input_turns", &Changed { value: EMPTY })?;
        }
        if erased_unknown.is_some() {
            map.serialize_entry("erased_unknown", &Changed { value: EMPTY })?;
        }
        changed!(pending_interruption);
        macro_rules! patches {
            ($($name:ident),*) => { $(if let Some(patch) = $name {
                map.serialize_entry(stringify!($name), &PatchHead::from(patch))?;
            })* };
        }
        patches!(
            messages,
            controls,
            tools,
            nested,
            jobs,
            unknown_archive,
            interrupted,
            events
        );
        if let Some(context) = context {
            map.serialize_entry("context", &ContextChange::from(context))?;
        }
        map.end()
    }
}

#[derive(Serialize)]
struct PatchHead {
    length: usize,
    replacements: [(); 0],
}
impl<T> From<&RecordPatch<T>> for PatchHead {
    fn from(patch: &RecordPatch<T>) -> Self {
        Self {
            length: patch.length,
            replacements: [],
        }
    }
}

#[derive(Serialize)]
struct RequestRef<'a> {
    operation: &'a OperationId,
    length: usize,
    frontier: usize,
    overflow: bool,
    finishing: bool,
    start: usize,
    summary: [(); 0],
}
impl<'a> From<&'a ContextRequest> for RequestRef<'a> {
    fn from(v: &'a ContextRequest) -> Self {
        Self {
            operation: &v.operation,
            length: v.length,
            frontier: v.frontier,
            overflow: v.overflow,
            finishing: v.finishing,
            start: v.start,
            summary: [],
        }
    }
}

impl Serialize for Skeleton<'_, ContextState> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        #[derive(Serialize)]
        struct View<'a> {
            cut: usize,
            summary: [(); 0],
            kind: &'a crate::context::ViewKind,
            stamp: usize,
        }
        fn view(v: &ContextView) -> View<'_> {
            View {
                cut: v.cut,
                summary: [],
                kind: &v.kind,
                stamp: v.stamp,
            }
        }
        let ContextState {
            pinned: _,
            frontier,
            view: current,
            durable,
            active,
            prepared,
            preparations_started,
            overflow_retries,
            overflow_used,
            needs_overflow,
            model_request: _,
        } = self.0;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("pinned", &EMPTY)?;
        map.serialize_entry("frontier", frontier)?;
        map.serialize_entry("view", &view(current))?;
        map.serialize_entry("durable", &view(durable))?;
        map.serialize_entry("active", &active.as_ref().map(RequestRef::from))?;
        map.serialize_entry("prepared", prepared)?;
        map.serialize_entry("preparations_started", preparations_started)?;
        map.serialize_entry("overflow_retries", overflow_retries)?;
        map.serialize_entry("overflow_used", overflow_used)?;
        map.serialize_entry("needs_overflow", needs_overflow)?;
        map.serialize_entry("model_request", &EMPTY)?;
        map.end()
    }
}

#[derive(Serialize)]
struct ViewChange<'a> {
    cut: usize,
    kind: &'a crate::context::ViewKind,
    stamp: usize,
    summary: Option<PatchHead>,
}
impl<'a> From<&'a ViewPatch> for ViewChange<'a> {
    fn from(v: &'a ViewPatch) -> Self {
        Self {
            cut: v.cut,
            kind: &v.kind,
            stamp: v.stamp,
            summary: v.summary.as_ref().map(PatchHead::from),
        }
    }
}

#[derive(Serialize)]
enum ContextChange<'a> {
    Replace(Option<Skeleton<'a, ContextState>>),
    Update {
        pinned: Option<PatchHead>,
        frontier: usize,
        view: ViewChange<'a>,
        durable: ViewChange<'a>,
        active: Option<Changed<Option<RequestRef<'a>>>>,
        prepared: bool,
        preparations_started: u64,
        overflow_retries: u32,
        overflow_used: u32,
        needs_overflow: bool,
        model_request: Option<PatchHead>,
    },
}
impl<'a> From<&'a ContextPatch> for ContextChange<'a> {
    fn from(c: &'a ContextPatch) -> Self {
        match c {
            ContextPatch::Replace(state) => Self::Replace(state.as_ref().map(Skeleton)),
            ContextPatch::Update {
                pinned,
                frontier,
                view,
                durable,
                active,
                prepared,
                preparations_started,
                overflow_retries,
                overflow_used,
                needs_overflow,
                model_request,
            } => Self::Update {
                pinned: pinned.as_ref().map(PatchHead::from),
                frontier: *frontier,
                view: view.into(),
                durable: durable.into(),
                active: active.as_ref().map(|p| Changed {
                    value: p.value.as_ref().map(RequestRef::from),
                }),
                prepared: *prepared,
                preparations_started: *preparations_started,
                overflow_retries: *overflow_retries,
                overflow_used: *overflow_used,
                needs_overflow: *needs_overflow,
                model_request: model_request.as_ref().map(PatchHead::from),
            },
        }
    }
}

// Keep each description with its borrowed rows. Only descriptions belong
// in the head. Rows follow it in the same order.
#[derive(Default)]
pub(super) struct Sections<'a>(Vec<(Section, Rows<'a>)>);

impl Serialize for Sections<'_> {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(self.0.iter().map(|(section, _)| section))
    }
}

impl<'a> Sections<'a> {
    fn push(&mut self, slot: Slot, rows: Rows<'a>) {
        self.push_with_links(slot, rows, Vec::new());
    }

    fn push_with_links(&mut self, slot: Slot, rows: Rows<'a>, inputs: inputs::Links) {
        self.0.push((
            Section {
                slot,
                rows: rows.len(),
                inputs,
            },
            rows,
        ));
    }

    fn context(&mut self, c: &'a ContextState) {
        self.push(Slot::ContextPinned, Rows::Messages(&c.pinned));
        self.push(Slot::ContextView, Rows::Messages(&c.view.summary));
        self.push(Slot::ContextDurable, Rows::Messages(&c.durable.summary));
        self.push(Slot::ContextModelRequest, Rows::Messages(&c.model_request));
        if let Some(request) = &c.active {
            self.push(Slot::ContextActive, Rows::Messages(&request.summary));
        }
    }

    pub fn write(&self, out: &mut impl Write) -> Result<(), CodecError> {
        for (section, rows) in &self.0 {
            rows.write(out, section)?;
        }
        Ok(())
    }
}

pub(super) fn deleted(audit: &crate::repository::envelope::Audit) -> Sections<'_> {
    let mut sections = Sections::default();
    sections.push(Slot::DeletedUnknown, Rows::Audit(&audit.unknown));
    sections
}

pub(super) fn snapshot(cp: &Checkpoint) -> Sections<'_> {
    let links = if cp.version == SCHEMA_VERSION {
        inputs::compact(
            cp.input_turns
                .iter()
                .filter_map(|&i| cp.messages.records().get(i).map(|m| (i, m))),
            cp.controls.records().iter(),
        )
    } else {
        Vec::new()
    };
    let mut sections = Sections::default();
    sections.push(Slot::Messages, Rows::Messages(&cp.messages));
    sections.push(Slot::InputTurns, Rows::Indices(&cp.input_turns));
    sections.push_with_links(Slot::Controls, Rows::Controls(&cp.controls), links);
    sections.push(Slot::Tools, Rows::Tools(&cp.tools));
    if !cp.nested.is_empty() {
        sections.push(Slot::Nested, Rows::Nested(&cp.nested));
    }
    if !cp.jobs.is_empty() {
        sections.push(Slot::Jobs, Rows::Jobs(&cp.jobs));
    }
    sections.push(Slot::UnknownArchive, Rows::Unknown(&cp.unknown_archive));
    sections.push(Slot::ErasedUnknown, Rows::Audit(&cp.erased_unknown));
    sections.push(Slot::Interrupted, Rows::Interrupted(&cp.interrupted));
    sections.push(Slot::Events, Rows::Events(&cp.events));
    if let Some(c) = &cp.context {
        sections.context(c);
    }
    sections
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
    let jobs_section = s.iter().any(|section| section.slot == Slot::Jobs);
    let links = inputs::links(&s, version)?;
    join(
        image(v, nested_section, jobs_section),
        &s,
        r,
        version,
        false,
    )?;
    if let Body::Live(live) = &mut v.body {
        let cp = &mut *live.checkpoint;
        if links
            .iter()
            .any(|&(_, i)| cp.input_turns.binary_search(&i).is_err())
        {
            return Err(CodecError::format("applied input lacks an input turn"));
        }
        inputs::restore(
            links,
            cp.messages.records_mut(),
            cp.controls.records_mut(),
            |r| r,
            |r| r,
        )?;
        cp.share_applied_inputs();
    }
    Ok(())
}
pub(super) fn transaction<'a>(
    v: &'a CheckpointDelta,
    mapped: &'a bodies::MappedRows,
) -> Sections<'a> {
    let links = match (&v.messages, &v.controls, &v.input_turns) {
        (Some(m), Some(c), Some(turns)) if v.version == SCHEMA_VERSION => inputs::compact(
            m.replacements
                .iter()
                .enumerate()
                .filter_map(|(row, (i, m))| turns.value.binary_search(i).ok().map(|_| (row, m))),
            c.replacements.iter().map(|r| &r.1),
        ),
        _ => Vec::new(),
    };
    let mut sections = Sections::default();
    if let Some(p) = mapped.messages.as_ref().or(v.messages.as_ref()) {
        sections.push(Slot::Messages, Rows::MessagePatch(&p.replacements));
    }
    if let Some(p) = &v.input_turns {
        sections.push(Slot::InputTurns, Rows::Indices(&p.value));
    }
    if let Some(p) = &v.controls {
        sections.push_with_links(Slot::Controls, Rows::ControlPatch(&p.replacements), links);
    }
    if let Some(p) = mapped.tools.as_ref().or(v.tools.as_ref()) {
        sections.push(Slot::Tools, Rows::ToolPatch(&p.replacements));
    }
    if let Some(p) = &v.nested {
        sections.push(Slot::Nested, Rows::NestedPatch(&p.replacements));
    }
    if let Some(p) = &v.jobs {
        sections.push(Slot::Jobs, Rows::JobsPatch(&p.replacements));
    }
    if let Some(p) = &v.unknown_archive {
        sections.push(Slot::UnknownArchive, Rows::UnknownPatch(&p.replacements));
    }
    if let Some(p) = &v.erased_unknown {
        sections.push(Slot::ErasedUnknown, Rows::Audit(&p.value));
    }
    if let Some(p) = &v.interrupted {
        sections.push(Slot::Interrupted, Rows::InterruptedPatch(&p.replacements));
    }
    if let Some(p) = mapped.events.as_ref().or(v.events.as_ref()) {
        sections.push(Slot::Events, Rows::EventPatch(&p.replacements));
    }
    match &v.context {
        Some(ContextPatch::Replace(Some(c))) => sections.context(c),
        Some(ContextPatch::Update {
            pinned,
            view,
            durable,
            model_request,
            active,
            ..
        }) => {
            for (slot, patch) in [
                (Slot::ContextPinned, pinned.as_ref()),
                (Slot::ContextView, view.summary.as_ref()),
                (Slot::ContextDurable, durable.summary.as_ref()),
                (
                    Slot::ContextModelRequest,
                    mapped.model_request.as_ref().or(model_request.as_ref()),
                ),
            ] {
                if let Some(p) = patch {
                    sections.push(slot, Rows::MessagePatch(&p.replacements));
                }
            }
            if let Some(Changed {
                value: Some(request),
            }) = active
            {
                sections.push(Slot::ContextActive, Rows::Messages(&request.summary));
            }
        }
        _ => (),
    }
    sections
}
pub(super) fn join_delta(
    v: &mut CheckpointDelta,
    s: Vec<Section>,
    r: &mut dyn LineSource,
) -> Result<(), CodecError> {
    let version = v.version;
    crate::repository::migration::check_version(version)?;
    let links = inputs::links(&s, Some(version))?;
    join(delta(v), &s, r, Some(version), true)?;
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
            links,
            &mut m.replacements,
            &mut c.replacements,
            |r| &mut r.1,
            |r| &mut r.1,
        )?;
    }
    Ok(())
}
