//! A transaction can replace tool bodies with indexes into a typed table.
//! A source is either inline or a field of a tool in the preceding checkpoint.
//! No provider ID, JSON path, file offset, or future frame identifies a source.
use super::*;
use crate::{
    checkpoint::{ToolRecord, ToolState},
    delta::{ContextPatch, RecordPatch},
    protocol::*,
    records::Record,
};

#[derive(Serialize, Deserialize)]
pub(super) enum Entry<A, V, I = usize> {
    Arguments(A),
    Json(V),
    Previous(I, Field),
}
#[derive(Clone, Copy, Serialize, Deserialize)]
pub(super) enum Field {
    Call,
    Done,
    Held,
}

#[derive(Clone, Copy)]
enum Payload<'a> {
    Arguments(&'a Arguments),
    Json(&'a Value),
}
impl<'a> Payload<'a> {
    fn arguments(args: &'a Arguments) -> Self {
        match args {
            Arguments::Complete(value) => Self::Json(value),
            _ => Self::Arguments(args),
        }
    }
    fn field(tool: &'a ToolRecord, field: Field) -> Option<Self> {
        match field {
            Field::Call => Some(Self::arguments(&tool.call.arguments)),
            Field::Done => match &tool.state {
                ToolState::Done(
                    ToolOutcome::Completed { value, .. }
                    | ToolOutcome::Backgrounded { value, .. }
                    | ToolOutcome::NotRun { value, .. },
                ) => Some(Self::Json(value)),
                _ => None,
            },
            Field::Held => match &tool.held {
                Some(
                    ToolOutcome::Completed { value, .. }
                    | ToolOutcome::Backgrounded { value, .. }
                    | ToolOutcome::NotRun { value, .. },
                ) => Some(Self::Json(value)),
                _ => None,
            },
        }
    }
    fn same(self, other: Self) -> bool {
        match (self, other) {
            (Self::Arguments(a), Self::Arguments(b)) => a == b,
            (Self::Json(a), Self::Json(b)) => exact(a, b),
            _ => false,
        }
    }
}

// JSON equality alone equates the two signs of floating-point zero.
fn exact(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Array(a), Value::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b).all(|(x, y)| exact(x, y))
        }
        (Value::Object(a), Value::Object(b)) => {
            a.len() == b.len()
                && a.iter()
                    .zip(b)
                    .all(|((k, x), (l, y))| k == l && exact(x, y))
        }
        (Value::Number(a), Value::Number(b)) if a.is_f64() => {
            a == b && a.as_f64().map(f64::to_bits) == b.as_f64().map(f64::to_bits)
        }
        _ => a == b,
    }
}

fn has_body(message: &Message) -> bool {
    matches!(message.role, Role::Assistant | Role::Tool)
        && message
            .content
            .iter()
            .any(|part| matches!(part, Content::ToolCall(_) | Content::ToolResult { .. }))
}

// Only sections with tool bodies need replacement rows. All other sections
// stay in the source, including host patches and applied input links.
pub(super) struct MappedRows {
    pub tools: Option<RecordPatch<ToolRecord>>,
    pub events: Option<RecordPatch<Event>>,
    pub messages: Option<RecordPatch<Message>>,
    pub model_request: Option<RecordPatch<Message>>,
}

impl MappedRows {
    pub fn apply(self, target: &mut CheckpointDelta) {
        if self.tools.is_some() {
            target.tools = self.tools;
        }
        if self.events.is_some() {
            target.events = self.events;
        }
        if self.messages.is_some() {
            target.messages = self.messages;
        }
        if let (Some(rows), Some(ContextPatch::Update { model_request, .. })) =
            (self.model_request, &mut target.context)
        {
            *model_request = Some(rows);
        }
    }
}

fn map_patch<'a, T>(
    source: &'a Option<RecordPatch<T>>,
    mut map: impl FnMut(&'a T) -> Result<Option<T>, CodecError>,
) -> Result<Option<RecordPatch<T>>, CodecError> {
    let Some(source) = source else {
        return Ok(None);
    };
    // Allocate on the first change. Share unchanged records in mixed patches.
    let mut replacements = Vec::new();
    for (row, (index, old)) in source.replacements.iter().enumerate() {
        if let Some(new) = map(old)? {
            if replacements.is_empty() {
                replacements.reserve_exact(source.replacements.len());
                replacements.extend_from_slice(&source.replacements[..row]);
            }
            replacements.push((*index, new.into()));
        } else if !replacements.is_empty() {
            replacements.push((*index, old.clone()));
        }
    }
    Ok((!replacements.is_empty()).then_some(RecordPatch {
        length: source.length,
        replacements,
    }))
}

pub(super) struct Encoder<'a> {
    previous: &'a Checkpoint,
    seen: Vec<Payload<'a>>,
    pub entries: Vec<Entry<&'a Arguments, &'a Value>>,
}
impl<'a> Encoder<'a> {
    pub fn new(previous: &'a Checkpoint) -> Self {
        Self {
            previous,
            seen: vec![],
            entries: vec![],
        }
    }
    fn index(&mut self, body: Payload<'a>) -> Value {
        if let Some(i) = self.seen.iter().position(|seen| seen.same(body)) {
            return i.into();
        }
        let index = self.seen.len();
        let mut entry = match body {
            Payload::Arguments(args) => Entry::Arguments(args),
            Payload::Json(value) => Entry::Json(value),
        };
        // Completed older rounds cannot supply a body for a new call.
        'search: for (i, tool) in self.previous.tools.iter().enumerate().rev() {
            if tool.round != self.previous.rounds {
                break;
            }
            for field in [Field::Call, Field::Done, Field::Held] {
                if Payload::field(tool, field).is_some_and(|old| old.same(body)) {
                    entry = Entry::Previous(i, field);
                    break 'search;
                }
            }
        }
        self.seen.push(body);
        self.entries.push(entry);
        index.into()
    }
}

fn invalid() -> CodecError {
    CodecError::format("invalid tool body reference")
}

pub(super) struct Decoder {
    entries: Vec<Entry<Arguments, Value, Record<ToolRecord>>>,
    used: Vec<bool>,
}
impl Decoder {
    pub fn read<'a>(
        lines: &mut dyn LineSource,
        count: usize,
        previous: impl Fn(usize) -> Option<&'a Record<ToolRecord>>,
    ) -> Result<Self, CodecError> {
        let mut entries = Vec::new();
        for _ in 0..count {
            let entry = match read::<Entry<Arguments, Value>>(lines)? {
                Entry::Previous(i, field) => {
                    let tool = previous(i).ok_or_else(invalid)?;
                    Payload::field(tool, field).ok_or_else(invalid)?;
                    Entry::Previous(tool.clone(), field)
                }
                Entry::Arguments(Arguments::Complete(_)) => return Err(invalid()),
                Entry::Arguments(args) => Entry::Arguments(args),
                Entry::Json(value) => Entry::Json(value),
            };
            entries.push(entry);
        }
        Ok(Self {
            used: vec![false; entries.len()],
            entries,
        })
    }
    pub fn check_used(&self) -> Result<(), CodecError> {
        if self.used.contains(&false) {
            return Err(invalid());
        }
        Ok(())
    }
    fn get(&mut self, index: &Value) -> Result<Payload<'_>, CodecError> {
        let i = index
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(invalid)?;
        let entry = self.entries.get(i).ok_or_else(invalid)?;
        self.used[i] = true;
        match entry {
            Entry::Json(value) => Ok(Payload::Json(value)),
            Entry::Arguments(args) => Ok(Payload::Arguments(args)),
            Entry::Previous(tool, field) => Payload::field(tool, *field).ok_or_else(invalid),
        }
    }
}

// Full typed projections can request a message after they skipped the source tool.
// The cache belongs to the stream. A torn or invalid record ends that stream.
#[derive(Default)]
pub(in crate::repository::file_codec) struct RoundCache {
    round: u64,
    tools: std::collections::BTreeMap<usize, Record<ToolRecord>>,
}
impl RoundCache {
    // A crash before a model result rolls back one round. Keep its predecessor.
    fn in_window(round: u64, tool: u64) -> bool {
        tool == round || tool.checked_add(1) == Some(round)
    }
    fn update(&mut self, round: Option<u64>, length: Option<usize>) {
        if let Some(round) = round {
            self.round = round;
        }
        if round.is_some() || length.is_some() {
            self.tools.retain(|i, t| {
                length.is_none_or(|n| *i < n) && Self::in_window(self.round, t.round)
            });
        }
    }
}
pub(super) type Cache = Option<RoundCache>;
pub(super) struct Projected<'a> {
    cache: &'a mut Cache,
    table: Option<Decoder>,
    snapshot: bool,
    current: bool,
}
impl<'a> Projected<'a> {
    pub fn snapshot(cache: &'a mut Cache, version: Option<u32>, rounds: Option<u64>) -> Self {
        if let Some(cache) = cache {
            cache.update(rounds, None);
        }
        Self {
            cache,
            table: None,
            snapshot: true,
            current: version == Some(SCHEMA_VERSION),
        }
    }
    pub fn delta<R: Read>(
        cache: &'a mut Cache,
        lines: &mut PayloadLines<R>,
        count: Option<usize>,
        version: u32,
        length: Option<usize>,
        round: Option<u64>,
    ) -> Result<Self, CodecError> {
        let mut table = None;
        if let Some(count) = count {
            if let Some(cache) = cache {
                table = Some(Decoder::read(lines, count, |i| {
                    cache.tools.get(&i).filter(|t| t.round == cache.round)
                })?);
            } else {
                for _ in 0..count {
                    lines.skip_document()?;
                }
            }
        }
        if let Some(cache) = cache {
            cache.update(round, length);
        }
        Ok(Self {
            cache,
            table,
            snapshot: false,
            current: version == SCHEMA_VERSION,
        })
    }
    pub fn has_table(&self) -> bool {
        self.table.is_some()
    }
    pub fn needs(&self, slot: Slot) -> bool {
        self.current && self.cache.is_some() && slot == Slot::Tools
    }
    pub fn row<'r>(
        &mut self,
        slot: Slot,
        i: usize,
        raw: &'r [u8],
        selected: bool,
    ) -> Result<Cow<'r, [u8]>, CodecError> {
        if self.needs(slot) {
            let (index, mut tool) = if self.snapshot {
                (i, serde_json::from_slice(raw)?)
            } else {
                serde_json::from_slice(raw)?
            };
            let row = if let Some(table) = &mut self.table {
                tool = table.tool(&tool)?;
                if selected {
                    Cow::Owned(serde_json::to_vec(&(index, &tool))?)
                } else {
                    Cow::Borrowed(raw)
                }
            } else {
                Cow::Borrowed(raw)
            };
            if let Some(cache) = self.cache {
                if RoundCache::in_window(cache.round, tool.round) {
                    cache.tools.insert(index, tool.into());
                } else {
                    cache.tools.remove(&index);
                }
            }
            return Ok(row);
        }
        if let Some(table) = &mut self.table {
            match slot {
                Slot::Messages | Slot::ContextModelRequest if raw.starts_with(b"[") => {
                    let (index, message): (usize, Message) = serde_json::from_slice(raw)?;
                    if !has_body(&message) {
                        return Ok(Cow::Borrowed(raw));
                    }
                    return Ok(Cow::Owned(serde_json::to_vec(&(
                        index,
                        table.message(&message)?,
                    ))?));
                }
                Slot::Events => {
                    let (index, event): (usize, Event) = serde_json::from_slice(raw)?;
                    return Ok(Cow::Owned(serde_json::to_vec(&(
                        index,
                        table.event(&event)?,
                    ))?));
                }
                _ => {}
            }
        }
        Ok(Cow::Borrowed(raw))
    }
}

// The same traversal writes and expands indexes. Never clone a body to remove it.
pub(super) trait Map<'a> {
    fn map_rows(&mut self, source: &'a CheckpointDelta) -> Result<MappedRows, CodecError> {
        // This order determines the indexes in the wire table.
        let tools = map_patch(&source.tools, |t| self.tool(t).map(Some))?;
        let events = map_patch(&source.events, |e| {
            matches!(e.kind, EventKind::RecoveryRequired { .. })
                .then(|| self.event(e))
                .transpose()
        })?;
        let mut message = |m: &'a Message| has_body(m).then(|| self.message(m)).transpose();
        let messages = map_patch(&source.messages, &mut message)?;
        let model_request = match &source.context {
            Some(ContextPatch::Update { model_request, .. }) => map_patch(model_request, message)?,
            _ => None,
        };
        Ok(MappedRows {
            tools,
            events,
            messages,
            model_request,
        })
    }
    fn arguments(&mut self, args: &'a Arguments) -> Result<Arguments, CodecError>;
    fn result(&mut self, value: &'a Value) -> Result<Value, CodecError>;
    fn call(&mut self, call: &'a Call) -> Result<Call, CodecError> {
        let Call {
            id,
            name,
            arguments,
            metadata,
        } = call;
        Ok(Call {
            id: id.clone(),
            name: name.clone(),
            arguments: self.arguments(arguments)?,
            metadata: metadata.clone(),
        })
    }
    fn grant(&mut self, grant: &'a Grant) -> Result<Grant, CodecError> {
        let Grant {
            authorization,
            run,
            round,
            epoch,
            scope,
            policy_revision,
            call,
            effect,
            parallel,
            host,
        } = grant;
        Ok(Grant {
            authorization: authorization.clone(),
            run: *run,
            round: *round,
            epoch: *epoch,
            scope: scope.clone(),
            policy_revision: policy_revision.clone(),
            call: self.call(call)?,
            effect: effect.clone(),
            parallel: *parallel,
            host: host.clone(),
        })
    }
    fn dispatch(&mut self, dispatch: &'a Dispatch) -> Result<Dispatch, CodecError> {
        Ok(Dispatch {
            operation: dispatch.operation.clone(),
            grant: self.grant(&dispatch.grant)?,
        })
    }
    fn outcome(&mut self, outcome: &'a ToolOutcome) -> Result<ToolOutcome, CodecError> {
        Ok(match outcome {
            ToolOutcome::Completed {
                value,
                error,
                terminate,
            } => ToolOutcome::Completed {
                value: self.result(value)?,
                error: *error,
                terminate: *terminate,
            },
            ToolOutcome::Backgrounded { job, value } => ToolOutcome::Backgrounded {
                job: job.clone(),
                value: self.result(value)?,
            },
            ToolOutcome::NotRun { value, code } => ToolOutcome::NotRun {
                value: self.result(value)?,
                code: *code,
            },
            ToolOutcome::Uncertain { .. } => outcome.clone(),
        })
    }
    fn tool(&mut self, tool: &'a ToolRecord) -> Result<ToolRecord, CodecError> {
        let ToolRecord {
            round,
            epoch,
            call,
            state,
            authorization,
            execution,
            paired,
            held,
        } = tool;
        let call = self.call(call)?;
        let state = match state {
            ToolState::Prepared(grant) => ToolState::Prepared(self.grant(grant)?),
            ToolState::Running(dispatch) => ToolState::Running(self.dispatch(dispatch)?),
            ToolState::Uncertain { dispatch, reason } => ToolState::Uncertain {
                dispatch: self.dispatch(dispatch)?,
                reason: reason.clone(),
            },
            ToolState::Done(outcome) => ToolState::Done(self.outcome(outcome)?),
            ToolState::Pending
            | ToolState::WaitingApproval
            | ToolState::Authorizing
            | ToolState::Suppressed(_) => state.clone(),
        };
        Ok(ToolRecord {
            round: *round,
            epoch: *epoch,
            call,
            state,
            authorization: authorization.clone(),
            execution: execution.clone(),
            paired: *paired,
            held: held.as_ref().map(|o| self.outcome(o)).transpose()?,
        })
    }
    fn message(&mut self, message: &'a Message) -> Result<Message, CodecError> {
        let Message {
            id,
            role,
            content,
            metadata,
        } = message;
        let content = content
            .iter()
            .map(|part| {
                Ok(match part {
                    Content::ToolCall(call) => Content::ToolCall(self.call(call)?),
                    Content::ToolResult { call, value, error } => Content::ToolResult {
                        call: call.clone(),
                        value: self.result(value)?,
                        error: *error,
                    },
                    _ => part.clone(),
                })
            })
            .collect::<Result<_, CodecError>>()?;
        Ok(Message {
            id: id.clone(),
            role: *role,
            content,
            metadata: metadata.clone(),
        })
    }
    fn event(&mut self, event: &'a Event) -> Result<Event, CodecError> {
        let EventKind::RecoveryRequired {
            call,
            dispatch,
            reason,
            parent,
        } = &event.kind
        else {
            return Ok(event.clone());
        };
        Ok(Event {
            kind: EventKind::RecoveryRequired {
                call: call.clone(),
                dispatch: Box::new(self.dispatch(dispatch)?),
                reason: reason.clone(),
                parent: parent.clone(),
            },
            ..*event
        })
    }
}
impl<'a> Map<'a> for Encoder<'a> {
    fn arguments(&mut self, args: &'a Arguments) -> Result<Arguments, CodecError> {
        Ok(Arguments::Complete(self.index(Payload::arguments(args))))
    }
    fn result(&mut self, value: &'a Value) -> Result<Value, CodecError> {
        Ok(self.index(Payload::Json(value)))
    }
}
impl<'a> Map<'a> for Decoder {
    fn arguments(&mut self, args: &'a Arguments) -> Result<Arguments, CodecError> {
        let Arguments::Complete(index) = args else {
            return Err(invalid());
        };
        match self.get(index)? {
            Payload::Json(value) => Ok(Arguments::Complete(value.clone())),
            Payload::Arguments(args) => Ok(args.clone()),
        }
    }
    fn result(&mut self, index: &'a Value) -> Result<Value, CodecError> {
        match self.get(index)? {
            Payload::Json(value) => Ok(value.clone()),
            _ => Err(invalid()),
        }
    }
}
