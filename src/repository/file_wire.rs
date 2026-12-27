//! Schema 11 line payloads. Logical checkpoint/delta serde stays unchanged.
use super::lines::{LineSource, MessageRow, SliceLines};
use super::*;
use crate::{
    delta::HostPatch,
    host_value::{HostValue, NamespaceRecord, Namespaces, PinnedText},
};
use serde::{de::DeserializeOwned, de::IgnoredAny, Deserialize, Serialize};
use serde_json::Value;
use std::borrow::Cow;
#[path = "file_tool_bodies.rs"]
mod bodies;
#[path = "file_wire_inputs.rs"]
mod inputs;
#[path = "file_wire_sections.rs"]
mod sections;
use crate::checkpoint::Checkpoint;
use bodies::Map;
use sections::Section;
pub use sections::Slot;
pub(super) const CHUNK: usize = 32768;
fn write(out: &mut impl std::io::Write, value: &impl Serialize) -> Result<(), CodecError> {
    serde_json::to_writer(&mut *out, value)?;
    out.write_all(b"\n")?;
    Ok(())
}
// Both borrowed sessions and streaming readers use the same typed JSON decoders.
fn read<T: DeserializeOwned>(lines: &mut dyn LineSource) -> Result<T, CodecError> {
    Ok(serde_json::from_slice(lines.document()?)?)
}
fn required_option<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(
    d: D,
) -> Result<Option<T>, D::Error> {
    Option::deserialize(d)
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SnapshotHead<S = Envelope, L = Vec<Section>> {
    snapshot: S,
    sections: L,
    #[serde(deserialize_with = "required_option")]
    host: Option<HostShape>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TransactionHead<D = CheckpointDelta, L = Vec<Section>> {
    changed_secs: u64,
    checkpoint: D,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    tool_bodies: Option<usize>,
    sections: L,
    #[serde(deserialize_with = "required_option")]
    host: Option<HostChange>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum HostShape {
    Object(usize),
    Other,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum HostChange {
    Replace(HostShape),
    Namespaces(usize),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
enum ValueHead {
    Json,
    Text { bytes: usize, chunks: usize },
}
#[derive(Serialize)]
enum ValueWrite {
    Json,
    Text { bytes: usize, chunks: usize },
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespaceHead {
    key: String,
    value: ValueHead,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct NamespaceChange {
    key: String,
    #[serde(deserialize_with = "required_option")]
    value: Option<ValueHead>,
}
#[derive(Serialize)]
struct NamespaceWrite<'a> {
    key: &'a str,
    value: Option<ValueWrite>,
}
struct Chunks<'a>(&'a str);
impl<'a> Iterator for Chunks<'a> {
    type Item = &'a str;
    fn next(&mut self) -> Option<Self::Item> {
        if self.0.is_empty() {
            return None;
        }
        let mut end = self.0.len().min(CHUNK);
        while !self.0.is_char_boundary(end) {
            end -= 1
        }
        let (part, rest) = self.0.split_at(end);
        self.0 = rest;
        Some(part)
    }
}
fn value_head(value: &Value) -> ValueWrite {
    match value {
        Value::String(text) => ValueWrite::Text {
            bytes: text.len(),
            chunks: Chunks(text).count(),
        },
        _ => ValueWrite::Json,
    }
}
fn chunks(out: &mut impl std::io::Write, value: &Value) -> Result<(), CodecError> {
    match value {
        Value::String(text) => {
            for part in Chunks(text) {
                write(out, &part)?
            }
        }
        value => write(out, value)?,
    }
    Ok(())
}
fn host_shape(value: &HostValue) -> Result<HostShape, CodecError> {
    match value {
        HostValue::Object(v) => Ok(HostShape::Object(v.len())),
        HostValue::Other(v) if v.is_object() => {
            Err(CodecError::Format("Other cannot hold an object".into()))
        }
        HostValue::Other(_) => Ok(HostShape::Other),
    }
}
fn namespace_head(record: &NamespaceRecord) -> ValueWrite {
    match record {
        NamespaceRecord::Json(v) => value_head(v),
        NamespaceRecord::Pinned(v) => ValueWrite::Text {
            bytes: v.bytes(),
            chunks: v.chunks(),
        },
    }
}
fn namespace_chunks(out: &mut impl Write, record: &NamespaceRecord) -> Result<(), CodecError> {
    match record {
        NamespaceRecord::Json(v) => chunks(out, v),
        NamespaceRecord::Pinned(v) => v.copy_encoded(out).map_err(CodecError::from),
    }
}
fn write_host(out: &mut impl std::io::Write, host: &HostValue) -> Result<(), CodecError> {
    match host {
        HostValue::Object(values) => {
            for (key, value) in values.records() {
                write(
                    out,
                    &NamespaceWrite {
                        key,
                        value: Some(namespace_head(value)),
                    },
                )?;
                namespace_chunks(out, value)?
            }
        }
        HostValue::Other(value) => {
            write(out, &value_head(value))?;
            chunks(out, value)?
        }
    }
    Ok(())
}
fn write_patch(out: &mut Vec<u8>, patch: &HostPatch) -> Result<(), CodecError> {
    match patch {
        HostPatch::Replace(v) => write_host(out, v),
        HostPatch::Namespaces(values) => {
            for (key, value) in values {
                write(
                    out,
                    &NamespaceWrite {
                        key,
                        value: value.as_ref().map(namespace_head),
                    },
                )?;
                if let Some(value) = value {
                    namespace_chunks(out, value)?
                }
            }
            Ok(())
        }
    }
}
#[derive(Serialize)]
struct SnapshotRef<'a> {
    changed_secs: u64,
    schema: u32,
    profile: &'a Format,
    identity: &'a str,
    revision: u64,
    body: BodyRef<'a>,
}

#[derive(Serialize)]
#[serde(tag = "state", content = "data", rename_all = "snake_case")]
enum BodyRef<'a> {
    Live {
        checkpoint: sections::Skeleton<'a, Checkpoint>,
        display: &'a Value,
    },
    Deleted {
        unknown: [(); 0],
        unavailable: bool,
    },
}

pub(super) fn write_snapshot(
    out: &mut impl Write,
    image: &Envelope,
    profile: &dyn Profile,
) -> Result<(), CodecError> {
    let stored;
    let (body, sections, host) = match &image.body {
        Body::Live(live) => {
            stored = profile.stored_checkpoint(&live.checkpoint);
            let body = BodyRef::Live {
                checkpoint: sections::Skeleton(&*stored),
                display: &live.display,
            };
            (body, sections::snapshot(&stored), Some(&stored.host))
        }
        Body::Deleted(audit) => (
            BodyRef::Deleted {
                unknown: [],
                unavailable: audit.unavailable,
            },
            sections::deleted(audit),
            None,
        ),
    };
    let snapshot = SnapshotRef {
        changed_secs: image.changed_secs,
        schema: image.schema,
        profile: &image.profile,
        identity: &image.identity,
        revision: image.revision,
        body,
    };
    write(
        out,
        &SnapshotHead {
            snapshot,
            sections: &sections,
            host: host.map(host_shape).transpose()?,
        },
    )?;
    sections.write(out)?;
    if let Some(host) = host {
        write_host(out, host)?
    }
    Ok(())
}
pub(super) fn write_transaction(
    out: &mut Vec<u8>,
    changed_secs: u64,
    source: &CheckpointDelta,
    previous: &Checkpoint,
) -> Result<(), CodecError> {
    let mut table = bodies::Encoder::new(previous);
    let mapped = table.map_rows(source)?;
    let sections = sections::transaction(source, &mapped);
    let host = source
        .host
        .as_ref()
        .map(|p| match p {
            HostPatch::Replace(v) => host_shape(v).map(HostChange::Replace),
            HostPatch::Namespaces(v) => Ok(HostChange::Namespaces(v.len())),
        })
        .transpose()?;
    write(
        out,
        &TransactionHead {
            changed_secs,
            checkpoint: sections::Skeleton(source),
            tool_bodies: (!table.entries.is_empty()).then_some(table.entries.len()),
            sections: &sections,
            host,
        },
    )?;
    for entry in &table.entries {
        write(&mut SnapshotWriter(out), entry)?;
    }
    sections.write(out)?;
    if let Some(host) = &source.host {
        write_patch(out, host)?
    }
    Ok(())
}
#[derive(Deserialize)]
struct Chunk<'a>(#[serde(borrow)] Cow<'a, str>);
/// Check every wire chunk, even when the consumer does not retain its text.
fn text_chunks(
    lines: &mut dyn LineSource,
    bytes: usize,
    chunks: usize,
    mut visit: impl FnMut(&str, &[u8]) -> Result<(), CodecError>,
) -> Result<(), CodecError> {
    let mut remaining = bytes;
    for _ in 0..chunks {
        // A JSON string needs at most six escape bytes per UTF-8 byte, two quotes, and LF.
        let raw = lines.bounded_document(6 * CHUNK + 3)?;
        let part: Chunk<'_> = serde_json::from_slice(raw)?;
        if part.0.len() > CHUNK {
            return Err(CodecError::Format("oversized text chunk or length".into()));
        }
        remaining = remaining
            .checked_sub(part.0.len())
            .ok_or_else(|| CodecError::Format("oversized text chunk or length".into()))?;
        visit(&part.0, raw)?;
    }
    if remaining != 0 {
        return Err(CodecError::Format("text length mismatch".into()));
    }
    Ok(())
}
fn value(lines: &mut dyn LineSource, head: ValueHead) -> Result<Value, CodecError> {
    match head {
        ValueHead::Json => {
            let value: Value = read(lines)?;
            if value.is_string() {
                Err(CodecError::Format("Json cannot hold a root string".into()))
            } else {
                Ok(value)
            }
        }
        ValueHead::Text { bytes, chunks } => {
            let mut text = String::new();
            text.try_reserve_exact(bytes.min(lines.remaining()))
                .map_err(|e| CodecError::Allocation(e.to_string()))?;
            text_chunks(lines, bytes, chunks, |part, _| {
                let needed = text.len() + part.len(); // text_chunks checked the cumulative length
                if needed > text.capacity() {
                    // A capped initial hint must not turn later received chunks
                    // into quadratic exact-size reallocations. Never reserve
                    // beyond the declared total; each received chunk is checked.
                    let capacity = super::lines::grown_capacity(text.capacity(), needed).min(bytes);
                    text.try_reserve_exact(capacity - text.len())
                        .map_err(|e| CodecError::Allocation(e.to_string()))?;
                }
                text.push_str(part);
                Ok(())
            })?;
            Ok(Value::String(text))
        }
    }
}
pub(super) type PinFile<'a> = dyn Fn() -> Result<std::sync::Arc<std::fs::File>, CodecError> + 'a;
#[derive(Clone, Copy)]
pub(super) struct PinSource<'a> {
    pub file: &'a PinFile<'a>,
    pub selects: &'a dyn Fn(&str) -> bool,
    pub payload_start: usize,
}
impl PinSource<'_> {
    fn offset(self, lines: &dyn LineSource) -> Result<u64, CodecError> {
        self.payload_start
            .checked_add(lines.consumed())
            .and_then(|n| u64::try_from(n).ok())
            .ok_or(CodecError::Overflow("text chunk offset overflow"))
    }
}
fn pin_text(
    lines: &mut dyn LineSource,
    pin: PinSource<'_>,
    bytes: usize,
    chunks: usize,
) -> Result<PinnedText, CodecError> {
    let start = pin.offset(lines)?;
    let mut hash = Sha256::new();
    text_chunks(lines, bytes, chunks, |_, raw| {
        hash.update(raw);
        hash.update(b"\n");
        Ok(())
    })?;
    Ok(PinnedText::new(
        (pin.file)()?,
        start..pin.offset(lines)?,
        bytes,
        chunks,
        hash.finalize().into(),
    ))
}

fn namespace_value(
    lines: &mut dyn LineSource,
    key: &str,
    head: ValueHead,
    pin: Option<PinSource<'_>>,
) -> Result<NamespaceRecord, CodecError> {
    if let (ValueHead::Text { bytes, chunks }, Some(pin)) = (&head, pin) {
        if (pin.selects)(key) {
            return pin_text(lines, pin, *bytes, *chunks).map(NamespaceRecord::Pinned);
        }
    }
    value(lines, head).map(|v| NamespaceRecord::Json(v.into()))
}
fn read_host(
    lines: &mut dyn LineSource,
    shape: HostShape,
    pin: Option<PinSource<'_>>,
) -> Result<HostValue, CodecError> {
    match shape {
        HostShape::Other => {
            let head = read(lines)?;
            let v = value(lines, head)?;
            if v.is_object() {
                return Err(CodecError::Format("Other cannot hold an object".into()));
            }
            Ok(HostValue::Other(v.into()))
        }
        HostShape::Object(count) => {
            let mut object = Namespaces::default();
            let mut previous: Option<String> = None;
            for _ in 0..count {
                let NamespaceHead { key, value: head } = read(lines)?;
                if previous.as_ref().is_some_and(|v| v >= &key) {
                    return Err(CodecError::Format("unordered namespace".into()));
                }
                previous = Some(key.clone());
                let v = namespace_value(lines, &key, head, pin)?;
                object.insert_shared(key, v);
            }
            Ok(HostValue::Object(object))
        }
    }
}
fn read_patch(
    lines: &mut dyn LineSource,
    shape: HostChange,
    pin: Option<PinSource<'_>>,
) -> Result<HostPatch, CodecError> {
    match shape {
        HostChange::Replace(shape) => read_host(lines, shape, pin).map(HostPatch::Replace),
        HostChange::Namespaces(count) => {
            let mut values: Vec<(String, Option<NamespaceRecord>)> = Vec::new();
            for _ in 0..count {
                let NamespaceChange { key, value: head } = read(lines)?;
                if values.last().is_some_and(|(k, _)| k >= &key) {
                    return Err(CodecError::Format("unordered namespace patch".into()));
                }
                let v = head
                    .map(|v| namespace_value(lines, &key, v, pin))
                    .transpose()?;
                values.push((key, v));
            }
            Ok(HostPatch::Namespaces(values))
        }
    }
}
pub(super) fn decode_snapshot(
    lines: &mut dyn LineSource,
    pin: Option<PinSource<'_>>,
) -> Result<Envelope, CodecError> {
    let SnapshotHead {
        snapshot: mut image,
        sections,
        host,
    }: SnapshotHead = read(lines)?;
    // Validate ownership before reading any section or reserving a host string.
    match (&image.body, &host) {
        (Body::Live(v), Some(_)) if v.checkpoint.host.is_null() => (),
        (Body::Deleted(_), None) => (),
        _ => {
            return Err(CodecError::Format(
                "snapshot has missing or duplicate host ownership".into(),
            ))
        }
    }
    sections::join_image(&mut image, sections, lines)?;
    if let (Body::Live(v), Some(shape)) = (&mut image.body, host) {
        v.checkpoint.host = read_host(lines, shape, pin)?
    }
    lines.finish()?;
    Ok(image)
}
pub(super) fn decode_transaction(
    lines: &mut dyn LineSource,
    pin: Option<PinSource<'_>>,
    previous: &Checkpoint,
) -> Result<(u64, CheckpointDelta), CodecError> {
    let TransactionHead {
        changed_secs,
        mut checkpoint,
        tool_bodies,
        sections,
        host,
    }: TransactionHead = read(lines)?;
    if checkpoint.host.is_some() {
        return Err(CodecError::Format(
            "transaction has duplicate host ownership".into(),
        ));
    }
    check_table(tool_bodies, checkpoint.version)?;
    let table = tool_bodies
        .map(|count| {
            bodies::Decoder::read(lines, count, |i| {
                previous
                    .tools
                    .records()
                    .get(i)
                    .filter(|tool| tool.round == previous.rounds)
            })
        })
        .transpose()?;
    sections::join_delta(&mut checkpoint, sections, lines)?;
    if let Some(mut table) = table {
        table.map_rows(&checkpoint)?.apply(&mut checkpoint);
        table.check_used()?;
    }
    checkpoint.host = host.map(|s| read_patch(lines, s, pin)).transpose()?;
    lines.finish()?;
    Ok((changed_secs, checkpoint))
}

fn check_table(count: Option<usize>, version: u32) -> Result<(), CodecError> {
    if count.is_some_and(|n| n == 0 || version != crate::protocol::SCHEMA_VERSION) {
        return Err(CodecError::format("invalid tool body table"));
    }
    Ok(())
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BareSnapshotHead {
    snapshot: BareSnapshot,
    sections: Vec<Section>,
    #[serde(deserialize_with = "required_option")]
    host: Option<HostShape>,
}
#[derive(Deserialize)]
struct BareSnapshot {
    changed_secs: u64,
    schema: u32,
    profile: Format,
    identity: String,
    revision: u64,
    body: BareBody,
}
#[derive(Deserialize)]
#[serde(tag = "state", content = "data", rename_all = "snake_case")]
enum BareBody {
    Live(BareLive),
    Deleted(IgnoredAny),
}
#[derive(Deserialize)]
struct BareLive {
    checkpoint: BareCheckpoint,
    display: Value,
}
#[derive(Deserialize)]
struct BareCheckpoint {
    version: u32,
    lane: String,
    scope: String,
    rounds: u64,
    messages: Vec<IgnoredAny>,
    host: (),
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BareTransactionHead {
    changed_secs: u64,
    checkpoint: BareDelta,
    tool_bodies: Option<usize>,
    sections: Vec<Section>,
    #[serde(deserialize_with = "required_option")]
    host: Option<HostChange>,
}
#[derive(Deserialize)]
struct BareDelta {
    schema: u32,
    version: u32,
    lane: String,
    scope: String,
    messages: Option<BareRecordPatch>,
    context: Option<BareContextPatch>,
    tools: Option<BareRecordPatch>,
    rounds: Option<crate::delta::Changed<u64>>,
    host: Option<IgnoredAny>,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct BareRecordPatch {
    length: usize,
    replacements: Vec<IgnoredAny>,
}

#[derive(Deserialize)]
enum BareContextPatch {
    Replace(IgnoredAny),
    Update { durable: BareViewPatch },
}

#[derive(Deserialize)]
struct BareViewPatch {
    summary: Option<BareRecordPatch>,
}

fn value_kind(head: ValueHead) -> NamespaceValueKind {
    match head {
        ValueHead::Json => NamespaceValueKind::Json,
        ValueHead::Text { bytes, chunks } => NamespaceValueKind::Text { bytes, chunks },
    }
}

fn visit_projected_sections<R: Read, V: RecordVisitor>(
    lines: &mut PayloadLines<R>,
    sections: Vec<Section>,
    visitor: &mut V,
    version: Option<u32>,
    patch: bool,
    mut tools: bodies::Projected<'_>,
    compact: bool,
) -> Result<(), CodecError> {
    let live = version.is_some();
    let mut inputs = inputs::ProjectedInputs::new(&sections, version, patch, visitor)?;
    let mut previous = None;
    for section in sections {
        if previous.is_some_and(|s| s >= section.slot)
            || (live && section.slot == Slot::DeletedUnknown)
        {
            return Err(CodecError::Format("invalid summary record sections".into()));
        }
        previous = Some(section.slot);
        let selected = inputs.action(&section, visitor)? == VisitAction::Read;
        let slot = section.slot;
        for row in 0..section.rows {
            if !selected && !inputs.needs(slot, row) && !tools.needs(slot) {
                lines.skip_document()?;
                continue;
            }
            let raw = if selected
                && visitor.wants_owned_messages()
                && matches!(slot, Slot::Messages | Slot::ContextDurable)
                && !inputs.needs(slot, row)
                && !tools.has_table()
                && !compact
            {
                match lines.message_row_with(|m, marker, count| {
                    visitor.join_large_payloads(m, marker, count)
                })? {
                    MessageRow::Owned(index, message) => {
                        visitor.on_large_message(slot, index, message)?;
                        continue;
                    }
                    MessageRow::Raw(raw) => raw,
                }
            } else {
                lines.document()?
            };
            let raw = tools.row(slot, row, raw, selected)?;
            let raw = inputs.expand(slot, row, &raw)?;
            if selected {
                if compact
                    && matches!(
                        slot,
                        Slot::Messages | Slot::Tools | Slot::ContextModelRequest | Slot::Events
                    )
                {
                    visitor.on_compact_row(slot, &raw)?;
                } else {
                    visitor.on_section_row(slot, &raw)?;
                }
            }
        }
    }
    visitor.finish_sections()?;
    Ok(())
}

fn visit_projected_namespaces<R: Read, V: RecordVisitor>(
    lines: &mut PayloadLines<R>,
    count: usize,
    replacing: bool,
    visitor: &mut V,
    pin: Option<PinSource<'_>>,
) -> Result<(), CodecError> {
    let mut previous: Option<String> = None;
    for _ in 0..count {
        let NamespaceChange { key, value: head } = serde_json::from_slice(lines.document()?)?;
        if previous.as_ref().is_some_and(|p| p >= &key) || (replacing && head.is_none()) {
            return Err(CodecError::Format(
                "invalid summary namespace record".into(),
            ));
        }
        match head {
            None => visitor.on_namespace_removed(&key)?,
            Some(head) => {
                let kind = value_kind(head);
                if let (NamespaceValueKind::Text { bytes, chunks }, Some(pin)) = (kind, pin) {
                    if (pin.selects)(&key) {
                        visitor.on_pinned_text(&key, pin_text(lines, pin, bytes, chunks)?)?;
                        previous = Some(key);
                        continue;
                    }
                }
                match visitor.namespace_action(&key, kind)? {
                    VisitAction::Skip => {
                        match kind {
                            NamespaceValueKind::Json => lines.skip_document()?,
                            NamespaceValueKind::Text { chunks, .. } => {
                                for _ in 0..chunks {
                                    lines.skip_document()?;
                                }
                            }
                        }
                        visitor.on_namespace_skipped(&key, kind)?;
                    }
                    VisitAction::Read => match kind {
                        NamespaceValueKind::Json => {
                            let raw = lines.document()?;
                            visitor.on_namespace_json(&key, raw)?;
                        }
                        NamespaceValueKind::Text { bytes, chunks } => {
                            text_chunks(lines, bytes, chunks, |part, _| {
                                visitor.on_namespace_text_chunk(&key, part)?;
                                Ok(())
                            })?;
                        }
                    },
                }
            }
        }
        previous = Some(key);
    }
    Ok(())
}

fn visit_projected_host<R: Read, V: RecordVisitor>(
    lines: &mut PayloadLines<R>,
    shape: HostShape,
    visitor: &mut V,
    pin: Option<PinSource<'_>>,
) -> Result<(), CodecError> {
    match shape {
        HostShape::Object(count) => visit_projected_namespaces(lines, count, true, visitor, pin),
        HostShape::Other => {
            let head: ValueHead = serde_json::from_slice(lines.document()?)?;
            let kind = value_kind(head);
            match visitor.on_host_other(kind)? {
                VisitAction::Skip => match kind {
                    NamespaceValueKind::Json => lines.skip_document()?,
                    NamespaceValueKind::Text { chunks, .. } => {
                        for _ in 0..chunks {
                            lines.skip_document()?;
                        }
                    }
                },
                VisitAction::Read => match kind {
                    NamespaceValueKind::Json => {
                        let raw = lines.document()?;
                        visitor.on_host_other_json(raw)?;
                    }
                    NamespaceValueKind::Text { bytes, chunks } => {
                        text_chunks(lines, bytes, chunks, |_, _| Ok(()))?;
                    }
                },
            }
            Ok(())
        }
    }
}

/// Read the host after import without rebuilding the checkpoint sections.
pub(super) fn imported_host<R: Read>(
    lines: &mut PayloadLines<R>,
    pin: PinSource<'_>,
) -> Result<HostValue, CodecError> {
    struct SkipRows;
    impl RecordVisitor for SkipRows {}
    let BareSnapshotHead {
        snapshot,
        sections,
        host,
    } = read(lines)?;
    let BareBody::Live(live) = snapshot.body else {
        return Err(CodecError::format("missing live import checkpoint"));
    };
    let shape = host.ok_or_else(|| CodecError::Format("missing import host".into()))?;
    visit_projected_sections(
        lines,
        sections,
        &mut SkipRows,
        Some(live.checkpoint.version),
        false,
        bodies::Projected::snapshot(&mut None, None, None),
        false,
    )?;
    let host = read_host(lines, shape, Some(pin))?;
    lines.finish()?;
    Ok(host)
}

pub(super) fn project_snapshot<R: Read, V: RecordVisitor>(
    header: &Header,
    lines: &mut PayloadLines<R>,
    begin: impl FnOnce(&SnapshotMeta<'_>) -> Result<V, ProjectionError>,
    cache: &mut bodies::Cache,
    pin: Option<PinSource<'_>>,
) -> Result<(Option<u32>, V), CodecError> {
    let BareSnapshotHead {
        snapshot,
        sections,
        host,
    } = serde_json::from_slice(lines.document()?)?;
    let version = match (&snapshot.body, &host) {
        (BareBody::Live(live), Some(_)) => {
            crate::repository::migration::check_version(live.checkpoint.version)?;
            let () = live.checkpoint.host;
            if !live.checkpoint.messages.is_empty() {
                return Err(CodecError::Format(
                    "nonempty summary message skeleton".into(),
                ));
            }
            Some(live.checkpoint.version)
        }
        (BareBody::Deleted(_), None) => None,
        _ => {
            return Err(CodecError::Format(
                "snapshot has missing or duplicate host ownership".into(),
            ))
        }
    };
    let live = match &snapshot.body {
        BareBody::Live(live) => Some(LiveSnapshotMeta {
            display: &live.display,
            version: live.checkpoint.version,
            lane: &live.checkpoint.lane,
            scope: &live.checkpoint.scope,
        }),
        BareBody::Deleted(_) => None,
    };
    let meta = SnapshotMeta {
        header,
        changed_secs: snapshot.changed_secs,
        schema: snapshot.schema,
        profile: &snapshot.profile,
        identity: &snapshot.identity,
        revision: snapshot.revision,
        live,
    };
    let mut visitor = begin(&meta)?;
    let rounds = match &snapshot.body {
        BareBody::Live(live) => Some(live.checkpoint.rounds),
        BareBody::Deleted(_) => None,
    };
    let tools = bodies::Projected::snapshot(cache, version, rounds);
    visit_projected_sections(lines, sections, &mut visitor, version, false, tools, false)?;
    if let Some(shape) = host {
        visit_projected_host(lines, shape, &mut visitor, pin)?;
    }
    lines.finish()?;
    Ok((meta.live.map(|live| live.version), visitor))
}

pub(super) fn project_delta<R: Read, V: RecordVisitor>(
    source_version: Option<u32>,
    lines: &mut PayloadLines<R>,
    begin: impl FnOnce(&DeltaMeta<'_>) -> Result<V, ProjectionError>,
    cache: &mut bodies::Cache,
    pin: Option<PinSource<'_>>,
) -> Result<V, CodecError> {
    let BareTransactionHead {
        changed_secs,
        checkpoint,
        tool_bodies,
        sections,
        host,
    } = serde_json::from_slice(lines.document()?)?;
    if Some(checkpoint.version) != source_version {
        return Err(CodecError::format("session checkpoint versions disagree"));
    }
    if checkpoint.host.is_some() {
        return Err(CodecError::Format(
            "summary transaction has duplicate host ownership".into(),
        ));
    }
    if checkpoint
        .messages
        .as_ref()
        .is_some_and(|p| !p.replacements.is_empty())
    {
        return Err(CodecError::Format("nonempty summary delta skeleton".into()));
    }
    let meta = DeltaMeta {
        changed_secs,
        schema: checkpoint.schema,
        version: checkpoint.version,
        lane: &checkpoint.lane,
        scope: &checkpoint.scope,
        messages_length: checkpoint.messages.as_ref().map(|p| p.length),
    };
    let mut visitor = begin(&meta)?;
    match checkpoint.context {
        Some(BareContextPatch::Replace(_)) => visitor.on_durable_summary(true, 0)?,
        Some(BareContextPatch::Update { durable }) => {
            if let Some(summary) = durable.summary {
                visitor.on_durable_summary(false, summary.length)?;
            }
        }
        None => {}
    }
    check_table(tool_bodies, checkpoint.version)?;
    let compact = tool_bodies.is_some() && cache.is_none();
    let tools = bodies::Projected::delta(
        cache,
        lines,
        tool_bodies,
        checkpoint.version,
        checkpoint.tools.map(|p| p.length),
        checkpoint.rounds.map(|r| r.value),
    )?;
    visit_projected_sections(
        lines,
        sections,
        &mut visitor,
        source_version,
        true,
        tools,
        compact,
    )?;
    match host {
        None => {}
        Some(HostChange::Replace(shape)) => {
            visitor.on_host_replace()?;
            visit_projected_host(lines, shape, &mut visitor, pin)?;
        }
        Some(HostChange::Namespaces(count)) => {
            visit_projected_namespaces(lines, count, false, &mut visitor, pin)?;
        }
    }
    lines.finish()?;
    Ok(visitor)
}

#[cfg(test)]
pub(super) fn read_snapshot(
    input: impl Read,
    actual_remaining: usize,
) -> Result<Envelope, CodecError> {
    decode_snapshot(&mut PayloadLines::new(input, actual_remaining), None)
}
#[cfg(test)]
pub(super) fn read_transaction(
    input: impl Read,
    actual_remaining: usize,
    previous: &Checkpoint,
) -> Result<(u64, CheckpointDelta), CodecError> {
    decode_transaction(
        &mut PayloadLines::new(input, actual_remaining),
        None,
        previous,
    )
}
pub(super) fn slice_snapshot(bytes: &[u8]) -> Result<Envelope, CodecError> {
    decode_snapshot(&mut SliceLines::new(bytes), None)
}
pub(super) fn slice_transaction(
    bytes: &[u8],
    previous: &Checkpoint,
) -> Result<(u64, CheckpointDelta), CodecError> {
    decode_transaction(&mut SliceLines::new(bytes), None, previous)
}
#[cfg(test)]
#[path = "file_wire_tests.rs"]
mod tests;

#[cfg(test)]
mod platform_pin_tests {
    use super::*;
    use proptest::prelude::*;

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(48))]
        #[test]
        fn prop_patch_copies_only_checked_chunk_lines(prefix in 0..200usize, text in "(?s).{0,256}") {
            let raw = [b"\"\\u0061\"\n".as_slice(), &serde_json::to_vec(&text).unwrap(), b"\n"].concat();
            let mut payload = Vec::new();
            write(&mut payload, &NamespaceWrite { key: "archive", value: Some(ValueWrite::Text { bytes: 1 + text.len(), chunks: 2 }) }).unwrap();
            let start = prefix + payload.len();
            payload.extend_from_slice(&raw);
            write(&mut payload, &NamespaceWrite { key: "z", value: None }).unwrap();
            let mut file = tempfile::tempfile().unwrap();
            file.write_all(&vec![0;prefix]).unwrap();
            file.write_all(&payload).unwrap();
            let file = std::sync::Arc::new(file);
            let source = PinSource { file: &|| Ok(file.clone()), selects: &|key| key == "archive", payload_start: prefix };
            let patch = read_patch(&mut PayloadLines::new(payload.as_slice(), 0), HostChange::Namespaces(2), Some(source)).unwrap();
            let HostPatch::Namespaces(values) = &patch else { unreachable!() };
            let Some(NamespaceRecord::Pinned(record)) = &values[0].1 else { unreachable!() };
            prop_assert_eq!(record.range(), start as u64..(start + raw.len()) as u64);
            let mut copied = Vec::new();
            write_patch(&mut copied, &patch).unwrap();
            prop_assert_eq!(copied, payload);
            file.set_len((start + raw.len() - 1) as u64).unwrap();
            prop_assert!(write_patch(&mut Vec::new(), &patch).is_err());
        }
    }
}
