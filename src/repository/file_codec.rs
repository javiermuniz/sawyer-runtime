//! One snapshot and a contiguous prefix of framed transactions. Checksums detect
//! damage, not hostile authors. Only an unacknowledged final append may be torn.
use super::envelope::{Body, Envelope, Header, Live, HEADER_LIMIT, SCHEMA};
use super::error::{CodecError, ProjectionError, RepositoryError};
use super::footer;
use super::profile::{Format, Profile};
use crate::delta::CheckpointDelta;
use sha2::{Digest, Sha256};
use std::io::{self, BufWriter, Cursor, Read, Seek, SeekFrom, Write};

const MAGIC: &[u8; 8] = b"LATCH011";
const FRAME: &[u8; 8] = b"LATDL011";
const PREFIX: usize = 64;
const SUFFIX: usize = 32 + footer::SIZE;

#[path = "file_message.rs"]
mod message;
pub use message::{project_large_message, take_large_message};

#[path = "file_lines.rs"]
mod lines;
pub use lines::PayloadLines;

#[path = "file_wire.rs"]
mod wire;
pub use wire::Slot;

/// Whether a streaming projection reads or skips a wire section or host namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VisitAction {
    /// Decode each line into the reusable buffer and pass raw JSON bytes to the projection.
    Read,
    /// Skip the underlying line or chunks without allocating payload bytes.
    Skip,
}

/// Wire encoding kind of a host namespace value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum NamespaceValueKind {
    Json,
    Text { bytes: usize, chunks: usize },
}

/// Metadata for a live snapshot body observed before section rows and host namespaces.
pub struct LiveSnapshotMeta<'a> {
    pub display: &'a serde_json::Value,
    pub version: u32,
    pub lane: &'a str,
    pub scope: &'a str,
}

/// Metadata observed at the start of a snapshot record.
pub struct SnapshotMeta<'a> {
    pub header: &'a Header,
    pub changed_secs: u64,
    pub schema: u32,
    pub profile: &'a Format,
    pub identity: &'a str,
    pub revision: u64,
    pub live: Option<LiveSnapshotMeta<'a>>,
}

/// Metadata observed at the start of a transaction delta record.
pub struct DeltaMeta<'a> {
    pub changed_secs: u64,
    pub schema: u32,
    pub version: u32,
    pub lane: &'a str,
    pub scope: &'a str,
    pub messages_length: Option<usize>,
}

/// Visitor that receives selected section rows and host namespace entries for one record.
/// Implementations must stage data without mutating the caller's live fold until
/// the frame checksum succeeds.
pub trait RecordVisitor {
    /// For context updates, the final durable summary length if patched.
    /// A context replacement clears the previous summary before any full rows.
    fn on_durable_summary(
        &mut self,
        _replacement: bool,
        _length: usize,
    ) -> Result<(), ProjectionError> {
        Ok(())
    }
    /// File projections may select text namespaces as checked, lazy ranges.
    fn on_pinned_text(
        &mut self,
        _key: &str,
        _text: crate::host_value::PinnedText,
    ) -> Result<(), ProjectionError> {
        Err("unexpected pinned namespace".into())
    }
    /// Opt in to receiving large message rows as owned values instead of JSON.
    fn wants_owned_messages(&self) -> bool {
        false
    }
    /// Optionally combine large payloads for this projection only.
    /// See [`project_large_message`] for the callback contract.
    fn join_large_payloads(
        &self,
        _message: &mut crate::protocol::Message,
        _marker: &str,
        _count: usize,
    ) -> Option<u8> {
        None
    }
    fn on_large_message(
        &mut self,
        _slot: Slot,
        _index: Option<usize>,
        _message: crate::protocol::Message,
    ) -> Result<(), ProjectionError> {
        Err("unexpected owned message".into())
    }
    fn section_action(
        &mut self,
        _slot: Slot,
        _rows: usize,
    ) -> Result<VisitAction, ProjectionError> {
        Ok(VisitAction::Skip)
    }
    /// Rows retain the stored schema. For typed rows, use `Slot::decode_snapshot_row` or `Slot::decode_delta_row` with the metadata version.
    fn on_section_row(&mut self, _slot: Slot, _raw_json: &[u8]) -> Result<(), ProjectionError> {
        Ok(())
    }
    /// A shallow projection receives compact rows only here. Argument and result fields
    /// are indexes, not payloads. Do not decode them as logical records.
    fn on_compact_row(&mut self, _slot: Slot, _raw_json: &[u8]) -> Result<(), ProjectionError> {
        Err(ProjectionError::Invalid(
            "projection requires expanded tool bodies".into(),
        ))
    }
    fn finish_sections(&mut self) -> Result<(), ProjectionError> {
        Ok(())
    }
    fn on_host_replace(&mut self) -> Result<(), ProjectionError> {
        Ok(())
    }
    fn on_host_other(&mut self, _kind: NamespaceValueKind) -> Result<VisitAction, ProjectionError> {
        Ok(VisitAction::Skip)
    }
    fn on_host_other_json(&mut self, _raw_json: &[u8]) -> Result<(), ProjectionError> {
        Ok(())
    }
    fn on_namespace_removed(&mut self, _key: &str) -> Result<(), ProjectionError> {
        Ok(())
    }
    fn namespace_action(
        &mut self,
        _key: &str,
        _kind: NamespaceValueKind,
    ) -> Result<VisitAction, ProjectionError> {
        Ok(VisitAction::Skip)
    }
    fn on_namespace_json(&mut self, _key: &str, _raw_json: &[u8]) -> Result<(), ProjectionError> {
        Ok(())
    }
    fn on_namespace_text_chunk(&mut self, _key: &str, _chunk: &str) -> Result<(), ProjectionError> {
        Ok(())
    }
    fn on_namespace_skipped(
        &mut self,
        _key: &str,
        _kind: NamespaceValueKind,
    ) -> Result<(), ProjectionError> {
        Ok(())
    }
}

/// Streaming read-only fold over one authenticated snapshot and zero or more deltas.
pub trait Projection {
    /// Set this to false only if the projection ignores arguments and result values.
    /// These fields then contain table indexes in compact transactions.
    const EXPAND_TOOL_BODIES: bool = true;
    type Snapshot: RecordVisitor;
    type Delta: RecordVisitor;
    type Output;

    fn begin_snapshot(
        &mut self,
        meta: &SnapshotMeta<'_>,
    ) -> Result<Self::Snapshot, ProjectionError>;
    fn apply_snapshot(&mut self, snapshot: Self::Snapshot) -> Result<(), ProjectionError>;
    fn begin_delta(&mut self, meta: &DeltaMeta<'_>) -> Result<Self::Delta, ProjectionError>;
    fn apply_delta(&mut self, delta: Self::Delta, revision: u64) -> Result<(), ProjectionError>;
    /// Called after applying each authenticated record, including the snapshot.
    fn on_position(&mut self, _position: Position) {}
    fn finish(self) -> Result<Self::Output, ProjectionError>;
}

/// Result of folding a framed session stream with [`project`].
pub struct Projected<T> {
    pub header: Header,
    pub position: Position,
    pub output: T,
    pub torn: bool,
}

/// Fold a framed session stream using the crate's single wire schema.
/// Each snapshot and delta is staged and passed to `apply_*` only after its
/// payload checksum passes. Full projections keep tool rows from the current and preceding rounds.
/// Shallow projections can skip tool bodies and unused sections without allocation.
pub fn project<P: Projection>(
    reader: impl Read,
    format: &Format,
    projection: P,
) -> Result<Projected<P::Output>, CodecError> {
    project_stream(reader, format, projection, None)
}

/// Replay a prefix that [`project`] already authenticated on the same file.
/// The visitor borrows the caller's state for one record at a time. Unlike
/// a staged projection, callbacks run before the repeated checksum check.
/// Discard their results on error. The accepted prefix must be immutable.
pub fn replay<V>(
    reader: impl Read,
    format: &Format,
    position: Position,
    visitor: &mut V,
    mut begin: impl FnMut(&mut V, u64),
) -> Result<(), CodecError>
where
    for<'a> &'a mut V: RecordVisitor,
{
    let mut tools = Some(Default::default());
    let reader = reader.take(position.valid_bytes as u64);
    let (mut stream, (version, _)) = Stream::open_payload(reader, format, |header, _, input| {
        wire::project_snapshot(
            header,
            &mut PayloadLines::new(input, 0),
            |meta| {
                begin(visitor, meta.revision);
                Ok(&mut *visitor)
            },
            &mut tools,
            None,
        )
    })?;
    loop {
        let revision = stream.position().revision;
        match stream.next_payload(|_, input| {
            wire::project_delta(
                version,
                &mut PayloadLines::new(input, 0),
                |_| {
                    begin(visitor, revision.checked_add(1).ok_or("revision overflow")?);
                    Ok(&mut *visitor)
                },
                &mut tools,
                None,
            )
        })? {
            StreamRecord::Record { .. } => (),
            StreamRecord::End { torn: false } if stream.position() == position => return Ok(()),
            StreamRecord::End { .. } => {
                return Err(CodecError::format("session prefix changed during replay"))
            }
        }
    }
}

/// Like [`project`], starting at byte zero, with selected text namespaces
/// delivered to [`RecordVisitor::on_pinned_text`] on the same open file.
/// Selection takes precedence over the visitor's namespace action.
pub fn project_file<P: Projection>(
    mut file: &std::fs::File,
    format: &Format,
    projection: P,
    select_text: impl Fn(&str) -> bool,
) -> Result<Projected<P::Output>, CodecError> {
    file.rewind()?;
    let source = crate::host_value::PinnedText::source(file)?;
    project_stream(
        file,
        format,
        projection,
        Some(wire::PinSource {
            file: &|| Ok(source.clone()),
            selects: &select_text,
            payload_start: 0,
        }),
    )
}

fn project_stream<P: Projection>(
    reader: impl Read,
    format: &Format,
    mut projection: P,
    pin: Option<wire::PinSource<'_>>,
) -> Result<Projected<P::Output>, CodecError> {
    let at = |payload_start| {
        pin.map(|source| wire::PinSource {
            payload_start,
            ..source
        })
    };
    let mut tools = P::EXPAND_TOOL_BODIES.then(Default::default);
    let (mut stream, (version, snapshot)) =
        Stream::open_payload(reader, format, |header, start, input| {
            let mut lines = PayloadLines::new(input, 0);
            wire::project_snapshot(
                header,
                &mut lines,
                |meta| projection.begin_snapshot(meta),
                &mut tools,
                at(start),
            )
        })?;
    projection.apply_snapshot(snapshot)?;
    projection.on_position(stream.position());
    loop {
        match stream.next_payload(|start, input| {
            let mut lines = PayloadLines::new(input, 0);
            wire::project_delta(
                version,
                &mut lines,
                |meta| projection.begin_delta(meta),
                &mut tools,
                at(start),
            )
        })? {
            StreamRecord::Record { value, revision } => {
                projection.apply_delta(value, revision)?;
                projection.on_position(stream.position());
            }
            StreamRecord::End { torn } => {
                let header = stream.header().clone();
                let position = stream.position();
                let output = projection.finish()?;
                return Ok(Projected {
                    header,
                    position,
                    output,
                    torn,
                });
            }
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Position {
    pub revision: u64,
    pub snapshot_bytes: usize,
    pub valid_bytes: usize,
}
impl Position {
    pub fn replace_due(&self) -> bool {
        self.valid_bytes.saturating_sub(self.snapshot_bytes) > self.snapshot_bytes
    }
}
pub struct Decoded {
    /// The next commit must replace this checkpoint format.
    pub requires_replace: bool,
    pub image: Envelope,
    pub position: Position,
    pub torn: bool,
}

fn normalize_snapshot(image: &mut Envelope) -> Option<u32> {
    match &mut image.body {
        Body::Live(live) => Some(std::mem::replace(
            &mut live.checkpoint.version,
            crate::protocol::SCHEMA_VERSION,
        )),
        Body::Deleted(_) => None,
    }
}

pub fn snapshot(image: &Envelope, profile: &dyn Profile) -> Result<Vec<u8>, CodecError> {
    snapshot_with_count(image, profile, count(image, None, profile)?)
}

pub(crate) fn count(
    image: &Envelope,
    before: Option<(&crate::checkpoint::Checkpoint, footer::FooterCount)>,
    profile: &dyn Profile,
) -> Result<footer::FooterCount, CodecError> {
    match &image.body {
        Body::Live(live) => profile
            .footer_count(before, &live.checkpoint)
            .map_err(CodecError::Profile),
        Body::Deleted(_) => Ok(footer::FooterCount::default()),
    }
}

/// Keep geometric growth, but do not double a large snapshot for a short write.
struct SnapshotWriter<'a>(&'a mut Vec<u8>);

impl std::io::Write for SnapshotWriter<'_> {
    fn write(&mut self, input: &[u8]) -> std::io::Result<usize> {
        let bytes = &mut self.0;
        let capacity = bytes.capacity();
        if capacity >= 1024 * 1024 && input.len() > capacity - bytes.len() {
            let additional = input.len().max(capacity / 8);
            bytes
                .try_reserve_exact(additional)
                .map_err(std::io::Error::other)?;
        }
        bytes.extend_from_slice(input);
        Ok(input.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

pub(super) fn snapshot_header(
    image: &Envelope,
    profile: &dyn Profile,
) -> Result<Vec<u8>, CodecError> {
    image.validate(profile)?;
    let header = serde_json::to_vec(&image.header(profile)?)?;
    if header.len() > HEADER_LIMIT {
        return Err(CodecError::Format(
            "session list header exceeds its size limit".into(),
        ));
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MAGIC);
    bytes.extend_from_slice(&(header.len() as u32).to_le_bytes());
    bytes.extend_from_slice(&header);
    bytes.extend_from_slice(&Sha256::digest(&bytes));
    Ok(bytes)
}

pub(crate) fn snapshot_with_count(
    image: &Envelope,
    profile: &dyn Profile,
    count: footer::FooterCount,
) -> Result<Vec<u8>, CodecError> {
    let mut bytes = snapshot_header(image, profile)?;
    // Encode directly after the payload length and checksum, then fill both
    // fields from the finished payload. Its bytes never need a second buffer.
    let length_offset = bytes.len();
    let payload_offset = length_offset + 8 + 32;
    bytes.resize(payload_offset, 0);
    wire::write_snapshot(&mut SnapshotWriter(&mut bytes), image, profile)?;
    let (prefix, payload) = bytes.split_at_mut(payload_offset);
    let length = u64::try_from(payload.len())
        .map_err(|_| CodecError::Overflow("snapshot length overflow"))?;
    prefix[length_offset..length_offset + 8].copy_from_slice(&length.to_le_bytes());
    prefix[length_offset + 8..].copy_from_slice(&Sha256::digest(payload));
    let end = bytes
        .len()
        .checked_add(footer::SIZE)
        .ok_or(CodecError::Overflow("snapshot length overflow"))?;
    // The footer is the last write. It needs no spare capacity.
    bytes.reserve_exact(footer::SIZE);
    bytes.extend_from_slice(&footer::encode(
        image,
        u64::try_from(end).map_err(|_| CodecError::Overflow("snapshot offset overflow"))?,
        count,
    )?);
    Ok(bytes)
}
/// Encoding errors discard the stage. Storage errors fence the repository.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SnapshotError {
    #[error(transparent)]
    Encode(CodecError),
    #[error(transparent)]
    Storage(RepositoryError),
}
impl From<io::Error> for SnapshotError {
    fn from(error: io::Error) -> Self {
        Self::Storage(RepositoryError::UnscopedIo(error))
    }
}

struct HashWriter<'a, W> {
    output: &'a mut W,
    hash: Sha256,
    failed: bool,
}
impl<W: Write> Write for HashWriter<'_, W> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.output
            .write_all(bytes)
            .inspect_err(|_| self.failed = true)?;
        self.hash.update(bytes);
        Ok(bytes.len())
    }
    fn flush(&mut self) -> io::Result<()> {
        self.output.flush().inspect_err(|_| self.failed = true)
    }
}

/// Write to an empty temporary file at offset zero. Patch only the payload prefix.
pub(super) fn stream_snapshot(
    out: &mut (impl Write + Seek),
    header: &[u8],
    image: &Envelope,
    profile: &dyn Profile,
    count: footer::FooterCount,
) -> Result<usize, SnapshotError> {
    out.write_all(header)?;
    out.write_all(&[0; 40])?;
    let mut sink = HashWriter {
        output: out,
        hash: Sha256::new(),
        failed: false,
    };
    let mut buffer = BufWriter::new(&mut sink);
    let encoded = wire::write_snapshot(&mut buffer, image, profile);
    // Do not retry buffered writes on drop after an error.
    let flushed = encoded.and_then(|()| buffer.flush().map_err(CodecError::Io));
    let _ = buffer.into_parts();
    flushed.map_err(|error| {
        if sink.failed {
            SnapshotError::Storage(RepositoryError::Codec(error))
        } else {
            SnapshotError::Encode(error)
        }
    })?;
    let digest = sink.hash.finalize();
    let payload_end = out.stream_position()?;
    let prefix = header.len() as u64;
    let length = payload_end
        .checked_sub(prefix + 40)
        .ok_or(SnapshotError::Encode(CodecError::Overflow(
            "snapshot length overflow",
        )))?;
    let end = payload_end
        .checked_add(footer::SIZE as u64)
        .ok_or(SnapshotError::Encode(CodecError::Overflow(
            "snapshot offset overflow",
        )))?;
    let footer = footer::encode(image, end, count).map_err(SnapshotError::Encode)?;
    out.seek(SeekFrom::Start(prefix))?;
    out.write_all(&length.to_le_bytes())?;
    out.write_all(&digest)?;
    out.seek(SeekFrom::Start(payload_end))?;
    out.write_all(&footer)?;
    usize::try_from(end)
        .map_err(|_| SnapshotError::Encode(CodecError::Overflow("snapshot length overflow")))
}

pub fn read_header(mut reader: impl Read, format: &Format) -> Result<Header, CodecError> {
    let mut prefix = [0; 12];
    reader.read_exact(&mut prefix)?;
    if &prefix[..8] != MAGIC {
        return Err(CodecError::Format(
            "unsupported session envelope format".into(),
        ));
    }
    let length = u32::from_le_bytes(
        prefix[8..12]
            .try_into()
            .map_err(|_| CodecError::Format("header length".into()))?,
    ) as usize;
    if length > HEADER_LIMIT {
        return Err(CodecError::Format(
            "session list header exceeds its size limit".into(),
        ));
    }
    let mut bytes = vec![0; length];
    reader.read_exact(&mut bytes)?;
    let mut digest = [0; 32];
    reader.read_exact(&mut digest)?;
    let mut hash = Sha256::new();
    hash.update(prefix);
    hash.update(&bytes);
    if hash.finalize().as_slice() != digest {
        return Err(CodecError::Checksum("session header checksum mismatch"));
    }
    let header: Header = serde_json::from_slice(&bytes)?;
    if header.schema != SCHEMA || &header.profile != format {
        return Err(CodecError::Format(format!(
            "unsupported session list header schema {}, profile {} version {}",
            header.schema, header.profile.name, header.profile.version
        )));
    }
    if header.identity.is_empty() || header.revision == 0 {
        return Err(CodecError::Format(
            "invalid session list header identity/revision".into(),
        ));
    }
    Ok(header)
}

pub fn append(
    before: &Envelope,
    after: &Envelope,
    position: Position,
    profile: &dyn Profile,
) -> Result<Vec<u8>, CodecError> {
    append_with_count(
        before,
        after,
        position,
        profile,
        count(after, None, profile)?,
    )
}

pub(crate) fn append_with_count(
    before: &Envelope,
    after: &Envelope,
    position: Position,
    profile: &dyn Profile,
    count: footer::FooterCount,
) -> Result<Vec<u8>, CodecError> {
    if before.schema != after.schema
        || before.profile != after.profile
        || before.profile != profile.format()
        || before.identity != after.identity
        || before.revision.checked_add(1) != Some(after.revision)
        || position.revision != before.revision
        || position.valid_bytes < position.snapshot_bytes
    {
        return Err(CodecError::Format(
            "session append changed identity or skipped a revision".into(),
        ));
    }
    let (Body::Live(old), Body::Live(new)) = (&before.body, &after.body) else {
        return Err(CodecError::Format("only a live session can append".into()));
    };
    let stored_before = profile.stored_checkpoint(&old.checkpoint);
    let stored_after = profile.stored_checkpoint(&new.checkpoint);
    let checkpoint = CheckpointDelta::between(&stored_before, &stored_after)?;
    #[cfg(any(debug_assertions, test))]
    assert_eq!(
        checkpoint.apply(&stored_before)?,
        *stored_after,
        "every appended transition must reconstruct its complete checkpoint"
    );
    let mut bytes = vec![0; PREFIX];
    wire::write_transaction(&mut bytes, after.changed_secs, &checkpoint, &stored_before)?;
    let end = position
        .valid_bytes
        .checked_add(bytes.len())
        .and_then(|n| n.checked_add(SUFFIX))
        .ok_or(CodecError::Overflow("append offset overflow"))?;
    let footer = footer::encode(
        after,
        u64::try_from(end).map_err(|_| CodecError::Overflow("append offset overflow"))?,
        count,
    )?;
    Ok(finish_frame(
        bytes,
        before.revision,
        after.revision,
        &footer,
    ))
}
pub fn frame(previous: u64, revision: u64, payload: &[u8], footer: &[u8; footer::SIZE]) -> Vec<u8> {
    let mut bytes = vec![0; PREFIX];
    bytes.extend_from_slice(payload);
    finish_frame(bytes, previous, revision, footer)
}
fn finish_frame(
    mut bytes: Vec<u8>,
    previous: u64,
    revision: u64,
    footer: &[u8; footer::SIZE],
) -> Vec<u8> {
    let (prefix, payload) = bytes.split_at_mut(PREFIX);
    prefix[..8].copy_from_slice(FRAME);
    prefix[8..16].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    prefix[16..24].copy_from_slice(&previous.to_le_bytes());
    prefix[24..32].copy_from_slice(&revision.to_le_bytes());
    let (fields, checksum) = prefix.split_at_mut(32);
    checksum.copy_from_slice(&Sha256::digest(fields));
    let digest = Sha256::digest(payload);
    bytes.extend_from_slice(&digest);
    bytes.extend_from_slice(footer);
    bytes
}
fn number(bytes: &[u8]) -> Result<u64, CodecError> {
    Ok(u64::from_le_bytes(bytes.try_into().map_err(|_| {
        CodecError::Format("invalid frame number".into())
    })?))
}
// Shared classification for the borrowed decoder and the streaming projection.
fn snapshot_extent(offset: usize, prefix: &[u8]) -> Result<(usize, usize, usize), CodecError> {
    let length = usize::try_from(number(&prefix[..8])?)
        .map_err(|_| CodecError::Overflow("snapshot length overflow"))?;
    let start = offset
        .checked_add(40)
        .ok_or(CodecError::Overflow("snapshot prefix overflow"))?;
    let end = start
        .checked_add(length)
        .ok_or(CodecError::Overflow("snapshot length overflow"))?;
    let complete = end
        .checked_add(footer::SIZE)
        .ok_or(CodecError::Overflow("snapshot length overflow"))?;
    Ok((start, end, complete))
}
#[derive(Clone, Copy)]
struct Frame {
    length: usize,
    bytes: usize,
    previous: u64,
    revision: u64,
}
fn frame_prefix(prefix: &[u8]) -> Result<Option<Frame>, CodecError> {
    // Never trust a length until the fixed prefix checksum succeeds.
    if prefix.len() < PREFIX || Sha256::digest(&prefix[..32]).as_slice() != &prefix[32..PREFIX] {
        return Ok(None);
    }
    if &prefix[..8] != FRAME {
        return Err(CodecError::Format(
            "unsupported session transaction format".into(),
        ));
    }
    let length = usize::try_from(number(&prefix[8..16])?)
        .map_err(|_| CodecError::Overflow("frame length overflow"))?;
    let bytes = PREFIX
        .checked_add(length)
        .and_then(|n| n.checked_add(SUFFIX))
        .ok_or(CodecError::Overflow("frame length overflow"))?;
    Ok(Some(Frame {
        length,
        bytes,
        previous: number(&prefix[16..24])?,
        revision: number(&prefix[24..32])?,
    }))
}
fn frame_complete(
    frame: Frame,
    previous: u64,
    checksum: bool,
    final_frame: bool,
) -> Result<bool, CodecError> {
    if !checksum {
        return if final_frame {
            Ok(false)
        } else {
            Err(CodecError::Checksum("damaged interior session transaction"))
        };
    }
    if frame.previous != previous || frame.previous.checked_add(1) != Some(frame.revision) {
        return Err(CodecError::Format(
            "session transaction revision gap".into(),
        ));
    }
    Ok(true)
}

#[path = "file_stream.rs"]
mod stream;
pub use stream::{Stream, StreamRecord};

/// Decode from one seekable source without retaining its raw bytes. The extent
/// comes from that source, not an untrusted field in the file. Starts at byte 0.
pub fn decode_reader(
    mut reader: impl Read + Seek,
    profile: &dyn Profile,
) -> Result<Decoded, CodecError> {
    let length = usize::try_from(reader.seek(SeekFrom::End(0))?)
        .map_err(|_| CodecError::Overflow("session file length overflow"))?;
    reader.rewind()?;
    decode_stream(reader, length, profile)
}

/// Check the snapshot checksum and pin its selected text on the same open file.
pub(super) fn imported_host(
    file: std::fs::File,
    profile: &dyn Profile,
) -> Result<crate::host_value::HostValue, CodecError> {
    let extent = usize::try_from(file.metadata()?.len())
        .map_err(|_| CodecError::Overflow("session file length overflow"))?;
    let source = crate::host_value::PinnedText::source(&file)?;
    let (_, host) = Stream::open_payload(file, &profile.format(), |_, start, input| {
        wire::imported_host(
            &mut PayloadLines::new(input, extent.saturating_sub(start)),
            wire::PinSource {
                file: &|| Ok(source.clone()),
                selects: &|key| profile.pin_text_namespace(key),
                payload_start: start,
            },
        )
    })?;
    Ok(host)
}

/// Decode from the open file. Selected namespace records retain this file, not its path.
pub fn decode_file(mut file: &std::fs::File, profile: &dyn Profile) -> Result<Decoded, CodecError> {
    let extent = usize::try_from(file.metadata()?.len())
        .map_err(|_| CodecError::Overflow("session file length overflow"))?;
    file.rewind()?;
    // Profiles that do not pin a namespace need no extra handle.
    let source = std::cell::OnceCell::new();
    let pin = || {
        source
            .get_or_init(|| crate::host_value::PinnedText::source(file).map_err(|e| e.to_string()))
            .clone()
            .map_err(CodecError::Format)
    };
    decode_stream_with_source(file, extent, profile, Some(&pin))
}

fn decode_stream(
    reader: impl Read,
    extent: usize,
    profile: &dyn Profile,
) -> Result<Decoded, CodecError> {
    decode_stream_with_source(reader, extent, profile, None)
}

fn decode_stream_with_source(
    reader: impl Read,
    extent: usize,
    profile: &dyn Profile,
    file: Option<&wire::PinFile<'_>>,
) -> Result<Decoded, CodecError> {
    let selects = |key: &str| profile.pin_text_namespace(key);
    let source = |payload_start| {
        file.map(|file| wire::PinSource {
            file,
            selects: &selects,
            payload_start,
        })
    };
    let (mut stream, (mut image, version)) =
        Stream::open_payload(reader, &profile.format(), |header, start, input| {
            let mut image = wire::decode_snapshot(
                &mut PayloadLines::new(input, extent.saturating_sub(start)),
                source(start),
            )?;
            let version = normalize_snapshot(&mut image);
            image.validate(profile)?;
            if image.header(profile)? != *header {
                return Err(CodecError::Format(
                    "session list header and snapshot disagree".into(),
                ));
            }
            Ok((image, version))
        })?;
    loop {
        match stream.next_payload(|start, input| {
            let Body::Live(old) = &image.body else {
                return Err(CodecError::format("transaction after deleted session"));
            };
            wire::decode_transaction(
                &mut PayloadLines::new(input, extent.saturating_sub(start)),
                source(start),
                &old.checkpoint,
            )
        })? {
            StreamRecord::Record {
                value: (changed_secs, mut delta),
                revision,
            } => {
                let Body::Live(old) = &mut image.body else {
                    return Err(CodecError::Format(
                        "transaction after deleted session".into(),
                    ));
                };
                old.checkpoint =
                    super::migration::apply(&mut delta, &old.checkpoint, version)?.into();
                image.changed_secs = changed_secs;
                image.revision = revision;
                image.validate(profile)?;
            }
            StreamRecord::End { torn } => {
                return Ok(Decoded {
                    image,
                    requires_replace: version.is_some_and(super::migration::is_older),
                    position: stream.position(),
                    torn,
                })
            }
        }
    }
}

pub fn decode(bytes: &[u8], profile: &dyn Profile) -> Result<Decoded, CodecError> {
    let mut cursor = Cursor::new(bytes);
    let header = read_header(&mut cursor, &profile.format())?;
    let offset = usize::try_from(cursor.position())
        .map_err(|_| CodecError::Overflow("header position overflow"))?;
    let base_prefix = bytes
        .get(
            offset
                ..offset
                    .checked_add(40)
                    .ok_or(CodecError::Overflow("snapshot prefix overflow"))?,
        )
        .ok_or(CodecError::Truncated("truncated session snapshot prefix"))?;
    let (payload_start, payload_end, snapshot_bytes) = snapshot_extent(offset, base_prefix)?;
    if snapshot_bytes > bytes.len() {
        return Err(CodecError::Truncated("truncated session snapshot"));
    }
    let payload = bytes
        .get(payload_start..payload_end)
        .ok_or(CodecError::Truncated("truncated session snapshot"))?;
    if Sha256::digest(payload).as_slice() != &base_prefix[8..] {
        return Err(CodecError::Checksum("session snapshot checksum mismatch"));
    }
    let mut image = wire::slice_snapshot(payload)?;
    let version = normalize_snapshot(&mut image);
    let requires_replace = version.is_some_and(super::migration::is_older);
    image.validate(profile)?;
    if image.header(profile)? != header {
        return Err(CodecError::Format(
            "session list header and snapshot disagree".into(),
        ));
    }
    let mut position = Position {
        revision: image.revision,
        snapshot_bytes,
        valid_bytes: snapshot_bytes,
    };
    while position.valid_bytes < bytes.len() {
        let offset = position.valid_bytes;
        let rest = &bytes[offset..];
        let Some(frame) = frame_prefix(rest)? else {
            return Ok(Decoded {
                requires_replace,
                image,
                position,
                torn: true,
            });
        };
        if frame.bytes > rest.len() {
            return Ok(Decoded {
                requires_replace,
                image,
                position,
                torn: true,
            });
        }
        let payload = &rest[PREFIX..PREFIX + frame.length];
        let checksum = &rest[PREFIX + frame.length..PREFIX + frame.length + 32];
        // J113: require the full footer extent, but never inspect its bytes.
        if !frame_complete(
            frame,
            image.revision,
            Sha256::digest(payload).as_slice() == checksum,
            frame.bytes == rest.len(),
        )? {
            return Ok(Decoded {
                requires_replace,
                image,
                position,
                torn: true,
            });
        }
        let revision = frame.revision;
        let Body::Live(old) = &image.body else {
            return Err(CodecError::Format(
                "transaction after deleted session".into(),
            ));
        };
        let (changed_secs, mut delta) = wire::slice_transaction(payload, &old.checkpoint)?;
        let checkpoint = super::migration::apply(&mut delta, &old.checkpoint, version)?;
        image = Envelope {
            changed_secs,
            schema: SCHEMA,
            profile: image.profile.clone(),
            identity: image.identity,
            revision,
            body: Body::Live(Box::new(Live {
                checkpoint: checkpoint.into(),
                // The bounded list header is the snapshot projection. An open
                // repository derives current display fields from the checkpoint.
                display: old.display.clone(),
            })),
        };
        image.validate(profile)?;
        position.revision = revision;
        position.valid_bytes = offset + frame.bytes;
    }
    Ok(Decoded {
        requires_replace,
        image,
        position,
        torn: false,
    })
}

#[cfg(test)]
#[path = "file_codec_tests.rs"]
mod tests;
