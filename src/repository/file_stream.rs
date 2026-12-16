//! Read-only projections of authenticated payloads. This is not an owning open
//! and performs no checkpoint/Profile validation on behalf of its caller.
use super::*;
use std::io::{self, BufReader};

/// A projection becomes visible only after its complete record is accepted.
pub enum StreamRecord<T> {
    Record { value: T, revision: u64 },
    End { torn: bool },
}

/// Incremental framing reader with bounded I/O buffers and no payload-sized
/// allocation. Callbacks must return staged values, not mutate a live fold:
/// even a successful parse can belong to a torn final append. Callers validate
/// JSON, snapshot/header agreement and projected state themselves. Footers are
/// skipped; they grant neither authority nor evidence about the content.
///
/// A live file can grow during the read. If an append is observed incomplete,
/// the reader ends torn and retains only the accepted prefix; it never waits
/// for a writer. A clean EOF is also a point-in-time end, not a promise that
/// the file will not grow. Neither end is retried by this reader.
///
/// Provisional API for read-only summaries; subject to the L3 interface audit.
pub struct Stream<R> {
    reader: Counted<R>,
    header: Header,
    position: Position,
    ended: Option<Result<bool, ()>>,
}
impl<R: Read> Stream<R> {
    pub fn open<T>(
        reader: R,
        format: &Format,
        parse: impl FnOnce(&Header, &mut dyn Read) -> Result<T, CodecError>,
    ) -> Result<(Self, T), CodecError> {
        Self::open_payload(reader, format, |header, _, input| parse(header, input))
    }

    pub(super) fn open_payload<T>(
        reader: R,
        format: &Format,
        parse: impl FnOnce(&Header, usize, &mut dyn Read) -> Result<T, CodecError>,
    ) -> Result<(Self, T), CodecError> {
        let mut reader = Counted {
            inner: reader,
            bytes: 0,
        };
        let header = read_header(&mut reader, format)?;
        let offset = reader.bytes;
        let mut prefix = [0; 40];
        if read_up_to(&mut reader, &mut prefix)? != prefix.len() {
            return Err(CodecError::Truncated("truncated session snapshot prefix"));
        }
        let (start, end, complete) = snapshot_extent(offset, &prefix)?;
        let Payload {
            value,
            digest,
            complete: all,
        } = payload(&mut reader, end - start, |input| {
            parse(&header, start, input)
        })?;
        let mut footer = [0; footer::SIZE];
        if !all || read_up_to(&mut reader, &mut footer)? != footer.len() {
            return Err(CodecError::Truncated("truncated session snapshot"));
        }
        if digest.as_slice() != &prefix[8..] {
            return Err(CodecError::Checksum("session snapshot checksum mismatch"));
        }
        let value = value?;
        let position = Position {
            revision: header.revision,
            snapshot_bytes: complete,
            valid_bytes: complete,
        };
        Ok((
            Self {
                reader,
                header,
                position,
                ended: None,
            },
            value,
        ))
    }

    fn end<T>(&mut self, torn: bool) -> StreamRecord<T> {
        self.ended = Some(Ok(torn));
        StreamRecord::End { torn }
    }

    pub fn header(&self) -> &Header {
        &self.header
    }
    pub fn position(&self) -> Position {
        self.position
    }

    /// After an error the reader is terminal: no later record may be observed.
    /// A successful End is stable even if the underlying file later grows.
    pub fn next_record<T>(
        &mut self,
        parse: impl FnOnce(&mut dyn Read) -> Result<T, CodecError>,
    ) -> Result<StreamRecord<T>, CodecError> {
        self.next_payload(|_, input| parse(input))
    }

    pub(super) fn next_payload<T>(
        &mut self,
        parse: impl FnOnce(usize, &mut dyn Read) -> Result<T, CodecError>,
    ) -> Result<StreamRecord<T>, CodecError> {
        if let Some(end) = self.ended {
            return end
                .map(|torn| StreamRecord::End { torn })
                .map_err(|()| CodecError::Format("session stream previously failed".into()));
        }
        // Poison before any fallible I/O or callback, including an unwind.
        self.ended = Some(Err(()));
        let mut prefix = [0; PREFIX];
        let n = read_up_to(&mut self.reader, &mut prefix)?;
        if n == 0 {
            return Ok(self.end(false));
        }
        let Some(frame) = frame_prefix(&prefix[..n])? else {
            return Ok(self.end(true));
        };
        let end = self
            .position
            .valid_bytes
            .checked_add(frame.bytes)
            .ok_or(CodecError::Overflow("frame offset overflow"))?;
        let Payload {
            value,
            digest,
            complete: all,
        } = payload(&mut self.reader, frame.length, |input| {
            parse(end - SUFFIX - frame.length, input)
        })?;
        let mut suffix = [0; SUFFIX];
        if !all || read_up_to(&mut self.reader, &mut suffix)? != suffix.len() {
            return Ok(self.end(true));
        }
        let checksum = digest.as_slice() == &suffix[..32];
        let final_frame = if checksum {
            false
        } else {
            // One byte is enough; a damaged interior frame is terminal anyway.
            read_up_to(&mut self.reader, &mut [0; 1])? == 0
        };
        if !frame_complete(frame, self.position.revision, checksum, final_frame)? {
            return Ok(self.end(true));
        }
        let value = value?;
        self.position.revision = frame.revision;
        self.position.valid_bytes = end;
        self.ended = None;
        Ok(StreamRecord::Record {
            value,
            revision: frame.revision,
        })
    }
}

fn read_up_to(reader: &mut impl Read, mut out: &mut [u8]) -> Result<usize, CodecError> {
    let wanted = out.len();
    while !out.is_empty() {
        match reader.read(out) {
            Ok(0) => break,
            Ok(n) => {
                out = &mut out[n..];
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => return Err(CodecError::Io(e)),
        }
    }
    Ok(wanted - out.len())
}

struct Counted<R> {
    inner: R,
    bytes: usize,
}
impl<R: Read> Read for Counted<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.bytes = self
            .bytes
            .checked_add(n)
            .ok_or_else(|| io::Error::other("session offset overflow"))?;
        Ok(n)
    }
}
struct Hashing<R> {
    inner: R,
    hash: Sha256,
    error: Option<io::Error>,
    eof: bool,
}
impl<R: Read> Read for Hashing<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // A live file may grow after a parser observes EOF. Draining must not
        // resume that payload and certify bytes the parser never saw.
        if self.eof {
            return Ok(0);
        }
        match self.inner.read(buf) {
            Ok(n) => {
                self.hash.update(&buf[..n]);
                if n == 0 && !buf.is_empty() {
                    self.eof = true;
                }
                Ok(n)
            }
            Err(e) => {
                if e.kind() != io::ErrorKind::Interrupted {
                    self.error = Some(io::Error::new(e.kind(), e.to_string()));
                }
                Err(e)
            }
        }
    }
}
// Buffer AFTER hashing, so a byte-at-a-time JSON parser hashes chunks, not
// individual bytes. Take is BEFORE buffering, so it never reads a footer.
// Always drain: parse errors must not mask final/interior checksum decisions.
struct Payload<T> {
    value: Result<T, CodecError>,
    digest: [u8; 32],
    complete: bool,
}
fn payload<T>(
    reader: &mut impl Read,
    length: usize,
    parse: impl FnOnce(&mut dyn Read) -> Result<T, CodecError>,
) -> Result<Payload<T>, CodecError> {
    let bounded = reader
        .take(u64::try_from(length).map_err(|_| CodecError::Overflow("payload length overflow"))?);
    let mut input = BufReader::new(Hashing {
        inner: bounded,
        hash: Sha256::new(),
        error: None,
        eof: false,
    });
    let value = parse(&mut input);
    io::copy(&mut input, &mut io::sink())?;
    let hashed = input.into_inner();
    if let Some(error) = hashed.error {
        return Err(CodecError::Io(error));
    }
    Ok(Payload {
        value,
        digest: hashed.hash.finalize().into(),
        complete: hashed.inner.limit() == 0,
    })
}
