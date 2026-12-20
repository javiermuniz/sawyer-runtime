//! JSON document boundaries inside an authenticated payload. This layer neither
//! checks the payload checksum nor grants execution authority.
use super::super::error::CodecError;
use std::io::{BufRead, BufReader, Read};

const REUSE_LIMIT: usize = 256 * 1024;
// Grow from bytes actually received, not a declared length. A copying allocator
// then pays linear total growth with no more than one quarter spare capacity.
pub(super) fn grown_capacity(capacity: usize, needed: usize) -> usize {
    needed.max(capacity.saturating_add(capacity / 4))
}
fn whitespace(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n')
}
fn edges(first: Option<u8>, last: Option<u8>) -> Result<(), CodecError> {
    if first.is_none_or(whitespace) || last.is_none_or(whitespace) {
        return Err(CodecError::Format("empty or padded session record".into()));
    }
    Ok(())
}
pub(super) enum MessageRow<'a> {
    Raw(&'a [u8]),
    Owned(Option<usize>, crate::protocol::Message),
}

pub(super) trait LineSource {
    fn document(&mut self) -> Result<&[u8], CodecError>;
    fn bounded_document(&mut self, limit_with_lf: usize) -> Result<&[u8], CodecError> {
        let line = self.document()?;
        if line.len() >= limit_with_lf {
            return Err(CodecError::Format("oversized text chunk or length".into()));
        }
        Ok(line)
    }
    fn message_row(&mut self) -> Result<MessageRow<'_>, CodecError> {
        self.document().map(MessageRow::Raw)
    }
    fn remaining(&self) -> usize;
    fn consumed(&self) -> usize;
    fn finish(&mut self) -> Result<(), CodecError>;
}
struct Counted<R> {
    input: R,
    consumed: usize,
}
impl<R: Read> Read for Counted<R> {
    fn read(&mut self, out: &mut [u8]) -> std::io::Result<usize> {
        let n = self.input.read(out)?;
        self.consumed = self.consumed.saturating_add(n);
        Ok(n)
    }
}
/// A reusable line reader for storage and shallow observations. The extent is
/// an actual same-handle bound; zero disables speculative Text reservation.
/// It never reserves from an encoded row count or a payload length. Provisional
/// until the L3 public-interface audit.
pub struct PayloadLines<R> {
    input: BufReader<Counted<R>>,
    buffer: Vec<u8>,
    extent: usize,
}
impl<R: Read> PayloadLines<R> {
    pub fn new(input: R, actual_remaining: usize) -> Self {
        Self {
            input: BufReader::new(Counted { input, consumed: 0 }),
            buffer: Vec::new(),
            extent: actual_remaining,
        }
    }
    fn reset(&mut self) {
        if self.buffer.capacity() > REUSE_LIMIT {
            self.buffer = Vec::new();
        } else {
            self.buffer.clear();
        }
    }
    /// A complete JSON document without its required LF. The caller parses it.
    pub fn document(&mut self) -> Result<&[u8], CodecError> {
        self.read_line(usize::MAX)
    }
    fn read_line(&mut self, limit_with_lf: usize) -> Result<&[u8], CodecError> {
        self.reset();
        let remaining = self.remaining();
        loop {
            let bytes = self.input.fill_buf()?;
            if bytes.is_empty() {
                break;
            }
            let lf = memchr::memchr2(b'\n', b'\r', bytes);
            if lf.is_some_and(|i| bytes[i] == b'\r') {
                return Err(CodecError::Format("raw CR in session record".into()));
            }
            let n = lf.map_or(bytes.len(), |i| i + 1);
            let needed = self
                .buffer
                .len()
                .checked_add(n)
                .ok_or(CodecError::Overflow("session line length overflow"))?;
            if needed > limit_with_lf {
                return Err(CodecError::Format("oversized text chunk or length".into()));
            }
            if needed > self.buffer.capacity() {
                let capacity = grown_capacity(self.buffer.capacity(), needed);
                // A real extent caps speculation. Zero means no trusted extent;
                // in either case growth starts only after receiving bytes.
                let capacity = if self.extent != 0 && needed <= remaining {
                    capacity.min(remaining)
                } else {
                    // A read-only source can grow beyond the initial extent.
                    // Newly received bytes prove that old cap stale; keeping
                    // it would force exact-size reallocations on each read.
                    capacity
                };
                self.buffer
                    .try_reserve_exact(capacity - self.buffer.len())
                    .map_err(|e| CodecError::Allocation(e.to_string()))?;
            }
            self.buffer.extend_from_slice(&bytes[..n]);
            self.input.consume(n);
            if lf.is_some() {
                break;
            }
        }
        if self.buffer.pop() != Some(b'\n') {
            return Err(CodecError::Truncated("unterminated session record"));
        }
        edges(self.buffer.first().copied(), self.buffer.last().copied())?;
        Ok(&self.buffer)
    }
    pub(super) fn message_row_with(
        &mut self,
        join: impl FnOnce(&mut crate::protocol::Message, &str, usize) -> Option<u8>,
    ) -> Result<MessageRow<'_>, CodecError> {
        self.document()?;
        match super::project_large_message(&mut self.buffer, join)? {
            Some((index, message)) => Ok(MessageRow::Owned(index, message)),
            None => Ok(MessageRow::Raw(&self.buffer)),
        }
    }
    /// Consume an observation-only row without copying it. Boundary whitespace
    /// and CR are checked; JSON syntax and the row's semantic type are not.
    /// The framing reader below this one still hashes every consumed byte.
    pub fn skip_document(&mut self) -> Result<(), CodecError> {
        self.reset();
        let (mut first, mut last) = (None, None);
        loop {
            let bytes = self.input.fill_buf()?;
            if bytes.is_empty() {
                return Err(CodecError::Truncated("unterminated session record"));
            }
            let lf = memchr::memchr2(b'\n', b'\r', bytes);
            if lf.is_some_and(|i| bytes[i] == b'\r') {
                return Err(CodecError::Format("raw CR in session record".into()));
            }
            let n = lf.unwrap_or(bytes.len());
            if n > 0 {
                first = first.or(Some(bytes[0]));
                last = Some(bytes[n - 1]);
            }
            self.input.consume(n + usize::from(lf.is_some()));
            if lf.is_some() {
                return edges(first, last);
            }
        }
    }
    pub fn remaining(&self) -> usize {
        self.extent.saturating_sub(self.consumed())
    }
    pub fn finish(&mut self) -> Result<(), CodecError> {
        if self.input.fill_buf()?.is_empty() {
            Ok(())
        } else {
            Err(CodecError::Format("extra session records".into()))
        }
    }
}
impl<R: Read> LineSource for PayloadLines<R> {
    fn bounded_document(&mut self, limit_with_lf: usize) -> Result<&[u8], CodecError> {
        self.read_line(limit_with_lf)
    }
    fn message_row(&mut self) -> Result<MessageRow<'_>, CodecError> {
        self.message_row_with(|_, _, _| None)
    }
    fn consumed(&self) -> usize {
        self.input.get_ref().consumed - self.input.buffer().len()
    }
    fn document(&mut self) -> Result<&[u8], CodecError> {
        self.document()
    }
    fn remaining(&self) -> usize {
        self.remaining()
    }
    fn finish(&mut self) -> Result<(), CodecError> {
        self.finish()
    }
}
pub(super) struct SliceLines<'a> {
    bytes: &'a [u8],
    length: usize,
}
impl<'a> SliceLines<'a> {
    pub fn new(bytes: &'a [u8]) -> Self {
        Self {
            bytes,
            length: bytes.len(),
        }
    }
}
impl LineSource for SliceLines<'_> {
    fn consumed(&self) -> usize {
        self.length - self.bytes.len()
    }
    fn document(&mut self) -> Result<&[u8], CodecError> {
        let end = memchr::memchr2(b'\n', b'\r', self.bytes)
            .ok_or(CodecError::Truncated("unterminated session record"))?;
        if self.bytes[end] == b'\r' {
            return Err(CodecError::Format("raw CR in session record".into()));
        }
        let (line, rest) = self.bytes.split_at(end);
        self.bytes = &rest[1..];
        edges(line.first().copied(), line.last().copied())?;
        Ok(line)
    }
    fn remaining(&self) -> usize {
        self.bytes.len()
    }
    fn finish(&mut self) -> Result<(), CodecError> {
        if self.bytes.is_empty() {
            Ok(())
        } else {
            Err(CodecError::Format("extra session records".into()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    #[test]
    fn huge_line_releases_capacity_before_small_rows_and_skip_never_copies() {
        let mut bytes = vec![b'x'; 10 * 1024 * 1024];
        bytes.push(b'\n');
        bytes.extend_from_slice(b"{}\n{}\n");
        let mut reader = PayloadLines::new(bytes.as_slice(), bytes.len());
        assert_eq!(reader.document().unwrap().len(), 10 * 1024 * 1024);
        assert!(reader.buffer.capacity() > REUSE_LIMIT);
        assert_eq!(reader.document().unwrap(), b"{}");
        assert!(reader.buffer.capacity() <= REUSE_LIMIT);
        reader.skip_document().unwrap();
        reader.finish().unwrap();
        let mut reader = PayloadLines::new(bytes.as_slice(), bytes.len());
        reader.skip_document().unwrap();
        assert_eq!(reader.buffer.capacity(), 0);
        assert_eq!(reader.document().unwrap(), b"{}");
    }
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_line_boundaries_match_slice_and_skip(bytes in prop::collection::vec(any::<u8>(),0..2000)) {
            let mut slice = SliceLines::new(&bytes);
            let mut stream = PayloadLines::new(bytes.as_slice(), bytes.len());
            let mut skipped = PayloadLines::new(bytes.as_slice(), 0);
            loop {
                let a = slice.document().map(|b| b.to_vec()).map_err(|e| e.to_string());
                let b = stream.document().map(|b| b.to_vec()).map_err(|e| e.to_string());
                let c = skipped.skip_document();
                prop_assert_eq!(&a, &b);
                prop_assert_eq!(a.as_ref().map(|_| ()).map_err(|_| ()), c.map_err(|_| ()));
                if a.is_err() {
                    break;
                }
                if slice.finish().is_ok() {
                    prop_assert!(stream.finish().is_ok());
                    prop_assert!(skipped.finish().is_ok());
                    break;
                }
            }
        }
    }
}
