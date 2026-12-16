//! A validated range of JSON string lines in an open session file.
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{self, BufRead, BufReader, Read, Write},
    ops::Range,
    sync::Arc,
};

#[derive(Clone, Debug)]
pub struct PinnedText(Arc<Extent>);
#[derive(Debug)]
struct Extent {
    file: Arc<File>,
    range: Range<u64>,
    bytes: usize,
    chunks: usize,
    digest: [u8; 32],
}
fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid pinned text range")
}
struct Reader<'a> {
    extent: &'a Extent,
    position: u64,
    hash: Sha256,
}
impl Read for Reader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let remaining = self
            .extent
            .range
            .end
            .checked_sub(self.position)
            .ok_or_else(invalid)?;
        let len = remaining.min(buf.len() as u64) as usize;
        if len == 0 {
            return Ok(0);
        }
        #[cfg(unix)]
        let n = std::os::unix::fs::FileExt::read_at(
            &*self.extent.file,
            &mut buf[..len],
            self.position,
        )?;
        #[cfg(windows)]
        let n = std::os::windows::fs::FileExt::seek_read(
            &*self.extent.file,
            &mut buf[..len],
            self.position,
        )?;
        if n == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated pinned text",
            ));
        }
        self.position += n as u64;
        self.hash.update(&buf[..n]);
        Ok(n)
    }
}
impl Reader<'_> {
    fn finish(self) -> io::Result<()> {
        if self.position != self.extent.range.end
            || <[u8; 32]>::from(self.hash.finalize()) != self.extent.digest
        {
            Err(invalid())
        } else {
            Ok(())
        }
    }
}
impl PinnedText {
    /// Keep the same open file without sharing a sequential reader's cursor.
    pub(crate) fn source(file: &File) -> io::Result<Arc<File>> {
        #[cfg(not(windows))]
        {
            file.try_clone().map(Arc::new)
        }
        #[cfg(windows)]
        {
            use std::os::windows::io::{AsRawHandle, FromRawHandle};
            use windows_sys::Win32::{
                Foundation::{GENERIC_READ, INVALID_HANDLE_VALUE},
                Storage::FileSystem::{
                    ReOpenFile, FILE_SHARE_DELETE, FILE_SHARE_READ, FILE_SHARE_WRITE,
                },
            };
            // Windows seek_read uses an explicit offset but changes the handle's cursor.
            // SAFETY: `file` owns a live handle throughout this call. ReOpenFile returns a separate owned handle.
            let handle = unsafe {
                ReOpenFile(
                    file.as_raw_handle(),
                    GENERIC_READ,
                    FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                    0,
                )
            };
            if handle == INVALID_HANDLE_VALUE {
                return Err(io::Error::last_os_error());
            }
            // SAFETY: The new handle belongs to this File alone.
            Ok(Arc::new(unsafe { File::from_raw_handle(handle) }))
        }
    }
    pub(crate) fn new(
        file: Arc<File>,
        range: Range<u64>,
        bytes: usize,
        chunks: usize,
        digest: [u8; 32],
    ) -> Self {
        Self(Arc::new(Extent {
            file,
            range,
            bytes,
            chunks,
            digest,
        }))
    }
    pub fn bytes(&self) -> usize {
        self.0.bytes
    }
    pub fn chunks(&self) -> usize {
        self.0.chunks
    }
    pub fn range(&self) -> Range<u64> {
        self.0.range.clone()
    }
    pub(super) fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
    fn reader(&self) -> Reader<'_> {
        Reader {
            extent: &self.0,
            position: self.0.range.start,
            hash: Sha256::new(),
        }
    }
    /// On error, the caller must discard the incomplete destination.
    pub fn copy_encoded(&self, out: &mut impl Write) -> io::Result<()> {
        let mut reader = self.reader();
        io::copy(&mut reader, out)?;
        reader.finish()
    }
    fn decoder(&self) -> Decoder<'_> {
        Decoder {
            reader: Some(BufReader::new(self.reader())),
            line: Vec::new(),
            remaining: self.bytes(),
            chunks: self.chunks(),
        }
    }
    /// Read decoded text one chunk at a time. Read to EOF to check the digest.
    pub fn decoded_reader(&self) -> impl BufRead + '_ {
        DecodedReader {
            decoder: self.decoder(),
            part: io::Cursor::new(Vec::new()),
        }
    }
    fn visit(&self, mut accept: impl FnMut(&str)) -> io::Result<()> {
        let mut decoder = self.decoder();
        while let Some(part) = decoder.next_part()? {
            accept(&part);
        }
        Ok(())
    }
    pub fn read(&self) -> io::Result<String> {
        let mut text = String::new();
        text.try_reserve_exact(self.bytes())
            .map_err(io::Error::other)?;
        self.visit(|s| text.push_str(s))?;
        Ok(text)
    }
    pub(super) fn matches(&self, text: &str) -> bool {
        let mut rest = Some(text);
        self.bytes() == text.len()
            && self
                .visit(|s| rest = rest.and_then(|r| r.strip_prefix(s)))
                .is_ok()
            && rest == Some("")
    }
}
/// Decode at most one bounded string at a time. Check the digest before reporting EOF.
struct Decoder<'a> {
    reader: Option<BufReader<Reader<'a>>>,
    line: Vec<u8>,
    remaining: usize,
    chunks: usize,
}
impl Decoder<'_> {
    fn next_part(&mut self) -> io::Result<Option<String>> {
        let Some(r) = self.reader.as_mut() else {
            return Ok(None);
        };
        while self.chunks > 0 {
            self.chunks -= 1;
            self.line.clear();
            // One decoded byte can require six JSON escape bytes.
            (&mut *r)
                .take(6 * 32768 + 3)
                .read_until(b'\n', &mut self.line)?;
            if self.line.pop() != Some(b'\n') {
                return Err(invalid());
            }
            let part: String = serde_json::from_slice(&self.line)?;
            self.remaining = self.remaining.checked_sub(part.len()).ok_or_else(invalid)?;
            if !part.is_empty() {
                return Ok(Some(part));
            }
        }
        if self.remaining != 0 || !r.fill_buf()?.is_empty() {
            return Err(invalid());
        }
        self.reader
            .take()
            .ok_or_else(invalid)?
            .into_inner()
            .finish()?;
        Ok(None)
    }
}
struct DecodedReader<'a> {
    decoder: Decoder<'a>,
    part: io::Cursor<Vec<u8>>,
}
impl BufRead for DecodedReader<'_> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if self.part.fill_buf()?.is_empty() {
            if let Some(part) = self.decoder.next_part()? {
                self.part = io::Cursor::new(part.into_bytes());
            }
        }
        self.part.fill_buf()
    }
    fn consume(&mut self, n: usize) {
        self.part.consume(n);
    }
}
impl Read for DecodedReader<'_> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let n = self.fill_buf()?.read(out)?;
        self.consume(n);
        Ok(n)
    }
}
fn same_text(a: &PinnedText, b: &PinnedText) -> io::Result<bool> {
    // Valid files can use different chunk boundaries or JSON escapes.
    let (mut left, mut right) = (a.decoder(), b.decoder());
    let mut chunk = String::new();
    let mut rest = chunk.as_str();
    while let Some(part) = left.next_part()? {
        let mut s = part.as_str();
        while !s.is_empty() {
            if rest.is_empty() {
                let Some(next) = right.next_part()? else {
                    return Ok(false);
                };
                chunk = next;
                rest = &chunk;
            }
            if s.len() <= rest.len() {
                let Some(tail) = rest.strip_prefix(s) else {
                    return Ok(false);
                };
                rest = tail;
                break;
            }
            let Some(tail) = s.strip_prefix(rest) else {
                return Ok(false);
            };
            s = tail;
            rest = "";
        }
    }
    Ok(rest.is_empty() && right.next_part()?.is_none())
}
impl PartialEq for PinnedText {
    fn eq(&self, other: &Self) -> bool {
        self.ptr_eq(other)
            || (self.bytes() == other.bytes()
                && ((self.chunks() == other.chunks() && self.0.digest == other.0.digest)
                    || same_text(self, other).unwrap_or(false)))
    }
}

#[cfg(test)]
#[path = "pinned_text_tests.rs"]
mod platform_tests;
