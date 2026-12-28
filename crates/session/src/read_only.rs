//! Read-only observations, never a certifying repository open or an import.
use crate::{
    runtime_profile::SawyerProfile,
    session::{legacy::LegacyDocument, ReadError},
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    records::Record,
    repository::{envelope::Body, file_codec, Profile},
};
use std::{
    fs::File,
    io::{self, Read, Seek},
    path::{Path, PathBuf},
};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ViewError {
    #[error("cannot read session {path}: {source}")]
    Io {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid session image: {0}")]
    Invalid(String),
    #[error("session image is deleted")]
    Deleted,
    #[error(transparent)]
    Legacy(#[from] ReadError),
}

/// A validated prefix observation. No execution handle or cleanup permission.
/// This is stored state, not the state after an owning open: execution recovery
/// (including an interrupted run) has not been applied.
pub struct CanonicalView {
    pub checkpoint: Record<Checkpoint>,
    pub revision: u64,
    pub valid_bytes: usize,
    pub torn_tail: bool,
}

/// A validated observation and its exact complete-prefix bytes, from one read.
/// This grants no lease or permission to install at another identity/location.
pub struct CanonicalCapture {
    view: CanonicalView,
    bytes: Vec<u8>,
}

/// An authenticated complete prefix, not a validated execution image (J153).
/// The source handle stays open across verification and copying. Normal writers
/// append, replace by rename, or truncate an incomplete suffix; a writer that
/// changes accepted bytes in place is outside this observation guarantee.
/// Provisional transfer API, subject to the L3 interface audit.
pub struct PrefixReader {
    file: File,
    length: u64,
    remaining: u64,
}
impl PrefixReader {
    pub fn length(&self) -> u64 {
        self.length
    }

    /// Reposition within the authenticated prefix on the original open handle.
    pub fn seek_to(&mut self, offset: u64) -> io::Result<()> {
        let remaining = self
            .length
            .checked_sub(offset)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "outside session prefix"))?;
        self.file.seek(io::SeekFrom::Start(offset))?;
        self.remaining = remaining;
        Ok(())
    }
}
impl Read for PrefixReader {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() || self.remaining == 0 {
            return Ok(0);
        }
        let limit = output
            .len()
            .min(usize::try_from(self.remaining).unwrap_or(usize::MAX));
        let read = self.file.read(&mut output[..limit])?;
        if read == 0 {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "session export prefix became shorter",
            ));
        }
        self.remaining -= read as u64;
        Ok(read)
    }
}

/// Verify framing, checksums, revisions and identity, then rewind the same
/// handle. Payload JSON and Profile semantics are deliberately not decoded:
/// the receiver must validate them before installation. No write or lease.
pub fn capture_prefix(
    path: &Path,
    identity: &str,
    profile: &SawyerProfile,
) -> Result<PrefixReader, ViewError> {
    let mut file = open(path)?;
    let length = {
        let (mut stream, ()) =
            file_codec::Stream::open(&mut file, &profile.format(), |header, input| {
                if header.identity != identity {
                    return Err("selected identity differs from image".into());
                }
                io::copy(input, &mut io::sink())?;
                Ok(())
            })
            .map_err(|e| ViewError::Invalid(e.to_string()))?;
        if stream.header().display.is_none() {
            return Err(ViewError::Deleted);
        }
        while let file_codec::StreamRecord::Record { .. } = stream
            .next_record(|input| {
                io::copy(input, &mut io::sink())?;
                Ok(())
            })
            .map_err(|e| ViewError::Invalid(e.to_string()))?
        {}
        u64::try_from(stream.position().valid_bytes)
            .map_err(|_| ViewError::Invalid("session export prefix length overflow".into()))?
    };
    file.rewind().map_err(|source| ViewError::Io {
        path: path.into(),
        source,
    })?;
    Ok(PrefixReader {
        file,
        length,
        remaining: length,
    })
}

impl CanonicalCapture {
    pub fn view(&self) -> &CanonicalView {
        &self.view
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn into_parts(self) -> (CanonicalView, Vec<u8>) {
        (self.view, self.bytes)
    }
}

fn capture_bytes(
    mut bytes: Vec<u8>,
    identity: &str,
    profile: &SawyerProfile,
) -> Result<CanonicalCapture, ViewError> {
    let view = decode_canonical(&bytes, identity, profile)?;
    bytes.truncate(view.valid_bytes);
    Ok(CanonicalCapture { view, bytes })
}

pub fn decode_canonical(
    bytes: &[u8],
    identity: &str,
    profile: &SawyerProfile,
) -> Result<CanonicalView, ViewError> {
    let decoded =
        file_codec::decode(bytes, profile).map_err(|e| ViewError::Invalid(e.to_string()))?;
    validated_view(decoded, identity, profile)
}

fn validated_view(
    decoded: file_codec::Decoded,
    identity: &str,
    profile: &SawyerProfile,
) -> Result<CanonicalView, ViewError> {
    decoded
        .image
        .validate(profile)
        .map_err(|e| ViewError::Invalid(e.to_string()))?;
    if decoded.image.identity != identity {
        return Err(ViewError::Invalid(
            "selected identity differs from image".into(),
        ));
    }
    let Body::Live(live) = decoded.image.body else {
        return Err(ViewError::Deleted);
    };
    profile
        .validate_checkpoint(&live.checkpoint, identity)
        .map_err(ViewError::Invalid)?;
    Ok(CanonicalView {
        checkpoint: live.checkpoint,
        revision: decoded.image.revision,
        valid_bytes: decoded.position.valid_bytes,
        torn_tail: decoded.torn,
    })
}

fn bytes(mut reader: impl Read, path: &Path) -> Result<Vec<u8>, ViewError> {
    let mut bytes = Vec::new();
    reader
        .read_to_end(&mut bytes)
        .map_err(|source| ViewError::Io {
            path: path.into(),
            source,
        })?;
    Ok(bytes)
}
fn open(path: &Path) -> Result<File, ViewError> {
    File::open(path).map_err(|source| ViewError::Io {
        path: path.into(),
        source,
    })
}

/// Opens once with read permission. Concurrent replacement leaves this handle
/// on its old inode; a visible incomplete append is an unmodified torn prefix.
/// Invalid canonical data never falls back to a legacy file.
pub fn read_canonical(
    path: &Path,
    identity: &str,
    profile: &SawyerProfile,
) -> Result<CanonicalView, ViewError> {
    let decoded = file_codec::decode_file(&open(path)?, profile)
        .map_err(|e| ViewError::Invalid(e.to_string()))?;
    validated_view(decoded, identity, profile)
}

/// Read once without taking the writer lease. The returned bytes are exactly
/// the validated prefix of that read; an incomplete suffix is omitted from
/// this observation only, never truncated on disk. Callers that need only the
/// view use read_canonical; export uses capture_prefix with bounded buffers.
pub fn capture_canonical(
    path: &Path,
    identity: &str,
    profile: &SawyerProfile,
) -> Result<CanonicalCapture, ViewError> {
    capture_bytes(bytes(open(path)?, path)?, identity, profile)
}

/// Read the legacy valid prefix without import, deletion or recovery siblings.
pub fn read_legacy(path: &Path, identity: &str) -> Result<LegacyDocument<'static>, ViewError> {
    Ok(LegacyDocument::decode(
        &bytes(open(path)?, path)?,
        identity,
    )?)
}

#[cfg(test)]
#[path = "read_only_tests.rs"]
mod platform_tests;

/// Legacy discovery bounds the line allocation by the shared header limit.
/// A buffered caller may prefetch up to its configured buffer capacity.
pub fn legacy_header_line(reader: &mut impl std::io::BufRead) -> std::io::Result<Vec<u8>> {
    legacy_header_prefix(reader)?.ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "legacy session header exceeds its size limit",
        )
    })
}

// None means a successfully read prefix exceeds the header bound, not an I/O
// failure. Discovery can report it; move inventory can skip unattributable data.
pub(crate) fn legacy_header_prefix(
    reader: &mut impl std::io::BufRead,
) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::BufRead;
    let mut bytes = Vec::new();
    reader
        .take(sawyer_runtime::repository::envelope::HEADER_LIMIT as u64 + 1)
        .read_until(b'\n', &mut bytes)?;
    if bytes.last() == Some(&b'\n') {
        bytes.pop();
    }
    if bytes.len() > sawyer_runtime::repository::envelope::HEADER_LIMIT {
        return Ok(None);
    }
    Ok(Some(bytes))
}
