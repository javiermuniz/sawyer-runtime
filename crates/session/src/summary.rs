//! Canonical list header plus advisory count, with a streaming fallback.
use crate::{
    count, count_stream,
    runtime_profile::{ListHeader, SawyerProfile},
};
use sawyer_runtime::repository::{native, CodecError, Profile};
use std::io::{Read, Seek, SeekFrom};

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SummaryError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Codec(#[from] CodecError),
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("deleted session has no summary")]
    Deleted,
    #[error("invalid summary metadata: {0}")]
    InvalidMetadata(String),
    #[error("session turn count exceeds the app range")]
    TurnCountOverflow,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CountSource {
    Footer,
    Stream,
}
pub struct Summary {
    pub header: ListHeader,
    pub turns: u32,
    pub source: CountSource,
}

/// Read the session header and advisory turn count from a caller-owned handle.
/// This function reads no whole-file buffer and makes no ownership claim.
/// Unknown or damaged footer counts fall back to streaming.
pub fn read(
    mut file: impl Read + Seek,
    identity: &str,
    profile: &SawyerProfile,
) -> Result<Summary, SummaryError> {
    file.seek(SeekFrom::Start(0))?;
    let (header, footer) = native::read_header_footer(&mut file, identity, &profile.format())?;
    let display = header.display.as_ref().ok_or(SummaryError::Deleted)?;
    profile
        .validate_metadata(display, identity)
        .map_err(SummaryError::InvalidMetadata)?;
    let (header, count, source) = match footer.filter(|footer| footer.count.rule == count::RULE) {
        Some(footer) => (header, footer.count.value, CountSource::Footer),
        None => {
            file.seek(SeekFrom::Start(0))?;
            let projected = count_stream::read(&mut file, identity, profile)?;
            (projected.header, projected.count, CountSource::Stream)
        }
    };
    let header = serde_json::from_value(header.display.ok_or(SummaryError::Deleted)?)?;
    let turns = u32::try_from(count).map_err(|_| SummaryError::TurnCountOverflow)?;
    Ok(Summary {
        header,
        turns,
        source,
    })
}
