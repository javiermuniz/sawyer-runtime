//! A read-only transcript of a session file, for a host that shows it.
//!
//! If a child process owns the session, the host can read the file without a lease, even during writes.
//! This module decodes the messages so the host needs no other runtime crate.
//!
//! The read never changes the file. It is stored state: the recovery that
//! an owning open applies, for example to an interrupted run, is not
//! applied here.
use crate::{
    location, read_only, runtime_adapter, runtime_archive, runtime_import,
    runtime_profile::SawyerProfile,
};
use sawyer_runtime::{checkpoint::Checkpoint, protocol::Message as Stored, records::Record};
use serde::Deserialize;
use std::path::{Path, PathBuf};

/// The message types of a transcript.
pub use sawyer_runtime_messages as messages;
pub use sawyer_runtime_messages::Message;

/// The visible messages of one branch.
#[derive(Clone, Debug, Default)]
pub struct Visible {
    /// The messages that every compaction keeps.
    pub pinned: Vec<Message>,
    /// The summary of the newest compaction. Empty before the first one.
    pub summary: Vec<Message>,
    /// The messages after the summary.
    pub messages: Vec<Message>,
}

/// One branch that an edit kept: the messages before a clear, or the
/// answers that a regenerate replaced.
#[derive(Clone, Debug)]
pub struct KeptBranch {
    /// The name of the branch in the session. It is stable for the life of
    /// the session.
    pub namespace: String,
    /// The edit count of the session when the branch was current.
    pub epoch: u64,
    pub visible: Visible,
}

/// What a session holds now.
#[derive(Clone, Debug)]
pub struct Transcript {
    pub id: String,
    /// The working folder that the session was made in.
    pub cwd: String,
    pub name: Option<String>,
    /// Increases with each stored change.
    pub revision: u64,
    /// The edit count of the session: each clear and each regenerate adds
    /// one.
    pub epoch: u64,
    /// The visible messages of the current branch.
    pub visible: Visible,
    /// The kept branches, oldest first.
    pub kept: Vec<KeptBranch>,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TranscriptError {
    #[error("the session file is absent")]
    Absent,
    #[error(transparent)]
    View(#[from] read_only::ViewError),
    #[error("invalid transcript: {0}")]
    Invalid(String),
}

/// The file of session `id`, for a process that ran in `cwd` with
/// `--session-dir root`.
pub fn session_file(root: &Path, cwd: &Path, id: &str) -> PathBuf {
    location::image_path(&root.join(location::cwd_segment(cwd)), id)
}

/// Read the transcript of the session in `file`.
pub fn read(file: &Path, id: &str) -> Result<Transcript, TranscriptError> {
    if !file.is_file() {
        return Err(TranscriptError::Absent);
    }
    let profile = SawyerProfile::new(String::new(), Default::default());
    let view = read_only::read_canonical(file, id, &profile)?;
    let cp: &Checkpoint = &view.checkpoint;
    let header = cp
        .host
        .get_inline(runtime_import::HEADER)
        .map(runtime_import::Header::deserialize)
        .transpose()
        .map_err(invalid)?
        .ok_or_else(|| invalid("no header"))?;
    let context = cp.context.as_ref();
    let current = visible(
        context.map_or(&[][..], |ctx| ctx.pinned.records()),
        context.map_or(&[][..], |ctx| ctx.durable.summary.records()),
        context.map_or(0, |ctx| ctx.durable.cut),
        cp.messages.records(),
    )?;
    let mut kept = Vec::new();
    for entry in runtime_archive::index(cp).map_err(invalid)?.branches {
        let branch = runtime_archive::read_branch(cp, &entry.namespace).map_err(invalid)?;
        let context = branch.context.as_ref();
        kept.push(KeptBranch {
            epoch: branch.epoch,
            visible: visible(
                context.map_or(&[][..], |ctx| ctx.pinned.records()),
                context.map_or(&[][..], |ctx| ctx.durable.summary.records()),
                context.map_or(0, |ctx| ctx.durable.cut),
                branch.messages.records(),
            )?,
            namespace: entry.namespace,
        });
    }
    kept.sort_by_key(|branch| branch.epoch);
    Ok(Transcript {
        id: header.id,
        cwd: header.cwd,
        name: header.name,
        revision: view.revision,
        epoch: cp.epoch,
        visible: current,
        kept,
    })
}

/// Give session `id` a history before a process opens it for the first
/// time. A host uses this one time, to move a conversation that it kept
/// itself into a session. The history is written in the legacy JSONL
/// format, and the first `--resume <id>` in `cwd` imports it.
///
/// It refuses when the session exists already.
pub fn place_history(
    root: &Path,
    cwd: &Path,
    id: &str,
    messages: &[Message],
) -> Result<(), TranscriptError> {
    use crate::session::{SessionEntry, SessionHeader};
    let stamp = |message: Option<&Message>| -> Result<String, TranscriptError> {
        let millis = match message {
            None => 0,
            Some(Message::User(m)) => m.timestamp,
            Some(Message::Assistant(m)) => m.timestamp,
            Some(Message::ToolResult(m)) => m.timestamp,
            Some(_) => {
                return Err(TranscriptError::Invalid(
                    "unsupported message variant".into(),
                ))
            }
        };
        Ok(rfc3339(millis))
    };
    let header = SessionHeader {
        kind: "session".into(),
        version: 3,
        id: id.to_owned(),
        timestamp: stamp(messages.first())?,
        cwd: cwd.to_string_lossy().into_owned(),
        parent_session: None,
    };
    let mut text = serde_json::to_string(&header).map_err(invalid)?;
    text.push('\n');
    let mut parent: Option<String> = None;
    for (at, message) in messages.iter().enumerate() {
        let entry_id = format!("h{at:06}");
        let entry = SessionEntry::Message {
            id: entry_id.clone(),
            parent_id: parent.replace(entry_id),
            timestamp: stamp(Some(message))?,
            message: Box::new(message.clone()),
        };
        text.push_str(&serde_json::to_string(&entry).map_err(invalid)?);
        text.push('\n');
    }
    let folder = PathBuf::from(location::cwd_segment(cwd));
    crate::owned::SessionService::for_transfer(root.to_path_buf(), folder)
        .place_legacy(
            id,
            Path::new(&format!("imported_{id}.jsonl")),
            text.as_bytes(),
        )
        .map_err(invalid)
}

/// `millis` since the Unix epoch, as an RFC 3339 time in UTC.
fn rfc3339(millis: i64) -> String {
    let millis = millis.max(0);
    let (days, rest) = (millis / 86_400_000, millis % 86_400_000);
    // Civil date from days (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rest / 3_600_000,
        rest / 60_000 % 60,
        rest / 1000 % 60,
        rest % 1000
    )
}

/// The pinned messages, the summary, and the messages from `cut`, decoded.
fn visible(
    pinned: &[Record<Stored>],
    summary: &[Record<Stored>],
    cut: usize,
    messages: &[Record<Stored>],
) -> Result<Visible, TranscriptError> {
    let decode = |records: &[Record<Stored>]| -> Result<Vec<Message>, TranscriptError> {
        records
            .iter()
            .map(|record| runtime_adapter::decode(record).map_err(invalid))
            .collect()
    };
    Ok(Visible {
        pinned: decode(pinned)?,
        summary: decode(summary)?,
        messages: decode(messages.get(cut..).unwrap_or_default())?,
    })
}

fn invalid(error: impl std::fmt::Display) -> TranscriptError {
    TranscriptError::Invalid(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn times_are_rfc_3339_in_utc() {
        assert_eq!(rfc3339(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(rfc3339(951_782_400_123), "2000-02-29T00:00:00.123Z");
        assert_eq!(
            rfc3339(1_796_256_000_000 + 86_399_999),
            "2026-12-03T23:59:59.999Z"
        );
        assert_eq!(rfc3339(-5), "1970-01-01T00:00:00.000Z");
    }
}
