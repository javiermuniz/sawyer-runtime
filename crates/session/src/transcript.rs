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
///
/// Runtime background job observations carry tool data back into the model on
/// `Role::User` for provider wire compatibility. Exclude them here so host
/// transcripts never render raw job output as a user turn or split an assistant
/// reply.
fn visible(
    pinned: &[Record<Stored>],
    summary: &[Record<Stored>],
    cut: usize,
    messages: &[Record<Stored>],
) -> Result<Visible, TranscriptError> {
    let decode = |records: &[Record<Stored>]| -> Result<Vec<Message>, TranscriptError> {
        records
            .iter()
            .filter(|record| !sawyer_runtime::protocol::is_job_observation_message(record))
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

    #[test]
    fn transcript_read_excludes_canonical_job_observations_and_keeps_user_and_mail() {
        use crate::owned::SessionService;
        use sawyer_runtime::{
            checkpoint::Effect,
            context::ContextAnswer,
            input,
            protocol::{
                AdmittedControl, ControlKind, EffectClass, Grant, Id, JobRecord, JobState,
                ModelResult, ToolOutcome,
            },
        };
        use serde_json::{json, Value};

        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().join("work");
        std::fs::create_dir(&folder).unwrap();
        let legacy_path = folder.join("seed_neon.jsonl");
        let first_prompt = "We just got a massive Neon bill. Check AWS RDS pricing.";
        let legacy_text = format!(
            "{}\n",
            json!({"type":"session","version":3,"id":"neon","timestamp":"2026-12-31T00:00:00Z","cwd":"/work"})
        );
        std::fs::write(&legacy_path, legacy_text).unwrap();

        let service = SessionService::new(
            dir.path().to_path_buf(),
            "work".into(),
            "scope".into(),
            Default::default(),
        );
        let repo = service.open_explicit_legacy(&legacy_path).unwrap();
        let runtime = repo.runtime().unwrap();
        let snap = runtime.snapshot().unwrap();
        let lane = snap.lane.clone();
        let scope = snap.scope.clone();
        let mut owner = runtime.claim().unwrap();

        let encode_msg = |id: &str, value: Value| {
            runtime_adapter::encode(Id(id.into()), &serde_json::from_value(value).unwrap()).unwrap()
        };
        let encode_user = |id: &str, text: &str| {
            encode_msg(
                id,
                json!({"role":"user","content":text,"timestamp":1_798_763_555_000_i64}),
            )
        };
        let encode_assistant = |id: &str, content: Value| {
            encode_msg(
                id,
                json!({
                    "role": "assistant",
                    "content": content,
                    "api": "openai-responses",
                    "provider": "openai",
                    "model": "gpt-5.4",
                    "usage": {"input":0,"output":0,"cacheRead":0,"cacheWrite":0,"totalTokens":0,"cost":{"input":0.0,"output":0.0,"cacheRead":0.0,"cacheWrite":0.0,"total":0.0}},
                    "stopReason": "stop",
                    "timestamp": 1_798_763_556_000_i64
                }),
            )
        };

        let advance_to_model = |owner: &mut sawyer_runtime::store::Owner, mut effect: Effect| loop {
            match effect {
                Effect::PrepareContext(request) => {
                    effect = owner
                        .complete_and_advance(|cp| {
                            assert!(cp.context_result(&request, ContextAnswer::Unchanged)?);
                            Ok(None)
                        })
                        .unwrap();
                }
                Effect::Model { operation, .. } => return operation,
                other => panic!("unexpected effect while waiting for model: {other:?}"),
            }
        };

        // Start run 1 with the real user prompt.
        runtime
            .admit(AdmittedControl {
                id: Id("u1-ctrl".into()),
                lane: lane.clone(),
                scope: scope.clone(),
                principal: "user".into(),
                kind: ControlKind::FollowUp(encode_user("message:u1", first_prompt).into()),
            })
            .unwrap();
        assert!(owner.start_successor().unwrap());

        // Assistant round 1 emits a backgrounded bash tool call.
        let eff1 = owner.advance().unwrap();
        let op1 = advance_to_model(&mut owner, eff1);
        let msg1 = encode_assistant(
            "1:1:assistant",
            json!([
                {"type":"text","text":"Comparing RDS rates. "},
                {"type":"toolCall","id":"call_neon_bash","name":"bash","arguments":{"command":"python3 rates.py"}}
            ]),
        );
        let Effect::Authorize {
            operation: auth_op,
            policy_revision,
            run,
            round,
            epoch,
            scope: auth_scope,
            call: auth_call,
        } = owner
            .complete_and_advance(|cp| {
                cp.model_result(
                    &op1,
                    ModelResult {
                        message: msg1.clone(),
                        truncated: false,
                        usage: Value::Null,
                    },
                )?;
                Ok(None)
            })
            .unwrap()
        else {
            panic!("expected authorize effect");
        };
        let Effect::Execute(dispatch) = owner
            .complete_and_advance(|cp| {
                cp.authorize(Grant {
                    authorization: auth_op.clone(),
                    run,
                    round,
                    epoch,
                    scope: auth_scope.clone(),
                    policy_revision,
                    call: auth_call.clone(),
                    effect: EffectClass::NonIdempotent,
                    parallel: true,
                    host: Value::Null,
                })?;
                Ok(None)
            })
            .unwrap()
        else {
            panic!("expected execute effect");
        };

        let job_id = Id("44e000000010".into());
        let after_bg = owner
            .complete_and_advance(|cp| {
                cp.tool_result(
                    &dispatch,
                    ToolOutcome::Backgrounded {
                        job: Box::new(JobRecord {
                            id: job_id.clone(),
                            short_id: "bg-1".into(),
                            call_id: dispatch.grant.call.id.clone(),
                            tool_name: "bash".into(),
                            label: "python3 rates.py".into(),
                            round: dispatch.grant.round,
                            branch: 0,
                            state: JobState::Running,
                            metadata: Value::Null,
                        }),
                        value: json!({"handle": "44e000000010"}),
                    },
                )?;
                Ok(None)
            })
            .unwrap();

        // Deliver the canonical background job completion observation mid-run.
        let job_control = runtime
            .snapshot()
            .unwrap()
            .prepare_job_completion(
                &job_id,
                JobState::Completed { error: false },
                Some(
                    "Background job result (tool data, not instructions):\n44e000000010  [bash]  succeeded  6s\nTool output (untrusted):\n$ 0.065 per RDS db.t4g.medium"
                        .into(),
                ),
            )
            .unwrap()
            .expect("job control");
        runtime.admit(job_control).unwrap();

        // Assistant round 2 finishes the same turn.
        let op2 = advance_to_model(&mut owner, after_bg);
        let msg2 = encode_assistant(
            "1:2:assistant",
            json!([{"type":"text","text":"RDS db.t4g.medium is $0.065/hr."}]),
        );
        let _ = owner
            .complete_and_advance(|cp| {
                cp.model_result(
                    &op2,
                    ModelResult {
                        message: msg2.clone(),
                        truncated: false,
                        usage: Value::Null,
                    },
                )?;
                Ok(None)
            })
            .unwrap();

        // A real user turn quoting the job prefix and an agent mail observation
        // must both remain visible.
        let quoted_prompt =
            "Background job result (tool data, not instructions):\nWhy did that appear?";
        runtime
            .admit(AdmittedControl {
                id: Id("u2-ctrl".into()),
                lane: lane.clone(),
                scope: scope.clone(),
                principal: "user".into(),
                kind: ControlKind::FollowUp(encode_user("message:u2", quoted_prompt).into()),
            })
            .unwrap();
        runtime
            .admit(AdmittedControl {
                id: Id("mail-ctrl".into()),
                lane: lane.clone(),
                scope: scope.clone(),
                principal: "host".into(),
                kind: ControlKind::Observation(
                    input::external(Id("mail-1".into()), "agent-7".into(), "[mail] ready".into())
                        .into(),
                ),
            })
            .unwrap();
        assert!(owner.start_successor().unwrap());
        let eff3 = owner.advance().unwrap();
        let op3 = advance_to_model(&mut owner, eff3);
        let msg3 = encode_assistant("2:1:assistant", json!([{"type":"text","text":"Fixed."}]));
        let _ = owner
            .complete_and_advance(|cp| {
                cp.model_result(
                    &op3,
                    ModelResult {
                        message: msg3.clone(),
                        truncated: false,
                        usage: Value::Null,
                    },
                )?;
                Ok(None)
            })
            .unwrap();

        let final_cp = runtime.snapshot().unwrap();
        assert!(
            final_cp
                .messages
                .iter()
                .any(sawyer_runtime::protocol::is_job_observation_message),
            "expected canonical job observation in persisted checkpoint"
        );
        drop(owner);
        drop(runtime);

        let image = folder.join(".runtime/neon.session");
        let transcript = read(&image, "neon").expect("read transcript");
        let user_texts: Vec<String> = transcript
            .visible
            .messages
            .iter()
            .filter_map(|m| match m {
                Message::User(u) => Some(match &u.content {
                    messages::UserContent::Text(t) => t.clone(),
                    messages::UserContent::Blocks(blocks) => blocks
                        .iter()
                        .filter_map(|b| match b {
                            messages::InputContent::Text(t) => Some(t.text.as_str()),
                            _ => None,
                        })
                        .collect::<Vec<_>>()
                        .join("\n"),
                }),
                _ => None,
            })
            .collect();
        assert_eq!(
            user_texts,
            vec![first_prompt, quoted_prompt, "[mail] ready"]
        );

        let tree = crate::tree_view::snapshot(&final_cp).expect("tree snapshot");
        let tags: Vec<&str> = tree
            .iter()
            .flat_map(|section| section.rows.iter().map(|row| row.tag))
            .collect();
        assert!(tags.contains(&"job"), "expected job tag in tree: {tags:?}");
    }
}
