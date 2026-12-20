#![allow(clippy::unwrap_used)]
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Durability, Id, Message as Stored},
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        file_codec, Profile,
    },
};
use sawyer_runtime_host::codec;
use sawyer_runtime_messages::*;
use sawyer_runtime_session::{
    extractor::{read, BranchIdentity, Event, Kind, Mode, Scan, Watermark},
    owned::{Initial, SessionService},
    runtime_archive as archive,
    runtime_import::{self, Settings},
    runtime_profile::SawyerProfile,
    session::legacy::LegacyDocument,
};
use serde_json::json;
use std::{fs, path::Path};

fn profile() -> SawyerProfile {
    SawyerProfile::new("scope".into(), Default::default())
}

fn service(root: &Path) -> SessionService {
    SessionService::new(
        root.into(),
        "folder".into(),
        "scope".into(),
        Default::default(),
    )
}

fn initial() -> Checkpoint {
    service(Path::new("."))
        .initial_checkpoint(
            "source",
            &Initial {
                created_at: "2026-10-01T12:00:00Z".into(),
                cwd: "/work".into(),
                name: None,
                parent_id: None,
                parent_session_path: None,
                settings: Settings {
                    model: None,
                    thinking_level: None,
                    active_tool_names: None,
                },
            },
        )
        .unwrap()
}

fn image(cp: &Checkpoint, revision: u64) -> Envelope {
    Envelope {
        schema: SCHEMA,
        profile: profile().format(),
        identity: "source".into(),
        revision,
        changed_secs: 1,
        body: Body::Live(Box::new(Live {
            display: profile().metadata(cp).unwrap(),
            checkpoint: cp.clone().into(),
        })),
    }
}

fn user(text: &str) -> Stored {
    codec::encode(
        Id("repeated".into()),
        &Message::User(UserMessage {
            content: UserContent::Text(text.into()),
            timestamp: 17,
        }),
    )
    .unwrap()
}

fn collect(path: &Path, after: Option<Watermark>) -> (Scan, Vec<Event>) {
    let mut events = Vec::new();
    let scan = read(path, "source", after, |event| {
        events.push(event);
        Ok(())
    })
    .unwrap();
    (scan, events)
}

fn append(bytes: &mut Vec<u8>, before: &Envelope, after: &Envelope) {
    let position = file_codec::decode(bytes, &profile()).unwrap().position;
    bytes.extend(file_codec::append(before, after, position, &profile()).unwrap());
}

#[test]
fn reads_through_writer_lease_including_pre_cut_rows_and_kept_summaries() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("folder/.runtime/source.session");
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    let mut cp = initial();
    for i in 0..=12 {
        cp.messages = vec![user(&format!("before-{i}")), user("after")].into();
        let context = cp.context.as_mut().unwrap();
        context.frontier = 2;
        context.durable.cut = 1;
        context.durable.kind = sawyer_runtime::context::ViewKind::Compacted;
        context.durable.summary = vec![user("summary")].into();
        context.view = context.durable.clone();
        if i < 12 {
            cp.edit(archive::prepare(&cp, "test").unwrap(), Durability::Volatile)
                .unwrap();
        }
    }
    let bytes = file_codec::snapshot(&image(&cp, 5), &profile()).unwrap();
    fs::write(&path, &bytes).unwrap();
    let _writer = service(dir.path()).open_existing("source", None).unwrap();
    let (scan, events) = collect(&path, None);
    assert_eq!(scan.mode, Mode::Replace);
    assert_eq!(events.len(), 39);
    for (i, branch) in events.chunks_exact(3).enumerate() {
        let id = if i == 12 {
            BranchIdentity::Active
        } else {
            BranchIdentity::Archive(archive::namespace(&cp.lane, i as u64))
        };
        for (seq, event) in branch.iter().enumerate() {
            assert_eq!(event.session_id, "source");
            assert_eq!(event.branch_id, id);
            assert_eq!(event.seq, seq);
            assert_eq!(event.timestamp, Some(17));
        }
        assert_eq!(branch[0].text, format!("before-{i}"));
        assert_eq!(branch[1].text, "after");
        assert_eq!(branch[2].kind, Kind::CompactionSummary);
        assert_eq!(branch[2].text, "summary");
    }
    assert_eq!(fs::read(&path).unwrap(), bytes);
    assert!(read(&path, "wrong", None, |_| panic!()).is_err());
}

#[test]
fn large_blocks_preserve_active_and_archived_event_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.session");
    let mut cp = initial();
    let plain = "a".repeat(160 * 1024);
    let escaped = "🦀\"\\\n".repeat(24 * 1024);
    let text = |s: &str| {
        InputContent::Text(TextContent {
            text: s.into(),
            text_signature: None,
        })
    };
    for i in 0..2 {
        let (first, last) = if i == 0 {
            (&plain, &escaped)
        } else {
            (&escaped, &plain)
        };
        let user = Message::User(UserMessage {
            content: UserContent::Blocks(vec![
                text(first),
                InputContent::Image(ImageContent {
                    data: "private".into(),
                    mime_type: "image/png".into(),
                }),
                text(last),
            ]),
            timestamp: 17,
        });
        let result = Message::ToolResult(ToolResultMessage {
            tool_call_id: format!("call{i}"),
            tool_name: "lookup".into(),
            timestamp: 18,
            content: vec![text(first), text(last)],
            details: None,
            is_error: false,
        });
        cp.messages
            .push(codec::encode(Id(format!("user{i}")), &user).unwrap());
        cp.messages
            .push(codec::encode(Id(format!("result{i}")), &result).unwrap());
        if i == 0 {
            cp.edit(archive::prepare(&cp, "test").unwrap(), Durability::Volatile)
                .unwrap();
        }
    }
    let bytes = file_codec::snapshot(&image(&cp, 4), &profile()).unwrap();
    fs::write(&path, &bytes).unwrap();
    let (scan, events) = collect(&path, None);
    assert_eq!(scan.watermark.valid_bytes, bytes.len());
    assert_eq!(events.len(), 6);
    for (i, branch) in events.chunks_exact(3).enumerate() {
        let (first, last, id) = if i == 0 {
            (
                &plain,
                &escaped,
                BranchIdentity::Archive(archive::namespace(&cp.lane, 0)),
            )
        } else {
            (&escaped, &plain, BranchIdentity::Active)
        };
        assert!(branch.iter().all(|event| event.branch_id == id));
        for (event, block, expected) in [(&branch[0], 0, first), (&branch[1], 2, last)] {
            assert_eq!(
                (event.kind, event.seq, event.block),
                (Kind::UserText, 0, block)
            );
            assert!(event.text == *expected);
        }
        let result = &branch[2];
        assert_eq!(
            (result.kind, result.seq, result.block),
            (Kind::ToolResult, 1, 0)
        );
        assert_eq!(result.call_id, Some(format!("call{i}")));
        assert!(result.text == format!("{first}\n{last}"));
    }
    let (resume, extra) = collect(&path, Some(scan.watermark));
    assert_eq!(resume.mode, Mode::Unchanged);
    assert!(extra.is_empty());
    assert!(fs::read(&path).unwrap() == bytes);
}

#[test]
fn tool_results_join_text_around_images_and_empty_blocks() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.session");
    let mut cp = initial();
    let text = |s: &str| {
        InputContent::Text(TextContent {
            text: s.into(),
            text_signature: Some("signature".into()),
        })
    };
    let image_block = InputContent::Image(ImageContent {
        data: "private".repeat(32 * 1024),
        mime_type: "image/png".into(),
    });
    let first = "é\n".repeat(64 * 1024);
    let last = "🦀".repeat(48 * 1024);
    for (i, content) in [
        vec![
            text(""),
            text(&first),
            image_block.clone(),
            text(""),
            text(&last),
            text(""),
        ],
        vec![image_block, text(""), text("")],
        vec![text(&first), text(&last), text(&first)],
    ]
    .into_iter()
    .enumerate()
    {
        cp.messages.push(
            codec::encode(
                Id(format!("result{i}")),
                &Message::ToolResult(ToolResultMessage {
                    tool_call_id: format!("call{i}"),
                    tool_name: "lookup".into(),
                    timestamp: 19,
                    content,
                    details: Some(json!({"omitted": true})),
                    is_error: true,
                }),
            )
            .unwrap(),
        );
    }
    fs::write(
        &path,
        file_codec::snapshot(&image(&cp, 4), &profile()).unwrap(),
    )
    .unwrap();
    let (_, events) = collect(&path, None);
    assert_eq!(events.len(), 3);
    assert_eq!(events[2].text, format!("{first}\n{last}\n{first}"));
    assert_eq!(events[0].text, format!("{first}\n\n{last}\n"));
    assert!(events[1].text.is_empty());
    for (seq, event) in events.iter().enumerate() {
        assert_eq!(
            (event.seq, event.block, event.kind),
            (seq, 0, Kind::ToolResult)
        );
        assert_eq!(event.tool_name.as_deref(), Some("lookup"));
        assert_eq!(event.call_id, Some(format!("call{seq}")));
        assert_eq!(event.metadata, Some(json!({"is_error":true})));
        assert_eq!(event.timestamp, Some(19));
    }

    // Validate even the blocks whose boundaries disappear in the event.
    let sawyer_runtime::protocol::Content::ToolResult { value, .. } =
        &mut cp.messages[2].content[0]
    else {
        panic!()
    };
    value["content"][2]["textSignature"] = json!(false);
    fs::write(
        &path,
        file_codec::snapshot(&image(&cp, 4), &profile()).unwrap(),
    )
    .unwrap();
    assert!(read(&path, "source", None, |_| Ok(())).is_err());
}

#[test]
fn resumes_only_complete_frames_and_expands_tools() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.session");
    let mut cp = initial();
    cp.messages.push(user("start"));
    let before = image(&cp, 4);
    let mut bytes = file_codec::snapshot(&before, &profile()).unwrap();
    fs::write(&path, &bytes).unwrap();
    let (start, _) = collect(&path, None);
    let text = |s: &str| TextContent {
        text: s.into(),
        text_signature: None,
    };
    cp.messages.push(
        codec::encode(
            Id("a".into()),
            &Message::Assistant(AssistantMessage {
                timestamp: 18,
                stop_reason: StopReason::ToolUse,
                content: vec![
                    AssistantContent::Text(text("check")),
                    AssistantContent::ToolCall(ToolCall {
                        id: "c".into(),
                        name: "lookup".into(),
                        arguments: json!({"q":"needle"}),
                        thought_signature: None,
                    }),
                ],
                ..Default::default()
            }),
        )
        .unwrap(),
    );
    cp.messages.push(
        codec::encode(
            Id("t".into()),
            &Message::ToolResult(ToolResultMessage {
                tool_call_id: "c".into(),
                tool_name: "lookup".into(),
                timestamp: 19,
                content: vec![
                    InputContent::Text(text("found")),
                    InputContent::Image(ImageContent {
                        data: "private".into(),
                        mime_type: "image/png".into(),
                    }),
                ],
                details: None,
                is_error: false,
            }),
        )
        .unwrap(),
    );
    let after = image(&cp, 5);
    append(&mut bytes, &before, &after);
    for cut in [start.watermark.valid_bytes + 1, bytes.len() - 1] {
        fs::write(&path, &bytes[..cut]).unwrap();
        let (scan, events) = collect(&path, Some(start.watermark));
        assert!(scan.torn_tail && events.is_empty());
        assert_eq!(scan.mode, Mode::Unchanged);
        assert_eq!(scan.watermark, start.watermark);
        assert_eq!(collect(&path, None).1.len(), 1);
    }
    fs::write(&path, &bytes).unwrap();
    let (scan, events) = collect(&path, Some(start.watermark));
    assert_eq!(scan.mode, Mode::Append);
    assert_eq!(
        scan.watermark,
        Watermark {
            revision: 5,
            valid_bytes: bytes.len()
        }
    );
    assert_eq!(events.len(), 3);
    assert_eq!(
        (events[0].kind, events[0].text.as_str()),
        (Kind::AssistantText, "check")
    );
    assert_eq!(
        (events[1].kind, events[1].seq, events[1].block),
        (Kind::ToolCall, 1, 1)
    );
    assert_eq!(events[1].metadata, Some(json!({"q":"needle"})));
    assert_eq!(events[2].kind, Kind::ToolResult);
    assert_eq!(events[2].timestamp, Some(19));
    assert_eq!(events[2].text, "found");
    for e in &events[1..] {
        assert_eq!(e.tool_name.as_deref(), Some("lookup"));
        assert_eq!(e.call_id.as_deref(), Some("c"));
    }
    let (same, events) = collect(&path, Some(scan.watermark));
    assert!(events.is_empty());
    assert_eq!(same.mode, Mode::Unchanged);
    assert!(!same.torn_tail);
    let offset = start.watermark.valid_bytes + 64;
    bytes[offset] ^= 1;
    fs::write(&path, &bytes).unwrap();
    let (torn, events) = collect(&path, Some(scan.watermark));
    assert!(torn.torn_tail);
    assert_eq!(events.len(), 1);
    assert_eq!(torn.mode, Mode::Replace);
    bytes.push(1);
    fs::write(&path, bytes).unwrap();
    assert!(read(&path, "source", None, |_| panic!()).is_err());
}

#[test]
fn edits_rebuild_in_final_ordinal_order() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.session");
    let mut cp = initial();
    cp.messages = vec![user("obsolete"), user("kept")].into();
    let first = image(&cp, 1);
    let mut bytes = file_codec::snapshot(&first, &profile()).unwrap();
    fs::write(&path, &bytes).unwrap();
    let start = collect(&path, None).0;
    cp.messages = vec![user("new"), user("kept")].into();
    let edited = image(&cp, 2);
    append(&mut bytes, &first, &edited);
    fs::write(&path, &bytes).unwrap();
    let (scan, events) = collect(&path, Some(start.watermark));
    assert_eq!(scan.mode, Mode::Replace);
    assert_eq!(
        events.iter().map(|e| e.text.as_str()).collect::<Vec<_>>(),
        ["new", "kept"]
    );
    cp.edit(archive::prepare(&cp, "test").unwrap(), Durability::Volatile)
        .unwrap();
    cp.messages.push(user("active"));
    append(&mut bytes, &edited, &image(&cp, 3));
    fs::write(&path, &bytes).unwrap();
    let (scan, events) = collect(&path, Some(scan.watermark));
    assert_eq!(scan.mode, Mode::Replace);
    assert_eq!(events.len(), 3);
    assert!(matches!(events[0].branch_id, BranchIdentity::Archive(_)));
    assert_eq!(events[2].branch_id, BranchIdentity::Active);
    assert_eq!(events[2].text, "active");
}

#[test]
fn imported_compaction_preserves_selected_ancestry_once() {
    let source = br#"{"type":"session","version":3,"id":"source","cwd":"work","timestamp":"created"}
{"type":"message","id":"a","parentId":null,"timestamp":"then","message":{"role":"user","timestamp":1,"content":"first"}}
{"type":"message","id":"b","parentId":"a","timestamp":"then","message":{"role":"user","timestamp":2,"content":"unselected"}}
{"type":"message","id":"c","parentId":"a","timestamp":"then","message":{"role":"user","timestamp":3,"content":"last"}}
{"type":"compaction","id":"d","parentId":"c","timestamp":"then","summary":"compact","firstKeptEntryId":"c","tokensBefore":10}
"#;
    let doc = LegacyDocument::decode(source, "source").unwrap();
    let mut cp = runtime_import::convert(&doc, "scope", Default::default()).unwrap();
    cp.messages.push(user("later"));
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.session");
    for rev in 1..=2 {
        fs::write(
            &path,
            file_codec::snapshot(&image(&cp, rev), &profile()).unwrap(),
        )
        .unwrap();
        let events = collect(&path, None).1;
        assert_eq!(events.len(), 4);
        assert_eq!(events[0].text, "first");
        assert_eq!(events[1].text, "last");
        assert_eq!(events[2].kind, Kind::CompactionSummary);
        assert_eq!(events[3].text, "later");
        cp.edit(archive::prepare(&cp, "test").unwrap(), Durability::Volatile)
            .unwrap();
    }
}

#[test]
fn summary_delta_and_subsequent_append_preserve_distinct_ordinals() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("source.session");
    let mut cp = initial();
    cp.messages.push(user("before"));
    let first = image(&cp, 1);
    let mut bytes = file_codec::snapshot(&first, &profile()).unwrap();
    let context = cp.context.as_mut().unwrap();
    context.frontier = 1;
    context.durable.cut = 1;
    context.durable.kind = sawyer_runtime::context::ViewKind::Compacted;
    context.durable.summary = vec![user("summary")].into();
    context.view = context.durable.clone();
    let compacted = image(&cp, 2);
    append(&mut bytes, &first, &compacted);
    fs::write(&path, &bytes).unwrap();
    let (scan, events) = collect(&path, None);
    assert_eq!(events.len(), 2);
    assert_eq!(events[1].kind, Kind::CompactionSummary);
    cp.messages.push(user("next"));
    append(&mut bytes, &compacted, &image(&cp, 3));
    fs::write(&path, &bytes).unwrap();
    let (scan, events) = collect(&path, Some(scan.watermark));
    assert_eq!(scan.mode, Mode::Append);
    assert_eq!(events.len(), 1);
    assert_eq!((events[0].seq, events[0].text.as_str()), (2, "next"));
    let (_, all) = collect(&path, None);
    assert_eq!(
        all.iter()
            .map(|e| (e.seq, e.text.as_str()))
            .collect::<Vec<_>>(),
        [(0, "before"), (1, "summary"), (2, "next")]
    );
    let mut calls = 0;
    let result = read(&path, "source", None, |_| {
        calls += 1;
        Err("index failed".into())
    });
    assert_eq!(calls, 1);
    assert!(result.unwrap_err().to_string().contains("index failed"));
}
