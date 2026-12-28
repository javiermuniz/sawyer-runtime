use super::platform_listing_tests::{collect as list, facts as image_list_facts};
use super::*;
use crate::{
    checkpoint::Checkpoint,
    protocol::*,
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        test_profile::TestProfile,
    },
};
use std::collections::BTreeMap;
fn initial() -> Checkpoint {
    Checkpoint::new(
        Id("lane".into()),
        "test:chat".into(),
        vec![],
        Limits::default(),
    )
}

#[test]
fn clean_runtime_open_preserves_the_stored_image_and_revision() {
    let root = tempfile::tempdir().unwrap();
    let open_repo = || open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    let repo = open_repo();
    repo.create(initial()).unwrap();
    let revision = repo.snapshot().unwrap().unwrap().revision;
    drop(repo);
    let path = root.path().join(".runtime/chat.session");
    let bytes = fs::read(&path).unwrap();
    let modified = fs::metadata(&path).unwrap().modified().unwrap();
    for _ in 0..2 {
        let repo = open_repo();
        let runtime = repo.runtime().unwrap();
        assert_eq!(repo.snapshot().unwrap().unwrap().revision, revision);
        let stored = repo.read_checkpoint().unwrap().unwrap();
        assert!(Arc::ptr_eq(
            stored.as_arc(),
            &runtime.snapshot_shared().unwrap()
        ));
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(fs::metadata(&path).unwrap().modified().unwrap(), modified);
    }
}

#[test]
fn forged_delete_marker_in_host_is_ignored_and_delete_running_uses_typed_commit_delete() {
    let root = tempfile::tempdir().unwrap();
    let open_repo = || open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    let repo = open_repo();
    let mut cp = initial();
    cp.admit(
        AdmittedControl {
            id: Id("stop".into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "operator".into(),
            kind: ControlKind::Cancel,
        },
        Durability::RestartSafe,
    )
    .unwrap();
    cp.host = serde_json::json!({"_runtime_repository_delete": "stop"}).into();
    assert!(!cp.needs_recovery());
    repo.create(cp).unwrap();
    drop(repo);

    let reopened = open_repo();
    assert_eq!(reopened.mode().unwrap(), Mode::Ready);
    let runtime = reopened.runtime().unwrap();
    assert_eq!(reopened.mode().unwrap(), Mode::Ready);

    reopened
        .delete_running(
            &runtime,
            AdmittedControl {
                id: Id("real-stop".into()),
                lane: Id("lane".into()),
                scope: "test:chat".into(),
                principal: "operator".into(),
                kind: ControlKind::Cancel,
            },
        )
        .unwrap();
    assert_eq!(reopened.mode().unwrap(), Mode::Deleted);
}

#[test]
fn streamed_snapshot_encoding_error_discards_temp_and_allows_retry() {
    let root = tempfile::tempdir().unwrap();
    let repo = open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    let mut cp = initial();
    cp.host = crate::host_value::HostValue::Other(serde_json::json!({}).into());
    assert!(
        matches!(repo.create(cp), Err(Error::Operation(e)) if e.contains("Other cannot hold an object"))
    );
    assert_eq!(repo.mode().unwrap(), Mode::Absent);
    let names = fs::read_dir(root.path().join(".runtime"))
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect::<Vec<_>>();
    assert_eq!(names, [std::ffi::OsString::from("chat.lock")]);
    repo.create(initial()).unwrap();
}

#[test]
fn first_write_failure_after_a_clean_open_fences_the_handle() {
    for (fault, saved) in [
        (Fault::PartialAppend, false),
        (Fault::LostAppendAnswer, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let open_repo = || open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
        let repo = open_repo();
        repo.create(initial()).unwrap();
        drop(repo);
        let fs = Arc::new(FaultFs::default());
        let repo = open_with_fs(
            root.path(),
            Path::new(""),
            "chat",
            Arc::new(TestProfile),
            fs.clone(),
        )
        .unwrap();
        fs.arm(fault);
        let runtime = repo.runtime().unwrap();
        let id = Id("first-prompt".into());
        let prompt = AdmittedControl {
            id: id.clone(),
            lane: Id("lane".into()),
            scope: "test:chat".into(),
            principal: "user".into(),
            kind: ControlKind::Steer(time_message(Role::User, "prompt").into()),
        };
        assert!(matches!(runtime.admit(prompt), Err(Error::Storage(_))));
        assert!(runtime.fenced());
        drop(runtime);
        drop(repo);
        let reopened = open_repo();
        let stored = reopened.read_checkpoint().unwrap().unwrap();
        assert_eq!(
            stored.controls.iter().filter(|c| c.id == id).count(),
            usize::from(saved)
        );
    }
}

#[test]
fn older_version_open_preserves_bytes_and_recovery_replaces_before_any_append() {
    for old in [
        include_bytes!("fixtures/v17.session").as_slice(),
        include_bytes!("fixtures/v18.session").as_slice(),
    ] {
        older_version_open(old);
    }
}

fn older_version_open(old: &[u8]) {
    for fault in [
        None,
        Some(Fault::ImportCommitBefore),
        Some(Fault::ImportCommitAfter),
    ] {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join(".runtime");
        fs::create_dir(&dir).unwrap();
        let path = dir.join("scope.session");
        fs::write(&path, old).unwrap();
        let fs = Arc::new(FaultFs::default());
        let repo = open_with_fs(
            root.path(),
            Path::new(""),
            "scope",
            Arc::new(TestProfile),
            fs.clone(),
        )
        .unwrap();
        let checkpoint = repo.read_checkpoint().unwrap().unwrap();
        assert_eq!(checkpoint.version, crate::protocol::SCHEMA_VERSION);
        assert!(checkpoint.needs_recovery());
        assert_eq!(fs::read(&path).unwrap(), old);
        if let Some(fault) = fault {
            fs.arm(fault);
        }
        let result = repo.runtime();
        assert_eq!(result.is_err(), fault.is_some());
        if fault.is_some() {
            assert_eq!(repo.mode().unwrap(), Mode::Fenced);
        }
        drop(result);
        drop(repo);
        let bytes = fs::read(&path).unwrap();
        let decoded = file_codec::decode(&bytes, &TestProfile).unwrap();
        if fault == Some(Fault::ImportCommitBefore) {
            assert_eq!(bytes, old);
            assert!(decoded.requires_replace);
        } else {
            assert_eq!(decoded.position.snapshot_bytes, bytes.len());
            assert!(!decoded.requires_replace);
            assert_eq!(decoded.image.revision, 3);
        }
        let repo = open(root.path(), Path::new(""), "scope", Arc::new(TestProfile)).unwrap();
        let runtime = repo.runtime().unwrap();
        assert!(runtime
            .snapshot()
            .unwrap()
            .tools
            .iter()
            .any(|tool| matches!(tool.state, crate::checkpoint::ToolState::Uncertain { .. })));
        assert_eq!(repo.snapshot().unwrap().unwrap().revision, 3);
    }
}

struct CountingClock(std::sync::atomic::AtomicU64);

#[test]
fn schema9_image_is_refused_with_source_and_image_bytes_unchanged() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    let image = root.path().join(".runtime/chat.session");
    let old = include_bytes!("fixtures/schema9.session");
    fs::write(&image, old).unwrap();
    let source = root.path().join("chat.jsonl");
    let legacy = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &legacy).unwrap();
    let repo = open_unimported(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::InvalidImage);
    assert!(repo.read_checkpoint().is_err());
    assert!(repo.create(initial()).is_err());
    drop(repo);
    assert!(
        matches!(open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)),
        Err(Error::Operation(message)) if message.contains("unsupported session envelope format"))
    );
    assert_eq!(fs::read(&image).unwrap(), old);
    assert_eq!(fs::read(&source).unwrap(), legacy);
}

#[test]
fn list_exposes_unknown_count_rule_without_losing_time_and_discards_damaged_hint() {
    use crate::repository::footer::{self, FooterCount};
    let root = tempfile::tempdir().unwrap();
    let repo = open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    repo.create(initial()).unwrap();
    drop(repo);
    let path = root.path().join(".runtime/chat.session");
    let mut bytes = fs::read(&path).unwrap();
    let image = file_codec::decode(&bytes, &TestProfile).unwrap().image;
    let end = bytes.len();
    let count = FooterCount {
        rule: u64::MAX,
        value: 123,
    };
    bytes[end - footer::SIZE..]
        .copy_from_slice(&footer::encode(&image, end as u64, count).unwrap());
    for damaged in [false, true] {
        if damaged {
            bytes[end - footer::SIZE + 72] ^= 1;
        }
        fs::write(&path, &bytes).unwrap();
        let mut observations = 0;
        let _: ControlFlow<()> = visit_images(root.path(), &TestProfile.format(), |row| {
            observations += 1;
            assert_eq!(row.count, (!damaged).then_some(count));
            let (_, time) = row.header.unwrap();
            if damaged {
                assert!(matches!(time, ListTime::File(_)));
            } else {
                assert_eq!(time, ListTime::Footer(image.changed_secs));
            }
            ControlFlow::Continue(())
        })
        .unwrap();
        assert_eq!(observations, 1);
        let _: ControlFlow<()> = visit_list(root.path(), &TestProfile, |row| {
            assert_eq!(row.count, (!damaged).then_some(count));
            ControlFlow::Continue(())
        })
        .unwrap();
        let repo = open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
        assert_eq!(repo.mode().unwrap(), Mode::Ready);
        drop(repo);
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn neutral_image_names_do_not_discover_or_open_the_old_suffix() {
    let root = tempfile::tempdir().unwrap();
    let repo = open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    repo.create(initial()).unwrap();
    drop(repo);
    let image = root.path().join(".runtime/chat.session");
    let bytes = fs::read(&image).unwrap();
    let old = root.path().join(".runtime/chat.chat");
    fs::rename(&image, &old).unwrap();
    assert!(image_list_facts(root.path(), &TestProfile.format())
        .unwrap()
        .is_empty());
    assert!(list(root.path(), &TestProfile).unwrap().rows.is_empty());
    let repo = open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::Absent);
    assert_eq!(fs::read(&old).unwrap(), bytes);
    assert!(!image.exists());
    drop(repo);

    // Development images with the old suffix no longer shadow a legacy source.
    // Classification alone must leave both inputs untouched.
    let source = root.path().join("chat.jsonl");
    let legacy = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &legacy).unwrap();
    let repo = open_unimported(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::Legacy);
    assert_eq!(fs::read(&source).unwrap(), legacy);
    assert_eq!(fs::read(&old).unwrap(), bytes);
    assert!(!image.exists());
}

#[test]
fn neutral_temp_prefix_keeps_identity_isolation() {
    let prefix = temp_prefix("one");
    assert!(prefix.starts_with(".agent-runtime-"));
    assert!(prefix.ends_with('-'));
    assert_ne!(prefix, temp_prefix("two"));
    assert_eq!(prefix, temp_prefix("one"));
}

impl crate::repository::Clock for CountingClock {
    fn seconds(&self) -> u64 {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst)
    }
}
#[test]
fn maintenance_writes_keep_conversation_time_and_do_not_sample_clock() {
    let root = tempfile::tempdir().unwrap();
    let clock = Arc::new(CountingClock(std::sync::atomic::AtomicU64::new(100)));
    let fault_fs = Arc::new(FaultFs::default());
    let repo = open_with_test_clock_and_fs(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
        fault_fs.clone(),
    )
    .unwrap();
    repo.create(initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    let owner = runtime.claim().unwrap();
    runtime
        .transaction(|cp| {
            *cp.host.inline_mut("setting").unwrap() = serde_json::json!(1);
            Ok(())
        })
        .unwrap();
    drop(owner);
    assert_eq!(clock.0.load(std::sync::atomic::Ordering::SeqCst), 101);
    assert_eq!(
        list(root.path(), &TestProfile).unwrap().rows[0].time,
        Some(ListTime::Footer(100))
    );
}
#[test]
fn list_snapshot_and_noop_transaction_sample_no_clock_and_write_nothing() {
    let root = tempfile::tempdir().unwrap();
    let clock = Arc::new(CountingClock(std::sync::atomic::AtomicU64::new(100)));
    let fault_fs = Arc::new(FaultFs::default());
    let repo = open_with_test_clock_and_fs(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
        fault_fs.clone(),
    )
    .unwrap();
    repo.create(initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    let path = root.path().join(".runtime/chat.session");
    let before = fs::read(&path).unwrap();
    let calls = clock.0.load(std::sync::atomic::Ordering::SeqCst);
    runtime.transaction(|_| Ok(())).unwrap();
    repo.snapshot().unwrap();
    assert_eq!(
        list(root.path(), &TestProfile).unwrap().rows[0].time,
        Some(ListTime::Footer(calls - 1))
    );
    assert_eq!(clock.0.load(std::sync::atomic::Ordering::SeqCst), calls);
    assert_eq!(fs::read(path).unwrap(), before);
}

#[test]
fn zero_filled_footer_preserves_content_then_next_append_restores_hint() {
    use std::time::{Duration, UNIX_EPOCH};
    let root = tempfile::tempdir().unwrap();
    let clock = Arc::new(CountingClock(std::sync::atomic::AtomicU64::new(100)));
    let fault_fs = Arc::new(FaultFs::default());
    let repo = open_with_test_clock_and_fs(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
        fault_fs.clone(),
    )
    .unwrap();
    repo.create(initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    let owner = runtime.claim().unwrap();
    drop(owner);
    let expected = runtime.snapshot_shared().unwrap();
    drop(runtime);
    drop(repo);
    let path = root.path().join(".runtime/chat.session");
    let mut damaged = fs::read(&path).unwrap();
    let end = damaged.len();
    damaged[end - crate::repository::footer::SIZE..].fill(0);
    fs::write(&path, &damaged).unwrap();
    File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_times(std::fs::FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(50)))
        .unwrap();
    assert_eq!(
        list(root.path(), &TestProfile).unwrap().rows[0].time,
        Some(ListTime::File(50))
    );
    let calls = clock.0.load(std::sync::atomic::Ordering::SeqCst);
    let repo = open_with_test_clock(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
    )
    .unwrap();
    assert!(repo.take_diagnostics().unwrap().is_empty());
    let image = repo.snapshot().unwrap().unwrap();
    let Body::Live(live) = image.body else {
        panic!("live")
    };
    assert_eq!(&*live.checkpoint, &*expected);
    assert_eq!(fs::read(&path).unwrap(), damaged);
    assert_eq!(clock.0.load(std::sync::atomic::Ordering::SeqCst), calls);
    let runtime = repo.runtime().unwrap();
    assert_eq!(fs::read(&path).unwrap(), damaged);
    let _owner = runtime.claim().unwrap();
    let written = fs::read(&path).unwrap();
    assert!(
        written.starts_with(&damaged),
        "the next real commit appends a valid footer"
    );
    assert_eq!(
        list(root.path(), &TestProfile).unwrap().rows[0].time,
        Some(ListTime::Footer(100))
    );
}

#[test]
fn platform_compaction_cadence_appends_past_threshold_until_accepted_summary() {
    use crate::context::ContextAnswer;
    use crate::repository::import_test_profile::{ImportFault, ImportProfile};
    let root = tempfile::tempdir().unwrap();
    let profile = Arc::new(ImportProfile(ImportFault::None));
    let repo = open(root.path(), Path::new(""), "chat", profile.clone()).unwrap();
    let mut cp = initial();
    let message = Message {
        id: Id("message".into()),
        role: Role::User,
        content: vec![Content::Text("hello".into())],
        metadata: Default::default(),
    };
    cp.messages.push(message.clone());
    let mut assistant = message.clone();
    assistant.role = Role::Assistant;
    cp.messages.push(assistant);
    cp.configure_context(vec![], 1).unwrap();
    repo.create(cp).unwrap();
    let path = root.path().join(".runtime/chat.session");
    let read = || file_codec::decode(&fs::read(&path).unwrap(), &*profile).unwrap();
    let base = read().position.snapshot_bytes;
    let runtime = repo.runtime().unwrap();
    for _ in 0..12 {
        runtime
            .transaction(|cp| {
                cp.limits.rounds += 1;
                Ok(())
            })
            .unwrap();
    }
    let owner = runtime.claim().unwrap();
    let crate::checkpoint::Effect::PrepareContext(request) = owner.advance().unwrap() else {
        panic!("context request")
    };
    let intent = read().position;
    assert_eq!(intent.snapshot_bytes, base);
    assert!(intent.replace_due());
    assert!(runtime
        .transaction(|cp| cp.context_result(
            &request,
            ContextAnswer::Compacted {
                start: 0,
                cut: 1,
                summary: vec![message]
            }
        ))
        .unwrap());
    let compacted = read().position;
    assert_eq!(compacted.snapshot_bytes, compacted.valid_bytes);
    runtime
        .transaction(|cp| {
            cp.limits.rounds += 1;
            Ok(())
        })
        .unwrap();
    let next = read().position;
    assert_eq!(next.snapshot_bytes, compacted.snapshot_bytes);
    assert!(next.valid_bytes > next.snapshot_bytes);
}

// Real byte offsets, separate from the trace driver's model-sized positions.
#[test]
fn footer_offsets_follow_create_append_replacement_and_both_recovery_shapes() {
    fn check(path: &Path) -> (Vec<u8>, Position) {
        let bytes = fs::read(path).unwrap();
        let header = file_codec::read_header(bytes.as_slice(), &TestProfile.format()).unwrap();
        let footer = crate::repository::footer::decode(
            &bytes[bytes.len() - crate::repository::footer::SIZE..],
            &header,
            bytes.len() as u64,
        )
        .unwrap();
        assert_eq!(footer.end_offset, fs::metadata(path).unwrap().len());
        let decoded = file_codec::decode(&bytes, &TestProfile).unwrap();
        assert_eq!(footer.revision, decoded.image.revision);
        assert!(!decoded.torn);
        (bytes, decoded.position)
    }
    let root = tempfile::tempdir().unwrap();
    let clock = Arc::new(CountingClock(std::sync::atomic::AtomicU64::new(100)));
    let fault_fs = Arc::new(FaultFs::default());
    let repo = open_with_test_clock_and_fs(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
        fault_fs.clone(),
    )
    .unwrap();
    repo.create(initial()).unwrap();
    let path = root.path().join(".runtime/chat.session");
    let (_, position) = check(&path);
    assert_eq!(position.snapshot_bytes, position.valid_bytes);
    let runtime = repo.runtime().unwrap();
    let (_, mut position) = check(&path);
    let mut appended = 0;
    let mut replaced = false;
    // A small real transaction repeated until the real byte threshold is hit.
    for _ in 0..100 {
        let old = position;
        runtime
            .transaction(|cp| {
                cp.limits.rounds += 1;
                Ok(())
            })
            .unwrap();
        let (_, next) = check(&path);
        if old.replace_due() {
            assert_eq!(next.valid_bytes, next.snapshot_bytes);
            replaced = true;
            break;
        }
        assert_eq!(next.snapshot_bytes, old.snapshot_bytes);
        assert!(next.valid_bytes > old.valid_bytes);
        appended += 1;
        position = next;
    }
    assert!(replaced && appended > 0);
    let (before, _) = check(&path);
    fault_fs.arm(Fault::PartialAppend);
    assert!(runtime
        .transaction(|cp| {
            cp.limits.rounds += 1;
            Ok(())
        })
        .is_err());
    assert!(fs::metadata(&path).unwrap().len() > before.len() as u64);
    drop(runtime);
    repo.reload().unwrap();
    assert_eq!(fs::read(&path).unwrap(), before);
    // Truncation changed mtime, but the last complete footer remains the hint.
    let (_, position) = check(&path);
    let runtime = repo.runtime().unwrap();
    let (after, next) = check(&path);
    assert_eq!(after, before);
    assert_eq!(next, position);
    drop(runtime);
    drop(repo);
    let mut damaged = after;
    let end = damaged.len();
    damaged[end - crate::repository::footer::SIZE..].fill(0);
    fs::write(&path, &damaged).unwrap();
    let repo = open_with_test_clock(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock,
    )
    .unwrap();
    assert_eq!(fs::read(&path).unwrap(), damaged);
    let runtime = repo.runtime().unwrap();
    assert_eq!(fs::read(&path).unwrap(), damaged);
    let _owner = runtime.claim().unwrap();
    let (final_bytes, _) = check(&path);
    assert!(final_bytes.starts_with(&damaged));
}

#[test]
fn open_does_not_create_an_absent_anchor() -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let missing = root.path().join("missing");
    assert!(matches!(
        open(&missing, Path::new(""), "chat", Arc::new(TestProfile)),
        Err(Error::Storage(_))
    ));
    assert!(!missing.exists());
    Ok(())
}
#[test]
fn unknown_directory_sync_is_repeated_before_the_first_checkpoint_commit(
) -> Result<(), Box<dyn std::error::Error>> {
    let root = tempfile::tempdir()?;
    let anchor = fs::canonicalize(root.path())?;
    let relative = Path::new("A/B");
    let destination = anchor.join(relative).join(".runtime/chat.session");
    let mut first = vec![];
    let failed = open_unimported_with_sync(
        &anchor,
        relative,
        "chat",
        Arc::new(TestProfile),
        |directory| {
            directory.sync_with(|path| {
                assert!(!destination.exists());
                first.push(path.to_owned());
                if path == anchor {
                    Err(io::Error::other("sync completed but acknowledgment lost"))
                } else {
                    Ok(())
                }
            })
        },
    );
    assert!(failed.is_err());
    assert!(!destination.exists());
    let mut retry = vec![];
    let repo = open_unimported_with_sync(
        &anchor,
        relative,
        "chat",
        Arc::new(TestProfile),
        |directory| {
            directory.sync_with(|path| {
                assert!(!destination.exists());
                retry.push(path.to_owned());
                Ok(())
            })
        },
    )?;
    assert_eq!(
        first,
        vec![anchor.join("A/B"), anchor.join("A"), anchor.clone()]
    );
    assert_eq!(
        retry,
        [
            first.clone(),
            vec![
                anchor.join("A/B/.runtime"),
                anchor.join("A/B"),
                anchor.join("A"),
                anchor
            ]
        ]
        .concat()
    );
    repo.create(initial())?;
    assert!(destination.exists());
    repo.runtime()?.snapshot()?;
    Ok(())
}
#[cfg(unix)]
#[test]
fn store_does_not_read_an_ancestor_above_its_durable_anchor(
) -> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir()?;
    let anchor = root.path().join("anchor");
    fs::create_dir(&anchor)?;
    let previous = fs::metadata(root.path())?.permissions();
    fs::set_permissions(root.path(), fs::Permissions::from_mode(0o311))?;
    let result = open(&anchor, Path::new("lane"), "chat", Arc::new(TestProfile)).and_then(|repo| {
        repo.create(initial())?;
        repo.runtime()?.admit(AdmittedControl {
            id: Id("pause".into()),
            lane: Id("lane".into()),
            scope: "test:chat".into(),
            principal: "operator".into(),
            kind: ControlKind::Pause,
        })
    });
    fs::set_permissions(root.path(), previous)?;
    assert_eq!(result?.durability, Durability::RestartSafe);
    Ok(())
}

#[test]
fn foreign_profile_or_version_and_old_schema_are_invalid_images_never_legacy() {
    let image = Envelope {
        changed_secs: 0,
        schema: SCHEMA,
        profile: TestProfile.format(),
        identity: "chat".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            checkpoint: initial().into(),
            display: serde_json::json!({"id":"chat"}),
        })),
    };
    // Build valid checksum envelopes with deliberately unsupported schema/tag.
    // The native open must reject their meaning, not fall back to the JSONL.
    for variant in 0..7 {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(".runtime")).unwrap();
        let source = serde_json::to_vec(&initial()).unwrap();
        fs::write(root.path().join("chat.jsonl"), &source).unwrap();
        let mut header = serde_json::to_value(image.header(&TestProfile).unwrap()).unwrap();
        let mut payload = serde_json::to_value(&image).unwrap();
        for value in [&mut header, &mut payload] {
            match variant {
                0 => value["profile"]["name"] = serde_json::json!("another.consumer"),
                1 => value["profile"]["version"] = serde_json::json!(2),
                2 => {
                    value["schema"] = serde_json::json!(4);
                    value.as_object_mut().unwrap().remove("profile");
                }
                3 => value["schema"] = serde_json::json!(5),
                5 => value["schema"] = serde_json::json!(6),
                6 => value["schema"] = serde_json::json!(7),
                _ => {}
            }
        }
        if variant == 4 {
            payload["body"]["data"]["checkpoint"]["version"] = serde_json::json!(16);
        }
        let header = serde_json::to_vec(&header).unwrap();
        let payload = serde_json::to_vec(&payload).unwrap();
        let mut bytes = image.encode(&TestProfile).unwrap()[..8].to_vec();
        bytes.extend_from_slice(&(header.len() as u32).to_le_bytes());
        bytes.extend(header);
        bytes.extend(Sha256::digest(&bytes));
        bytes.extend_from_slice(&(payload.len() as u64).to_le_bytes());
        bytes.extend(Sha256::digest(&payload));
        bytes.extend(payload);
        bytes.extend([0; crate::repository::footer::SIZE]);
        let path = root.path().join(".runtime/chat.session");
        fs::write(&path, &bytes).unwrap();
        assert!(open(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).is_err());
        let repo =
            open_for_delete(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
        assert_eq!(repo.mode().unwrap(), Mode::InvalidImage);
        assert!(repo.import().is_err());
        assert_eq!(fs::read(root.path().join("chat.jsonl")).unwrap(), source);
        assert_eq!(fs::read(path).unwrap(), bytes);
    }
}

#[test]
fn import_only_cleanup_keeps_original_bytes_when_unlink_fails() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.jsonl");
    let original = b"original complete legacy input\n";
    fs::write(&path, original).unwrap();
    let fault_fs = FaultFs::armed(Fault::Unlink);
    let result = cleanup_source(
        &fault_fs,
        &path,
        ".test-import-",
        SourceCleanup::ImportCallOnly,
    );
    // First assertion pins the old destructive effect, not merely its error.
    assert_eq!(
        fs::read(&path).unwrap(),
        original,
        "surviving source bytes changed"
    );
    assert!(result.is_err());
}

#[test]
fn retry_cleanup_still_erases_payload_when_unlink_fails() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.jsonl");
    fs::write(&path, b"chat payload").unwrap();
    let fault_fs = FaultFs::armed(Fault::Unlink);
    cleanup_source(
        &fault_fs,
        &path,
        ".test-import-",
        SourceCleanup::RetryAtOpen,
    )
    .unwrap();
    assert_eq!(fs::read(&path).unwrap(), b"");
}

#[test]
fn import_only_cleanup_sync_failure_keeps_visible_name_absent() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.jsonl");
    fs::write(&path, b"legacy payload").unwrap();
    let fault_fs = FaultFs::armed(Fault::SourceDirectorySync);
    let result = cleanup_source(
        &fault_fs,
        &path,
        ".test-import-",
        SourceCleanup::ImportCallOnly,
    );
    assert!(result.is_err());
    assert!(!path.exists());
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 0);
}

#[test]
fn import_only_cleanup_removes_only_the_selected_source() {
    let root = tempfile::tempdir().unwrap();
    let selected = root.path().join("selected.jsonl");
    let other = root.path().join("other.jsonl");
    fs::write(&selected, b"selected payload").unwrap();
    fs::write(&other, b"unbound payload").unwrap();
    cleanup_source(
        &NativeFs,
        &selected,
        ".test-import-",
        SourceCleanup::ImportCallOnly,
    )
    .unwrap();
    assert!(!selected.exists());
    assert_eq!(fs::read(&other).unwrap(), b"unbound payload");
}

#[cfg(windows)]
#[test]
fn import_only_cleanup_keeps_bytes_with_a_delete_denied_handle() {
    use std::os::windows::fs::OpenOptionsExt;
    use windows_sys::Win32::Storage::FileSystem::{FILE_SHARE_READ, FILE_SHARE_WRITE};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.jsonl");
    fs::write(&path, b"held payload").unwrap();
    let handle = OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE)
        .open(&path)
        .unwrap();
    let result = cleanup_source(
        &NativeFs,
        &path,
        ".test-import-",
        SourceCleanup::ImportCallOnly,
    );
    assert!(result.is_err());
    assert_eq!(fs::read(&path).unwrap(), b"held payload");
    drop(handle);
}

fn import_profile() -> Arc<dyn Profile> {
    Arc::new(crate::repository::import_test_profile::ImportProfile(
        crate::repository::import_test_profile::ImportFault::None,
    ))
}
#[test]
fn import_call_failed_unlink_logs_once_and_three_opens_keep_original_source() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("chat.jsonl");
    let bytes = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &bytes).unwrap();
    let repo = open_with_fs(
        root.path(),
        Path::new(""),
        "chat",
        import_profile(),
        FaultFs::armed(Fault::Unlink),
    )
    .unwrap();
    assert_eq!(fs::read(&source).unwrap(), bytes);
    assert_eq!(repo.take_diagnostics().unwrap().len(), 1);
    assert_eq!(repo.mode().unwrap(), Mode::Ready);
    drop(repo);
    for _ in 0..3 {
        let repo = open(root.path(), Path::new(""), "chat", import_profile()).unwrap();
        assert!(repo.take_diagnostics().unwrap().is_empty());
        assert_eq!(fs::read(&source).unwrap(), bytes);
    }
}

#[test]
fn import_only_public_delete_and_absent_clear_refuse_without_changing_history() {
    for mode in [Mode::Ready, Mode::Legacy, Mode::InvalidImage, Mode::Absent] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("chat.jsonl");
        let image = root.path().join(".runtime/chat.session");
        let bytes = serde_json::to_vec(&initial()).unwrap();
        if mode != Mode::Absent {
            fs::write(&source, &bytes).unwrap();
        }
        if mode == Mode::Ready {
            drop(
                open_with_fs(
                    root.path(),
                    Path::new(""),
                    "chat",
                    import_profile(),
                    FaultFs::armed(Fault::Unlink),
                )
                .unwrap(),
            );
        } else if mode == Mode::InvalidImage {
            fs::create_dir_all(image.parent().unwrap()).unwrap();
            fs::write(&image, b"corrupt canonical image").unwrap();
        }
        let before_source = read_optional(&source).unwrap();
        let before_image = read_optional(&image).unwrap();
        let repo = open_for_delete(root.path(), Path::new(""), "chat", import_profile()).unwrap();
        assert_eq!(repo.mode().unwrap(), mode);
        assert!(
            repo.delete_dormant().is_err(),
            "delete admitted in {mode:?}"
        );
        if mode == Mode::Absent {
            assert!(repo.clear_absent().is_err());
        }
        assert_eq!(read_optional(&source).unwrap(), before_source);
        assert_eq!(read_optional(&image).unwrap(), before_image);
        assert_eq!(repo.mode().unwrap(), mode);
    }
}
#[test]
fn import_call_uncertain_unlink_keeps_restored_original_on_three_opens() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("chat.jsonl");
    let bytes = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &bytes).unwrap();
    let repo = open_with_fs(
        root.path(),
        Path::new(""),
        "chat",
        import_profile(),
        FaultFs::armed(Fault::SourceDirectorySync),
    )
    .unwrap();
    assert!(!source.exists());
    assert_eq!(repo.take_diagnostics().unwrap().len(), 1);
    drop(repo);
    // Visible observation only; does not claim to simulate a power loss.
    drop(open(root.path(), Path::new(""), "chat", import_profile()).unwrap());
    assert!(!source.exists());
    // Explicit namespace rollback fixture: the crash model covers ordering.
    fs::write(&source, &bytes).unwrap();
    for _ in 0..3 {
        let repo = open(root.path(), Path::new(""), "chat", import_profile()).unwrap();
        assert!(repo.take_diagnostics().unwrap().is_empty());
        assert_eq!(fs::read(&source).unwrap(), bytes);
    }
}
#[test]
fn import_call_prefix_retains_the_whole_source_without_a_sibling() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("chat.jsonl");
    let mut bytes = serde_json::to_vec(&initial()).unwrap();
    bytes.extend(b"\nTORN");
    fs::write(&source, &bytes).unwrap();
    let repo = open(root.path(), Path::new(""), "chat", import_profile()).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::Ready);
    assert!(repo.take_diagnostics().unwrap().is_empty());
    assert_eq!(fs::read(&source).unwrap(), bytes);
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 2); // original + .runtime
    let observation = crate::repository::last_import_observer().unwrap().observe();
    assert!(!observation.complete && !observation.open && !observation.eligible);
}
#[test]
fn import_call_errors_and_unwind_expire_permission_without_removing_source() {
    use crate::repository::import_test_profile::{ImportFault, ImportProfile};
    for fault in [
        ImportFault::Convert,
        ImportFault::Validate,
        ImportFault::PanicConvert,
    ] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("chat.jsonl");
        let bytes = serde_json::to_vec(&initial()).unwrap();
        fs::write(&source, &bytes).unwrap();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            open(
                root.path(),
                Path::new(""),
                "chat",
                Arc::new(ImportProfile(fault)),
            )
        }));
        if fault == ImportFault::PanicConvert {
            assert!(result.is_err());
        } else {
            assert!(result.unwrap().is_err());
        }
        let observation = crate::repository::last_import_observer().unwrap().observe();
        assert!(!observation.open && !observation.eligible);
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert!(!root.path().join(".runtime/chat.session").exists());
        // The real open's stack unwinding also released the native lease.
        drop(open_unimported(root.path(), Path::new(""), "chat", import_profile()).unwrap());
    }
    for fault in [Fault::ImportCommitBefore, Fault::ImportCommitAfter] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("chat.jsonl");
        let bytes = serde_json::to_vec(&initial()).unwrap();
        fs::write(&source, &bytes).unwrap();
        assert!(open_with_fs(
            root.path(),
            Path::new(""),
            "chat",
            import_profile(),
            FaultFs::armed(fault),
        )
        .is_err());
        let observation = crate::repository::last_import_observer().unwrap().observe();
        assert!(!observation.open && !observation.eligible);
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert_eq!(
            root.path().join(".runtime/chat.session").exists(),
            fault == Fault::ImportCommitAfter
        );
        if fault == Fault::ImportCommitAfter {
            let repo = open(root.path(), Path::new(""), "chat", import_profile()).unwrap();
            assert!(repo.take_diagnostics().unwrap().is_empty());
            assert_eq!(fs::read(&source).unwrap(), bytes);
        }
    }
}

fn selected_source(path: &Path, root: &Path) -> SelectedSource {
    SelectedSource {
        path: path.into(),
        removal: SourceRemoval::WithinSessionsRoot(root.into()),
        require_import: true,
    }
}
#[test]
fn selected_external_import_is_retained_and_second_explicit_open_refuses() {
    let root = tempfile::tempdir().unwrap();
    let sessions = root.path().join("sessions");
    fs::create_dir(&sessions).unwrap();
    let source = root.path().join("external.jsonl");
    let bytes = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &bytes).unwrap();
    // No source-side sweep: even a matching name here was not created by us.
    let unowned = root
        .path()
        .join(format!("{}foreign.tmp", temp_prefix("chat")));
    fs::write(&unowned, b"not owned").unwrap();
    let repo = open_selected(
        &sessions,
        Path::new(""),
        "chat",
        import_profile(),
        selected_source(&source, &sessions),
    )
    .unwrap();
    assert!(repo.take_diagnostics().unwrap().is_empty());
    assert_eq!(fs::read(&source).unwrap(), bytes);
    assert_eq!(fs::read(&unowned).unwrap(), b"not owned");
    drop(repo);
    let image_path = sessions.join(".runtime/chat.session");
    let image = fs::read(&image_path).unwrap();
    assert!(matches!(
        open_selected(
            &sessions,
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, &sessions)
        ),
        Err(OpenError::Failure(Error::Conflict))
    ));
    assert_eq!(fs::read(&image_path).unwrap(), image);
    assert_eq!(fs::read(&source).unwrap(), bytes);
}
#[test]
fn selected_internal_import_removes_only_its_bound_file_and_keeps_recovery_copy() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("recovered-chat.jsonl");
    let original = root.path().join("chat.jsonl");
    let bytes = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &bytes).unwrap();
    fs::write(&original, &bytes).unwrap();
    drop(
        open_selected(
            root.path(),
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, root.path()),
        )
        .unwrap(),
    );
    assert!(!source.exists());
    assert_eq!(fs::read(&original).unwrap(), bytes);
    drop(open(root.path(), Path::new(""), "chat", import_profile()).unwrap());
    assert_eq!(fs::read(&original).unwrap(), bytes);
}
#[test]
fn selected_unreadable_empty_and_wrong_identity_sources_never_install() {
    for bytes in [
        vec![],
        b"not a header".to_vec(),
        serde_json::to_vec(&Checkpoint::new(
            Id("lane".into()),
            "test:other".into(),
            vec![],
            Limits::default(),
        ))
        .unwrap(),
    ] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("source.jsonl");
        fs::write(&source, &bytes).unwrap();
        assert!(open_selected(
            root.path(),
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, root.path())
        )
        .is_err());
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert!(!root.path().join(".runtime/chat.session").exists());
    }
}
#[test]
fn source_removal_path_check_is_conservative_and_accepts_a_relative_root() {
    let cwd = std::env::current_dir().unwrap();
    let root = tempfile::tempdir_in(&cwd).unwrap();
    let source = root.path().join("source.jsonl");
    fs::write(&source, b"source").unwrap();
    let relative = root.path().strip_prefix(&cwd).unwrap();
    assert!(SourceRemoval::WithinSessionsRoot(relative.into()).permits(&source));
    assert!(
        SourceRemoval::WithinSessionsRoot(relative.into()).permits(&relative.join("source.jsonl"))
    );
    assert!(!SourceRemoval::WithinSessionsRoot(root.path().join("missing")).permits(&source));
    assert!(!SourceRemoval::WithinSessionsRoot(root.path().into())
        .permits(&root.path().join("missing")));
    assert!(!SourceRemoval::WithinSessionsRoot(root.path().into()).permits(root.path()));
    let other = tempfile::tempdir().unwrap();
    assert!(!SourceRemoval::WithinSessionsRoot(other.path().into()).permits(&source));
    let bytes = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &bytes).unwrap();
    drop(
        open_selected(
            relative,
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, relative),
        )
        .unwrap(),
    );
    assert!(!source.exists());
}
#[cfg(unix)]
#[test]
fn source_removal_resolves_root_and_parent_links_but_keeps_leaf_links() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let real = root.path().join("real");
    let alias = root.path().join("sessions");
    let outside = root.path().join("outside");
    fs::create_dir(&real).unwrap();
    fs::create_dir(&outside).unwrap();
    symlink(&real, &alias).unwrap();
    let bytes = serde_json::to_vec(&initial()).unwrap();
    fs::write(real.join("source.jsonl"), &bytes).unwrap();
    let source = alias.join("source.jsonl");
    assert!(SourceRemoval::WithinSessionsRoot(alias.clone()).permits(&source));
    drop(
        open_selected(
            &real,
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, &alias),
        )
        .unwrap(),
    );
    assert!(!source.exists());
    fs::write(real.join("target.jsonl"), &bytes).unwrap();
    symlink(real.join("target.jsonl"), real.join("leaf.jsonl")).unwrap();
    assert!(!SourceRemoval::WithinSessionsRoot(alias.clone()).permits(&real.join("leaf.jsonl")));
    symlink(&outside, real.join("out")).unwrap();
    fs::write(outside.join("external.jsonl"), &bytes).unwrap();
    assert!(!SourceRemoval::WithinSessionsRoot(alias).permits(&real.join("out/external.jsonl")));
}

#[test]
fn caller_selected_source_requires_import_only_cleanup_policy() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("selected.jsonl");
    let bytes = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &bytes).unwrap();
    let result = open_selected(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        selected_source(&source, root.path()),
    );
    assert!(
        result.is_err(),
        "caller-selected source accepted retry-at-open cleanup"
    );
    assert_eq!(fs::read(&source).unwrap(), bytes);
    assert!(!root.path().join(".runtime/chat.session").exists());
}

#[cfg(unix)]
#[test]
fn selected_import_keeps_leaf_links_and_sources_under_outside_parent_links() {
    use std::os::unix::fs::symlink;
    for leaf_link in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let bytes = serde_json::to_vec(&initial()).unwrap();
        let target = if leaf_link {
            root.path().join("target.jsonl")
        } else {
            outside.path().join("target.jsonl")
        };
        fs::write(&target, &bytes).unwrap();
        let source = if leaf_link {
            let source = root.path().join("source.jsonl");
            symlink(&target, &source).unwrap();
            source
        } else {
            symlink(outside.path(), root.path().join("alias")).unwrap();
            root.path().join("alias/target.jsonl")
        };
        let repo = open_selected(
            root.path(),
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, root.path()),
        )
        .unwrap();
        assert!(repo.take_diagnostics().unwrap().is_empty());
        assert_eq!(fs::read(&source).unwrap(), bytes);
        assert_eq!(fs::read(&target).unwrap(), bytes);
    }
}

#[test]
fn bounded_hint_reader_handles_live_append_truncate_and_replacement_interleavings() {
    use std::io::{Seek, SeekFrom};
    struct Interleaved<'a> {
        file: File,
        after_seek: bool,
        action: Option<Box<dyn FnOnce() + 'a>>,
        read: usize,
        seeks: usize,
    }
    impl Read for Interleaved<'_> {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            let n = self.file.read(buf)?;
            self.read += n;
            Ok(n)
        }
    }
    impl Seek for Interleaved<'_> {
        fn seek(&mut self, offset: SeekFrom) -> io::Result<u64> {
            self.seeks += 1;
            if !self.after_seek {
                self.action.take().unwrap()();
            }
            let result = self.file.seek(offset);
            if self.after_seek {
                self.action.take().unwrap()();
            }
            result
        }
    }
    for case in [
        "append_before_seek",
        "append_after_seek",
        "partial_before_seek",
        "partial_after_seek",
        "truncate_after_seek",
        "replace_before_seek",
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("chat.session");
        let first = Envelope {
            changed_secs: 100,
            schema: SCHEMA,
            profile: TestProfile.format(),
            identity: "chat".into(),
            revision: 1,
            body: Body::Live(Box::new(Live {
                checkpoint: initial().into(),
                display: serde_json::json!({"id":"chat"}),
            })),
        };
        let mut second = first.clone();
        second.changed_secs = 200;
        second.revision = 2;
        let Body::Live(ref mut live) = second.body else {
            panic!("live")
        };
        live.checkpoint.limits.rounds += 1;
        let base = file_codec::snapshot(&first, &TestProfile).unwrap();
        let frame = file_codec::append(
            &first,
            &second,
            Position {
                revision: 1,
                snapshot_bytes: base.len(),
                valid_bytes: base.len(),
            },
            &TestProfile,
        )
        .unwrap();
        let is_truncate = case == "truncate_after_seek";
        fs::write(
            &path,
            if is_truncate {
                [base.as_slice(), frame.as_slice()].concat()
            } else {
                base.clone()
            },
        )
        .unwrap();
        let header = first.header(&TestProfile).unwrap();
        let header_read = 44 + serde_json::to_vec(&header).unwrap().len();
        let file = File::open(&path).unwrap();
        let action = || match case {
            "truncate_after_seek" => File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_len(base.len() as u64)
                .unwrap(),
            "replace_before_seek" => {
                let mut temp = tempfile::NamedTempFile::new_in(root.path()).unwrap();
                temp.write_all(&file_codec::snapshot(&second, &TestProfile).unwrap())
                    .unwrap();
                durable_file::replace(temp, &path).unwrap();
            }
            _ => {
                let bytes = if case.starts_with("partial") {
                    &frame[..frame.len() - 1]
                } else {
                    &frame
                };
                File::options()
                    .append(true)
                    .open(&path)
                    .unwrap()
                    .write_all(bytes)
                    .unwrap();
            }
        };
        let mut reader = Interleaved {
            file,
            after_seek: case.ends_with("after_seek"),
            action: Some(Box::new(action)),
            read: 0,
            seeks: 0,
        };
        let (_, hint) = read_header_footer(&mut reader, "chat", &TestProfile.format()).unwrap();
        let expected = match case {
            "append_before_seek" => Some(200),
            "partial_before_seek" | "truncate_after_seek" => None,
            _ => Some(100),
        };
        assert_eq!(hint.map(|v| v.changed_secs), expected, "{case}");
        assert_eq!(reader.seeks, 1, "{case}");
        assert_eq!(
            reader.read,
            header_read
                + if is_truncate {
                    0
                } else {
                    crate::repository::footer::SIZE
                },
            "{case}"
        );
    }
}

fn time_input(runtime: &crate::store::Runtime, kind: ControlKind, id: &str) {
    runtime
        .admit(AdmittedControl {
            id: Id(id.into()),
            lane: Id("lane".into()),
            scope: "test:chat".into(),
            principal: "user".into(),
            kind,
        })
        .unwrap();
}
fn time_message(role: Role, text: &str) -> Message {
    Message {
        id: Id(text.into()),
        role,
        content: vec![Content::Text(text.into())],
        metadata: Default::default(),
    }
}
fn time_recovery_case(partial: bool) {
    use crate::checkpoint::Effect;
    let root = tempfile::tempdir().unwrap();
    let clock = Arc::new(CountingClock(std::sync::atomic::AtomicU64::new(100)));
    let fault_fs = Arc::new(FaultFs::default());
    let repo = open_with_test_clock_and_fs(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
        fault_fs.clone(),
    )
    .unwrap();
    repo.create(initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    time_input(
        &runtime,
        ControlKind::Steer(time_message(Role::User, "prompt").into()),
        "prompt",
    );
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    assert_eq!(repo.snapshot().unwrap().unwrap().changed_secs, 101);
    if partial {
        runtime
            .transaction(|cp| {
                cp.model_failure(
                    &operation,
                    ModelFailure {
                        message: "lost stream".into(),
                        transient: true,
                        output_started: true,
                        partial: Some(time_message(Role::Assistant, "partial")),
                        reset_supported: false,
                        retry_after_ms: 0,
                    },
                )
            })
            .unwrap();
    }
    let before = fs::read(root.path().join(".runtime/chat.session")).unwrap();
    let restart = tempfile::tempdir().unwrap();
    fs::create_dir(restart.path().join(".runtime")).unwrap();
    fs::write(restart.path().join(".runtime/chat.session"), before).unwrap();
    clock.0.store(200, std::sync::atomic::Ordering::SeqCst);
    let reopened = open_with_test_clock(
        restart.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
    )
    .unwrap();
    let recovered = reopened.runtime().unwrap();
    assert_eq!(
        reopened.snapshot().unwrap().unwrap().changed_secs,
        101,
        "Runtime::open alone keeps"
    );
    let close = recovered.claim().unwrap();
    time_input(&recovered, ControlKind::Cancel, "close-lost");
    loop {
        match close.advance().unwrap() {
            Effect::ResolveStream { operation, .. } => {
                recovered
                    .transaction(|cp| cp.stream_resolved(&operation))
                    .unwrap();
            }
            Effect::Finished(Terminal::Cancelled) => break,
            other => panic!("unexpected recovery effect {other:?}"),
        }
    }
    drop(close);
    let expected = if partial { 200 } else { 101 };
    assert_eq!(reopened.snapshot().unwrap().unwrap().changed_secs, expected);
    assert_eq!(
        list(restart.path(), &TestProfile).unwrap().rows[0].time,
        Some(ListTime::Footer(expected))
    );
    assert_eq!(
        clock.0.load(std::sync::atomic::Ordering::SeqCst),
        if partial { 201 } else { 200 }
    );
    assert_eq!(
        recovered.snapshot().unwrap().messages.len(),
        if partial { 2 } else { 1 }
    );
    drop(owner);
}
#[test]
fn recovery_open_with_visible_partial_updates_conversation_time_once() {
    time_recovery_case(true);
}
#[test]
fn recovery_open_without_partial_keeps_conversation_time() {
    time_recovery_case(false);
}

#[test]
fn conversation_stamp_follows_recovered_image_after_definite_or_ambiguous_failure() {
    use crate::edits::{AdmittedEdit, EditKind};
    for fault in [Fault::ImportCommitBefore, Fault::ImportCommitAfter] {
        let root = tempfile::tempdir().unwrap();
        let clock = Arc::new(CountingClock(std::sync::atomic::AtomicU64::new(100)));
        let fault_fs = Arc::new(FaultFs::default());
        let repo = open_with_test_clock_and_fs(
            root.path(),
            Path::new(""),
            "chat",
            Arc::new(TestProfile),
            clock.clone(),
            fault_fs.clone(),
        )
        .unwrap();
        repo.create(Checkpoint::new_closed(
            Id("lane".into()),
            "test:chat".into(),
            vec![time_message(Role::User, "clear me")],
            Limits::default(),
        ))
        .unwrap();
        let runtime = repo.runtime().unwrap();
        let cp = runtime.snapshot().unwrap();
        let path = root.path().join(".runtime/chat.session");
        let before = fs::read(&path).unwrap();
        // Clear is a conversation-changing replacement, exercising both exact
        // native failure points rather than assuming an error means no install.
        fault_fs.arm(fault);
        assert!(repo
            .edit(
                &runtime,
                AdmittedEdit {
                    lane: Id("lane".into()),
                    scope: "test:chat".into(),
                    principal: "user".into(),
                    target: cp.edit_target(),
                    host: Default::default(),
                    kind: EditKind::erase()
                }
            )
            .is_err());
        drop(runtime);
        drop(repo);
        let reopened = open_with_test_clock(
            root.path(),
            Path::new(""),
            "chat",
            Arc::new(TestProfile),
            clock.clone(),
        )
        .unwrap();
        let expected = if fault == Fault::ImportCommitBefore {
            100
        } else {
            101
        };
        assert_eq!(reopened.snapshot().unwrap().unwrap().changed_secs, expected);
        if fault == Fault::ImportCommitBefore {
            assert_eq!(fs::read(&path).unwrap(), before);
        }
        assert_eq!(clock.0.load(std::sync::atomic::Ordering::SeqCst), 102);
    }
}

#[test]
fn tool_outcome_keeps_time_until_result_is_appended_to_history() {
    use crate::checkpoint::Effect;
    let root = tempfile::tempdir().unwrap();
    let clock = Arc::new(CountingClock(std::sync::atomic::AtomicU64::new(100)));
    let fault_fs = Arc::new(FaultFs::default());
    let repo = open_with_test_clock_and_fs(
        root.path(),
        Path::new(""),
        "chat",
        Arc::new(TestProfile),
        clock.clone(),
        fault_fs.clone(),
    )
    .unwrap();
    repo.create(initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    time_input(
        &runtime,
        ControlKind::Steer(time_message(Role::User, "prompt").into()),
        "prompt",
    );
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    let mut message = time_message(Role::Assistant, "answer");
    message.content.push(Content::ToolCall(Call {
        id: Id("call".into()),
        name: "read".into(),
        arguments: Arguments::Complete(serde_json::json!({})),
        metadata: Default::default(),
    }));
    runtime
        .transaction(|cp| {
            cp.model_result(
                &operation,
                ModelResult {
                    message,
                    truncated: false,
                    usage: serde_json::Value::Null,
                },
            )
        })
        .unwrap();
    assert_eq!(repo.snapshot().unwrap().unwrap().changed_secs, 102);
    let Effect::Authorize {
        operation,
        run,
        round,
        epoch,
        call,
        scope,
        policy_revision,
    } = owner.advance().unwrap()
    else {
        panic!("authorize")
    };
    runtime
        .transaction(|cp| {
            cp.authorize(Grant {
                authorization: operation,
                run,
                round,
                epoch,
                call,
                scope,
                policy_revision,
                effect: EffectClass::ReadOnly,
                parallel: false,
                host: serde_json::Value::Null,
            })
        })
        .unwrap();
    let Effect::Execute(dispatch) = owner.advance().unwrap() else {
        panic!("execute")
    };
    runtime
        .transaction(|cp| {
            cp.tool_result(
                &dispatch,
                ToolOutcome::Completed {
                    value: serde_json::json!("result"),
                    error: false,
                    terminate: false,
                },
            )
        })
        .unwrap();
    assert_eq!(repo.snapshot().unwrap().unwrap().changed_secs, 102);
    assert_eq!(clock.0.load(std::sync::atomic::Ordering::SeqCst), 103);
    owner.advance().unwrap();
    assert_eq!(runtime.snapshot().unwrap().messages.len(), 3);
    assert_eq!(repo.snapshot().unwrap().unwrap().changed_secs, 103);
    drop(owner);
    assert_eq!(clock.0.load(std::sync::atomic::Ordering::SeqCst), 104);
}

#[test]
fn selected_create_refuses_named_legacy_without_import() {
    for name in [
        "timestamp_chat.jsonl",
        "recovered-timestamp_chat.jsonl",
        "damaged_chat.jsonl",
    ] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join(name);
        let bytes = if name.starts_with("damaged") {
            b"bad source".to_vec()
        } else {
            serde_json::to_vec(&initial()).unwrap()
        };
        fs::write(&source, &bytes).unwrap();
        let result = open_selected_for_create(
            root.path(),
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, root.path()),
        );
        assert!(
            matches!(&result, Err(CreateError::Exists(ExistingSession::LegacySource { problem })) if problem.is_some() == name.starts_with("damaged")),
            "Create admitted an existing selected legacy source: {name}"
        );
        assert_eq!(fs::read(&source).unwrap(), bytes);
        let files: Vec<_> = fs::read_dir(root.path().join(".runtime"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(files, vec![std::ffi::OsString::from("chat.lock")]);
    }
}

#[test]
fn selected_create_rejects_retry_cleanup_before_touching_files() {
    for create in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let anchor = root.path().join("not-created");
        let source = selected_source(&anchor.join("source.jsonl"), &anchor);
        let result = if create {
            open_selected_for_create(
                &anchor,
                Path::new(""),
                "chat",
                Arc::new(TestProfile),
                source,
            )
        } else {
            open_selected(
                &anchor,
                Path::new(""),
                "chat",
                Arc::new(TestProfile),
                source,
            )
            .map_err(|error| CreateError::Failure(error.into()))
        };
        assert!(matches!(
            result,
            Err(CreateError::Failure(Error::Operation(_)))
        ));
        assert!(!anchor.exists());
    }
}

#[test]
fn selected_create_missing_or_empty_source_reserves_exact_identity() {
    for empty in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("timestamp_chat.jsonl");
        if empty {
            fs::write(&source, []).unwrap();
        }
        let repo = open_selected_for_create(
            root.path(),
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, root.path()),
        )
        .unwrap();
        assert_eq!(repo.mode().unwrap(), Mode::Absent);
        assert!(!root.path().join(".runtime/chat.session").exists());
        repo.create(initial()).unwrap();
        assert_eq!(repo.snapshot().unwrap().unwrap().identity, "chat");
        assert_eq!(source.exists(), empty);
        if empty {
            assert!(fs::read(&source).unwrap().is_empty());
        }
    }
}

#[test]
fn selected_create_refuses_live_corrupt_and_deleted_images_without_mutation() {
    for state in ["live", "corrupt", "deleted"] {
        let root = tempfile::tempdir().unwrap();
        let repo = open_for_create(root.path(), Path::new(""), "chat", import_profile()).unwrap();
        repo.create(initial()).unwrap();
        let mut image = repo.snapshot().unwrap().unwrap();
        drop(repo);
        let path = root.path().join(".runtime/chat.session");
        if state == "corrupt" {
            fs::write(&path, b"bad image").unwrap();
        }
        if state == "deleted" {
            image.body = Body::Deleted(Default::default());
            fs::write(&path, image.encode(import_profile().as_ref()).unwrap()).unwrap();
        }
        let before = fs::read(&path).unwrap();
        let source = root.path().join("timestamp_chat.jsonl");
        let legacy = serde_json::to_vec(&initial()).unwrap();
        fs::write(&source, &legacy).unwrap();
        let refusal = open_selected_for_create(
            root.path(),
            Path::new(""),
            "chat",
            import_profile(),
            selected_source(&source, root.path()),
        );
        let Err(CreateError::Exists(exists)) = refusal else {
            panic!("expected classified refusal: {state}")
        };
        match (state, exists) {
            ("live", ExistingSession::LiveImage) | ("deleted", ExistingSession::DeletedImage) => (),
            ("corrupt", ExistingSession::InvalidImage { problem }) => assert!(!problem.is_empty()),
            (_, exists) => panic!("wrong refusal for {state}: {exists:?}"),
        }
        assert_eq!(fs::read(&path).unwrap(), before);
        assert_eq!(fs::read(&source).unwrap(), legacy);
        let mut files: Vec<_> = fs::read_dir(root.path().join(".runtime"))
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        files.sort();
        assert_eq!(
            files,
            vec![
                std::ffi::OsString::from("chat.lock"),
                std::ffi::OsString::from("chat.session")
            ]
        );
    }
}

#[test]
fn classified_open_retains_invalid_image_error_and_original_open_text() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    let path = root.path().join(".runtime/chat.session");
    fs::write(&path, b"bad image").unwrap();
    let old_error = match open(root.path(), Path::new(""), "chat", import_profile()) {
        Err(e) => e,
        Ok(_) => panic!("damaged image opened"),
    };
    let mut source = selected_source(&root.path().join("chat.jsonl"), root.path());
    source.require_import = false;
    let Err(OpenError::InvalidImage(error)) =
        open_selected(root.path(), Path::new(""), "chat", import_profile(), source)
    else {
        panic!("open lost classified error")
    };
    assert_eq!(error.to_string(), old_error.to_string());
    assert!(matches!(error, Error::Operation(_)));
    assert_eq!(fs::read(path).unwrap(), b"bad image");
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(32))]
    #[test]
    fn prop_list_canonical_rows_are_the_image_facts_projection(kinds in proptest::collection::vec(0u8..4,0..8)) {
        let root=tempfile::tempdir().unwrap();fs::create_dir(root.path().join(".runtime")).unwrap();
        for (index,kind) in kinds.into_iter().enumerate() {
            let identity=format!("image{index}");let mut cp=initial();cp.scope=format!("test:{identity}");
            let body=if kind==2 {Body::Deleted(Default::default())} else {Body::Live(Box::new(Live {display:TestProfile.metadata(&cp).unwrap(),checkpoint:cp.into()}))};
            let image=Envelope {changed_secs:10,schema:SCHEMA,profile:TestProfile.format(),identity:identity.clone(),revision:1,body};
            let mut bytes=image.encode(&TestProfile).unwrap();
            if kind==1 {bytes[0]^=1;}
            if kind==3 {let len=bytes.len();bytes[len-1]^=1;}
            fs::write(root.path().join(".runtime").join(format!("{identity}.session")),bytes).unwrap();
        }
        let facts=image_list_facts(root.path(),&TestProfile.format()).unwrap();
        let listing=list(root.path(),&TestProfile).unwrap();
        let mut rows=Vec::new();let mut errors=BTreeMap::new();
        for (id,fact) in facts {
            match fact {
                Ok((Header {display:Some(display),..},time))=>rows.push(super::platform_listing_tests::ListRow {identity:id,display,time:Some(time)}),
                Ok(_)=>(),Err(error)=>{errors.insert(id,error);},
            }
        }
        proptest::prop_assert_eq!(listing.rows,rows);proptest::prop_assert_eq!(listing.errors,errors);
    }
}

#[test]
fn prefix_replacement_copies_only_certified_bytes_and_short_copy_keeps_destination() {
    let root = tempfile::tempdir().unwrap();
    let image = root.path().join("session");
    fs::write(&image, b"acceptedTorn").unwrap();
    let source = File::open(&image).unwrap();
    replace_prefix(&NativeFs, source, &image, 8, ".copy-test-").unwrap();
    assert_eq!(fs::read(&image).unwrap(), b"accepted");
    let short = root.path().join("short");
    fs::write(&short, b"x").unwrap();
    assert!(replace_prefix(
        &NativeFs,
        File::open(&short).unwrap(),
        &image,
        8,
        ".copy-test-"
    )
    .is_err());
    assert_eq!(fs::read(&image).unwrap(), b"accepted");
    assert_eq!(fs::read(&short).unwrap(), b"x");
    assert!(!fs::read_dir(root.path()).unwrap().any(|entry| entry
        .unwrap()
        .file_name()
        .to_string_lossy()
        .starts_with(".copy-test-")));
}

#[test]
fn old_schema11_array_wrapper_refuses_with_both_files_unchanged() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    let image = root.path().join(".runtime/chat.session");
    let bytes = include_bytes!("fixtures/schema11-array.session");
    fs::write(&image, bytes).unwrap();
    let source = root.path().join("chat.jsonl");
    let legacy = serde_json::to_vec(&initial()).unwrap();
    fs::write(&source, &legacy).unwrap();
    let repo = open_unimported(root.path(), Path::new(""), "chat", Arc::new(TestProfile)).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::InvalidImage);
    assert!(repo.read_checkpoint().is_err());
    drop(repo);
    assert_eq!(fs::read(image).unwrap(), bytes);
    assert_eq!(fs::read(source).unwrap(), legacy);
}
