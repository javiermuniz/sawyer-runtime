use super::*;
use crate::{runtime_adapter::encode, session::ModelRef};
use proptest::prelude::*;
use sawyer_runtime::{
    protocol::{Durability, Id, ImportedHistory},
    repository::{native, Mode},
};
use serde_json::json;
use std::{fs, path::Path, sync::Arc};

fn profile() -> SawyerProfile {
    SawyerProfile::new("scope".into(), Limits::default())
}
fn bytes() -> Vec<u8> {
    concat!("{\"type\":\"session\",\"version\":3,\"id\":\"source\",\"cwd\":\"cwd\",\"timestamp\":\"created\"}\n",
        "{\"type\":\"message\",\"id\":\"m\",\"parentId\":null,\"timestamp\":\"then\",\"message\":{\"role\":\"user\",\"timestamp\":1,\"content\":\"hello\"}}\n").as_bytes().to_vec()
}
fn checkpoint() -> Checkpoint {
    let profile = profile();
    let legacy = profile.decode_legacy_source(&bytes(), "source").unwrap();
    profile.checkpoint_for_legacy(&*legacy).unwrap()
}
fn text(original: &str, projected: &Text, limit: usize) {
    let expected: String = original.chars().take(limit).collect();
    assert_eq!(projected.value, expected);
    assert_eq!(projected.cut, original.chars().count() > limit);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_list_projection_is_bounded_and_preserves_prefixes(value in prop::collection::vec(any::<char>(),0..2200)) {
        let original:String=value.into_iter().collect();
        let mut cp=checkpoint();
        let header=Header{id:original.clone(),created_at:original.clone(),updated_at:original.clone(),cwd:original.clone(),name:Some(original.clone()),parent_id:Some(original.clone()),parent_session_path:Some(original.clone())};
        *cp.host.inline_mut(HEADER).unwrap()=serde_json::to_value(header).unwrap();
        *cp.host.inline_mut(archive::SETTINGS).unwrap()=serde_json::to_value(Settings{model:Some(ModelRef{provider:original.clone(),model_id:original.clone()}),thinking_level:Some(original.clone()),active_tool_names:Some(vec![original.clone();4])}).unwrap();
        let before=cp.clone();
        let p=ListHeader::project(&cp).unwrap();
        for (value,limit) in [(&p.id,ID_LIMIT),(&p.created_at,TIME_LIMIT),(&p.cwd,CWD_LIMIT),(p.name.as_ref().unwrap(),NAME_LIMIT),(p.parent_id.as_ref().unwrap(),ID_LIMIT),(&p.model.as_ref().unwrap().provider,PROVIDER_LIMIT),(&p.model.as_ref().unwrap().id,MODEL_LIMIT)] {text(&original,value,limit);}
        let encoded=serde_json::to_vec(&p).unwrap();
        prop_assert!(encoded.len()<24*1024);
        prop_assert_eq!(&cp,&before);
        profile().validate_metadata(&serde_json::to_value(&p).unwrap(),&original).unwrap();
        prop_assert_eq!(serde_json::from_slice::<ListHeader>(&encoded).unwrap(),p);
    }

    #[test]
    fn prop_display_changes_only_when_projected_values_change(tail in ".{1,80}") {
        let mut before=checkpoint();before.host.inline_mut(HEADER).unwrap()["name"]=json!("n".repeat(NAME_LIMIT+1));
        let mut after=before.clone();after.host.inline_mut(HEADER).unwrap()["name"]=json!(format!("{}{}","n".repeat(NAME_LIMIT+1),tail));
        prop_assert!(!profile().metadata_changed(&before,&after));
        after.host.inline_mut(archive::SETTINGS).unwrap()["active_tool_names"]=json!([tail]);
        prop_assert!(!profile().metadata_changed(&before,&after));
        after.host.inline_mut(HEADER).unwrap()["name"]=json!("new name");
        prop_assert!(profile().metadata_changed(&before,&after));
    }
}

#[test]
fn worst_case_escaping_fits_and_bad_projection_refuses() {
    let mut cp = checkpoint();
    let long = "\0".repeat(5000);
    *cp.host.inline_mut(HEADER).unwrap() = serde_json::to_value(Header {
        id: long.clone(),
        created_at: long.clone(),
        updated_at: long.clone(),
        cwd: long.clone(),
        name: Some(long.clone()),
        parent_id: Some(long.clone()),
        parent_session_path: None,
    })
    .unwrap();
    cp.host.inline_mut(archive::SETTINGS).unwrap()["model"] =
        json!({"provider":long,"modelId":long});
    let projected = profile().metadata(&cp).unwrap();
    assert!(serde_json::to_vec(&projected).unwrap().len() < 24 * 1024);
    let mut bad = projected.clone();
    bad["name"]["value"] = json!("x".repeat(NAME_LIMIT + 1));
    assert!(profile().validate_metadata(&bad, &long).is_err());
    let mut bad = projected;
    bad["id"]["cut"] = json!(false);
    assert!(profile().validate_metadata(&bad, &long).is_err());
}

#[test]
fn imports_parse_completeness_and_identity_from_source_only() {
    let p = profile();
    let complete = p.decode_legacy_source(&bytes(), "source").unwrap();
    assert!(complete.is_complete());
    let mut torn = bytes();
    torn.extend_from_slice(b"{\"type\":\"message\"");
    let prefix = p.decode_legacy_source(&torn, "source").unwrap();
    assert!(!prefix.is_complete());
    let cp = p.checkpoint_for_legacy(&*prefix).unwrap();
    p.validate_legacy_import(&*prefix, &cp).unwrap();
    assert_eq!(
        cp.host
            .inline(archive::LEGACY)
            .unwrap()
            .as_str()
            .unwrap()
            .as_bytes(),
        bytes()
    );
    assert!(p.decode_legacy_source(&bytes(), "other").is_err());
    assert!(p.decode_legacy_source(b"", "source").is_err());
    assert_eq!(p.source_cleanup(), SourceCleanup::ImportCallOnly);
}

#[test]
fn import_shares_the_input_buffer_but_checks_detached_candidate_records() {
    let p = profile();
    let input = bytes();
    let start = input.as_ptr();
    let source = p.decode_owned_legacy_source(input, "source").unwrap();
    let cp = p.checkpoint_for_legacy(&*source).unwrap();
    let text = cp.host.inline(archive::LEGACY).unwrap().as_str().unwrap();
    assert_eq!(text.as_ptr(), start);
    let mut changed = cp.clone();
    *changed.host.inline_mut(archive::LEGACY).unwrap() = json!(text.replace("hello", "other"));
    assert!(p.validate_legacy_import(&*source, &changed).is_err());
    let mut changed = cp.clone();
    changed.messages[0].content = vec![sawyer_runtime::protocol::Content::Text("other".into())];
    assert!(p.validate_legacy_import(&*source, &changed).is_err());
    p.validate_legacy_import(&*source, &cp).unwrap();
}

#[test]
fn updated_at_alone_keeps_the_bounded_header() {
    let before = checkpoint();
    let mut after = before.clone();
    after.host.inline_mut(HEADER).unwrap()["updated_at"] = json!("later");
    assert!(!profile().metadata_changed(&before, &after));
}

#[test]
fn native_updated_at_alone_appends_and_reopens_exactly() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    let repo = selected(root.path(), &source, true).unwrap();
    let runtime = repo.runtime().unwrap();
    let image = root.path().join(".runtime/source.session");
    let before = fs::read(&image).unwrap();
    runtime
        .transaction(|cp| {
            cp.host.inline_mut(HEADER).unwrap()["updated_at"] = json!("later");
            Ok(())
        })
        .unwrap();
    let after = fs::read(&image).unwrap();
    assert!(after.len() > before.len());
    assert!(after.starts_with(&before));
    let expected = runtime.snapshot().unwrap();
    drop(runtime);
    drop(repo);
    let reopened = selected(root.path(), &source, false).unwrap();
    assert_eq!(&*reopened.read_checkpoint().unwrap().unwrap(), &expected);
}

#[test]
fn legacy_list_projects_header_only_without_a_checkpoint() {
    let input = bytes();
    let first = input.split_inclusive(|b| *b == b'\n').next().unwrap();
    let p = profile();
    let projected = p.legacy_list_metadata(first, "source").unwrap();
    assert_eq!(projected["id"]["value"], "source");
    assert!(projected.get("updated_at").is_none());
    assert!(projected["name"].is_null());
    assert!(projected["model"].is_null());
    assert!(p.legacy_list_metadata(first, "other").is_err());
    assert!(p.legacy_list_metadata(b"", "source").is_err());
}

#[test]
fn native_commit_refuses_edit_events_that_bypass_admission_with_equal_bytes() {
    use sawyer_runtime::protocol::Event;
    for kind in [
        HistoryEdit::Retract,
        HistoryEdit::Clear(HistoryDisposition::Erase),
    ] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("old.jsonl");
        fs::write(&source, bytes()).unwrap();
        let repo = selected(root.path(), &source, true).unwrap();
        let runtime = repo.runtime().unwrap();
        let before = runtime.snapshot().unwrap();
        let image = root.path().join(".runtime/source.session");
        let saved = fs::read(&image).unwrap();
        let failure = runtime
            .transaction(|cp| {
                cp.next_event += 1;
                cp.events.push(Event {
                    sequence: cp.next_event,
                    run: cp.run,
                    epoch: cp.epoch,
                    kind: EventKind::HistoryEdited {
                        kind,
                        retained: cp.messages.len(),
                    },
                });
                assert_eq!(
                    profile()
                        .validate_commit(Some(&before), cp, "source")
                        .unwrap_err(),
                    "Sawyer permits only history edits that keep the old branch"
                );
                Ok(())
            })
            .unwrap_err();
        let expected = if kind == HistoryEdit::Retract {
            "Sawyer permits only history edits that keep the old branch"
        } else {
            // Shared retention policy rejects Erase before the Profile guard.
            "session retention policy forbids erasure and deletion"
        };
        assert!(failure.to_string().contains(expected), "{failure}");
        assert_eq!(fs::read(&image).unwrap(), saved);
        drop(runtime);
        drop(repo);
        let reopened = selected(root.path(), &source, false).unwrap();
        assert_eq!(reopened.runtime().unwrap().snapshot().unwrap(), before);
    }
}

#[test]
fn admission_refuses_erase_and_a_retract_into_the_seed() {
    let base = checkpoint();
    let original: sawyer_runtime_messages::Message =
        serde_json::from_value(json!({"role":"user","content":"prompt","timestamp":0})).unwrap();
    let messages: Vec<_> = (0..3)
        .map(|i| encode(Id(format!("m{i}")), &original).unwrap())
        .collect();
    for position in [0, 1, 2] {
        let mut cp = Checkpoint::new_closed(
            base.lane.clone(),
            base.scope.clone(),
            ImportedHistory::new(messages.clone(), vec![position]).unwrap(),
            Limits::default(),
        );
        cp.host = base.host.clone();
        cp.host.inline_mut(archive::TREE).unwrap()["legacy"]["seed_len"] = json!(2);
        assert!(prepare_edit(
            &cp,
            HistoryEdit::Clear(HistoryDisposition::Erase),
            json!(null),
            "operator"
        )
        .is_err());
        // A retract keeps the input and all before it, so it cannot cut
        // into the imported prefix of two messages.
        let retract = prepare_edit(&cp, HistoryEdit::Retract, json!(null), "operator");
        assert_eq!(retract.is_err(), position + 1 < 2, "input at {position}");
        assert_eq!(cp.messages.len(), 3);
    }
    assert!(prepare_edit(
        &base,
        HistoryEdit::Clear(HistoryDisposition::Preserve),
        json!(null),
        "operator"
    )
    .is_ok());
}

fn selected(
    root: &Path,
    path: &Path,
    required: bool,
) -> Result<sawyer_runtime::repository::Repository, Error> {
    selected_with_fs(root, path, required, native::NativeFs)
}

fn selected_with_fs<F: native::FsOps>(
    root: &Path,
    path: &Path,
    required: bool,
    fs: F,
) -> Result<sawyer_runtime::repository::Repository, Error> {
    native::open_selected_with_fs(
        root,
        Path::new(""),
        "source",
        Arc::new(profile()),
        native::SelectedSource {
            path: path.into(),
            removal: native::SourceRemoval::WithinSessionsRoot(root.into()),
            require_import: required,
        },
        fs,
    )
    .map_err(Error::from)
}
#[test]
fn native_profile_import_preserve_reopen_and_invalid_commit_leave_equal_bytes() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    let repo = selected(root.path(), &source, true).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::Ready);
    assert!(!source.exists());
    drop(repo);
    let repo = selected(root.path(), &source, false).unwrap();
    let runtime = repo.runtime().unwrap();
    let original = runtime.snapshot().unwrap();
    assert!(matches!(
        archive::source_record(&original),
        Some(sawyer_runtime::host_value::NamespaceRecord::Pinned(_))
    ));
    assert_eq!(
        serde_json::to_value(&original.host).unwrap()[archive::LEGACY]
            .as_str()
            .unwrap()
            .as_bytes(),
        bytes()
    );
    runtime
        .transaction(|cp| {
            let edit = prepare_edit(
                cp,
                HistoryEdit::Clear(HistoryDisposition::Preserve),
                json!(null),
                "operator",
            )?;
            cp.edit(edit, Durability::RestartSafe)
        })
        .unwrap();
    let after = runtime.snapshot().unwrap();
    assert_eq!(archive::index(&after).unwrap().branches.len(), 1);
    assert_eq!(
        archive::legacy_text(&after).unwrap(),
        archive::legacy_text(&original).unwrap()
    );
    let image = root.path().join(".runtime/source.session");
    let saved = fs::read(&image).unwrap();
    assert!(runtime
        .transaction(|cp| {
            cp.host
                .as_object_mut()
                .unwrap()
                .insert(archive::LEGACY.into(), json!("replaced"));
            Ok(())
        })
        .is_err());
    assert_eq!(fs::read(&image).unwrap(), saved);
    drop(runtime);
    drop(repo);
    let reopened = selected(root.path(), &source, false).unwrap();
    crate::assert_same_checkpoint(&reopened.runtime().unwrap().snapshot().unwrap(), &after);
}
#[test]
fn platform_open_rejects_changed_pinned_legacy_with_equal_seed_facts() {
    use sawyer_runtime::host_value::NamespaceRecord;
    use std::io::{Seek, SeekFrom, Write};

    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    drop(selected(root.path(), &source, true).unwrap());
    let repo = selected(root.path(), &source, false).unwrap();
    let cp = repo.read_checkpoint().unwrap().unwrap();
    profile().validate_checkpoint(&cp, "source").unwrap();
    let Some(NamespaceRecord::Pinned(pin)) = archive::source_record(&cp) else {
        panic!("expected pinned legacy source");
    };
    let image = root.path().join(".runtime/source.session");
    let saved = fs::read(&image).unwrap();
    let range = pin.range();
    let encoded = &saved[range.start as usize..range.end as usize];
    // The message timestamp does not affect the seed count, preview ordinal, or leaf.
    let pos = encoded.windows(4).position(|s| s == b"then").unwrap();
    let mut file = fs::OpenOptions::new().write(true).open(image).unwrap();
    file.seek(SeekFrom::Start(range.start + pos as u64))
        .unwrap();
    file.write_all(b"when").unwrap();
    let error = profile().validate_checkpoint(&cp, "source").unwrap_err();
    assert!(error.contains("invalid pinned text range"), "{error}");
}

#[test]
fn native_import_pins_exact_prefix_and_selected_replay_before_reopen() {
    use sawyer_runtime::host_value::NamespaceRecord;
    for torn in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("old.jsonl");
        let mut prefix = String::from_utf8(bytes()).unwrap().replace('\n', "\r\n");
        let skipped = json!({"type":"message","id":"off","parentId":"m","timestamp":"then",
            "message":{"role":"user","timestamp":2,"content":"λ\\\"".repeat(20000)}});
        let leaf = json!({"type":"leaf","id":"leaf","timestamp":"now","targetId":"m"});
        prefix.push_str(&format!("{skipped}\r\n{leaf}"));
        if torn {
            prefix.push_str("\r\n");
        }
        let mut input = prefix.as_bytes().to_vec();
        if torn {
            input.extend_from_slice(b"{\"type\":\"message\"");
        }
        fs::write(&source, &input).unwrap();
        let p = profile();
        let legacy = p.decode_legacy_source(&input, "source").unwrap();
        for import in [true, false] {
            let repo = selected(root.path(), &source, import).unwrap();
            let cp = repo.read_checkpoint().unwrap().unwrap();
            let Some(NamespaceRecord::Pinned(pin)) = archive::source_record(&cp) else {
                panic!("expected a file-backed source");
            };
            assert_eq!(pin.read().unwrap(), prefix);
            assert_eq!(cp.messages.len(), 1);
            assert_eq!(cp.messages[0].id.0, "m");
            p.validate_legacy_import(&*legacy, &cp).unwrap();
            if torn {
                assert_eq!(fs::read(&source).unwrap(), input);
            } else {
                assert!(!source.exists());
            }
        }
    }
}

#[test]
fn native_external_and_prefix_sources_stay_unchanged_and_explicit_retry_refuses() {
    for external in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let other = tempfile::tempdir().unwrap();
        let source = if external {
            other.path().join("old.jsonl")
        } else {
            root.path().join("old.jsonl")
        };
        let mut input = bytes();
        if !external {
            input.extend_from_slice(b"{\"type\":\"message\"");
        }
        fs::write(&source, &input).unwrap();
        let repo = selected(root.path(), &source, true).unwrap();
        assert!(repo.take_diagnostics().unwrap().is_empty());
        drop(repo);
        assert_eq!(fs::read(&source).unwrap(), input);
        assert!(selected(root.path(), &source, true).is_err());
        for _ in 0..3 {
            let repo = selected(root.path(), &source, false).unwrap();
            assert_eq!(repo.mode().unwrap(), Mode::Ready);
            assert!(repo.take_diagnostics().unwrap().is_empty());
        }
        assert_eq!(fs::read(&source).unwrap(), input);
        assert!(!source.with_file_name("recovered-old.jsonl").exists());
    }
}

#[test]
fn native_recovery_copy_and_explicit_copy_keep_unbound_bytes() {
    for recovered in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let imported = root.path().join("recovered-source.jsonl");
        let unbound = root.path().join("source.jsonl");
        let mut original = bytes();
        if recovered {
            original.extend_from_slice(b"{\"type\":\"message\"");
        } else {
            // A complete, valid same-id copy with different message bytes.
            original = String::from_utf8(original)
                .unwrap()
                .replace("hello", "copy")
                .into_bytes();
        }
        fs::write(&imported, bytes()).unwrap();
        fs::write(&unbound, &original).unwrap();
        let repo = selected(root.path(), &imported, true).unwrap();
        let expected = repo.runtime().unwrap().snapshot().unwrap();
        drop(repo);
        assert!(!imported.exists());
        let image = root.path().join(".runtime/source.session");
        let saved = fs::read(&image).unwrap();
        assert!(selected(root.path(), &unbound, true).is_err());
        assert_eq!(fs::read(&image).unwrap(), saved);
        for _ in 0..3 {
            let repo = selected(root.path(), &unbound, false).unwrap();
            assert_eq!(repo.runtime().unwrap().snapshot().unwrap(), expected);
            assert!(repo.take_diagnostics().unwrap().is_empty());
            assert_eq!(fs::read(&unbound).unwrap(), original);
        }
    }
}

#[test]
fn native_install_before_return_then_select_other_source_keeps_both_inputs() {
    let root = tempfile::tempdir().unwrap();
    let a = root.path().join("a.jsonl");
    let b = root.path().join("b.jsonl");
    let input_a = bytes();
    let input_b = String::from_utf8(bytes())
        .unwrap()
        .replace("hello", "other")
        .into_bytes();
    fs::write(&a, &input_a).unwrap();
    fs::write(&b, &input_b).unwrap();
    // The injected error occurs after durable install, before cleanup. This
    // seeds the crash boundary; it does not simulate native power loss.
    assert!(selected_with_fs(
        root.path(),
        &a,
        true,
        native::FaultFs::armed(native::Fault::ImportCommitAfter),
    )
    .is_err());
    let image = root.path().join(".runtime/source.session");
    let saved = fs::read(&image).unwrap();
    assert!(selected(root.path(), &b, true).is_err());
    assert_eq!(fs::read(&image).unwrap(), saved);
    for _ in 0..3 {
        let repo = selected(root.path(), &b, false).unwrap();
        let snapshot = repo.runtime().unwrap().snapshot().unwrap();
        assert_eq!(
            archive::legacy_text(&snapshot).unwrap().unwrap().as_bytes(),
            input_a
        );
        assert!(repo.take_diagnostics().unwrap().is_empty());
        assert_eq!(fs::read(&a).unwrap(), input_a);
        assert_eq!(fs::read(&b).unwrap(), input_b);
    }
}

#[test]
fn native_seed_header_and_archive_validation_precedes_staging() {
    for fault in ["seed", "header", "index"] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("old.jsonl");
        fs::write(&source, bytes()).unwrap();
        let repo = selected(root.path(), &source, true).unwrap();
        let runtime = repo.runtime().unwrap();
        let before = runtime.snapshot().unwrap();
        let image = root.path().join(".runtime/source.session");
        let saved = fs::read(&image).unwrap();
        assert!(
            runtime
                .transaction(|cp| {
                    match fault {
                        "seed" => {
                            cp.host.inline_mut(archive::TREE).unwrap()["legacy"]["seed_len"] =
                                json!(10)
                        }
                        "header" => cp.host.inline_mut(HEADER).unwrap()["id"] = json!("other"),
                        _ => {
                            *cp.host.inline_mut(archive::INDEX).unwrap() =
                                json!({"version":1,"branches":[{"namespace":"missing"}]})
                        }
                    }
                    Ok(())
                })
                .is_err(),
            "{fault}"
        );
        assert_eq!(fs::read(&image).unwrap(), saved);
        drop(runtime);
        drop(repo);
        let repo = selected(root.path(), &source, false).unwrap();
        assert_eq!(repo.runtime().unwrap().snapshot().unwrap(), before);
    }
}

#[test]
fn native_invalid_seed_at_open_refuses_before_runtime_without_legacy_fallback() {
    use sawyer_runtime::repository::envelope::{Body, Envelope, Live, SCHEMA};
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    let mut cp = checkpoint();
    cp.host.inline_mut(archive::TREE).unwrap()["legacy"]["leaf_ordinal"] = json!(99);
    let p = profile();
    let image = Envelope {
        changed_secs: 0,
        schema: SCHEMA,
        profile: p.format(),
        identity: "source".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            display: p.metadata(&cp).unwrap(),
            checkpoint: cp.into(),
        })),
    };
    // Kernel validity treats consumer host data as opaque. Production Profile's
    // open validation must reject this otherwise authenticated framed fixture.
    let encoded = image.encode(&p).unwrap();
    let path = root.path().join(".runtime/source.session");
    fs::write(&path, &encoded).unwrap();
    assert!(selected(root.path(), &source, false).is_err());
    assert_eq!(fs::read(&path).unwrap(), encoded);
    assert_eq!(fs::read(&source).unwrap(), bytes());
}

#[test]
fn native_current_schema_seed_with_old_codec_key_is_refused_without_fallback_or_write() {
    use sawyer_runtime::repository::envelope::{Body, Envelope, Live, SCHEMA};
    assert_eq!(SCHEMA, 11);
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    let mut cp = checkpoint();
    let display = profile().metadata(&cp).unwrap();
    let original = crate::runtime_adapter::decode(&cp.messages[0]).unwrap();
    cp.messages[0] = encode(cp.messages[0].id.clone(), &original).unwrap();
    let residual = cp.messages[0]
        .metadata
        .remove(crate::runtime_codec::REPLAY)
        .unwrap();
    cp.messages[0]
        .metadata
        .insert("sawyer.replay.v2".into(), residual);
    let p = profile();
    let image = Envelope {
        changed_secs: 0,
        schema: SCHEMA,
        profile: p.format(),
        identity: "source".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            display,
            checkpoint: cp.into(),
        })),
    };
    let encoded = image.encode(&p).unwrap();
    let path = root.path().join(".runtime/source.session");
    fs::write(&path, &encoded).unwrap();
    assert!(selected(root.path(), &source, false).is_err());
    assert_eq!(fs::read(&path).unwrap(), encoded);
    assert_eq!(fs::read(&source).unwrap(), bytes());
}

#[test]
fn native_unknown_archived_key_refuses_only_that_read_without_write() {
    use sawyer_runtime::repository::envelope::{Body, Envelope, Live, SCHEMA};
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    let mut cp = checkpoint();
    let edit = archive::prepare(&cp, "operator").unwrap();
    cp.edit(edit, Durability::Volatile).unwrap();
    let namespace = archive::index(&cp).unwrap().branches[0].namespace.clone();
    let mut branch: Value =
        serde_json::from_str(&cp.host.read_text(&namespace).unwrap().unwrap()).unwrap();
    branch["messages"][0]["metadata"]["unknown.a"] = json!("PRIVATE_VALUE_CANARY");
    *cp.host.inline_mut(&namespace).unwrap() = Value::String(branch.to_string());
    let p = profile();
    let image = Envelope {
        changed_secs: 0,
        schema: SCHEMA,
        profile: p.format(),
        identity: "source".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            display: p.metadata(&cp).unwrap(),
            checkpoint: cp.into(),
        })),
    };
    let encoded = image.encode(&p).unwrap();
    let path = root.path().join(".runtime/source.session");
    fs::write(&path, &encoded).unwrap();
    let repo = selected(root.path(), &source, false).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::Ready);
    assert_eq!(fs::read(&path).unwrap(), encoded);
    let runtime = repo.runtime().unwrap();
    // Runtime::open has its existing commit; only the archived read is under
    // the no-write assertion below (the open-write policy belongs to U5).
    let before_read = fs::read(&path).unwrap();
    let snapshot = runtime.snapshot().unwrap();
    let error = archive::read_branch(&snapshot, &namespace).unwrap_err();
    assert!(
        matches!(&error, archive::ArchiveError::InvalidBranch {namespace: bad,..} if bad == &namespace)
    );
    assert!(error.to_string().contains("unknown.a"));
    assert!(!error.to_string().contains("PRIVATE_VALUE_CANARY"));
    assert_eq!(fs::read(&path).unwrap(), before_read);
    assert_eq!(fs::read(&source).unwrap(), bytes());
    // After the failed read, the active lane can still accept and run a prompt.
    runtime
        .admit(sawyer_runtime::protocol::AdmittedControl {
            id: Id("new-prompt".into()),
            lane: snapshot.lane.clone(),
            scope: snapshot.scope.clone(),
            principal: "operator".into(),
            kind: sawyer_runtime::protocol::ControlKind::FollowUp(
                encode(
                    Id("prompt".into()),
                    &serde_json::from_value(
                        json!({"role":"user","content":"continue","timestamp":0}),
                    )
                    .unwrap(),
                )
                .unwrap()
                .into(),
            ),
        })
        .unwrap();
    let mut owner = runtime.claim().unwrap();
    assert!(owner.start_successor().unwrap());
    let sawyer_runtime::checkpoint::Effect::PrepareContext(request) = owner.advance().unwrap()
    else {
        panic!("prepare")
    };
    assert!(matches!(
        owner
            .complete_and_advance(|cp| {
                assert!(
                    cp.context_result(&request, sawyer_runtime::context::ContextAnswer::Unchanged)?
                );
                Ok(None)
            })
            .unwrap(),
        sawyer_runtime::checkpoint::Effect::Model { .. }
    ));
    assert_eq!(fs::read(&source).unwrap(), bytes());
}

#[test]
fn native_production_profile_refuses_delete_in_absent_legacy_broken_and_ready_modes() {
    for mode in [Mode::Absent, Mode::Legacy, Mode::InvalidImage, Mode::Ready] {
        let root = tempfile::tempdir().unwrap();
        let legacy = root.path().join("source.jsonl");
        let image = root.path().join(".runtime/source.session");
        if mode == Mode::Legacy {
            fs::write(&legacy, bytes()).unwrap();
        }
        if mode == Mode::InvalidImage {
            fs::create_dir(root.path().join(".runtime")).unwrap();
            fs::write(&image, b"broken").unwrap();
        }
        if mode == Mode::Ready {
            let repo =
                native::open_for_create(root.path(), Path::new(""), "source", Arc::new(profile()))
                    .unwrap();
            repo.create(checkpoint()).unwrap();
        }
        let before_image = fs::read(&image).ok();
        let before_source = fs::read(&legacy).ok();
        let repo =
            native::open_for_delete(root.path(), Path::new(""), "source", Arc::new(profile()))
                .unwrap();
        assert_eq!(repo.mode().unwrap(), mode);
        assert!(repo.delete_dormant().is_err());
        if mode == Mode::Absent {
            assert!(repo.clear_absent().is_err());
        }
        assert_eq!(fs::read(&image).ok(), before_image);
        assert_eq!(fs::read(&legacy).ok(), before_source);
    }
}

#[test]
fn native_production_profile_cleanup_fault_is_reported_once_and_never_retried() {
    for fault in [native::Fault::Unlink, native::Fault::SourceDirectorySync] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("old.jsonl");
        fs::write(&source, bytes()).unwrap();
        let repo =
            selected_with_fs(root.path(), &source, true, native::FaultFs::armed(fault)).unwrap();
        assert_eq!(repo.mode().unwrap(), Mode::Ready);
        assert_eq!(repo.take_diagnostics().unwrap().len(), 1);
        drop(repo);
        let after = fs::read(&source).ok();
        if fault == native::Fault::Unlink {
            assert_eq!(after, Some(bytes()));
        } else {
            assert!(after.is_none());
        }
        for _ in 0..3 {
            let repo = selected(root.path(), &source, false).unwrap();
            assert!(repo.take_diagnostics().unwrap().is_empty());
        }
        assert_eq!(fs::read(&source).ok(), after);
    }
}

#[test]
fn replay_validation_refuses_old_seed_or_bad_shape_without_writing() {
    for old_form in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let repo = native::open(root.path(), Path::new(""), "source", Arc::new(profile())).unwrap();
        repo.create(checkpoint()).unwrap();
        let runtime = repo.runtime().unwrap();
        let expected = runtime.snapshot().unwrap();
        let path = root.path().join(".runtime/source.session");
        let bytes = fs::read(&path).unwrap();
        assert!(runtime
            .transaction(|cp| {
                if old_form {
                    cp.messages[0].metadata.insert(
                        "sawyer.message.v1".into(),
                        json!({"role":"user","content":"old","timestamp":1}),
                    );
                } else {
                    cp.messages[0].content.clear();
                }
                Ok(())
            })
            .is_err());
        assert!(runtime.fenced());
        assert_eq!(fs::read(&path).unwrap(), bytes);
        drop(runtime);
        drop(repo);
        let reopened =
            native::open(root.path(), Path::new(""), "source", Arc::new(profile())).unwrap();
        assert_eq!(fs::read(&path).unwrap(), bytes);
        // Opening a Runtime performs its own recovery commit. Compare bytes
        // before that legitimate write, then compare recovered checkpoint data.
        crate::assert_same_checkpoint(&reopened.runtime().unwrap().snapshot().unwrap(), &expected);
    }
}

#[test]
fn schema8_kernel_keys_are_refused_without_fallback_or_write() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().to_path_buf();
    fs::create_dir_all(folder.join(".runtime")).unwrap();
    let image = include_bytes!("fixtures/schema8_kernel_keys.chat");
    let path = folder.join(".runtime/source.session");
    let source = folder.join("source.jsonl");
    let legacy = bytes();
    fs::write(&path, image).unwrap();
    fs::write(&source, &legacy).unwrap();
    // Inspect classification without import or cleanup, then exercise normal open.
    let repo =
        native::open_for_delete(root.path(), Path::new(""), "source", Arc::new(profile())).unwrap();
    assert_eq!(
        repo.mode().unwrap(),
        Mode::InvalidImage,
        "schema8 image was accepted"
    );
    drop(repo);
    assert!(native::open(root.path(), Path::new(""), "source", Arc::new(profile())).is_err());
    let mut refused = false;
    let _ = native::visit_list(&folder, &profile(), |row| {
        assert_eq!(row.identity, "source");
        assert!(row.display.is_err());
        refused = true;
        std::ops::ControlFlow::<()>::Continue(())
    })
    .unwrap();
    assert!(refused);
    assert_eq!(fs::read(&path).unwrap(), image);
    assert_eq!(fs::read(&source).unwrap(), legacy);
}

#[test]
fn first_user_changes_list_metadata_with_shared_header_and_settings() {
    let input = bytes();
    let header = input.split_inclusive(|b| *b == b'\n').next().unwrap();
    let p = profile();
    let legacy = p.decode_legacy_source(header, "source").unwrap();
    let before = p.checkpoint_for_legacy(&*legacy).unwrap();
    let mut after = before.clone();
    after.messages.push(
        encode(
            Id("first".into()),
            &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
                content: sawyer_runtime_messages::UserContent::Text("first user".into()),
                timestamp: 1,
            }),
        )
        .unwrap(),
    );
    assert!(
        p.metadata_changed(&before, &after),
        "first user preview was hidden by unchanged header/settings"
    );
}

#[test]
fn native_missing_preview_in_header_and_snapshot_refuses_without_fallback() {
    use sawyer_runtime::repository::envelope::{Body, Envelope, Live, SCHEMA};
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    let p = profile();
    let cp = checkpoint();
    let mut display = p.metadata(&cp).unwrap();
    display.as_object_mut().unwrap().remove("preview");
    let image = Envelope {
        changed_secs: 0,
        schema: SCHEMA,
        profile: p.format(),
        identity: "source".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            display,
            checkpoint: cp.into(),
        })),
    };
    // Encoding takes the same display for bounded header and snapshot. Their
    // equality and both checksums hold; only the required preview is absent.
    let encoded = image.encode(&FixtureProfile(p.format())).unwrap();
    let path = root.path().join(".runtime/source.session");
    fs::write(&path, &encoded).unwrap();
    assert!(
        selected(root.path(), &source, false).is_err(),
        "missing preview was accepted"
    );
    assert_eq!(fs::read(path).unwrap(), encoded);
    assert_eq!(fs::read(source).unwrap(), bytes());
}

/// Fixture writer only: allow malformed bounded metadata while using the real
/// framing/checksum implementation. Production open always uses SawyerProfile.
pub(crate) struct FixtureProfile(pub(crate) Format);
impl Profile for FixtureProfile {
    fn format(&self) -> Format {
        self.0.clone()
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, id: &str) -> Result<(), String> {
        profile().validate_checkpoint(cp, id)
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<Value, String> {
        profile().metadata(cp)
    }
    fn validate_metadata(&self, _: &Value, _: &str) -> Result<(), String> {
        Ok(())
    }
    fn list_metadata(&self, value: &Value) -> Result<Value, String> {
        Ok(value.clone())
    }
    fn metadata_changed(&self, before: &Checkpoint, after: &Checkpoint) -> bool {
        profile().metadata_changed(before, after)
    }
    fn decode_legacy_source(
        &self,
        bytes: &[u8],
        id: &str,
    ) -> Result<Arc<dyn LegacySource>, RepositoryError> {
        profile().decode_legacy_source(bytes, id)
    }
    fn legacy_list_metadata(&self, bytes: &[u8], id: &str) -> Result<Value, String> {
        profile().legacy_list_metadata(bytes, id)
    }
    fn checkpoint_for_legacy(
        &self,
        legacy: &dyn LegacySource,
    ) -> Result<Checkpoint, RepositoryError> {
        profile().checkpoint_for_legacy(legacy)
    }
    fn validate_legacy_import(
        &self,
        legacy: &dyn LegacySource,
        cp: &Checkpoint,
    ) -> Result<(), RepositoryError> {
        profile().validate_legacy_import(legacy, cp)
    }
    fn audit_tool(&self, grant: &Grant) -> String {
        profile().audit_tool(grant)
    }
}

#[test]
fn native_old_profile_and_current_bad_preview_seed_refuse_without_fallback() {
    use sawyer_runtime::repository::envelope::{Body, Envelope, Live, SCHEMA};
    for fault in [
        "old-profile",
        "missing-ordinal",
        "outside-seed",
        "old-index",
    ] {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(".runtime")).unwrap();
        let source = root.path().join("old.jsonl");
        fs::write(&source, bytes()).unwrap();
        let p = profile();
        let mut cp = checkpoint();
        let mut display = p.metadata(&cp).unwrap();
        let mut format = p.format();
        match fault {
            "old-profile" => {
                format.version = 1;
                display.as_object_mut().unwrap().remove("preview");
            }
            "missing-ordinal" => {
                cp.host.inline_mut(archive::TREE).unwrap()["legacy"]
                    .as_object_mut()
                    .unwrap()
                    .remove("preview_message");
            }
            "old-index" => {
                *cp.host.inline_mut(archive::INDEX).unwrap() = json!({"version":2,"branches":[]})
            }
            _ => {
                cp.host.inline_mut(archive::TREE).unwrap()["legacy"]["preview_message"] = json!(99)
            }
        }
        let image = Envelope {
            changed_secs: 0,
            schema: SCHEMA,
            profile: format.clone(),
            identity: "source".into(),
            revision: 1,
            body: Body::Live(Box::new(Live {
                display,
                checkpoint: cp.into(),
            })),
        };
        let encoded = image.encode(&FixtureProfile(format)).unwrap();
        let path = root.path().join(".runtime/source.session");
        fs::write(&path, &encoded).unwrap();
        assert!(selected(root.path(), &source, false).is_err(), "{fault}");
        assert_eq!(fs::read(path).unwrap(), encoded);
        assert_eq!(fs::read(source).unwrap(), bytes());
    }
}

#[test]
fn legacy_header_observation_has_explicit_empty_preview() {
    let value = profile().legacy_list_metadata(&bytes(), "source").unwrap();
    assert_eq!(value["preview"], json!("Empty"));
    assert_eq!(
        ListHeader::deserialize(value).unwrap().preview,
        crate::preview::Preview::Empty
    );
}

#[test]
fn native_first_user_replaces_header_and_non_preview_settings_append() {
    for first_user in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join("old.jsonl");
        let input = bytes();
        let header = input.split_inclusive(|b| *b == b'\n').next().unwrap();
        fs::write(&source, header).unwrap();
        let repo = selected(root.path(), &source, true).unwrap();
        let runtime = repo.runtime().unwrap();
        let path = root.path().join(".runtime/source.session");
        let before = fs::read(&path).unwrap();
        runtime
            .transaction(|cp| {
                if first_user {
                    cp.messages.push(
                        encode(
                            Id("new-user".into()),
                            &sawyer_runtime_messages::Message::User(
                                sawyer_runtime_messages::UserMessage {
                                    content: sawyer_runtime_messages::UserContent::Text(
                                        "first user".into(),
                                    ),
                                    timestamp: 1,
                                },
                            ),
                        )
                        .unwrap(),
                    );
                } else {
                    cp.host.inline_mut(archive::SETTINGS).unwrap()["thinking_level"] =
                        json!("high");
                }
                Ok(())
            })
            .unwrap();
        let after = fs::read(&path).unwrap();
        assert_eq!(after.starts_with(&before), !first_user);
        let header = sawyer_runtime::repository::envelope::read_header(
            after.as_slice(),
            &profile().format(),
        )
        .unwrap();
        let display = ListHeader::deserialize(header.display.unwrap()).unwrap();
        assert_eq!(
            display.preview.label(),
            if first_user {
                "first user"
            } else {
                "(no messages)"
            }
        );
        let expected = runtime.snapshot().unwrap();
        drop(runtime);
        drop(repo);
        let reopened = selected(root.path(), &source, false).unwrap();
        assert_eq!(&*reopened.read_checkpoint().unwrap().unwrap(), &expected);
    }
}

#[test]
fn platform_preserving_clear_appends_when_preview_stays_empty() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("old.jsonl");
    let legacy = String::from_utf8(bytes()).unwrap().replace("hello", "   ");
    fs::write(&source, legacy).unwrap();
    let repo = selected(root.path(), &source, true).unwrap();
    let runtime = repo.runtime().unwrap();
    let path = root.path().join(".runtime/source.session");
    let before = fs::read(&path).unwrap();
    repo.edit_prepared(&runtime, |cp| Ok(archive::prepare(cp, "operator")?))
        .unwrap();
    let expected = runtime.snapshot().unwrap();
    let after = fs::read(path).unwrap();
    assert!(after.len() > before.len() && after.starts_with(&before));
    let decode =
        |bytes: &[u8]| sawyer_runtime::repository::file_codec::decode(bytes, &profile()).unwrap();
    let torn = decode(&after[..after.len() - 1]);
    assert!(torn.torn);
    assert_eq!(torn.image, decode(&before).image);
    drop(runtime);
    drop(repo);
    let reopened = selected(root.path(), &source, false).unwrap();
    crate::assert_same_checkpoint(&reopened.runtime().unwrap().snapshot().unwrap(), &expected);
    assert_eq!(archive::index(&expected).unwrap().branches.len(), 1);
}

#[test]
fn native_first_text_after_clear_replaces_with_archive_then_ordinary_write_appends() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("old.jsonl");
    fs::write(&source, bytes()).unwrap();
    let repo = selected(root.path(), &source, true).unwrap();
    let runtime = repo.runtime().unwrap();
    runtime
        .transaction(|cp| {
            let edit = archive::prepare(cp, "operator")?;
            cp.edit(edit, Durability::RestartSafe)
        })
        .unwrap();
    let cleared = runtime.snapshot().unwrap();
    let namespace = archive::index(&cleared).unwrap().branches[0]
        .namespace
        .clone();
    let kept = archive::read_branch(&cleared, &namespace).unwrap();
    let path = root.path().join(".runtime/source.session");
    let clear_bytes = fs::read(&path).unwrap();
    // Clearing the text preview changes the header, even though the branch is retained.
    let position = sawyer_runtime::repository::file_codec::decode(&clear_bytes, &profile())
        .unwrap()
        .position;
    assert_eq!(position.valid_bytes, position.snapshot_bytes);
    runtime
        .transaction(|cp| {
            cp.messages.push(
                encode(
                    Id("new-user".into()),
                    &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
                        content: sawyer_runtime_messages::UserContent::Text(
                            "new branch preview".into(),
                        ),
                        timestamp: 1,
                    }),
                )
                .unwrap(),
            );
            Ok(())
        })
        .unwrap();
    let first_bytes = fs::read(&path).unwrap();
    assert!(!first_bytes.starts_with(&clear_bytes));
    let header = sawyer_runtime::repository::envelope::read_header(
        first_bytes.as_slice(),
        &profile().format(),
    )
    .unwrap();
    assert_eq!(
        ListHeader::deserialize(header.display.unwrap())
            .unwrap()
            .preview
            .label(),
        "new branch preview"
    );
    assert_eq!(
        archive::read_branch(&runtime.snapshot().unwrap(), &namespace).unwrap(),
        kept
    );
    runtime
        .transaction(|cp| {
            cp.host.inline_mut(HEADER).unwrap()["updated_at"] = json!("later");
            Ok(())
        })
        .unwrap();
    let next = fs::read(&path).unwrap();
    assert!(next.starts_with(&first_bytes));
    let expected = runtime.snapshot().unwrap();
    drop(runtime);
    drop(repo);
    let reopened = selected(root.path(), &source, false).unwrap();
    crate::assert_same_checkpoint(&reopened.read_checkpoint().unwrap().unwrap(), &expected);
    assert_eq!(archive::read_branch(&expected, &namespace).unwrap(), kept);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_native_footer_counts_import_appends_clear_and_reopen(
        turns in prop::collection::vec((any::<bool>(), "[a-z<> \\t]{0,40}"), 1..12),
    ) {
        use sawyer_runtime::repository::{envelope, footer};
        let root=tempfile::tempdir().unwrap();
        let source=root.path().join("old.jsonl");fs::write(&source,bytes()).unwrap();
        let repo=selected(root.path(),&source,true).unwrap();
        let runtime=repo.runtime().unwrap();
        let path=root.path().join(".runtime/source.session");
        let mut expected=1u64;
        for (clear,text) in turns {
            if clear {
                runtime.transaction(|cp| {
                    let request=archive::prepare(cp,"person")?;
                    cp.edit(request,Durability::RestartSafe)
                }).unwrap();
                expected=0;
                let raw=fs::read(&path).unwrap();
                let header=envelope::read_header(raw.as_slice(),&profile().format()).unwrap();
                prop_assert_eq!(footer::decode(&raw[raw.len()-footer::SIZE..],&header,raw.len() as u64).unwrap().count.value,0);
            }
            let trimmed=text.trim();
            expected+=u64::from(!trimmed.is_empty()&&!trimmed.starts_with('<'));
            runtime.transaction(|cp| {
                let typed=serde_json::from_value(json!({"role":"user","timestamp":1,"content":text})).unwrap();
                cp.messages.push(encode(Id("same".into()),&typed).unwrap());
                Ok(())
            }).unwrap();
            let raw=fs::read(&path).unwrap();
            let header=envelope::read_header(raw.as_slice(),&profile().format()).unwrap();
            let count=footer::decode(&raw[raw.len()-footer::SIZE..],&header,raw.len() as u64).unwrap().count;
            prop_assert_eq!(count.rule,crate::count::RULE);
            prop_assert_eq!(count.value,expected);
            prop_assert_eq!(crate::count::checkpoint(None,&runtime.snapshot().unwrap()).unwrap(),count);
        }
        drop(runtime);drop(repo);
        let before=fs::read(&path).unwrap();
        let reopened=selected(root.path(),&source,false).unwrap();
        prop_assert_eq!(crate::count::checkpoint(None,&reopened.read_checkpoint().unwrap().unwrap()).unwrap().value,expected);
        prop_assert_eq!(fs::read(&path).unwrap(),before);
    }
}
