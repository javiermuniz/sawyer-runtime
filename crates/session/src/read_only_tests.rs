use super::*;
use crate::runtime_import::{self, HEADER};
use proptest::prelude::*;
use sawyer_runtime::{
    protocol::Limits,
    repository::{
        envelope::{Envelope, Live, SCHEMA},
        native,
    },
};
use serde_json::json;
use std::{fs, io::Write, sync::Arc};
fn profile() -> SawyerProfile {
    SawyerProfile::new("scope".into(), Limits::default())
}
fn input(text: &str) -> Vec<u8> {
    format!("{{\"type\":\"session\",\"version\":3,\"id\":\"source\",\"cwd\":\"cwd\",\"timestamp\":\"then\"}}\n{}\n",json!({"type":"message","id":"m","parentId":null,"timestamp":"then","message":{"role":"user","timestamp":0,"content":text}})).into_bytes()
}
fn checkpoint(text: &str) -> Checkpoint {
    runtime_import::convert(
        &LegacyDocument::decode(&input(text), "source").unwrap(),
        "scope",
        Limits::default(),
    )
    .unwrap()
}
fn envelope(cp: Checkpoint) -> Envelope {
    Envelope {
        changed_secs: 0,
        schema: SCHEMA,
        profile: profile().format(),
        identity: "source".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            display: profile().metadata(&cp).unwrap(),
            checkpoint: cp.into(),
        })),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_read_only_prefix_is_complete_state_or_refusal(text in "(?s).{0,100}", selected in any::<usize>()) {
        let before=envelope(checkpoint(&text));let p=profile();let snapshot=before.encode(&p).unwrap();
        let mut after=before.clone();after.revision=2;
        let Body::Live(live)=&mut after.body else {unreachable!()};
        live.checkpoint.host.inline_mut(HEADER).unwrap()["updated_at"]=json!("later");
        let frame=file_codec::append(&before,&after,file_codec::Position {revision:1,snapshot_bytes:snapshot.len(),valid_bytes:snapshot.len()},&p).unwrap();
        let mut all=snapshot.clone();all.extend_from_slice(&frame);let cut=selected%(all.len()+1);
        let view=decode_canonical(&all[..cut],"source",&p);
        let captured=capture_bytes(all[..cut].to_vec(),"source",&p);
        if cut<snapshot.len() {prop_assert!(view.is_err());prop_assert!(captured.is_err());}
        else {
            let view=view.unwrap();let expected=if cut==all.len() {&after} else {&before};
            let Body::Live(live)=&expected.body else {unreachable!()};
            prop_assert_eq!(&view.checkpoint,&live.checkpoint);
            prop_assert_eq!(view.revision,expected.revision);
            prop_assert_eq!(view.valid_bytes,if cut==all.len() {all.len()} else {snapshot.len()});
            prop_assert_eq!(view.torn_tail,cut>snapshot.len() && cut<all.len());
            let captured=captured.unwrap();
            let boundary=if cut==all.len() {all.len()} else {snapshot.len()};
            prop_assert_eq!(captured.bytes(),&all[..boundary]);
            prop_assert_eq!(&captured.view().checkpoint,&live.checkpoint);
            let recaptured=decode_canonical(captured.bytes(),"source",&p).unwrap();
            prop_assert!(!recaptured.torn_tail);
            prop_assert_eq!(recaptured.revision,expected.revision);
            let (captured_view, captured_bytes)=captured.into_parts();
            prop_assert_eq!(captured_view.revision,expected.revision);
            prop_assert_eq!(captured_bytes.len(),boundary);
        }
    }
}

#[test]
fn platform_fork_refuses_truncated_archive_after_open() {
    use crate::{owned::SessionService, runtime_archive as archive};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.session");
    let mut cp = checkpoint("archive text");
    cp.edit(
        archive::prepare(&cp, "operator").unwrap(),
        sawyer_runtime::protocol::Durability::Volatile,
    )
    .unwrap();
    let key = archive::index(&cp).unwrap().branches.remove(0).namespace;
    fs::write(&path, envelope(cp).encode(&profile()).unwrap()).unwrap();
    let old = read_canonical(&path, "source", &profile()).unwrap();
    // Simulate damage outside the normal append and replacement protocol.
    fs::OpenOptions::new()
        .write(true)
        .open(path)
        .unwrap()
        .set_len(1)
        .unwrap();
    assert!(archive::read_branch(&old.checkpoint, &key).is_err());
    let service = SessionService::new(
        root.path().into(),
        "folder".into(),
        "scope".into(),
        Default::default(),
    );
    assert!(service.fork(&old, "fork", "cancel", "test").is_err());
    assert!(!root.path().join("folder/.runtime/fork.session").exists());
}

#[test]
fn platform_archived_view_reads_original_file_after_replacement() {
    use crate::runtime_archive::{self as archive, read_branch};
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.session");
    let mut cp = checkpoint(&"archive text".repeat(9000));
    cp.edit(
        archive::prepare(&cp, "operator").unwrap(),
        sawyer_runtime::protocol::Durability::Volatile,
    )
    .unwrap();
    let key = archive::index(&cp).unwrap().branches.remove(0).namespace;
    let expected = read_branch(&cp, &key).unwrap();
    fs::write(&path, envelope(cp).encode(&profile()).unwrap()).unwrap();
    let old = read_canonical(&path, "source", &profile()).unwrap();
    assert!(matches!(
        old.checkpoint.host.as_object().unwrap().records()[&key],
        sawyer_runtime::host_value::NamespaceRecord::Pinned(_)
    ));
    let mut temp = tempfile::NamedTempFile::new_in(root.path()).unwrap();
    temp.write_all(
        &envelope(checkpoint("replacement"))
            .encode(&profile())
            .unwrap(),
    )
    .unwrap();
    sawyer_runtime::durable_file::replace(temp, &path).unwrap();
    let new = read_canonical(&path, "source", &profile()).unwrap();
    assert!(archive::index(&new.checkpoint).unwrap().branches.is_empty());
    assert_eq!(read_branch(&old.checkpoint, &key).unwrap(), expected);
}

#[test]
fn read_only_view_coexists_with_writer_append_and_replacement_without_recovery() {
    let root = tempfile::tempdir().unwrap();
    let p = profile();
    let trace_fs = Arc::new(native::TracingFs::new(
        sawyer_runtime::durable_file::CountingTrace::default(),
    ));
    let repo = native::open_for_create_with_fs(
        root.path(),
        Path::new(""),
        "source",
        Arc::new(p.clone()),
        trace_fs.clone(),
    )
    .unwrap();
    repo.create(checkpoint("first")).unwrap();
    let runtime = repo.runtime().unwrap();
    let path = root.path().join(".runtime/source.session");
    // An open writer does not block capture, and capture never imports/recovers.
    let captured = capture_canonical(&path, "source", &p).unwrap();
    assert_eq!(captured.bytes(), fs::read(&path).unwrap());
    assert_eq!(&*captured.view().checkpoint, &runtime.snapshot().unwrap());
    crate::assert_same_checkpoint(
        &read_canonical(&path, "source", &p).unwrap().checkpoint,
        &runtime.snapshot().unwrap(),
    );
    runtime
        .transaction(|cp| {
            cp.host.inline_mut(HEADER).unwrap()["updated_at"] = json!("later");
            Ok(())
        })
        .unwrap();
    let before_replace = runtime.snapshot().unwrap();
    let old_handle = File::open(&path).unwrap();
    #[cfg(windows)]
    let renames = trace_fs.trace.snapshot().open_image_renames;
    runtime
        .transaction(|cp| {
            cp.host.inline_mut(HEADER).unwrap()["name"] = json!("renamed");
            Ok(())
        })
        .unwrap();
    #[cfg(windows)]
    assert_eq!(trace_fs.trace.snapshot().open_image_renames, renames + 1);
    let latest = runtime.snapshot().unwrap();
    let old = capture_bytes(bytes(old_handle, &path).unwrap(), "source", &p).unwrap();
    assert_eq!(&*old.view().checkpoint, &before_replace);
    assert_eq!(
        decode_canonical(old.bytes(), "source", &p)
            .unwrap()
            .checkpoint,
        old.view().checkpoint
    );
    let saved = fs::read(&path).unwrap();
    crate::assert_same_checkpoint(
        &read_canonical(&path, "source", &p).unwrap().checkpoint,
        &latest,
    );
    assert_eq!(fs::read(&path).unwrap(), saved);
    drop(runtime);
    drop(repo);
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"torn suffix")
        .unwrap();
    let torn = fs::read(&path).unwrap();
    let view = read_canonical(&path, "source", &p).unwrap();
    let captured = capture_canonical(&path, "source", &p).unwrap();
    assert!(captured.view().torn_tail);
    assert_eq!(captured.bytes(), saved);
    assert_eq!(&*captured.view().checkpoint, &latest);
    assert!(view.torn_tail);
    crate::assert_same_checkpoint(&view.checkpoint, &latest);
    assert_eq!(view.valid_bytes, saved.len());
    assert_eq!(fs::read(&path).unwrap(), torn);
    assert!(read_canonical(&path, "other", &p).is_err());
    assert!(capture_canonical(&path, "other", &p).is_err());
    assert_eq!(fs::read(&path).unwrap(), torn);
}

#[test]
fn legacy_read_keeps_torn_bytes_and_damaged_canonical_has_no_fallback() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("old.jsonl");
    let mut torn = input("first");
    torn.extend_from_slice(b"{\"type\":");
    fs::write(&source, &torn).unwrap();
    let doc = read_legacy(&source, "source").unwrap();
    assert!(!doc.complete());
    assert_eq!(doc.text().as_bytes(), input("first"));
    assert_eq!(fs::read(&source).unwrap(), torn);
    let image = root.path().join("source.session");
    fs::write(&image, b"bad image").unwrap();
    assert!(read_canonical(&image, "source", &profile()).is_err());
    assert_eq!(fs::read(&image).unwrap(), b"bad image");
    assert_eq!(fs::read(&source).unwrap(), torn);
    assert_eq!(fs::read_dir(root.path()).unwrap().count(), 2);
}

fn assert_native_classification(bytes: &[u8]) {
    use sawyer_runtime::repository::Mode;
    let root = tempfile::tempdir().unwrap();
    let observer = root.path().join("observation.session");
    fs::write(&observer, bytes).unwrap();
    let images = root.path().join(".runtime");
    fs::create_dir(&images).unwrap();
    fs::write(images.join("source.session"), bytes).unwrap();
    let p = profile();
    let view = read_canonical(&observer, "source", &p);
    // The owning boundary may certify/truncate its separate copy. The view
    // must leave its input untouched and return the same classification.
    let repo = native::open_for_delete(root.path(), Path::new(""), "source", Arc::new(p)).unwrap();
    match (repo.mode().unwrap(), view) {
        (Mode::Ready, Ok(view)) => {
            let image = repo.snapshot().unwrap().unwrap();
            let Body::Live(live) = image.body else {
                unreachable!()
            };
            assert_eq!(view.checkpoint, live.checkpoint);
            assert_eq!(view.revision, image.revision);
        }
        (Mode::Deleted, Err(ViewError::Deleted))
        | (Mode::InvalidImage, Err(ViewError::Invalid(_))) => (),
        (mode, view) => panic!(
            "view/native classification differs: {mode:?}, view error {:?}",
            view.err()
        ),
    }
    assert_eq!(fs::read(observer).unwrap(), bytes);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_read_only_matches_native_classification(text in "(?s).{0,100}", selected in any::<usize>(), flip in any::<bool>()) {
        let p=profile();let before=envelope(checkpoint(&text));let mut bytes=before.encode(&p).unwrap();
        let mut after=before.clone();after.revision=2;
        let Body::Live(live)=&mut after.body else {unreachable!()};
        live.checkpoint.host.inline_mut(HEADER).unwrap()["updated_at"]=json!("later");
        bytes.extend(file_codec::append(&before,&after,file_codec::Position {revision:1,snapshot_bytes:bytes.len(),valid_bytes:bytes.len()},&p).unwrap());
        let at=selected%(bytes.len()+1);
        if flip {let len=bytes.len();bytes[at%len]^=1;} else {bytes.truncate(at);}
        assert_native_classification(&bytes);
    }
}

#[test]
fn read_only_matches_native_on_named_damage_versions_and_tombstone() {
    use crate::runtime_profile::platform_tests::FixtureProfile;
    use sawyer_runtime::repository::envelope::Audit;
    let p = profile();
    let image = envelope(checkpoint("first"));
    let bytes = image.encode(&p).unwrap();
    assert_native_classification(&bytes);
    let display_offset = bytes
        .windows(b"preview".len())
        .position(|v| v == b"preview")
        .unwrap();
    let payload_offset = bytes
        .windows(b"checkpoint".len())
        .position(|v| v == b"checkpoint")
        .unwrap();
    for offset in [8, display_offset, payload_offset] {
        let mut changed = bytes.clone();
        changed[offset] ^= 1;
        assert_native_classification(&changed);
    }
    let mut old = image.clone();
    old.profile.version = 1;
    assert_native_classification(&old.encode(&FixtureProfile(old.profile.clone())).unwrap());
    let mut missing = image.clone();
    let Body::Live(live) = &mut missing.body else {
        unreachable!()
    };
    live.display.as_object_mut().unwrap().remove("preview");
    assert_native_classification(&missing.encode(&FixtureProfile(p.format())).unwrap());
    let mut deleted = image;
    deleted.body = Body::Deleted(Audit::default());
    assert_native_classification(&deleted.encode(&p).unwrap());
}

#[test]
fn header_prefix_distinguishes_oversize_from_read_failure() {
    let limit = sawyer_runtime::repository::envelope::HEADER_LIMIT;
    let mut exact = vec![b'x'; limit];
    exact.push(b'\n');
    assert_eq!(
        legacy_header_prefix(&mut std::io::Cursor::new(exact))
            .unwrap()
            .unwrap()
            .len(),
        limit
    );
    assert!(
        legacy_header_prefix(&mut std::io::Cursor::new(vec![b'x'; limit + 1]))
            .unwrap()
            .is_none()
    );
    struct Failed;
    impl std::io::Read for Failed {
        fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "read failure",
            ))
        }
    }
    impl std::io::BufRead for Failed {
        fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
            Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "read failure",
            ))
        }
        fn consume(&mut self, _: usize) {}
    }
    assert_eq!(
        legacy_header_prefix(&mut Failed).unwrap_err().to_string(),
        "read failure"
    );
    assert_eq!(
        legacy_header_line(&mut Failed).unwrap_err().to_string(),
        "read failure"
    );
}

#[test]
fn export_prefix_keeps_exact_observation_across_append_and_replacement() {
    let root = tempfile::tempdir().unwrap();
    let p = profile();
    let trace_fs = Arc::new(native::TracingFs::new(
        sawyer_runtime::durable_file::CountingTrace::default(),
    ));
    let repo = native::open_for_create_with_fs(
        root.path(),
        Path::new(""),
        "source",
        Arc::new(p.clone()),
        trace_fs.clone(),
    )
    .unwrap();
    repo.create(checkpoint("first")).unwrap();
    let runtime = repo.runtime().unwrap();
    let path = root.path().join(".runtime/source.session");
    let first = fs::read(&path).unwrap();
    let mut first_reader = capture_prefix(&path, "source", &p).unwrap();
    runtime
        .transaction(|cp| {
            cp.host.inline_mut(HEADER).unwrap()["updated_at"] = json!("later");
            Ok(())
        })
        .unwrap();
    let second = fs::read(&path).unwrap();
    assert!(second.len() > first.len());
    let mut copied = Vec::new();
    first_reader.read_to_end(&mut copied).unwrap();
    assert_eq!(copied, first);
    let mut second_reader = capture_prefix(&path, "source", &p).unwrap();
    #[cfg(windows)]
    let renames = trace_fs.trace.snapshot().open_image_renames;
    runtime
        .transaction(|cp| {
            cp.host.inline_mut(HEADER).unwrap()["name"] = json!("rename");
            Ok(())
        })
        .unwrap();
    #[cfg(windows)]
    assert_eq!(trace_fs.trace.snapshot().open_image_renames, renames + 1);
    copied.clear();
    second_reader.read_to_end(&mut copied).unwrap();
    assert_eq!(copied, second);
    assert_ne!(fs::read(&path).unwrap(), second);
    let complete = fs::read(&path).unwrap();
    fs::OpenOptions::new()
        .append(true)
        .open(&path)
        .unwrap()
        .write_all(b"torn suffix")
        .unwrap();
    let mut reader = capture_prefix(&path, "source", &p).unwrap();
    assert_eq!(reader.length(), complete.len() as u64);
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(complete.len() as u64)
        .unwrap();
    copied.clear();
    reader.read_to_end(&mut copied).unwrap();
    assert_eq!(copied, complete);
    // Deliberate out-of-protocol truncation must fail the copy, not export zeros.
    let mut reader = capture_prefix(&path, "source", &p).unwrap();
    fs::OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(1)
        .unwrap();
    assert_eq!(
        reader.read_to_end(&mut Vec::new()).unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
}

#[test]
fn export_prefix_authenticates_without_claiming_profile_validation() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.session");
    let p = profile();
    let mut image = envelope(checkpoint("first"));
    let Body::Live(live) = &mut image.body else {
        unreachable!()
    };
    live.checkpoint.host.inline_mut(HEADER).unwrap()["id"] = json!("other");
    let bytes = image.encode(&p).unwrap();
    fs::write(&path, &bytes).unwrap();
    assert!(read_canonical(&path, "source", &p).is_err());
    let mut reader = capture_prefix(&path, "source", &p).unwrap();
    let mut copied = Vec::new();
    reader.read_to_end(&mut copied).unwrap();
    assert_eq!(copied, bytes);
    assert!(capture_prefix(&path, "other", &p).is_err());
    let mut damaged = bytes.clone();
    let header_len = u32::from_le_bytes(damaged[8..12].try_into().unwrap()) as usize;
    let payload = 12 + header_len + 32 + 40;
    damaged[payload] ^= 1;
    fs::write(&path, &damaged).unwrap();
    assert!(capture_prefix(&path, "source", &p).is_err());
    assert_eq!(fs::read(&path).unwrap(), damaged);
    image.body = Body::Deleted(Default::default());
    fs::write(&path, image.encode(&p).unwrap()).unwrap();
    assert!(matches!(
        capture_prefix(&path, "source", &p),
        Err(ViewError::Deleted)
    ));
}

#[test]
fn export_prefix_checks_interior_damage_and_skips_semantic_decode() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("source.session");
    let p = profile();
    let base = envelope(checkpoint("first")).encode(&p).unwrap();
    // Valid framing does not claim valid JSON. The receiver must refuse this.
    let frame = file_codec::frame(1, 2, b"not JSON", &[0; 112]);
    let mut all = base.clone();
    all.extend_from_slice(&frame);
    fs::write(&path, &all).unwrap();
    let mut reader = capture_prefix(&path, "source", &p).unwrap();
    let mut copied = Vec::new();
    reader.read_to_end(&mut copied).unwrap();
    assert_eq!(copied, all);
    assert!(read_canonical(&path, "source", &p).is_err());
    all[base.len() + 64] ^= 1;
    // Checksum failure in the final frame is an unacknowledged torn tail.
    fs::write(&path, &all).unwrap();
    let mut reader = capture_prefix(&path, "source", &p).unwrap();
    copied.clear();
    reader.read_to_end(&mut copied).unwrap();
    assert_eq!(copied, base);
    // The same damage with following bytes is interior and must refuse.
    all.push(1);
    fs::write(&path, &all).unwrap();
    assert!(capture_prefix(&path, "source", &p).is_err());
}
