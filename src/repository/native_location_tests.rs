use super::*;
use crate::{checkpoint::Checkpoint, protocol::*, repository::test_profile::TestProfile};

fn checkpoint() -> Checkpoint {
    Checkpoint::new_closed(
        Id("lane".into()),
        "test:one".into(),
        vec![],
        Limits::default(),
    )
}

#[test]
fn lease_only_and_repository_opens_exclude_each_other() {
    let root = tempfile::tempdir().unwrap();
    let relative = Path::new("folder");
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    let canonical_root = fs::canonicalize(root.path()).unwrap();
    assert_eq!(lease.sessions_path(), canonical_root.join(relative));
    assert_eq!(
        lease.image_path(),
        canonical_root.join("folder/.runtime/one.session")
    );
    assert!(matches!(
        open(root.path(), relative, "one", Arc::new(TestProfile)),
        Err(Error::Busy)
    ));
    assert!(matches!(
        acquire_location(root.path(), relative, "one"),
        Err(Error::Busy)
    ));
    // Different identities in one folder have independent locks; the key
    // is the pair of folder and identity.
    drop(acquire_location(root.path(), relative, "two").unwrap());
    drop(lease);
    let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
    assert!(matches!(
        acquire_location(root.path(), relative, "one"),
        Err(Error::Busy)
    ));
    drop(repo);
    drop(acquire_location(root.path(), relative, "one").unwrap());
}

#[test]
fn lease_only_never_loads_recovers_imports_or_cleans_source_bytes() {
    let root = tempfile::tempdir().unwrap();
    let relative = Path::new("folder");
    let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
    repo.create(checkpoint()).unwrap();
    drop(repo);
    let image = root.path().join("folder/.runtime/one.session");
    let mut before = fs::read(&image).unwrap();
    before.extend_from_slice(b"incomplete append");
    fs::write(&image, &before).unwrap();
    let source = root.path().join("folder/one.jsonl");
    let legacy = serde_json::to_vec(&checkpoint()).unwrap();
    fs::write(&source, &legacy).unwrap();
    let temporary = image
        .parent()
        .unwrap()
        .join(format!("{}orphan.tmp", temp_prefix("one")));
    fs::write(&temporary, b"uncommitted").unwrap();
    for _ in 0..2 {
        let lease = acquire_location(root.path(), relative, "one").unwrap();
        assert_eq!(fs::read(lease.image_path()).unwrap(), before);
        drop(lease);
        assert_eq!(fs::read(&image).unwrap(), before);
        assert_eq!(fs::read(&source).unwrap(), legacy);
        assert_eq!(fs::read(&temporary).unwrap(), b"uncommitted");
    }
    // Invalid images are equally opaque to lease acquisition.
    fs::write(&image, b"invalid image").unwrap();
    drop(acquire_location(root.path(), relative, "one").unwrap());
    assert_eq!(fs::read(&image).unwrap(), b"invalid image");
    assert_eq!(fs::read(&source).unwrap(), legacy);
}

#[test]
fn consuming_lease_for_create_retains_exclusion_and_refuses_existing_bytes() {
    let root = tempfile::tempdir().unwrap();
    let relative = Path::new("folder");
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    let image = lease.image_path().to_owned();
    let repo = lease.open_for_create(Arc::new(TestProfile), None).unwrap();
    assert_eq!(repo.mode().unwrap(), Mode::Absent);
    assert!(matches!(
        acquire_location(root.path(), relative, "one"),
        Err(Error::Busy)
    ));
    repo.create(checkpoint()).unwrap();
    drop(repo);
    let before = fs::read(&image).unwrap();
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    assert!(matches!(
        lease.open_for_create(Arc::new(TestProfile), None),
        Err(CreateError::Exists(ExistingSession::LiveImage))
    ));
    assert_eq!(fs::read(&image).unwrap(), before);
    // Refusal drops the consumed lease.
    drop(acquire_location(root.path(), relative, "one").unwrap());
    let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
    repo.delete_dormant().unwrap();
    drop(repo);
    let deleted = fs::read(&image).unwrap();
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    assert!(matches!(
        lease.open_for_create(Arc::new(TestProfile), None),
        Err(CreateError::Exists(ExistingSession::DeletedImage))
    ));
    assert_eq!(fs::read(&image).unwrap(), deleted);
    fs::write(&image, b"invalid image").unwrap();
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    assert!(matches!(
        lease.open_for_create(Arc::new(TestProfile), None),
        Err(CreateError::Exists(ExistingSession::InvalidImage { .. }))
    ));
    assert_eq!(fs::read(&image).unwrap(), b"invalid image");
    drop(acquire_location(root.path(), relative, "one").unwrap());
}

#[test]
fn create_from_lease_classifies_legacy_without_import_or_cleanup() {
    let root = tempfile::tempdir().unwrap();
    let relative = Path::new("folder");
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    let image = lease.image_path().to_owned();
    let source = lease.sessions_path().join("one.jsonl");
    let legacy = serde_json::to_vec(&checkpoint()).unwrap();
    fs::write(&source, &legacy).unwrap();
    assert!(matches!(
        lease.open_for_create(Arc::new(TestProfile), None),
        Err(CreateError::Exists(ExistingSession::LegacySource { .. }))
    ));
    assert_eq!(fs::read(&source).unwrap(), legacy);
    assert!(!image.exists());
    drop(acquire_location(root.path(), relative, "one").unwrap());
}

#[test]
fn refused_create_keeps_a_torn_destination_byte_equal() {
    for deleted in [false, true] {
        for consumed in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let relative = Path::new("folder");
            let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
            repo.create(checkpoint()).unwrap();
            if deleted {
                repo.delete_dormant().unwrap();
            }
            drop(repo);
            let image = root.path().join("folder/.runtime/one.session");
            let complete = fs::read(&image).unwrap();
            let mut before = complete.clone();
            before.extend_from_slice(b"incomplete append");
            fs::write(&image, &before).unwrap();
            if consumed {
                let lease = acquire_location(root.path(), relative, "one").unwrap();
                let expected = if deleted {
                    ExistingSession::DeletedImage
                } else {
                    ExistingSession::LiveImage
                };
                assert!(matches!(
                    lease.open_for_create(Arc::new(TestProfile), None),
                    Err(CreateError::Exists(actual)) if actual == expected
                ));
            } else {
                assert!(matches!(
                    open_for_create(root.path(), relative, "one", Arc::new(TestProfile)),
                    Err(Error::Conflict)
                ));
            }
            assert!(
                fs::read(&image).unwrap() == before,
                "refused Create changed the torn destination bytes"
            );
            drop(acquire_location(root.path(), relative, "one").unwrap());
            // Normal open still recovers and certifies the same complete prefix.
            let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
            assert_eq!(
                repo.mode().unwrap(),
                if deleted { Mode::Deleted } else { Mode::Ready }
            );
            assert_eq!(fs::read(&image).unwrap(), complete);
        }
    }
}

#[test]
fn create_observation_never_certifies_or_sets_an_append_position() {
    let root = tempfile::tempdir().unwrap();
    let relative = Path::new("folder");
    let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
    repo.create(checkpoint()).unwrap();
    drop(repo);
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    let fs = FaultFs::armed(Fault::Certification);
    let (state, native) = lease
        .read(&TestProfile, None, ReadMode::Observe, fs.clone())
        .unwrap();
    assert_eq!(
        state.existing_session().unwrap(),
        Some(ExistingSession::LiveImage)
    );
    assert!(native.position.is_none());
    assert!(native.append_file.is_none());
    // Observation did not enter certification and consume its armed fault.
    assert!(fs.before_certify().is_err());
    drop(native);
    drop(acquire_location(root.path(), relative, "one").unwrap());
}

#[test]
fn refused_create_preserves_a_real_append_cut_in_the_middle() {
    let root = tempfile::tempdir().unwrap();
    let relative = Path::new("folder");
    let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
    repo.create(checkpoint()).unwrap();
    let before = repo.snapshot().unwrap().unwrap();
    drop(repo);
    let image = root.path().join("folder/.runtime/one.session");
    let complete = fs::read(&image).unwrap();
    let mut after = before.clone();
    after.revision += 1;
    after.changed_secs += 1;
    let frame = file_codec::append(
        &before,
        &after,
        Position {
            revision: before.revision,
            snapshot_bytes: complete.len(),
            valid_bytes: complete.len(),
        },
        &TestProfile,
    )
    .unwrap();
    let mut torn = complete.clone();
    torn.extend_from_slice(&frame[..frame.len() / 2]);
    let decoded = file_codec::decode(&torn, &TestProfile).unwrap();
    assert!(decoded.torn);
    assert_eq!(decoded.image, before);
    fs::write(&image, &torn).unwrap();
    let lease = acquire_location(root.path(), relative, "one").unwrap();
    assert!(matches!(
        lease.open_for_create(Arc::new(TestProfile), None),
        Err(CreateError::Exists(ExistingSession::LiveImage))
    ));
    assert_eq!(fs::read(&image).unwrap(), torn);
    let repo = open(root.path(), relative, "one", Arc::new(TestProfile)).unwrap();
    assert_eq!(repo.snapshot().unwrap().unwrap(), before);
    assert_eq!(fs::read(&image).unwrap(), complete);
}

#[test]
fn lease_only_sync_error_and_unwind_release_the_lock() {
    let root = tempfile::tempdir().unwrap();
    let relative = Path::new("folder");
    for fail_at in 1..=3 {
        let mut calls = 0;
        let result = acquire_location_with_sync(root.path(), relative, "one", |directory| {
            directory.sync_with(|_| {
                calls += 1;
                if calls == fail_at {
                    Err(io::Error::other("directory sync failed"))
                } else {
                    Ok(())
                }
            })
        });
        assert!(matches!(result, Err(Error::Storage(_))));
        assert_eq!(calls, fail_at);
        drop(acquire_location(root.path(), relative, "one").unwrap());
    }
    let result = std::panic::catch_unwind(|| {
        let _lease = acquire_location(root.path(), relative, "one").unwrap();
        panic!("unwind owning operation");
    });
    assert!(result.is_err());
    drop(acquire_location(root.path(), relative, "one").unwrap());
}

#[cfg(unix)]
#[test]
fn lease_sync_includes_both_alias_parents_once() -> Result<(), Box<dyn std::error::Error>> {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir()?;
    let anchor = root.path().canonicalize()?;
    fs::create_dir(anchor.join("aliases"))?;
    fs::create_dir(anchor.join("sessions"))?;
    fs::create_dir_all(anchor.join("store/images"))?;
    symlink("../sessions", anchor.join("aliases/link"))?;
    symlink("../store/images", anchor.join("sessions/.runtime"))?;
    let mut flushed = Vec::new();
    let location = acquire_location_with_sync(&anchor, Path::new("aliases/link"), "one", |dir| {
        dir.sync_with(|path| {
            flushed.push(path.to_owned());
            Ok(())
        })
    })?;
    assert_eq!(location.sessions_path(), anchor.join("sessions"));
    assert_eq!(
        location.image_path(),
        anchor.join("store/images/one.session")
    );
    flushed.sort();
    assert_eq!(
        flushed,
        ["", "aliases", "sessions", "store", "store/images"].map(|path| anchor.join(path))
    );
    Ok(())
}

#[test]
fn busy_destination_releases_the_source_on_error_return() {
    fn acquire_pair(root: &Path) -> Result<(), Error> {
        let _source = acquire_location(root, Path::new("from"), "one")?;
        let _destination = acquire_location(root, Path::new("to"), "one")?;
        Ok(())
    }
    let root = tempfile::tempdir().unwrap();
    let destination = acquire_location(root.path(), Path::new("to"), "one").unwrap();
    assert!(matches!(acquire_pair(root.path()), Err(Error::Busy)));
    drop(acquire_location(root.path(), Path::new("from"), "one").unwrap());
    drop(destination);
}
