use super::*;
use crate::{
    checkpoint::Checkpoint,
    protocol::{Id, Limits},
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        test_profile::TestProfile,
    },
};
use serde_json::json;

fn checkpoint() -> Checkpoint {
    Checkpoint::new_closed(
        Id("one".into()),
        "test:one".into(),
        vec![],
        Limits::default(),
    )
}
fn bytes() -> Vec<u8> {
    file_codec::snapshot(
        &Envelope {
            changed_secs: 123,
            schema: SCHEMA,
            profile: TestProfile.format(),
            identity: "one".into(),
            revision: 7,
            body: Body::Live(Box::new(Live {
                checkpoint: checkpoint().into(),
                display: json!({"id":"one"}),
            })),
        },
        &TestProfile,
    )
    .unwrap()
}
fn image(root: &Path, folder: &str) -> PathBuf {
    root.join(folder).join(".runtime/one.session")
}
fn acquire(root: &Path, folder: &str) -> LeasedLocation {
    acquire_location(root, Path::new(folder), "one").unwrap()
}
fn pair(root: &Path, from: &str, to: &str) -> (LeasedLocation, LeasedLocation) {
    // The product wrapper will use this canonical-folder order too.
    if from < to {
        (acquire(root, from), acquire(root, to))
    } else {
        let dest = acquire(root, to);
        (acquire(root, from), dest)
    }
}
fn move_it_with_fs<F: FsOps>(
    root: &Path,
    names: &[PathBuf],
    fs: F,
) -> Result<MoveOutcome, MoveError> {
    let (source, dest) = pair(root, "a", "b");
    move_locations_with_fs(source, dest, Arc::new(TestProfile), None, names, fs)
}
fn move_it(root: &Path, names: &[PathBuf]) -> Result<MoveOutcome, MoveError> {
    move_it_with_fs(root, names, NativeFs)
}
fn put(root: &Path, folder: &str, content: &[u8]) {
    drop(acquire(root, folder));
    fs::write(image(root, folder), content).unwrap();
}

#[test]
fn moves_only_selected_image_and_copies_with_existing_runtime_directory() {
    for existing_directory in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let raw = bytes();
        put(root.path(), "a", &raw);
        let other = root.path().join("a/.runtime/other.session");
        fs::write(&other, b"unrelated").unwrap();
        let temporary = root
            .path()
            .join("a/.runtime")
            .join(format!("{}orphan.tmp", temp_prefix("one")));
        fs::write(&temporary, b"uncommitted").unwrap();
        for name in ["original.jsonl", "recovered.jsonl"] {
            fs::write(root.path().join("a").join(name), name.as_bytes()).unwrap();
        }
        if existing_directory {
            fs::create_dir_all(root.path().join("b/.runtime")).unwrap();
            fs::write(
                root.path().join("b/.runtime/different.session"),
                b"destination unrelated",
            )
            .unwrap();
        }
        assert_eq!(
            move_it(
                root.path(),
                &["recovered.jsonl".into(), "original.jsonl".into()]
            )
            .unwrap(),
            MoveOutcome::Moved
        );
        assert!(!image(root.path(), "a").exists());
        assert_eq!(fs::read(image(root.path(), "b")).unwrap(), raw);
        assert_eq!(fs::read(other).unwrap(), b"unrelated");
        assert_eq!(fs::read(&temporary).unwrap(), b"uncommitted");
        assert!(root.path().join("a/.runtime/one.lock").exists());
        assert!(root.path().join("b/.runtime/one.lock").exists());
        for name in ["original.jsonl", "recovered.jsonl"] {
            assert!(!root.path().join("a").join(name).exists());
            assert_eq!(
                fs::read(root.path().join("b").join(name)).unwrap(),
                name.as_bytes()
            );
        }
        assert_eq!(
            move_it(root.path(), &[]).unwrap(),
            MoveOutcome::NothingToMove
        );
        let old = open(root.path(), Path::new("a"), "one", Arc::new(TestProfile)).unwrap();
        assert_eq!(old.mode().unwrap(), Mode::Absent);
        assert!(old.read_checkpoint().unwrap().is_none());
        assert!(
            !image(root.path(), "a").exists(),
            "an orphan temporary must never become authority"
        );
        if existing_directory {
            assert_eq!(
                fs::read(root.path().join("b/.runtime/different.session")).unwrap(),
                b"destination unrelated"
            );
        }
    }
}

#[test]
fn move_preserves_live_torn_deleted_and_damaged_authority() {
    for kind in 0..4 {
        let root = tempfile::tempdir().unwrap();
        let mut raw = bytes();
        if kind == 1 {
            raw.extend(b"torn append");
        }
        if kind == 2 {
            let mut e = file_codec::decode(&raw, &TestProfile).unwrap().image;
            e.body = Body::Deleted(Default::default());
            raw = file_codec::snapshot(&e, &TestProfile).unwrap();
        }
        if kind == 3 {
            raw = b"damaged image".to_vec();
        }
        put(root.path(), "a", &raw);
        assert_eq!(move_it(root.path(), &[]).unwrap(), MoveOutcome::Moved);
        assert_eq!(fs::read(image(root.path(), "b")).unwrap(), raw);
        let result = open(root.path(), Path::new("b"), "one", Arc::new(TestProfile));
        if kind == 3 {
            assert!(result.is_err(), "damaged authority must not open as Absent");
        } else {
            let repo = result.unwrap();
            if kind == 2 {
                assert_eq!(repo.mode().unwrap(), Mode::Deleted);
            } else {
                assert_eq!(repo.read_checkpoint().unwrap().unwrap(), checkpoint());
            }
        }
        if kind == 1 {
            assert_eq!(fs::read(image(root.path(), "b")).unwrap(), bytes());
        } else {
            assert_eq!(fs::read(image(root.path(), "b")).unwrap(), raw);
        }
    }
}

#[test]
fn move_observes_only_header_and_refuses_a_readable_mismatched_identity() {
    let root = tempfile::tempdir().unwrap();
    let raw = bytes();
    put(root.path(), "a", &raw);
    // A complete header plus a very large sparse, invalid body must move:
    // no full decoder or 220 MiB input buffer belongs on this path.
    let f = OpenOptions::new()
        .write(true)
        .open(image(root.path(), "a"))
        .unwrap();
    f.set_len(220 * 1024 * 1024).unwrap();
    drop(f);
    assert_eq!(move_it(root.path(), &[]).unwrap(), MoveOutcome::Moved);
    assert_eq!(
        fs::metadata(image(root.path(), "b")).unwrap().len(),
        220 * 1024 * 1024
    );
    for id in ["two", "One"] {
        let root = tempfile::tempdir().unwrap();
        let source = acquire_location(root.path(), Path::new("a"), id).unwrap();
        let dest = acquire_location(root.path(), Path::new("b"), id).unwrap();
        let from = source.image_path().to_owned();
        let to = dest.image_path().to_owned();
        fs::write(&from, &raw).unwrap();
        assert!(matches!(
            move_locations(source, dest, Arc::new(TestProfile), None, &[]),
            Err(MoveError::Invalid(_))
        ));
        assert_eq!(fs::read(from).unwrap(), raw);
        assert!(!to.exists());
    }
}

#[test]
fn legacy_only_and_empty_sources_preserve_three_outcomes() {
    let root = tempfile::tempdir().unwrap();
    drop(acquire(root.path(), "a"));
    assert_eq!(
        move_it(root.path(), &[]).unwrap(),
        MoveOutcome::NothingToMove
    );
    let raw = serde_json::to_vec(&checkpoint()).unwrap();
    fs::write(root.path().join("a/one.jsonl"), &raw).unwrap();
    assert_eq!(
        move_it(root.path(), &["one.jsonl".into()]).unwrap(),
        MoveOutcome::Moved
    );
    assert_eq!(fs::read(root.path().join("b/one.jsonl")).unwrap(), raw);
    fs::write(root.path().join("a/one.jsonl"), &raw).unwrap();
    assert!(matches!(
        move_it(root.path(), &["one.jsonl".into()]).unwrap(),
        MoveOutcome::DestinationExists(ExistingSession::LegacySource { .. })
    ));
    assert_eq!(fs::read(root.path().join("a/one.jsonl")).unwrap(), raw);
}

#[test]
fn destination_modes_and_busy_leave_all_source_bytes_equal() {
    for kind in 0..4 {
        let root = tempfile::tempdir().unwrap();
        let raw = bytes();
        put(root.path(), "a", &raw);
        let mut dest = raw.clone();
        if kind == 1 {
            dest.extend(b"torn");
        }
        if kind == 2 {
            let mut e = file_codec::decode(&raw, &TestProfile).unwrap().image;
            e.body = Body::Deleted(Default::default());
            dest = file_codec::snapshot(&e, &TestProfile).unwrap();
        }
        if kind == 3 {
            dest = b"bad".to_vec();
        }
        put(root.path(), "b", &dest);
        assert!(matches!(
            move_it(root.path(), &[]).unwrap(),
            MoveOutcome::DestinationExists(_)
        ));
        assert_eq!(fs::read(image(root.path(), "a")).unwrap(), raw);
        assert_eq!(fs::read(image(root.path(), "b")).unwrap(), dest);
    }
    let root = tempfile::tempdir().unwrap();
    put(root.path(), "a", &bytes());
    // Opposite attempts take the same first folder nonblockingly.
    let first = acquire(root.path(), "a");
    assert!(matches!(
        acquire_location(root.path(), Path::new("a"), "one"),
        Err(Error::Busy)
    ));
    drop(first);
    let held = acquire(root.path(), "b");
    let first = acquire(root.path(), "a");
    assert!(matches!(
        acquire_location(root.path(), Path::new("b"), "one"),
        Err(Error::Busy)
    ));
    drop(first);
    drop(acquire(root.path(), "a"));
    drop(held);
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), bytes());
}

#[test]
fn rollback_and_failed_rollback_report_remaining_names_and_repeat_limit() {
    for broken_rollback in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let raw = bytes();
        put(root.path(), "a", &raw);
        let legacy = serde_json::to_vec(&checkpoint()).unwrap();
        fs::write(root.path().join("a/one.jsonl"), &legacy).unwrap();
        let fault = FaultFs::armed(if broken_rollback {
            Fault::MoveSecondRenameAndRollback
        } else {
            Fault::MoveSecondRename
        });
        let Err(MoveError::Failed {
            cause,
            rollback,
            source_remaining,
            destination_remaining,
            inspection_errors,
        }) = move_it_with_fs(root.path(), &["one.jsonl".into()], fault)
        else {
            panic!("failure")
        };
        assert!(cause.contains("second rename"));
        assert!(inspection_errors.is_empty());
        assert_eq!(rollback.is_empty(), !broken_rollback);
        let canonical_root = fs::canonicalize(root.path()).unwrap();
        assert!(source_remaining.contains(&canonical_root.join("a/one.jsonl")));
        assert_eq!(
            destination_remaining,
            if broken_rollback {
                vec![image(&canonical_root, "b")]
            } else {
                vec![]
            }
        );
        assert_eq!(
            source_remaining.contains(&image(&canonical_root, "a")),
            !broken_rollback
        );
        assert_eq!(fs::read(root.path().join("a/one.jsonl")).unwrap(), legacy);
        assert_eq!(
            fs::read(image(root.path(), if broken_rollback { "b" } else { "a" })).unwrap(),
            raw
        );
        // Both leases are released even when rollback itself failed.
        drop(acquire(root.path(), "a"));
        drop(acquire(root.path(), "b"));
        if broken_rollback {
            assert_eq!(
                move_it(root.path(), &["one.jsonl".into()]).unwrap(),
                MoveOutcome::DestinationExists(ExistingSession::LiveImage)
            );
            assert_eq!(fs::read(root.path().join("a/one.jsonl")).unwrap(), legacy);
        } else {
            assert_eq!(
                move_it(root.path(), &["one.jsonl".into()]).unwrap(),
                MoveOutcome::Moved
            );
        }
    }
}

#[test]
fn cross_device_refusal_has_no_copy_fallback() {
    let root = tempfile::tempdir().unwrap();
    let raw = bytes();
    put(root.path(), "a", &raw);
    assert!(
        matches!(move_it_with_fs(root.path(),&[], FaultFs::armed(Fault::MoveCrossDevice)),Err(MoveError::Failed {rollback, destination_remaining,..}) if rollback.is_empty() && destination_remaining.is_empty())
    );
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), raw);
    assert!(!image(root.path(), "b").exists());
}

#[test]
fn invalid_names_and_path_collisions_refuse_before_first_rename() {
    for names in [
        vec![PathBuf::from("../escape")],
        vec![".runtime".into()],
        vec!["one.lock".into()],
        vec!["orphan.tmp".into()],
        vec!["same".into(), "same".into()],
    ] {
        let root = tempfile::tempdir().unwrap();
        put(root.path(), "a", &bytes());
        assert!(move_it(root.path(), &names).is_err());
        assert_eq!(fs::read(image(root.path(), "a")).unwrap(), bytes());
    }
    let root = tempfile::tempdir().unwrap();
    put(root.path(), "a", &bytes());
    drop(acquire(root.path(), "b"));
    fs::write(root.path().join("a/copy.jsonl"), b"selected").unwrap();
    fs::write(root.path().join("b/copy.jsonl"), b"unrelated").unwrap();
    assert!(move_it(root.path(), &["copy.jsonl".into()]).is_err());
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), bytes());
    assert_eq!(
        fs::read(root.path().join("b/copy.jsonl")).unwrap(),
        b"unrelated"
    );
}

#[cfg(unix)]
#[test]
fn leaf_links_refuse_and_folder_aliases_share_the_lease() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    put(root.path(), "a", &bytes());
    drop(acquire(root.path(), "b"));
    symlink(root.path().join("a"), root.path().join("alias")).unwrap();
    let held = acquire(root.path(), "a");
    assert!(matches!(
        acquire_location(root.path(), Path::new("alias"), "one"),
        Err(Error::Busy)
    ));
    drop(held);
    symlink("missing", root.path().join("b/copy.jsonl")).unwrap();
    fs::write(root.path().join("a/copy.jsonl"), b"copy").unwrap();
    assert!(move_it(root.path(), &["copy.jsonl".into()]).is_err());
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), bytes());
    fs::remove_file(image(root.path(), "a")).unwrap();
    symlink("missing", image(root.path(), "a")).unwrap();
    assert!(move_it(root.path(), &[]).is_err());
    assert!(fs::symlink_metadata(image(root.path(), "a"))
        .unwrap()
        .file_type()
        .is_symlink());
}
