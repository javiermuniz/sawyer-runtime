use super::*;
use serde_json::json;

fn service(root: &Path, folder: &str) -> SessionService {
    SessionService::new(
        root.into(),
        folder.into(),
        "scope".into(),
        Limits::default(),
    )
}
fn initial() -> Initial {
    Initial {
        created_at: "created".into(),
        cwd: "/source-machine/project".into(),
        name: None,
        parent_id: None,
        parent_session_path: None,
        settings: Settings {
            model: None,
            thinking_level: None,
            active_tool_names: None,
        },
    }
}
fn image(root: &Path, folder: &str) -> PathBuf {
    root.join(folder).join(".runtime/id.session")
}
fn legacy(id: &str) -> Vec<u8> {
    format!(
        "{}\n",
        json!({"type":"session","version":3,"id":id,"timestamp":"old","cwd":"/source-machine"})
    )
    .into_bytes()
}
fn create(root: &Path, folder: &str) {
    drop(
        service(root, folder)
            .create("id", &initial(), None)
            .unwrap(),
    );
}

#[test]
fn inventory_with_both_leases_keeps_hidden_copies_and_observes_new_files() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "a");
    let s = service(root.path(), "a");
    let (source, target) = s.move_leases("id", Path::new("b")).unwrap().unwrap();
    assert!(matches!(
        native::acquire_location(root.path(), Path::new("a"), "id"),
        Err(Error::Busy)
    ));
    assert!(matches!(
        native::acquire_location(root.path(), Path::new("b"), "id"),
        Err(Error::Busy)
    ));
    assert!(legacy_inventory(&source, "id").unwrap().is_empty());
    for name in ["recovered.jsonl", "original.jsonl"] {
        fs::write(source.sessions_path().join(name), legacy("id")).unwrap();
    }
    fs::write(
        source.sessions_path().join("unrelated.jsonl"),
        legacy("other"),
    )
    .unwrap();
    fs::write(source.sessions_path().join("headerless.jsonl"), b"{}\n").unwrap();
    assert_eq!(
        legacy_inventory(&source, "id").unwrap(),
        vec![
            PathBuf::from("original.jsonl"),
            PathBuf::from("recovered.jsonl")
        ]
    );
    drop((source, target));
    let before = fs::read(image(root.path(), "a")).unwrap();
    assert_eq!(s.move_to("id", Path::new("b")).unwrap(), MoveOutcome::Moved);
    assert_eq!(fs::read(image(root.path(), "b")).unwrap(), before);
    for name in ["original.jsonl", "recovered.jsonl"] {
        assert!(!root.path().join("a").join(name).exists());
        assert_eq!(
            fs::read(root.path().join("b").join(name)).unwrap(),
            legacy("id")
        );
    }
    assert!(root.path().join("a/unrelated.jsonl").exists());
    assert!(root.path().join("a/headerless.jsonl").exists());
    let repo = service(root.path(), "b").open_existing("id", None).unwrap();
    assert_eq!(
        repo.read_checkpoint()
            .unwrap()
            .unwrap()
            .host
            .inline(HEADER)
            .unwrap()["cwd"],
        json!("/source-machine/project")
    );
}

#[test]
fn opposite_moves_use_one_order_and_never_duplicate_authority() {
    for _ in 0..16 {
        let root = tempfile::tempdir().unwrap();
        create(root.path(), "a");
        let a = Directory::prepare(root.path(), Path::new("a")).unwrap();
        let b = Directory::prepare(root.path(), Path::new("b")).unwrap();
        assert_eq!(source_first(a.path(), b.path()), Some(true));
        assert_eq!(source_first(b.path(), a.path()), Some(false));
        let expected = fs::read(image(root.path(), "a")).unwrap();
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let threads: Vec<_> = [("a", "b"), ("b", "a")]
            .into_iter()
            .map(|(from, to)| {
                let s = service(root.path(), from);
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    s.move_to("id", Path::new(to))
                })
            })
            .collect();
        for thread in threads {
            match thread.join().unwrap() {
                Ok(
                    MoveOutcome::Moved
                    | MoveOutcome::NothingToMove
                    | MoveOutcome::DestinationExists(_),
                )
                | Err(ServiceError::Runtime(Error::Busy)) => {}
                other => panic!("unexpected {other:?}"),
            }
        }
        let present: Vec<_> = ["a", "b"]
            .into_iter()
            .filter(|folder| image(root.path(), folder).exists())
            .collect();
        assert_eq!(present.len(), 1);
        assert_eq!(fs::read(image(root.path(), present[0])).unwrap(), expected);
        drop(
            service(root.path(), present[0])
                .open_existing("id", None)
                .unwrap(),
        );
    }
}

#[test]
fn same_location_is_noop_even_with_owner_and_alias() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "a");
    let owner = s.create("id", &initial(), None).unwrap();
    let before = fs::read(image(root.path(), "a")).unwrap();
    assert_eq!(
        s.move_to("id", Path::new("a")).unwrap(),
        MoveOutcome::NothingToMove
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(root.path().join("a"), root.path().join("alias")).unwrap();
        assert_eq!(
            s.move_to("id", Path::new("alias")).unwrap(),
            MoveOutcome::NothingToMove
        );
    }
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), before);
    drop(owner);
}

#[test]
fn busy_at_either_acquisition_keeps_bytes_and_releases_first_lease() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "a");
    let owner = s.create("id", &initial(), None).unwrap();
    let before = fs::read(image(root.path(), "a")).unwrap();
    assert!(matches!(
        s.move_to("id", Path::new("b")),
        Err(ServiceError::Runtime(Error::Busy))
    ));
    drop(owner);
    let target = native::acquire_location(root.path(), Path::new("b"), "id").unwrap();
    assert!(matches!(
        s.move_to("id", Path::new("b")),
        Err(ServiceError::Runtime(Error::Busy))
    ));
    drop(s.open_existing("id", None).unwrap());
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), before);
    assert!(!image(root.path(), "b").exists());
    drop(target);
}

#[test]
fn destination_legacy_collision_and_invalid_inventory_refuse_without_move() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "a");
    fs::create_dir(root.path().join("b")).unwrap();
    let before = fs::read(image(root.path(), "a")).unwrap();
    let legacy_path = root.path().join("b/odd-recovery-name.jsonl");
    fs::write(&legacy_path, legacy("id")).unwrap();
    let s = service(root.path(), "a");
    assert!(matches!(
        s.move_to("id", Path::new("b")).unwrap(),
        MoveOutcome::DestinationExists(ExistingSession::LegacySource { .. })
    ));
    assert_eq!(fs::read(&legacy_path).unwrap(), legacy("id"));
    fs::remove_file(legacy_path).unwrap();
    fs::create_dir(root.path().join("a/cannot-read.jsonl")).unwrap();
    assert!(matches!(
        s.move_to("id", Path::new("b")),
        Err(ServiceError::Read { .. })
    ));
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), before);
    assert!(!image(root.path(), "b").exists());
}

#[test]
fn partial_move_repeat_keeps_exposed_copy_without_completion() {
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "a");
    fs::write(root.path().join("a/recovered.jsonl"), legacy("id")).unwrap();
    let s = service(root.path(), "a");
    assert!(matches!(
        s.move_to_with_fs(
            "id",
            Path::new("b"),
            native::FaultFs::armed(native::Fault::MoveSecondRenameAndRollback),
        ),
        Err(ServiceError::Move(native::MoveError::Failed { .. }))
    ));
    assert!(image(root.path(), "b").exists());
    assert!(!image(root.path(), "a").exists());
    assert_eq!(
        s.move_to("id", Path::new("b")).unwrap(),
        MoveOutcome::DestinationExists(ExistingSession::LiveImage)
    );
    assert_eq!(
        fs::read(root.path().join("a/recovered.jsonl")).unwrap(),
        legacy("id")
    );
}

#[test]
fn absent_source_returns_nothing_without_inventorying_destination() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir_all(root.path().join("b/unreadable.jsonl")).unwrap();
    assert_eq!(
        service(root.path(), "a")
            .move_to("id", Path::new("b"))
            .unwrap(),
        MoveOutcome::NothingToMove
    );
    assert!(!image(root.path(), "a").exists());
    assert!(!image(root.path(), "b").exists());
}

#[test]
fn missing_source_folder_creates_no_root_destination_or_lock() {
    let parent = tempfile::tempdir().unwrap();
    for root in [
        parent.path().join("missing-root"),
        parent.path().join("existing-root"),
    ] {
        if root.ends_with("existing-root") {
            fs::create_dir(&root).unwrap();
        }
        assert_eq!(
            service(&root, "a").move_to("id", Path::new("b")).unwrap(),
            MoveOutcome::NothingToMove
        );
        assert!(!root.join("a").exists());
        assert!(!root.join("b").exists());
        if root.ends_with("missing-root") {
            assert!(!root.exists());
        }
    }
}

#[test]
fn unattributable_readable_headers_do_not_block_source_or_destination() {
    for folder in ["a", "b"] {
        let root = tempfile::tempdir().unwrap();
        create(root.path(), "a");
        fs::create_dir_all(root.path().join("b")).unwrap();
        for (name, bytes) in [
            ("empty.jsonl", vec![]),
            ("bad.jsonl", b"not json\n".to_vec()),
            ("headerless.jsonl", b"{}\n".to_vec()),
            (
                "oversize.jsonl",
                vec![b'x'; sawyer_runtime::repository::envelope::HEADER_LIMIT + 1],
            ),
        ] {
            fs::write(root.path().join(folder).join(name), &bytes).unwrap();
        }
        assert_eq!(
            service(root.path(), "a")
                .move_to("id", Path::new("b"))
                .unwrap(),
            MoveOutcome::Moved
        );
        for name in [
            "empty.jsonl",
            "bad.jsonl",
            "headerless.jsonl",
            "oversize.jsonl",
        ] {
            assert!(root.path().join(folder).join(name).exists());
        }
    }
}

#[cfg(unix)]
#[test]
fn inventory_follows_discovery_links_but_selected_source_link_cannot_move() {
    use std::os::unix::fs::symlink;
    for folder in ["a", "b"] {
        let root = tempfile::tempdir().unwrap();
        create(root.path(), "a");
        fs::create_dir_all(root.path().join("b")).unwrap();
        let reference = root.path().join("reference");
        fs::write(&reference, legacy("other")).unwrap();
        let link = root.path().join(folder).join("observed.jsonl");
        symlink(&reference, &link).unwrap();
        assert_eq!(
            service(root.path(), "a")
                .move_to("id", Path::new("b"))
                .unwrap(),
            MoveOutcome::Moved
        );
        assert!(fs::symlink_metadata(link).unwrap().file_type().is_symlink());
        assert_eq!(fs::read(reference).unwrap(), legacy("other"));
    }
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "a");
    let reference = root.path().join("reference");
    fs::write(&reference, legacy("id")).unwrap();
    let link = root.path().join("a/selected.jsonl");
    symlink(&reference, &link).unwrap();
    let before = fs::read(image(root.path(), "a")).unwrap();
    assert!(matches!(
        service(root.path(), "a").move_to("id", Path::new("b")),
        Err(ServiceError::Move(native::MoveError::Invalid(_)))
    ));
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), before);
    assert_eq!(fs::read(reference).unwrap(), legacy("id"));
    assert!(!image(root.path(), "b").exists());
}

#[cfg(unix)]
#[test]
fn unknown_link_read_error_refuses_inventory_at_either_folder() {
    use std::os::unix::fs::symlink;
    for folder in ["a", "b"] {
        let root = tempfile::tempdir().unwrap();
        create(root.path(), "a");
        fs::create_dir_all(root.path().join("b")).unwrap();
        let before = fs::read(image(root.path(), "a")).unwrap();
        symlink("missing", root.path().join(folder).join("unknown.jsonl")).unwrap();
        assert!(matches!(
            service(root.path(), "a").move_to("id", Path::new("b")),
            Err(ServiceError::Read { .. })
        ));
        assert_eq!(fs::read(image(root.path(), "a")).unwrap(), before);
        assert!(!image(root.path(), "b").exists());
    }
}

#[test]
fn two_processes_cannot_move_one_identity_while_its_locations_are_held() {
    use std::io::{BufRead, Read, Write};
    use std::process::{Command, Stdio};
    const CHILD_ROOT: &str = "SAWYER_U4_MOVE_CHILD_ROOT";
    if let Some(root) = std::env::var_os(CHILD_ROOT) {
        let root = PathBuf::from(root);
        let service = service(&root, "a");
        assert!(matches!(
            service.move_to("id", Path::new("b")),
            Err(ServiceError::Runtime(Error::Busy))
        ));
        println!("U4_MOVE_BUSY");
        std::io::stdout().flush().unwrap();
        let mut go = [0];
        std::io::stdin().read_exact(&mut go).unwrap();
        assert_eq!(go, [b'G']);
        assert_eq!(
            service.move_to("id", Path::new("b")).unwrap(),
            native::MoveOutcome::NothingToMove
        );
        return;
    }
    let root = tempfile::tempdir().unwrap();
    create(root.path(), "a");
    let source_copy = root.path().join("a/stamp_id.jsonl");
    fs::write(&source_copy, legacy("id")).unwrap();
    let before = fs::read(image(root.path(), "a")).unwrap();
    let mover = service(root.path(), "a");
    let held = mover.move_leases("id", Path::new("b")).unwrap().unwrap();
    let mut child = Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "owned::relocation::platform_tests::two_processes_cannot_move_one_identity_while_its_locations_are_held",
            "--nocapture",
        ])
        .env(CHILD_ROOT, root.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut output = std::io::BufReader::new(child.stdout.take().unwrap());
    loop {
        let mut line = String::new();
        assert_ne!(
            output.read_line(&mut line).unwrap(),
            0,
            "child did not report Busy"
        );
        if line.trim() == "U4_MOVE_BUSY" {
            break;
        }
    }
    assert_eq!(fs::read(image(root.path(), "a")).unwrap(), before);
    assert_eq!(fs::read(&source_copy).unwrap(), legacy("id"));
    assert!(!image(root.path(), "b").exists());
    drop(held);
    assert_eq!(
        mover.move_to("id", Path::new("b")).unwrap(),
        native::MoveOutcome::Moved
    );
    child.stdin.take().unwrap().write_all(b"G").unwrap();
    let mut rest = String::new();
    output.read_to_string(&mut rest).unwrap();
    assert!(child.wait().unwrap().success(), "{rest}");
    assert!(!image(root.path(), "a").exists());
    assert!(!source_copy.exists());
    assert_eq!(fs::read(image(root.path(), "b")).unwrap(), before);
    assert_eq!(
        fs::read(root.path().join("b/stamp_id.jsonl")).unwrap(),
        legacy("id")
    );
}
