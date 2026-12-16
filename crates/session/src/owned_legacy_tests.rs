use super::*;
use proptest::prelude::*;
use serde_json::json;

fn service(root: &Path) -> SessionService {
    SessionService::new(
        root.into(),
        "folder".into(),
        "scope".into(),
        Limits::default(),
    )
}
fn initial() -> Initial {
    Initial {
        created_at: "now".into(),
        cwd: "/another-machine".into(),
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
fn legacy(id: &str, marker: &str) -> Vec<u8> {
    format!(
        "{}\n{}\n",
        json!({"type":"session","version":3,"id":id,"timestamp":"old","cwd":"/source-machine"}),
        marker
    )
    .into_bytes()
}
fn image(root: &Path) -> PathBuf {
    root.join("folder/.runtime/id.session")
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_legacy_payload_binds_portable_name_and_header(id in "[a-z][a-z0-9]{0,12}", stem in "[a-z]{1,12}", marker in ".{0,100}") {
        let data = legacy(&id, &marker);
        let good = format!("{stem}_{id}.jsonl");
        prop_assert!(validate_legacy_payload(&id, Path::new(&good), &data).is_ok());
        for bad in [format!("../{good}"), format!("dir/{good}"), format!("dir\\{good}"), format!("dir:{good}"), format!("{stem}_{id}x.jsonl"), format!("{good}\0")] {
            prop_assert!(validate_legacy_payload(&id, Path::new(&bad), &data).is_err());
        }
        prop_assert!(validate_legacy_payload(&id, Path::new(&good), &legacy(&format!("{id}x"), &marker)).is_err(), "different header id must refuse");
        prop_assert!(validate_legacy_payload(&id, Path::new(&good), b"{}\n").is_err(), "nonheader must refuse");
    }
}

#[test]
fn legacy_placement_replaces_same_id_without_import_or_provenance_change() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path());
    let name = Path::new("export_id.jsonl");
    let first = legacy("id", "first bytes");
    s.place_legacy("id", name, &first).unwrap();
    let target = root.path().join("folder").join(name);
    assert_eq!(fs::read(&target).unwrap(), first);
    assert!(!image(root.path()).exists());
    let copy = root.path().join("folder/recovered_id.jsonl");
    fs::write(&copy, &first).unwrap();
    let second = legacy("id", "different raw bytes");
    s.place_legacy("id", name, &second).unwrap();
    assert_eq!(fs::read(&target).unwrap(), second);
    assert_eq!(fs::read(&copy).unwrap(), first);
    assert_eq!(
        header_metadata(&second).unwrap().cwd,
        PathBuf::from("/source-machine")
    );
    assert!(!image(root.path()).exists());
    drop(native::acquire_location(root.path(), Path::new("folder"), "id").unwrap());
}

#[test]
fn legacy_payload_refusals_create_no_root_or_files() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("uncreated");
    let s = service(&root);
    for (name, bytes) in [
        ("export_other.jsonl", legacy("id", "data")),
        ("export_id.jsonl", legacy("other", "data")),
        (".runtime/id.session", legacy("id", "data")),
        ("../export_id.jsonl", legacy("id", "data")),
        ("export_id.jsonl", b"not a header\n".to_vec()),
        (
            "export_id.jsonl",
            vec![b'x'; sawyer_runtime::repository::envelope::HEADER_LIMIT + 1],
        ),
    ] {
        assert!(matches!(
            s.place_legacy("id", Path::new(name), &bytes),
            Err(ServiceError::InvalidSource { .. })
        ));
        assert!(!root.exists());
    }
}

#[test]
fn legacy_placement_refuses_busy_and_any_overtaking_canonical_name() {
    for mode in ["live", "torn", "deleted", "damaged", "busy"] {
        let root = tempfile::tempdir().unwrap();
        let s = service(root.path());
        let path = image(root.path());
        assert!(!path.exists());
        let repo = s.create("id", &initial(), None).unwrap();
        let mut envelope = repo.snapshot().unwrap().unwrap();
        let mut held = None;
        if mode == "busy" {
            held = Some(repo);
        } else {
            drop(repo);
        }
        match mode {
            "torn" => {
                let mut raw = fs::read(&path).unwrap();
                raw.extend_from_slice(b"torn append");
                fs::write(&path, raw).unwrap();
            }
            "damaged" => fs::write(&path, b"damage").unwrap(),
            "deleted" => {
                envelope.body =
                    sawyer_runtime::repository::envelope::Body::Deleted(Default::default());
                fs::write(&path, envelope.encode(s.profile.as_ref()).unwrap()).unwrap();
            }
            _ => (),
        }
        let before = fs::read(&path).unwrap();
        let result = s.place_legacy("id", Path::new("export_id.jsonl"), &legacy("id", "raw"));
        match (mode, result) {
            ("busy", Err(ServiceError::Runtime(Error::Busy))) => (),
            (_, Err(ServiceError::ImageExists { .. })) if mode != "busy" => (),
            (_, other) => panic!("wrong result {mode}: {other:?}"),
        }
        assert_eq!(fs::read(&path).unwrap(), before);
        assert!(!root.path().join("folder/export_id.jsonl").exists());
        drop(held);
        drop(native::acquire_location(root.path(), Path::new("folder"), "id").unwrap());
    }
}

#[test]
fn legacy_placement_refuses_unattributable_or_nonfile_target() {
    for kind in ["other", "malformed", "oversize", "directory"] {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("folder");
        fs::create_dir(&directory).unwrap();
        let target = directory.join("export_id.jsonl");
        let expected = match kind {
            "directory" => {
                fs::create_dir(&target).unwrap();
                None
            }
            "other" => Some(legacy("other", "do not overwrite")),
            "oversize" => Some(vec![
                b'x';
                sawyer_runtime::repository::envelope::HEADER_LIMIT + 1
            ]),
            _ => Some(b"not a header".to_vec()),
        };
        if let Some(bytes) = &expected {
            fs::write(&target, bytes).unwrap();
        }
        assert!(matches!(
            service(root.path()).place_legacy(
                "id",
                Path::new("export_id.jsonl"),
                &legacy("id", "new")
            ),
            Err(ServiceError::InvalidSource { .. })
        ));
        if let Some(bytes) = expected {
            assert_eq!(fs::read(&target).unwrap(), bytes);
        } else {
            assert!(target.is_dir());
        }
        assert!(!image(root.path()).exists());
        drop(native::acquire_location(root.path(), Path::new("folder"), "id").unwrap());
    }
}

#[cfg(unix)]
#[test]
fn legacy_placement_refuses_target_and_canonical_links_without_touching_referent() {
    use std::os::unix::fs::symlink;
    for canonical in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let referent = root.path().join("referent");
        let before = legacy("id", "kept");
        fs::write(&referent, &before).unwrap();
        let name = Path::new("export_id.jsonl");
        let target = if canonical {
            image(root.path())
        } else {
            root.path().join("folder").join(name)
        };
        fs::create_dir_all(target.parent().unwrap()).unwrap();
        symlink(&referent, &target).unwrap();
        let result = service(root.path()).place_legacy("id", name, &legacy("id", "new"));
        assert!(if canonical {
            matches!(result, Err(ServiceError::ImageExists { .. }))
        } else {
            matches!(result, Err(ServiceError::InvalidSource { .. }))
        });
        assert_eq!(fs::read(&referent).unwrap(), before);
        assert!(fs::symlink_metadata(&target)
            .unwrap()
            .file_type()
            .is_symlink());
    }
}

#[test]
fn file_placement_matches_bytes_and_refuses_canonical_authority() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path());
    let name = Path::new("export_id.jsonl");
    for newline in [false, true] {
        let mut bytes = legacy("id", "body kept verbatim");
        if !newline {
            bytes.pop();
        }
        let stage = root.path().join("private.stage");
        fs::write(&stage, &bytes).unwrap();
        s.place_legacy_file("id", name, File::open(&stage).unwrap())
            .unwrap();
        assert_eq!(
            fs::read(root.path().join("folder/export_id.jsonl")).unwrap(),
            bytes
        );
        assert_eq!(fs::read(stage).unwrap(), bytes);
        assert!(!image(root.path()).exists());
    }
    fs::remove_file(root.path().join("folder/export_id.jsonl")).unwrap();
    let repo = s.create("id", &initial(), None).unwrap();
    drop(repo);
    let before = fs::read(image(root.path())).unwrap();
    assert!(matches!(
        s.place_legacy_file(
            "id",
            name,
            File::open(root.path().join("private.stage")).unwrap()
        ),
        Err(ServiceError::ImageExists { .. })
    ));
    assert_eq!(fs::read(image(root.path())).unwrap(), before);
    assert!(!root.path().join("folder/export_id.jsonl").exists());
}

#[test]
fn file_placement_bad_header_writes_nothing() {
    let root = tempfile::tempdir().unwrap();
    let stage = root.path().join("private.stage");
    let destination = root.path().join("not-created");
    let s = service(&destination);
    for bytes in [
        legacy("other", "body"),
        b"{}\nbody".to_vec(),
        vec![b'x'; 8192],
    ] {
        fs::write(&stage, &bytes).unwrap();
        assert!(s
            .place_legacy_file(
                "id",
                Path::new("export_id.jsonl"),
                File::open(&stage).unwrap()
            )
            .is_err());
        assert_eq!(fs::read(&stage).unwrap(), bytes);
        assert!(!destination.exists());
    }
}
