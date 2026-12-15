use super::*;
use crate::read_only;
use proptest::prelude::*;
use sawyer_runtime::repository::envelope::{Audit, Body};
use serde_json::json;
use std::fs;

fn initial() -> Initial {
    Initial {
        created_at: "created".into(),
        cwd: "/creation/directory".into(),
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
fn service(root: &Path, folder: &str) -> SessionService {
    SessionService::new(
        root.into(),
        folder.into(),
        "scope".into(),
        Limits::default(),
    )
}
fn source(identity: &str) -> Vec<u8> {
    format!(
        "{}\n",
        json!({"type":"session","version":3,"id":identity,"timestamp":"old","cwd":"/old/machine"})
    )
    .into_bytes()
}
fn image(root: &Path, folder: &str) -> PathBuf {
    root.join(folder).join(".runtime/id.session")
}

#[test]
fn transfer_service_refuses_first_import_and_leaves_the_original_in_place() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("folder");
    fs::create_dir_all(&folder).unwrap();
    let path = folder.join("input.jsonl");
    let bytes = source("id");
    fs::write(&path, &bytes).unwrap();
    let transfer = SessionService::for_transfer(root.path().into(), "folder".into());
    assert!(transfer.open_explicit_legacy(&path).is_err());
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(!image(root.path(), "folder").exists());
}

#[test]
fn fork_uses_captured_prefix_and_preserves_source_defaults_and_parents() {
    let root = tempfile::tempdir().unwrap();
    let limits = Limits {
        parallel: 3,
        ..Limits::default()
    };
    let s = SessionService::new(
        root.path().into(),
        "folder".into(),
        "source-scope".into(),
        limits.clone(),
    );
    let mut input = initial();
    input.parent_id = Some("parent-id".into());
    input.parent_session_path = Some("/old-machine/parent.jsonl".into());
    let repo = s.create("id", &input, None).unwrap();
    let source_path = image(root.path(), "folder");
    let capture = read_only::read_canonical(&source_path, "id", &s.profile).unwrap();
    let runtime = repo.runtime().unwrap();
    runtime
        .transaction(|cp| {
            cp.host.inline_mut(HEADER).unwrap()["name"] = json!("changed after capture");
            Ok(())
        })
        .unwrap();
    let changed_source = fs::read(&source_path).unwrap();
    let destination = SessionService::for_transfer(root.path().into(), "folder".into());
    // The app's empty default scope is a guard: a mistaken create cannot write
    // an image. Fork takes both scope and limits from the validated capture.
    assert!(destination
        .create("accidental-create", &initial(), None)
        .is_err());
    assert!(!root
        .path()
        .join("folder/.runtime/accidental-create.session")
        .exists());
    let mut forks = Vec::new();
    for (id, cancel) in [("fork-a", "cancel-a"), ("fork-b", "cancel-b")] {
        destination
            .fork(&capture, id, cancel, "example:session-fork")
            .unwrap();
        assert_eq!(fs::read(&source_path).unwrap(), changed_source);
        // Opening immediately proves the service has released its lease.
        let opened = destination.open_existing(id, None).unwrap();
        let cp = opened.read_checkpoint().unwrap().unwrap();
        assert_eq!(cp.scope, "source-scope");
        assert_eq!(cp.limits, limits);
        assert_eq!(
            cp.host.inline(HEADER).unwrap()["name"],
            capture.checkpoint.host.inline(HEADER).unwrap()["name"]
        );
        assert_eq!(
            cp.host.inline(HEADER).unwrap()["parent_id"],
            json!("parent-id")
        );
        assert_eq!(
            cp.host.inline(HEADER).unwrap()["parent_session_path"],
            json!("/old-machine/parent.jsonl")
        );
        let mut normalized = serde_json::to_value(&cp).unwrap();
        normalized["lane"] = json!("same-id");
        normalized["host"][HEADER]["id"] = json!("same-id");
        forks.push(normalized);
    }
    assert_eq!(forks[0], forks[1]);
    assert_eq!(
        runtime.snapshot().unwrap().host.inline(HEADER).unwrap()["name"],
        json!("changed after capture")
    );
}

#[test]
fn fork_refuses_busy_and_existing_destinations_without_mutating_either_file() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "folder");
    let source = s.create("id", &initial(), None).unwrap();
    let source_path = image(root.path(), "folder");
    let source_bytes = fs::read(&source_path).unwrap();
    let capture = read_only::read_canonical(&source_path, "id", &s.profile).unwrap();
    let destination = s.create("fork", &initial(), None).unwrap();
    let target = root.path().join("folder/.runtime/fork.session");
    let saved = fs::read(&target).unwrap();
    assert!(matches!(
        s.fork(&capture, "fork", "cancel", "person"),
        Err(ServiceError::Runtime(Error::Busy))
    ));
    assert_eq!(fs::read(&target).unwrap(), saved);
    drop(destination);
    assert!(matches!(
        s.fork(&capture, "fork", "cancel", "person"),
        Err(ServiceError::ImageExists { .. })
    ));
    assert_eq!(fs::read(&target).unwrap(), saved);
    assert_eq!(fs::read(&source_path).unwrap(), source_bytes);
    let legacy_path = root.path().join("folder/legacy-fork.jsonl");
    let legacy_bytes = self::source("legacy-fork");
    fs::write(&legacy_path, &legacy_bytes).unwrap();
    assert!(matches!(
        s.fork(&capture, "legacy-fork", "cancel-legacy", "person"),
        Err(ServiceError::LegacyExists { .. })
    ));
    assert_eq!(fs::read(&legacy_path).unwrap(), legacy_bytes);
    assert_eq!(fs::read(&source_path).unwrap(), source_bytes);
    assert!(!root
        .path()
        .join("folder/.runtime/legacy-fork.session")
        .exists());
    drop(source);
    assert!(s.open_existing("fork", None).is_ok());
}

#[test]
fn fork_commit_failure_keeps_source_and_releases_destination_after_lost_reply() {
    for (fault, installed) in [
        (native::Fault::ImportCommitBefore, false),
        (native::Fault::ImportCommitAfter, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let s = service(root.path(), "folder");
        let source = s.create("id", &initial(), None).unwrap();
        let path = image(root.path(), "folder");
        let bytes = fs::read(&path).unwrap();
        let view = read_only::read_canonical(&path, "id", &s.profile).unwrap();
        let expected = crate::fork::checkpoint(
            &view.checkpoint,
            "fork",
            Id("cancel".into()),
            "person",
            &s.profile,
        )
        .unwrap();
        // These hooks bracket every replacement, including Create.
        // The second loses the acknowledgement after durable installation.
        assert!(matches!(
            s.fork_with_fs(
                &view,
                "fork",
                "cancel",
                "person",
                native::FaultFs::armed(fault),
            ),
            Err(ServiceError::Runtime(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(source.read_checkpoint().unwrap().unwrap(), view.checkpoint);
        let target = root.path().join("folder/.runtime/fork.session");
        assert_eq!(target.exists(), installed);
        if installed {
            // An uncertain result may leave an orphan destination, but never
            // reports success or holds its lease. Reopen sees the exact fork.
            let reopened = s.open_existing("fork", None).unwrap();
            assert_eq!(reopened.read_checkpoint().unwrap().unwrap(), expected);
        } else {
            // With no install the released destination can be created anew.
            s.fork(&view, "fork", "cancel", "person").unwrap();
        }
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn fork_install_path_failure_keeps_source_and_returns_error() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "source-folder");
    let source = s.create("id", &initial(), None).unwrap();
    let path = image(root.path(), "source-folder");
    let saved = fs::read(&path).unwrap();
    let capture = read_only::read_canonical(&path, "id", &s.profile).unwrap();
    fs::write(root.path().join("bad-folder"), b"not a directory").unwrap();
    let destination = service(root.path(), "bad-folder");
    assert!(destination
        .fork(&capture, "fork", "cancel", "person")
        .is_err());
    assert_eq!(fs::read(&path).unwrap(), saved);
    assert_eq!(
        fs::read(root.path().join("bad-folder")).unwrap(),
        b"not a directory"
    );
    assert_eq!(
        source.read_checkpoint().unwrap().unwrap(),
        capture.checkpoint
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_initial_provenance_is_explicit_and_execution_is_empty(id in "[a-z][a-z0-9]{0,30}",cwd in ".{0,100}",name in ".{0,100}",parent in proptest::option::of("[a-z]{1,10}")) {
        let s=service(Path::new("not-read"),"lookup-folder");let mut input=initial();input.cwd=cwd.clone();input.name=Some(name.clone());input.parent_id=parent.clone();
        let cp=s.initial_checkpoint(&id,&input).unwrap();
        prop_assert_eq!(&cp.lane.0,&id);prop_assert!(cp.messages.is_empty());prop_assert!(cp.input_turns().is_empty());
        prop_assert_eq!(cp.host.inline(HEADER).unwrap()["cwd"].as_str(),Some(cwd.as_str()));
        prop_assert_eq!(cp.host.inline(HEADER).unwrap()["parent_id"].clone(),json!(parent));
        let expected_name=if name.trim().is_empty() {None} else {Some(name.trim())};
        prop_assert_eq!(cp.host.inline(HEADER).unwrap()["name"].clone(),json!(expected_name));
        let mut expected=Checkpoint::new_closed(Id(id),"scope".into(),vec![],Limits::default());expected.configure_execution_policy(crate::execution_policy::sawyer()).unwrap();expected.configure_context(vec![],1).unwrap();expected.host=cp.host.clone();
        prop_assert_eq!(&cp,&expected);prop_assert_eq!(cp.host.as_object().unwrap().records().len(),3);
        prop_assert!(!cp.host.as_object().unwrap().records().contains_key(archive::LEGACY));
    }
}

#[test]
fn resume_creates_supplied_id_once_then_keeps_image_and_initial_settings() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "folder");
    let repo = s.resume("id", &initial(), None).unwrap();
    let path = image(root.path(), "folder");
    let cp = repo.read_checkpoint().unwrap().unwrap();
    let saved = fs::read(&path).unwrap();
    assert_eq!(cp.lane.0, "id");
    assert!(matches!(
        s.resume("id", &initial(), None),
        Err(ServiceError::Runtime(Error::Busy))
    ));
    drop(repo);
    let mut different = initial();
    different.cwd = "new cwd".into();
    different.created_at = "later".into();
    different.settings.thinking_level = Some("high".into());
    let repo = s.resume("id", &different, None).unwrap();
    assert_eq!(repo.read_checkpoint().unwrap().unwrap(), cp);
    assert_eq!(fs::read(&path).unwrap(), saved);
    drop(repo);
    assert!(
        matches!(s.create("id",&different,None),Err(ServiceError::ImageExists {identity}) if identity=="id")
    );
    assert_eq!(fs::read(path).unwrap(), saved);
}

#[test]
fn moving_image_changes_lookup_folder_without_rewriting_creation_header() {
    let root = tempfile::tempdir().unwrap();
    let a = service(root.path(), "a");
    let repo = a.create("id", &initial(), None).unwrap();
    let cp = repo.read_checkpoint().unwrap().unwrap();
    drop(repo);
    let old = image(root.path(), "a");
    let saved = fs::read(&old).unwrap();
    let new = image(root.path(), "b");
    fs::create_dir_all(new.parent().unwrap()).unwrap();
    fs::rename(&old, &new).unwrap();
    let mut changed = initial();
    changed.cwd = "/different/lookup".into();
    let repo = service(root.path(), "b")
        .resume("id", &changed, None)
        .unwrap();
    assert_eq!(
        *repo
            .read_checkpoint()
            .unwrap()
            .unwrap()
            .host
            .inline(HEADER)
            .unwrap(),
        *cp.host.inline(HEADER).unwrap()
    );
    assert_eq!(fs::read(&new).unwrap(), saved);
    assert!(!old.exists());
}

#[test]
fn new_and_resume_do_not_replace_corrupt_or_deleted_images() {
    for deleted in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let s = service(root.path(), "folder");
        let repo = s.create("id", &initial(), None).unwrap();
        let mut envelope = repo.snapshot().unwrap().unwrap();
        drop(repo);
        let path = image(root.path(), "folder");
        let saved = if deleted {
            envelope.body = Body::Deleted(Audit::default());
            envelope.encode(s.profile.as_ref()).unwrap()
        } else {
            b"invalid image".to_vec()
        };
        fs::write(&path, &saved).unwrap();
        match s.create("id", &initial(), None) {
            Err(ServiceError::Deleted { identity }) if deleted => assert_eq!(identity, "id"),
            Err(ServiceError::InvalidImage { identity, problem }) if !deleted => {
                assert_eq!(identity, "id");
                assert!(!problem.is_empty());
            }
            _ => panic!("wrong New refusal"),
        }
        match s.resume("id", &initial(), None) {
            Err(ServiceError::Deleted { identity }) if deleted => assert_eq!(identity, "id"),
            Err(ServiceError::InvalidImage { identity, problem }) if !deleted => {
                assert_eq!(identity, "id");
                assert!(!problem.is_empty());
            }
            _ => panic!("wrong Resume refusal"),
        }
        assert_eq!(fs::read(path).unwrap(), saved);
    }
}

#[test]
fn create_refusal_keeps_torn_live_and_deleted_images_for_service_and_selected_native() {
    for deleted in [false, true] {
        for selected_native in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let s = service(root.path(), "folder");
            let repo = s.create("id", &initial(), None).unwrap();
            let mut envelope = repo.snapshot().unwrap().unwrap();
            drop(repo);
            if deleted {
                envelope.body = Body::Deleted(Audit::default());
            }
            let complete = envelope.encode(s.profile.as_ref()).unwrap();
            let path = image(root.path(), "folder");
            let mut torn = complete.clone();
            torn.extend_from_slice(b"incomplete append");
            fs::write(&path, &torn).unwrap();
            let source_path = root.path().join("folder/timestamp_id.jsonl");
            let legacy = source("id");
            fs::write(&source_path, &legacy).unwrap();
            if selected_native {
                let result = native::open_selected_for_create(
                    root.path(),
                    Path::new("folder"),
                    "id",
                    s.profile.clone(),
                    native::SelectedSource {
                        path: source_path.clone(),
                        removal: native::SourceRemoval::Keep,
                        require_import: false,
                    },
                );
                assert!(matches!(result, Err(native::CreateError::Exists(actual))
                    if actual == if deleted { ExistingSession::DeletedImage } else { ExistingSession::LiveImage }));
            } else {
                match s.create("id", &initial(), Some(&source_path)) {
                    Err(ServiceError::Deleted { identity }) if deleted => {
                        assert_eq!(identity, "id")
                    }
                    Err(ServiceError::ImageExists { identity }) if !deleted => {
                        assert_eq!(identity, "id")
                    }
                    _ => panic!("wrong Create refusal"),
                }
            }
            assert!(
                fs::read(&path).unwrap() == torn,
                "refused Create changed torn bytes"
            );
            assert_eq!(fs::read(&source_path).unwrap(), legacy);
            // The lease is released, and an ordinary image open still truncates.
            let repo =
                native::open(root.path(), Path::new("folder"), "id", s.profile.clone()).unwrap();
            assert_eq!(
                repo.mode().unwrap(),
                if deleted { Mode::Deleted } else { Mode::Ready }
            );
            assert_eq!(fs::read(&path).unwrap(), complete);
            assert_eq!(fs::read(&source_path).unwrap(), legacy);
        }
    }
}

#[test]
fn new_refuses_timestamped_recovered_and_invalid_legacy_without_import() {
    for name in [
        "timestamp_id.jsonl",
        "recovered-timestamp_id.jsonl",
        "invalid_id.jsonl",
    ] {
        let root = tempfile::tempdir().unwrap();
        let s = service(root.path(), "folder");
        fs::create_dir(root.path().join("folder")).unwrap();
        let path = root.path().join("folder").join(name);
        let bytes = if name.starts_with("invalid") {
            b"bad header".to_vec()
        } else {
            source("id")
        };
        fs::write(&path, &bytes).unwrap();
        assert!(
            matches!(s.create("id",&initial(),Some(&path)),Err(ServiceError::LegacyExists {identity,problem}) if identity=="id" && problem.is_some()==name.starts_with("invalid"))
        );
        assert_eq!(fs::read(path).unwrap(), bytes);
        assert!(!image(root.path(), "folder").exists());
        assert_eq!(
            fs::read_dir(root.path().join("folder/.runtime"))
                .unwrap()
                .count(),
            1
        );
    }
}

#[test]
fn header_only_explicit_import_is_empty_and_repeated_external_path_refuses_exactly() {
    let root = tempfile::tempdir().unwrap();
    let sessions = root.path().join("sessions");
    fs::create_dir(&sessions).unwrap();
    let external = root.path().join("external.jsonl");
    let original = source("id");
    fs::write(&external, &original).unwrap();
    let s = service(&sessions, "folder");
    let repo = s.open_explicit_legacy(&external).unwrap();
    let cp = repo.read_checkpoint().unwrap().unwrap();
    assert!(cp.messages.is_empty());
    assert_eq!(cp.lane.0, "id");
    assert_eq!(
        cp.host.inline(HEADER).unwrap()["cwd"],
        json!("/old/machine")
    );
    assert_eq!(cp.host.inline(HEADER).unwrap()["created_at"], json!("old"));
    drop(repo);
    let path = image(&sessions, "folder");
    let saved = fs::read(&path).unwrap();
    let error = match s.open_explicit_legacy(&external) {
        Err(error) => error,
        Ok(_) => panic!("repeated explicit source opened"),
    };
    assert!(matches!(&error,ServiceError::AlreadyImported {identity, ..} if identity=="id"));
    assert_eq!(
        error.to_string(),
        already_imported_message(
            "id",
            &std::fs::canonicalize(path.parent().unwrap())
                .unwrap()
                .join("id.session")
        )
    );
    assert_eq!(fs::read(&path).unwrap(), saved);
    assert_eq!(fs::read(&external).unwrap(), original);
    assert!(matches!(
        s.resume("id", &initial(), Some(&external)),
        Err(ServiceError::SourceFolder { .. })
    ));
    let repo = s.resume("id", &initial(), None).unwrap();
    assert_eq!(repo.read_checkpoint().unwrap().unwrap(), cp);
    assert_eq!(fs::read(external).unwrap(), original);
}

#[test]
fn resume_imports_only_selected_source_and_rechecks_its_identity() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "folder");
    fs::create_dir(root.path().join("folder")).unwrap();
    let original = root.path().join("folder/timestamp_id.jsonl");
    let recovered = root.path().join("folder/recovered-timestamp_id.jsonl");
    let bytes = source("id");
    fs::write(&original, &bytes).unwrap();
    fs::write(&recovered, &bytes).unwrap();
    let repo = s.resume("id", &initial(), Some(&recovered)).unwrap();
    assert_eq!(repo.read_checkpoint().unwrap().unwrap().lane.0, "id");
    drop(repo);
    assert!(!recovered.exists());
    assert_eq!(fs::read(&original).unwrap(), bytes);
    // A stale discovery of the original cannot authorize import/deletion now.
    assert!(matches!(
        s.open_explicit_legacy(&original),
        Err(ServiceError::AlreadyImported { .. })
    ));
    assert_eq!(fs::read(&original).unwrap(), bytes);
    let wrong = root.path().join("folder/timestamp_other.jsonl");
    fs::write(&wrong, source("other")).unwrap();
    assert!(s.resume("missing", &initial(), Some(&wrong)).is_err());
    assert_eq!(fs::read(wrong).unwrap(), source("other"));
    assert!(!root.path().join("folder/.runtime/missing.session").exists());
}

#[test]
fn explicit_empty_headerless_and_torn_sources_never_get_recovery_siblings() {
    for bytes in [vec![], b"{}\n".to_vec(), {
        let mut b = source("id");
        b.extend_from_slice(b"{\"type\":");
        b
    }] {
        let root = tempfile::tempdir().unwrap();
        let s = service(root.path(), "folder");
        let path = root.path().join("input.jsonl");
        fs::write(&path, &bytes).unwrap();
        let result = s.open_explicit_legacy(&path);
        if bytes.starts_with(b"{\"cwd\"") {
            let repo = result.unwrap();
            assert!(repo.read_checkpoint().unwrap().unwrap().messages.is_empty());
        } else {
            assert!(matches!(result, Err(ServiceError::InvalidSource { .. })));
            assert!(!image(root.path(), "folder").exists());
        }
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert!(!root.path().join("recovered-input.jsonl").exists());
    }
}

#[test]
fn readonly_preview_with_owned_service_never_imports_legacy() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("old.jsonl");
    fs::write(&path, source("id")).unwrap();
    let doc = read_only::read_legacy(&path, "id").unwrap();
    assert!(doc.entries().is_empty());
    assert!(!root.path().join(".runtime").exists());
    assert_eq!(fs::read(path).unwrap(), source("id"));
}

#[test]
fn explicit_source_in_other_folder_stays_there_and_checks_that_image() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "a");
    let b = root.path().join("b");
    fs::create_dir(&b).unwrap();
    let path = b.join("timestamp_id.jsonl");
    let original = source("id");
    fs::write(&path, &original).unwrap();
    let repo = s.open_explicit_legacy(&path).unwrap();
    let cp = repo.read_checkpoint().unwrap().unwrap();
    drop(repo);
    assert!(
        image(root.path(), "b").exists(),
        "explicit source moved out of its folder on open"
    );
    assert!(!root.path().join("a").exists());
    assert!(!path.exists());
    assert_eq!(
        cp.host.inline(HEADER).unwrap()["cwd"],
        json!("/old/machine")
    );
    fs::write(&path, &original).unwrap();
    let saved = fs::read(image(root.path(), "b")).unwrap();
    assert!(
        matches!(s.open_explicit_legacy(&path),Err(ServiceError::AlreadyImported {identity, ..}) if identity=="id")
    );
    assert_eq!(fs::read(&path).unwrap(), original);
    assert_eq!(fs::read(image(root.path(), "b")).unwrap(), saved);
    assert!(!root.path().join("a").exists());
}

#[test]
fn explicit_source_with_unproved_root_is_retained_in_caller_folder() {
    let root = tempfile::tempdir().unwrap();
    let sessions = root.path().join("not-yet-created");
    let s = service(&sessions, "caller");
    let path = root.path().join("external.jsonl");
    let original = source("id");
    fs::write(&path, &original).unwrap();
    assert!(crate::location::contained_source_folder(&sessions, &path).is_none());
    let repo = s.open_explicit_legacy(&path).unwrap();
    assert!(repo.take_diagnostics().unwrap().is_empty());
    drop(repo);
    assert_eq!(fs::read(path).unwrap(), original);
    assert!(image(&sessions, "caller").exists());
}

#[test]
fn resume_selected_source_that_disappeared_creates_only_the_supplied_identity() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "folder");
    fs::create_dir(root.path().join("folder")).unwrap();
    let path = root.path().join("folder/timestamp_id.jsonl");
    fs::write(&path, source("id")).unwrap();
    fs::remove_file(&path).unwrap();
    let repo = s.resume("id", &initial(), Some(&path)).unwrap();
    let cp = repo.read_checkpoint().unwrap().unwrap();
    assert_eq!(cp.lane.0, "id");
    assert!(cp.messages.is_empty());
    assert!(!cp
        .host
        .as_object()
        .unwrap()
        .records()
        .contains_key(archive::LEGACY));
    assert!(!path.exists());
}

#[test]
fn explicit_oversized_header_refuses_before_any_directory_or_image_write() {
    use sawyer_runtime::repository::envelope::HEADER_LIMIT;
    let root = tempfile::tempdir().unwrap();
    let sessions = root.path().join("new-root");
    let s = service(&sessions, "folder");
    let path = root.path().join("external.jsonl");
    let original=format!("{}\n",json!({"type":"session","version":3,"id":"id","timestamp":"old","cwd":"x".repeat(HEADER_LIMIT+1)})).into_bytes();
    fs::write(&path, &original).unwrap();
    assert!(matches!(
        s.open_explicit_legacy(&path),
        Err(ServiceError::InvalidSource { .. })
    ));
    assert!(!sessions.exists());
    assert_eq!(fs::read(path).unwrap(), original);
}

#[test]
fn new_and_resume_provision_missing_root_and_relative_single_component_root() {
    let parent = tempfile::tempdir().unwrap();
    let root = parent.path().join("missing/parents/sessions");
    let s = service(&root, "folder");
    drop(s.create("id", &initial(), None).unwrap());
    assert!(image(&root, "folder").exists());
    drop(s.resume("id", &initial(), None).unwrap());
    let relative = tempfile::tempdir_in(".").unwrap();
    fs::remove_dir(relative.path()).unwrap();
    let root = PathBuf::from(relative.path().file_name().unwrap());
    let s = service(&root, "folder");
    drop(s.resume("id", &initial(), None).unwrap());
    assert!(image(&root, "folder").exists());
}

#[test]
fn root_provision_refuses_file_parent_or_non_normal_missing_path_without_session_writes() {
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("file");
    fs::write(&file, b"unchanged").unwrap();
    for path in [
        file.join("sessions"),
        root.path().join("missing/../sessions"),
    ] {
        let s = service(&path, "folder");
        assert!(matches!(
            s.resume("id", &initial(), None),
            Err(ServiceError::Provision { .. })
        ));
        assert!(!path.join("folder/.runtime/id.lock").exists());
        assert!(!root.path().join("missing").exists());
    }
    assert_eq!(fs::read(file).unwrap(), b"unchanged");
    fs::create_dir(root.path().join("existing")).unwrap();
    let s = service(&root.path().join("existing/../sessions"), "folder");
    drop(s.resume("id", &initial(), None).unwrap());
    assert!(root
        .path()
        .join("sessions/folder/.runtime/id.session")
        .is_file());
}

#[cfg(unix)]
#[test]
fn linked_root_works_for_new_resume_import_but_dangling_links_refuse() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let target = tempfile::tempdir().unwrap();
    let alias = root.path().join("sessions");
    symlink(target.path(), &alias).unwrap();
    let s = service(&alias, "folder");
    drop(s.create("id", &initial(), None).unwrap());
    drop(s.resume("id", &initial(), None).unwrap());
    assert!(image(target.path(), "folder").exists());
    let source = alias.join("folder/stamp_other.jsonl");
    fs::write(&source, source_bytes_for_link()).unwrap();
    drop(s.open_explicit_legacy(&source).unwrap());
    assert!(!source.exists());
    assert!(target.path().join("folder/.runtime/other.session").exists());
    let dangling = root.path().join("dangling");
    symlink(root.path().join("absent"), &dangling).unwrap();
    for path in [&dangling, &dangling.join("nested")] {
        assert!(matches!(
            service(path, "folder").create("id", &initial(), None),
            Err(ServiceError::Provision { .. })
        ));
    }
    assert!(!root.path().join("absent").exists());
}
#[cfg(unix)]
fn source_bytes_for_link() -> Vec<u8> {
    source("other")
}

#[test]
fn open_existing_table_never_creates_on_absence_or_refusal() {
    for mode in ["absent", "ready", "legacy", "deleted", "invalid", "busy"] {
        let root = tempfile::tempdir().unwrap();
        let s = service(root.path(), "folder");
        let path = image(root.path(), "folder");
        let selected = root.path().join("folder/stamp_id.jsonl");
        let mut held = None;
        if matches!(mode, "ready" | "deleted" | "invalid" | "busy") {
            let repo = s.create("id", &initial(), None).unwrap();
            let mut envelope = repo.snapshot().unwrap().unwrap();
            if mode == "busy" {
                held = Some(repo);
            } else {
                drop(repo);
            }
            if mode == "deleted" {
                envelope.body = Body::Deleted(Default::default());
                fs::write(&path, envelope.encode(s.profile.as_ref()).unwrap()).unwrap();
            }
            if mode == "invalid" {
                fs::write(&path, b"bad image").unwrap();
            }
        }
        if mode == "legacy" {
            fs::create_dir_all(selected.parent().unwrap()).unwrap();
            fs::write(&selected, source("id")).unwrap();
        }
        // An observed source can disappear while its containing folder remains.
        fs::create_dir_all(selected.parent().unwrap()).unwrap();
        let before = fs::read(&path).ok();
        let original = fs::read(&selected).ok();
        let result = s.open_existing("id", Some(&selected));
        match (mode, &result) {
            ("absent", Err(ServiceError::NotFound { identity, folder })) => {
                assert_eq!(identity, "id");
                assert_eq!(folder, Path::new("folder"));
            }
            ("ready" | "legacy", Ok(repo)) => {
                assert_eq!(repo.read_checkpoint().unwrap().unwrap().lane.0, "id")
            }
            ("deleted", Err(ServiceError::Deleted { .. }))
            | ("invalid", Err(ServiceError::InvalidImage { .. }))
            | ("busy", Err(ServiceError::Runtime(Error::Busy))) => (),
            _ => panic!("wrong result for {mode}: {:?}", result.as_ref().err()),
        }
        if result.is_err() {
            assert_eq!(fs::read(&path).ok(), before);
            assert_eq!(fs::read(&selected).ok(), original);
        }
        drop(held);
    }
}

#[test]
fn vanished_selected_canonical_and_legacy_give_not_found_without_creation() {
    for canonical in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let s = service(root.path(), "folder");
        let path = image(root.path(), "folder");
        let legacy = root.path().join("folder/stamp_id.jsonl");
        if canonical {
            drop(s.create("id", &initial(), None).unwrap());
            fs::remove_file(&path).unwrap();
        } else {
            fs::create_dir_all(legacy.parent().unwrap()).unwrap();
            fs::write(&legacy, source("id")).unwrap();
            fs::remove_file(&legacy).unwrap();
        }
        assert!(
            matches!(s.open_existing("id",if canonical {None} else {Some(&legacy)}),Err(ServiceError::NotFound {identity,folder}) if identity=="id" && folder==Path::new("folder"))
        );
        assert!(!path.exists());
        assert!(!legacy.exists());
    }
}

#[test]
fn open_existing_overtaken_legacy_selection_uses_image_and_keeps_source() {
    let root = tempfile::tempdir().unwrap();
    let s = service(root.path(), "folder");
    let source_path = root.path().join("folder/stamp_id.jsonl");
    drop(s.create("id", &initial(), None).unwrap());
    let bytes = source("id");
    fs::write(&source_path, &bytes).unwrap();
    let saved = fs::read(image(root.path(), "folder")).unwrap();
    let repo = s.open_existing("id", Some(&source_path)).unwrap();
    assert_eq!(
        repo.read_checkpoint()
            .unwrap()
            .unwrap()
            .host
            .inline(HEADER)
            .unwrap()["created_at"],
        json!("created")
    );
    assert_eq!(fs::read(source_path).unwrap(), bytes);
    assert_eq!(fs::read(image(root.path(), "folder")).unwrap(), saved);
}

#[test]
fn owned_source_from_another_folder_is_refused_before_lease_or_provision() {
    for operation in ["new", "resume", "existing"] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("b/stamp_id.jsonl");
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let bytes = source("id");
        fs::write(&path, &bytes).unwrap();
        let s = service(root.path(), "a");
        let result = match operation {
            "new" => s.create("id", &initial(), Some(&path)),
            "resume" => s.resume("id", &initial(), Some(&path)),
            _ => s.open_existing("id", Some(&path)),
        };
        assert!(
            matches!(result, Err(ServiceError::SourceFolder { .. })),
            "{operation} did not give a typed folder refusal"
        );
        assert!(
            !root.path().join("a").exists(),
            "{operation} provisioned the wrong folder"
        );
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert!(!root.path().join("b/.runtime").exists());
    }
}

#[test]
fn invalid_owned_layout_refuses_before_source_read_root_creation_or_lease() {
    for folder in [
        "",
        ".",
        "..",
        "/absolute",
        "folder/deeper",
        "folder/subagents/deeper",
    ] {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("uncreated");
        let s = service(&root, folder);
        assert!(matches!(
            s.create("id", &initial(), None),
            Err(ServiceError::InvalidFolder { .. })
        ));
        assert!(matches!(
            s.resume("id", &initial(), None),
            Err(ServiceError::InvalidFolder { .. })
        ));
        assert!(matches!(
            s.open_existing("id", None),
            Err(ServiceError::InvalidFolder { .. })
        ));
        assert!(matches!(
            s.open_explicit_legacy(&temp.path().join("missing.jsonl")),
            Err(ServiceError::InvalidFolder { .. })
        ));
        assert!(!root.exists());
        assert_eq!(fs::read_dir(temp.path()).unwrap().count(), 0);
    }
}

#[test]
fn install_prefix_keeps_frames_and_resume_uses_folder_not_creation_cwd() {
    use sawyer_runtime::repository::file_codec;
    let root = tempfile::tempdir().unwrap();
    let limits = Limits {
        parallel: 3,
        ..Limits::default()
    };
    let source_service = SessionService::new(
        root.path().into(),
        "source".into(),
        "source-scope".into(),
        limits.clone(),
    );
    let source = source_service.create("id", &initial(), None).unwrap();
    let runtime = source.runtime().unwrap();
    for setting in ["low", "high"] {
        runtime
            .transaction(|cp| {
                cp.host.inline_mut(archive::SETTINGS).unwrap()["thinking_level"] = json!(setting);
                Ok(())
            })
            .unwrap();
    }
    let source_path = image(root.path(), "source");
    let bytes = fs::read(&source_path).unwrap();
    let expected = file_codec::decode(&bytes, source_service.profile.as_ref()).unwrap();
    assert!(
        expected.position.snapshot_bytes < bytes.len(),
        "fixture needs appended frames"
    );
    let destination = SessionService::new(
        root.path().into(),
        "destination".into(),
        String::new(),
        Limits::default(),
    );
    let from_file = service(root.path(), "file-destination");
    from_file
        .install_prefix_file("id", File::open(&source_path).unwrap())
        .unwrap();
    assert_eq!(
        fs::read(image(root.path(), "file-destination")).unwrap(),
        bytes
    );
    assert_eq!(
        from_file
            .open_existing("id", None)
            .unwrap()
            .snapshot()
            .unwrap()
            .unwrap(),
        expected.image
    );
    destination.install_prefix("id", &bytes).unwrap();
    assert_eq!(fs::read(image(root.path(), "destination")).unwrap(), bytes);
    assert_eq!(fs::read(&source_path).unwrap(), bytes);
    let resumed = destination.resume("id", &initial(), None).unwrap();
    assert_eq!(resumed.snapshot().unwrap().unwrap(), expected.image);
    let cp = resumed.read_checkpoint().unwrap().unwrap();
    assert_eq!(cp.scope, "source-scope");
    assert_eq!(cp.limits, limits);
    assert_eq!(
        cp.host.inline(HEADER).unwrap()["cwd"],
        json!("/creation/directory")
    );
    assert_eq!(fs::read(image(root.path(), "destination")).unwrap(), bytes);
    assert_eq!(fs::read(&source_path).unwrap(), bytes);
    assert!(matches!(
        native::acquire_location(root.path(), Path::new("source"), "id"),
        Err(Error::Busy)
    ));
}

#[test]
fn install_prefix_classifies_overtaken_destination_without_changes() {
    let root = tempfile::tempdir().unwrap();
    let source_service = service(root.path(), "source");
    let source_repo = source_service.create("id", &initial(), None).unwrap();
    let bytes = fs::read(image(root.path(), "source")).unwrap();
    for mode in [
        "ready",
        "torn",
        "deleted",
        "invalid",
        "busy",
        "legacy",
        "default-headerless",
    ] {
        let destination = service(root.path(), mode);
        let path = image(root.path(), mode);
        assert!(!path.exists()); // earlier discovery is not permission
        let mut held = None;
        let legacy = root
            .path()
            .join(mode)
            .join(if mode == "default-headerless" {
                "id.jsonl"
            } else {
                "recovered_unusual.jsonl"
            });
        if matches!(mode, "legacy" | "default-headerless") {
            fs::create_dir_all(legacy.parent().unwrap()).unwrap();
            fs::write(
                &legacy,
                if mode == "legacy" {
                    source("id")
                } else {
                    b"{}\n".to_vec()
                },
            )
            .unwrap();
        } else {
            let repo = destination.create("id", &initial(), None).unwrap();
            let mut envelope = repo.snapshot().unwrap().unwrap();
            if mode == "busy" {
                held = Some(repo);
            } else {
                drop(repo);
            }
            match mode {
                "invalid" => fs::write(&path, b"invalid image").unwrap(),
                "torn" => {
                    let mut raw = fs::read(&path).unwrap();
                    raw.extend_from_slice(b"incomplete append");
                    fs::write(&path, raw).unwrap();
                }
                "deleted" => {
                    envelope.body = Body::Deleted(Audit::default());
                    fs::write(
                        &path,
                        envelope.encode(destination.profile.as_ref()).unwrap(),
                    )
                    .unwrap();
                }
                _ => (),
            }
        }
        let before = fs::read(&path).ok();
        let legacy_before = fs::read(&legacy).ok();
        for result in [
            destination.install_prefix("id", &bytes),
            destination
                .install_prefix_file("id", File::open(image(root.path(), "source")).unwrap()),
        ] {
            match (mode, result) {
                ("ready" | "torn", Err(ServiceError::ImageExists { .. }))
                | ("deleted", Err(ServiceError::Deleted { .. }))
                | ("invalid", Err(ServiceError::InvalidImage { .. }))
                | ("busy", Err(ServiceError::Runtime(Error::Busy)))
                | ("legacy" | "default-headerless", Err(ServiceError::LegacyExists { .. })) => (),
                (_, other) => panic!("wrong result for {mode}: {other:?}"),
            }
        }
        assert_eq!(fs::read(&path).ok(), before);
        assert_eq!(fs::read(&legacy).ok(), legacy_before);
        assert_eq!(fs::read(image(root.path(), "source")).unwrap(), bytes);
        drop(held);
        drop(native::acquire_location(root.path(), Path::new(mode), "id").unwrap());
    }
    drop(source_repo);
}

#[test]
fn install_prefix_inventory_refusal_releases_lease_and_readable_nonheaders_skip() {
    let root = tempfile::tempdir().unwrap();
    let source_repo = service(root.path(), "source")
        .create("id", &initial(), None)
        .unwrap();
    let bytes = fs::read(image(root.path(), "source")).unwrap();
    let destination = service(root.path(), "destination");
    let directory = root.path().join("destination");
    fs::create_dir_all(directory.join("unknown.jsonl")).unwrap();
    assert!(matches!(
        destination.install_prefix("id", &bytes),
        Err(ServiceError::Read { .. })
    ));
    assert!(!image(root.path(), "destination").exists());
    drop(native::acquire_location(root.path(), Path::new("destination"), "id").unwrap());
    fs::remove_dir(directory.join("unknown.jsonl")).unwrap();
    for (name, data) in [
        ("empty.jsonl", vec![]),
        ("bad.jsonl", b"not json\n".to_vec()),
        (
            "oversize.jsonl",
            vec![b'x'; sawyer_runtime::repository::envelope::HEADER_LIMIT + 1],
        ),
        ("other.jsonl", source("another-id")),
    ] {
        fs::write(directory.join(name), data).unwrap();
    }
    destination.install_prefix("id", &bytes).unwrap();
    assert_eq!(fs::read(image(root.path(), "destination")).unwrap(), bytes);
    assert_eq!(fs::read(image(root.path(), "source")).unwrap(), bytes);
    drop(source_repo);
}

#[test]
fn install_prefix_lost_reply_keeps_source_and_releases_destination() {
    let root = tempfile::tempdir().unwrap();
    let source = service(root.path(), "source")
        .create("id", &initial(), None)
        .unwrap();
    let bytes = fs::read(image(root.path(), "source")).unwrap();
    let destination = service(root.path(), "destination");
    assert!(matches!(
        destination.install_prefix_with_fs(
            "id",
            &bytes,
            native::FaultFs::armed(native::Fault::ImportCommitAfter),
        ),
        Err(ServiceError::Runtime(_))
    ));
    assert_eq!(fs::read(image(root.path(), "source")).unwrap(), bytes);
    assert_eq!(fs::read(image(root.path(), "destination")).unwrap(), bytes);
    let opened = destination.open_existing("id", None).unwrap();
    assert_eq!(opened.snapshot().unwrap(), source.snapshot().unwrap());
    assert_eq!(fs::read(image(root.path(), "destination")).unwrap(), bytes);
}

#[cfg(unix)]
#[test]
fn printed_imported_path_opens_from_another_directory_and_subagents() {
    use crate::discovery;
    for folder in [
        "a b's $x `literal` {id} {path} \\ end",
        "a b's $x `literal` {id} {path} \\ end/subagents",
    ] {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join(folder);
        fs::create_dir_all(&directory).unwrap();
        let legacy = directory.join("stamp_id.jsonl");
        let original = source("id");
        fs::write(&legacy, &original).unwrap();
        let caller = service(root.path(), "other");
        drop(caller.open_explicit_legacy(&legacy).unwrap());
        fs::write(&legacy, &original).unwrap();
        let error = match caller.open_explicit_legacy(&legacy) {
            Err(error @ ServiceError::AlreadyImported { .. }) => error,
            _ => panic!("expected imported-source refusal"),
        };
        let text = error.to_string();
        let argument = text
            .strip_prefix("Session id is already imported. Use --session ")
            .unwrap()
            .strip_suffix(" to open it.")
            .unwrap();
        let output = std::process::Command::new("sh")
            .args([
                "-c",
                &format!("set -- {argument}; test \"$#\" -eq 1 && printf '%s' \"$1\""),
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
        let path = String::from_utf8(output.stdout).unwrap();
        let expected = fs::canonicalize(&directory)
            .unwrap()
            .join(".runtime/id.session");
        assert_eq!(Path::new(&path), expected);
        let selected = discovery::resolve_spec(
            root.path(),
            Path::new("other"),
            root.path(),
            &path,
            &SawyerProfile::new("scope".into(), Limits::default()),
        )
        .unwrap()
        .selection;
        assert_eq!(selected.path, expected);
        let opened = service(root.path(), selected.folder.to_str().unwrap())
            .open_existing(&selected.identity, None)
            .unwrap();
        assert_eq!(opened.read_checkpoint().unwrap().unwrap().lane.0, "id");
        assert_eq!(fs::read(&legacy).unwrap(), original);
    }
}

#[test]
fn install_classification_discards_remote_and_destination_problem_text() {
    use sawyer_runtime::protocol::Error as RuntimeError;
    for (error, expected) in [
        (
            ServiceError::Runtime(RuntimeError::Operation("private marker".into())),
            "Invalid",
        ),
        (
            ServiceError::InvalidImage {
                identity: "id".into(),
                problem: "private marker".into(),
            },
            "Exists",
        ),
        (
            ServiceError::LegacyExists {
                identity: "id".into(),
                problem: Some("private marker".into()),
            },
            "Exists",
        ),
        (
            ServiceError::InvalidSource {
                path: "private marker".into(),
            },
            "Invalid",
        ),
        (
            ServiceError::Read {
                path: "private marker".into(),
                source: std::io::Error::other("disk full"),
            },
            "LocalIo(\"disk full\")",
        ),
    ] {
        let safe = error.for_install();
        assert_eq!(format!("{safe:?}"), expected);
    }
}
