use super::*;
use crate::{
    owned::{Initial, SessionService},
    runtime_import::Settings,
};
use proptest::prelude::*;
use sawyer_runtime::protocol::Limits;
use serde_json::json;
use std::{
    fs::FileTimes,
    time::{Duration, UNIX_EPOCH},
};
fn profile() -> SawyerProfile {
    SawyerProfile::new("scope".into(), Limits::default())
}
fn initial() -> Initial {
    Initial {
        created_at: "new".into(),
        cwd: "creation".into(),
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
fn legacy(id: &str, text: &str) -> Vec<u8> {
    format!("{}\n{}\n",json!({"type":"session","version":3,"id":id,"timestamp":"old","cwd":"/original"}),json!({"type":"message","id":"m","parentId":null,"timestamp":"old","message":{"role":"user","timestamp":0,"content":text}})).into_bytes()
}
fn put(path: &Path, bytes: &[u8], time: u64) {
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
    File::options()
        .write(true)
        .open(path)
        .unwrap()
        .set_times(FileTimes::new().set_modified(UNIX_EPOCH + Duration::from_secs(time)))
        .unwrap();
}
fn svc(root: &Path, folder: &str) -> SessionService {
    SessionService::new(
        root.into(),
        folder.into(),
        "scope".into(),
        Limits::default(),
    )
}

#[test]
fn canonical_precedence_hides_all_copies_even_with_a_corrupt_or_deleted_image() {
    for state in ["live", "corrupt", "deleted"] {
        let root = tempfile::tempdir().unwrap();
        let folder = Path::new("folder");
        let s = svc(root.path(), "folder");
        let repo = s.create("id", &initial(), None).unwrap();
        let mut image = repo.snapshot().unwrap().unwrap();
        drop(repo);
        let path = root.path().join("folder/.runtime/id.session");
        if state == "corrupt" {
            fs::write(&path, b"bad image").unwrap();
        }
        if state == "deleted" {
            image.body = sawyer_runtime::repository::envelope::Body::Deleted(Default::default());
            fs::write(&path, image.encode(&profile()).unwrap()).unwrap();
        }
        let saved = fs::read(&path).unwrap();
        let a = root.path().join("folder/stamp_id.jsonl");
        let b = root.path().join("folder/recovered-stamp_id.jsonl");
        let source = legacy("id", "old");
        put(&a, &source, 10);
        put(&b, &source, 20);
        assert!(image_present(&root.path().join(folder), "id").unwrap());
        assert!(legacy_path_has_image(root.path(), folder, &a).unwrap());
        assert!(legacy_path_has_image(root.path(), folder, &path).unwrap());
        let found = select(root.path(), folder, &profile(), "id", true).unwrap();
        assert_eq!(found.selection.unwrap().source, Source::Canonical);
        let listing = list(root.path(), folder, &profile()).unwrap();
        assert_eq!(listing.rows.len(), usize::from(state == "live"));
        assert_eq!(listing.errors.len(), usize::from(state == "corrupt"));
        assert_eq!(fs::read(a).unwrap(), source);
        assert_eq!(fs::read(b).unwrap(), source);
        assert_eq!(fs::read(path).unwrap(), saved);
    }
}

#[test]
fn picker_falls_back_to_decodable_copy_but_resolution_keeps_newest_bad_body() {
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("folder/old_id.jsonl");
    let new = root.path().join("folder/recovered-old_id.jsonl");
    put(&old, &legacy("id", "original preview"), 10);
    let mut damaged = legacy("id", "new");
    damaged.extend_from_slice(b"invalid json\n");
    put(&new, &damaged, 20);
    assert_eq!(
        select(root.path(), Path::new("folder"), &profile(), "id", true)
            .unwrap()
            .selection
            .unwrap()
            .path,
        new
    );
    let listing = list(root.path(), Path::new("folder"), &profile()).unwrap();
    assert_eq!(listing.rows.len(), 1);
    assert_eq!(listing.rows[0].selection.path, old);
    assert_eq!(listing.rows[0].label, "original preview");
    assert_eq!(listing.errors.len(), 1);
    assert_eq!(fs::read(new).unwrap(), damaged);
}

#[test]
fn parsed_header_id_controls_resolution_and_filename_id_does_not() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("folder/stamp_filename-id.jsonl");
    put(&source, &legacy("header-id", "hello"), 10);
    assert!(select(
        root.path(),
        Path::new("folder"),
        &profile(),
        "filename-id",
        true
    )
    .unwrap()
    .selection
    .is_none());
    assert_eq!(
        select(
            root.path(),
            Path::new("folder"),
            &profile(),
            "header-id",
            true
        )
        .unwrap()
        .selection
        .unwrap()
        .path,
        source
    );
    let repo = svc(root.path(), "folder")
        .resume("filename-id", &initial(), None)
        .unwrap();
    assert!(repo.read_checkpoint().unwrap().unwrap().messages.is_empty());
    assert_eq!(fs::read(source).unwrap(), legacy("header-id", "hello"));
}

#[test]
fn empty_headerless_and_missing_directories_are_read_only_observations() {
    let root = tempfile::tempdir().unwrap();
    let missing = root.path().join("missing");
    assert!(list(&missing, Path::new("folder"), &profile())
        .unwrap()
        .rows
        .is_empty());
    assert!(!missing.exists());
    assert!(read_only::read_canonical(&missing.join("x.session"), "x", &profile()).is_err());
    assert!(!missing.exists());
    put(&root.path().join("folder/empty.jsonl"), b"", 10);
    put(
        &root.path().join("folder/headerless.jsonl"),
        b"{\"type\":\"message\"}\n",
        20,
    );
    let listing = list(root.path(), Path::new("folder"), &profile()).unwrap();
    assert!(listing.rows.is_empty());
    assert!(listing.errors.is_empty());
    assert!(!root.path().join("folder/.runtime").exists());
}

#[test]
fn canonical_header_hint_can_list_a_body_that_read_only_view_refuses() {
    let root = tempfile::tempdir().unwrap();
    drop(
        svc(root.path(), "folder")
            .create("id", &initial(), None)
            .unwrap(),
    );
    let path = root.path().join("folder/.runtime/id.session");
    let mut bytes = fs::read(&path).unwrap();
    let at = bytes
        .windows(b"checkpoint".len())
        .position(|v| v == b"checkpoint")
        .unwrap();
    bytes[at] ^= 1;
    fs::write(&path, &bytes).unwrap();
    let listing = list(root.path(), Path::new("folder"), &profile()).unwrap();
    assert_eq!(listing.rows.len(), 1);
    assert!(listing.errors.is_empty());
    assert!(matches!(
        read_only::read_canonical(&path, "id", &profile()),
        Err(read_only::ViewError::Invalid(_))
    ));
    assert_eq!(fs::read(path).unwrap(), bytes);
}

#[test]
fn ordinary_legacy_preview_matches_after_import_and_does_not_import_at_list() {
    let root = tempfile::tempdir().unwrap();
    let source = root.path().join("folder/stamp_id.jsonl");
    let bytes = legacy("id", "  first line\nsecond");
    put(&source, &bytes, 10);
    let before = list(root.path(), Path::new("folder"), &profile()).unwrap();
    assert_eq!(before.rows[0].label, "first line");
    assert!(!root.path().join("folder/.runtime").exists());
    assert_eq!(fs::read(&source).unwrap(), bytes);
    drop(
        svc(root.path(), "folder")
            .open_explicit_legacy(&source)
            .unwrap(),
    );
    let after = list(root.path(), Path::new("folder"), &profile()).unwrap();
    assert_eq!(after.rows[0].label, before.rows[0].label);
    assert_eq!(after.rows[0].selection.identity, "id");
    assert_eq!(after.rows[0].selection.source, Source::Canonical);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_selection_uses_exact_or_prefix_then_mtime_path(rows in proptest::collection::vec(("[ab]{1,4}",proptest::option::of(0u64..10)),0..30),query in "[ab]{0,4}",exact in proptest::bool::ANY) {
        let candidates:Vec<_>=rows.iter().enumerate().map(|(i,(id,time))|Selection {identity:id.clone(),folder:"folder".into(),path:format!("file{i:02}").into(),source:Source::Legacy,modified:time.map(|n|UNIX_EPOCH+Duration::from_secs(n))}).collect();
        let expected=rows.iter().enumerate().filter(|(_, (id,_))|if exact {id==&query} else {id.starts_with(&query)}).max_by_key(|(i,(_,time))|(*time,*i)).map(|(i,_)|i);
        let mut best = None;
        for s in candidates.iter().filter(|s| if exact { s.identity==query } else {s.identity.starts_with(&query)}) { keep_newest(&mut best,s.clone()); }
        prop_assert_eq!(best.as_ref().map(|s|&s.path),expected.map(|i|&candidates[i].path));
        let expected=rows.iter().enumerate().filter(|(_,(_,time))|time.is_some()).max_by_key(|(i,(_,time))|(*time,*i)).map(|(i,_)|i);
        let mut best = None;
        for s in candidates.iter().filter(|s| s.modified.is_some()) { keep_newest(&mut best,s.clone()); }
        prop_assert_eq!(best.map(|s|s.path),expected.map(|i|candidates[i].path.clone()));
    }
}

#[test]
fn resolver_keeps_cwd_priority_and_the_selected_sources_folder() {
    let root = tempfile::tempdir().unwrap();
    let a = root.path().join("a/stamp_abc1.jsonl");
    let b = root.path().join("b/stamp_abc2.jsonl");
    put(&a, &legacy("abc1", "A"), 10);
    put(&b, &legacy("abc2", "B"), 20);
    let found = resolve_spec(root.path(), Path::new("a"), root.path(), "abc", &profile()).unwrap();
    assert_eq!(found.selection.path, a);
    assert_eq!(found.selection.folder, Path::new("a"));
    assert!(!found.explicit_path);
    let found = resolve_spec(root.path(), Path::new("a"), root.path(), "abc2", &profile()).unwrap();
    assert_eq!(found.selection.path, b);
    assert_eq!(found.selection.folder, Path::new("b"));
    let found = resolve_spec(
        root.path(),
        Path::new("a"),
        root.path(),
        "b/stamp_abc2.jsonl",
        &profile(),
    )
    .unwrap();
    assert_eq!(found.selection.path, b);
    assert_eq!(found.selection.folder, Path::new("b"));
    assert!(found.explicit_path);
    put(
        &root.path().join("c/stamp_xyz1.jsonl"),
        &legacy("xyz1", "C"),
        10,
    );
    put(
        &root.path().join("d/stamp_xyz2.jsonl"),
        &legacy("xyz2", "D"),
        20,
    );
    let found = resolve_spec(root.path(), Path::new("a"), root.path(), "xyz", &profile()).unwrap();
    assert!(matches!(found.selection.identity.as_str(), "xyz1" | "xyz2"));
}

#[test]
fn explicit_canonical_paths_require_storage_layout_and_preserve_child_folder() {
    let root = tempfile::tempdir().unwrap();
    for folder in ["b", "b/subagents"] {
        drop(
            svc(root.path(), folder)
                .create("id", &initial(), None)
                .unwrap(),
        );
        let path = root.path().join(folder).join(".runtime/id.session");
        let found = resolve_path(root.path(), Path::new("a"), &path).unwrap();
        assert_eq!(found.folder, Path::new(folder));
        assert_eq!(found.identity, "id");
        assert_eq!(found.source, Source::Canonical);
    }
    let other = tempfile::tempdir().unwrap();
    let external = other.path().join("id.session");
    fs::write(&external, b"external").unwrap();
    assert!(matches!(
        resolve_path(root.path(), Path::new("a"), &external),
        Err(DiscoveryError::CanonicalPath(_))
    ));
    assert_eq!(fs::read(&external).unwrap(), b"external");
    let wrong = root.path().join("b/id.session");
    fs::write(&wrong, b"not in runtime directory").unwrap();
    assert!(matches!(
        resolve_path(root.path(), Path::new("a"), &wrong),
        Err(DiscoveryError::CanonicalPath(_))
    ));
    assert!(!root.path().join("a").exists());
}

#[test]
fn continue_skips_tombstones_but_exact_and_prefix_keep_them() {
    let root = tempfile::tempdir().unwrap();
    let s = svc(root.path(), "folder");
    for (id, deleted, time) in [("live", false, 10), ("deleted", true, 20)] {
        let repo = s.create(id, &initial(), None).unwrap();
        let mut image = repo.snapshot().unwrap().unwrap();
        drop(repo);
        if deleted {
            image.body = sawyer_runtime::repository::envelope::Body::Deleted(Default::default());
        }
        put(
            &root.path().join(format!("folder/.runtime/{id}.session")),
            &image.encode(&profile()).unwrap(),
            time,
        );
    }
    assert_eq!(
        newest(root.path(), Path::new("folder"), &profile())
            .unwrap()
            .selection
            .unwrap()
            .identity,
        "live"
    );
    assert_eq!(
        select(
            root.path(),
            Path::new("folder"),
            &profile(),
            "deleted",
            true
        )
        .unwrap()
        .selection
        .unwrap()
        .identity,
        "deleted"
    );
    assert_eq!(
        select(root.path(), Path::new("folder"), &profile(), "del", false)
            .unwrap()
            .selection
            .unwrap()
            .identity,
        "deleted"
    );
    assert!(matches!(
        s.open_existing("deleted", None),
        Err(crate::owned::ServiceError::Deleted { .. })
    ));
    put(
        &root.path().join("folder/.runtime/damaged.session"),
        b"bad",
        30,
    );
    let chosen = newest(root.path(), Path::new("folder"), &profile())
        .unwrap()
        .selection
        .unwrap();
    assert_eq!(chosen.identity, "damaged");
    assert!(matches!(
        s.open_existing(&chosen.identity, None),
        Err(crate::owned::ServiceError::InvalidImage { .. })
    ));
}

#[cfg(unix)]
#[test]
fn prefix_fallback_skips_unreadable_folder_and_finds_later_match() {
    use std::os::unix::fs::PermissionsExt;
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join("b")).unwrap();
    put(
        &root.path().join("c/stamp_match.jsonl"),
        &legacy("match", "C"),
        10,
    );
    let path = root.path().join("b");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o0)).unwrap();
    let no_match = resolve_spec(
        root.path(),
        Path::new("a"),
        root.path(),
        "missing",
        &profile(),
    );
    let found = resolve_spec(root.path(), Path::new("a"), root.path(), "mat", &profile());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(
        matches!(no_match, Err(DiscoveryError::Search {errors,..}) if errors.len()==1 && errors[0].path==path),
        "unreadable folder was not retained as a discovery observation"
    );
    assert_eq!(found.unwrap().selection.identity, "match");
}

#[test]
fn imported_location_roundtrips_through_explicit_canonical_resolution() {
    for folder in ["", "folder", "folder/subagents", "folder/nested/deep"] {
        let root = tempfile::tempdir().unwrap();
        let source = root.path().join(folder).join("stamp_id.jsonl");
        let original = legacy("id", "imported");
        put(&source, &original, 10);
        drop(
            svc(root.path(), "caller")
                .open_explicit_legacy(&source)
                .unwrap(),
        );
        let owned = matches!(folder, "folder" | "folder/subagents");
        let destination = if owned { folder } else { "caller" };
        let canonical = root.path().join(destination).join(".runtime/id.session");
        assert!(canonical.is_file());
        if owned {
            assert!(!source.exists());
        } else {
            assert_eq!(fs::read(&source).unwrap(), original);
            let saved = fs::read(&canonical).unwrap();
            assert!(matches!(
                svc(root.path(), "caller").open_explicit_legacy(&source),
                Err(crate::owned::ServiceError::AlreadyImported { .. })
            ));
            assert_eq!(fs::read(&source).unwrap(), original);
            assert_eq!(fs::read(&canonical).unwrap(), saved);
        }
        let selection =
            resolve_path(root.path(), Path::new("caller"), &canonical).unwrap_or_else(|error| {
                panic!("imported folder {folder:?} cannot be selected: {error}")
            });
        assert_eq!(selection.folder, Path::new(destination));
        assert_eq!(selection.identity, "id");
        drop(
            svc(root.path(), destination)
                .open_existing(&selection.identity, None)
                .unwrap(),
        );
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_streamed_discovery_equals_frozen_rows_errors_and_selection(
        kinds in proptest::collection::vec((0u8..8,0u64..4),0..10), exact in any::<bool>(),query in "[ab]{0,2}", match_existing in any::<bool>()
    ) {
        let root=tempfile::tempdir().unwrap();let folder=Path::new("folder");
        let service=svc(root.path(),"folder");
        for (i,(kind,time)) in kinds.iter().enumerate() {
            let id=format!("{}{}",if i%2==0 {"a"}else{"b"},i);
            let source=root.path().join(format!("folder/old_{id}.jsonl"));
            put(&source,&legacy(&id,"legacy text"),*time);
            if *kind<6 {
                let stored_id=if *kind==4 {"another"} else {&id};
                let cp=service.initial_checkpoint(stored_id,&initial()).unwrap();
                use sawyer_runtime::repository::envelope::{Envelope,Body,Live,SCHEMA};
                let body=if *kind==2 {Body::Deleted(Default::default())}else{Body::Live(Box::new(Live {display:profile().metadata(&cp).unwrap(),checkpoint:cp.into()}))};
                let image=Envelope {schema:SCHEMA,profile:profile().format(),identity:stored_id.into(),revision:1,changed_secs:9,body};
                let mut bytes=image.encode(&profile()).unwrap();
                if *kind==1 {bytes[0]^=1;}
                if *kind==3 {let n=bytes.len();bytes[n-1]^=1;}
                put(&root.path().join(format!("folder/.runtime/{id}.session")),&bytes,*time);
            } else if *kind==7 {
                let mut bad=legacy(&id,"new copy");bad.extend_from_slice(b"bad\n");
                put(&root.path().join(format!("folder/recovered_{id}.jsonl")),&bad,*time+5);
            }
        }
        put(&root.path().join("folder/empty.jsonl"),b"",0);
        let before=platform_reference::list(root.path(),folder,&profile()).unwrap();
        let after=list(root.path(),folder,&profile()).unwrap();
        prop_assert_eq!(after.rows,before.rows);prop_assert_eq!(after.errors,before.errors);
        let old=platform_reference::scan(root.path(),folder,&profile()).unwrap();
        let query=if match_existing && !kinds.is_empty() {"a0".to_owned()} else {query};
        let selected=select(root.path(),folder,&profile(),&query,exact).unwrap();
        prop_assert_eq!(selected.selection,platform_reference::select(&old.candidates,&query,exact).cloned());
        prop_assert_eq!(&selected.errors,&old.errors);
        prop_assert_eq!(newest(root.path(),folder,&profile()).unwrap().selection,platform_reference::newest(&old).cloned());
    }
}

#[test]
fn canonical_projection_keeps_profile_validation_and_exact_error() {
    let root = tempfile::tempdir().unwrap();
    let cp = svc(root.path(), "folder")
        .initial_checkpoint("id", &initial())
        .unwrap();
    let display = profile().metadata(&cp).unwrap();
    for value in [serde_json::json!({}), display] {
        let expected = profile().validate_metadata(&value, "wrong-id").unwrap_err();
        let header = Header {
            schema: sawyer_runtime::repository::envelope::SCHEMA,
            profile: profile().format(),
            identity: "wrong-id".into(),
            revision: 1,
            display: Some(value),
        };
        assert_eq!(
            canonical_projection(&profile(), "wrong-id", Ok((header, ListTime::Footer(0))))
                .unwrap_err(),
            expected
        );
    }
}

#[cfg(unix)]
#[test]
fn a_legacy_file_alias_cannot_shadow_the_target_folders_authority() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let legacy_path = root.join("target/kept.jsonl");
    put(&legacy_path, &legacy("actual", "unchanged"), 10);
    let image = crate::location::image_path(&root.join("target"), "actual");
    put(&image, b"damaged authority", 20);
    let alias = root.join("source/alias.jsonl");
    fs::create_dir(alias.parent().unwrap()).unwrap();
    symlink(&legacy_path, &alias).unwrap();
    assert!(legacy_path_has_image(root, Path::new("source"), &alias).unwrap());
    assert_eq!(fs::read(image).unwrap(), b"damaged authority");
}

#[cfg(unix)]
#[test]
fn a_canonical_name_stays_authoritative_when_linked_to_jsonl_or_dangling() {
    use std::os::unix::fs::symlink;
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let legacy_path = root.join("source/copy.jsonl");
    put(&legacy_path, &legacy("unrelated", "body"), 10);
    let image = crate::location::image_path(&root.join("target"), "selected");
    fs::create_dir_all(image.parent().unwrap()).unwrap();
    symlink(&legacy_path, &image).unwrap();
    assert!(legacy_path_has_image(root, Path::new("source"), &image).unwrap());
    fs::remove_file(legacy_path).unwrap();
    assert!(legacy_path_has_image(root, Path::new("source"), &image).unwrap());
}

#[test]
fn legacy_only_ids_keep_their_filename_semantics_beside_an_image() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path();
    let directory = root.join("source");
    let image = crate::location::image_path(&directory, "other");
    put(&image, b"unrelated authority", 10);
    let id = "old+id";
    let path = directory.join("saved.jsonl");
    put(&path, &legacy(id, "unchanged"), 20);
    assert!(!legacy_path_has_image(root, Path::new("source"), &path).unwrap());
    assert!(!image_present(&directory, "../other").unwrap());
    // Even a malformed image name is an observable entry.
    put(&crate::location::image_path(&directory, id), b"damaged", 10);
    assert!(legacy_path_has_image(root, Path::new("source"), &path).unwrap());
}
