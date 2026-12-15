use super::*;
use crate::repository::test_profile::TestProfile;
use proptest::prelude::*;
use std::collections::BTreeMap;
#[path = "native_listing_reference.rs"]
mod frozen;
pub(super) use frozen::{ListRow, Listing};
pub(super) fn collect(path: &Path, profile: &dyn Profile) -> Result<Listing, Error> {
    let mut result = Listing::default();
    let _ = visit_list(path, profile, |row| {
        match row.display {
            Ok(Some(display)) => result.rows.push(ListRow {
                identity: row.identity,
                display,
                time: row.time,
            }),
            Ok(None) => (),
            Err(error) => {
                result.errors.insert(row.identity, error.to_string());
            }
        }
        ControlFlow::<()>::Continue(())
    })?;
    Ok(result)
}
type Facts = BTreeMap<String, Result<(Header, ListTime), String>>;
pub(super) fn facts(path: &Path, format: &Format) -> Result<Facts, Error> {
    let mut result = BTreeMap::new();
    let _ = visit_images(path, format, |row| {
        result.insert(row.identity, row.header.map_err(|e| e.to_string()));
        ControlFlow::<()>::Continue(())
    })?;
    Ok(result)
}
fn image(id: &str, kind: u8) -> Vec<u8> {
    use crate::{
        checkpoint::Checkpoint,
        protocol::{Id, Limits},
        repository::envelope::{Body, Envelope, Live, SCHEMA},
    };
    let cp = Checkpoint::new(
        Id("lane".into()),
        format!("test:{id}"),
        vec![],
        Limits::default(),
    );
    let body = if kind == 2 {
        Body::Deleted(Default::default())
    } else {
        Body::Live(Box::new(Live {
            display: TestProfile.metadata(&cp).unwrap(),
            checkpoint: cp.into(),
        }))
    };
    let mut bytes = Envelope {
        schema: SCHEMA,
        profile: TestProfile.format(),
        identity: id.into(),
        revision: 1,
        changed_secs: 123,
        body,
    }
    .encode(&TestProfile)
    .unwrap();
    if kind == 1 {
        bytes[0] ^= 1;
    }
    if kind == 3 {
        let n = bytes.len();
        bytes[n - 1] ^= 1;
    }
    bytes
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_visitor_equals_frozen_collection_and_deduplicates_names(kinds in proptest::collection::vec(0u8..4,0..10), reverse in any::<bool>()) {
        let root=tempfile::tempdir().unwrap();fs::create_dir(root.path().join(".runtime")).unwrap();
        let mut names=vec![];
        for (i,kind) in kinds.iter().enumerate() {
            let id=format!("id{i}");
            fs::write(root.path().join(".runtime").join(format!("{id}.session")),image(&id,*kind)).unwrap();
            names.extend([id.clone(),id]);
        }
        if reverse { names.reverse(); }
        let expected=frozen::image_list_facts(root.path(),&TestProfile.format()).unwrap();
        prop_assert_eq!(facts(root.path(),&TestProfile.format()).unwrap(),expected.clone());
        let mut observations=vec![];
        let _=visit_image_names(root.path(),&TestProfile.format(),names,|row| {
            observations.push((row.identity,row.header.map_err(|e| e.to_string())));ControlFlow::<()>::Continue(())
        });
        prop_assert_eq!(observations,expected.into_iter().collect::<Vec<_>>());
        let old=frozen::list(root.path(),&TestProfile).unwrap();
        let new=collect(root.path(),&TestProfile).unwrap();
        prop_assert_eq!(new.rows,old.rows);prop_assert_eq!(new.errors,old.errors);
    }
}
#[test]
fn break_stops_callbacks_and_continue_reads_the_next_header_after_callback() {
    let root = tempfile::tempdir().unwrap();
    fs::create_dir(root.path().join(".runtime")).unwrap();
    for id in ["a", "b"] {
        fs::write(
            root.path().join(format!(".runtime/{id}.session")),
            image(id, 0),
        )
        .unwrap();
    }
    let mut count = 0;
    let stopped = visit_images(root.path(), &TestProfile.format(), |row| {
        count += 1;
        assert_eq!(row.identity, "a");
        ControlFlow::Break(19)
    })
    .unwrap();
    assert_eq!(stopped, ControlFlow::Break(19));
    assert_eq!(count, 1);
    let mut observed = vec![];
    let _ = visit_images(root.path(), &TestProfile.format(), |row| {
        if row.identity == "a" {
            fs::write(root.path().join(".runtime/b.session"), b"bad").unwrap();
        }
        observed.push((row.identity, row.header.is_ok()));
        ControlFlow::<()>::Continue(())
    })
    .unwrap();
    assert_eq!(observed, vec![("a".into(), true), ("b".into(), false)]);
}

#[test]
fn fixed_name_legacy_is_hidden_by_live_deleted_and_corrupt_canonical_names() {
    for kind in [0, 1, 2] {
        let root = tempfile::tempdir().unwrap();
        fs::create_dir(root.path().join(".runtime")).unwrap();
        let source = root.path().join("id.jsonl");
        // This would produce a legacy error if the canonical name did not
        // suppress the read, including the tombstone's no-row case.
        fs::write(&source, b"not a legacy checkpoint").unwrap();
        fs::write(root.path().join(".runtime/id.session"), image("id", kind)).unwrap();
        let actual = collect(root.path(), &TestProfile).unwrap();
        let expected = frozen::list(root.path(), &TestProfile).unwrap();
        assert_eq!(actual.rows, expected.rows);
        assert_eq!(actual.errors, expected.errors);
        assert_eq!(actual.rows.len(), usize::from(kind == 0));
        assert_eq!(actual.errors.len(), usize::from(kind == 1));
        assert_eq!(fs::read(source).unwrap(), b"not a legacy checkpoint");
    }
}
