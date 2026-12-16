use super::*;
use crate::{runtime_adapter::encode, session::legacy::LegacyDocument};
use proptest::prelude::*;
use sawyer_runtime::store::{MemoryStore, Runtime};
use serde_json::json;

fn message() -> Message {
    let value =
        serde_json::from_value(json!({"role":"user","timestamp":1,"content":"text"})).unwrap();
    encode(Id("same".into()), &value).unwrap()
}
fn source(messages: usize, selected: bool) -> LegacyDocument<'static> {
    let mut text = String::from("{\"type\":\"session\",\"version\":3,\"id\":\"source\",\"timestamp\":\"then\",\"cwd\":\"work\"}\n");
    for i in 0..messages {
        let parent = i.checked_sub(1).map(|p| format!("m{p}"));
        text.push_str(&json!({"type":"message","id":format!("m{i}"),"parentId":parent,"timestamp":"then","message":{"role":"user","timestamp":1,"content":"source"}}).to_string());
        text.push('\n');
    }
    if messages == 0 && selected {
        text.push_str("{\"type\":\"model_change\",\"id\":\"settings\",\"parentId\":null,\"timestamp\":\"then\",\"provider\":\"test\",\"modelId\":\"model\"}\n");
    }
    if !selected && messages != 0 {
        text.push_str("{\"type\":\"leaf\",\"id\":\"reset\",\"parentId\":null,\"timestamp\":\"then\",\"targetId\":null}\n");
    }
    LegacyDocument::decode(text.as_bytes(), "source").unwrap()
}
fn imported(doc: &LegacyDocument) -> Checkpoint {
    let messages: Vec<_> = doc
        .context_messages()
        .into_iter()
        .map(|(id, m)| encode(Id(id), &m).unwrap())
        .collect();
    let mut cp = Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        messages,
        Limits::default(),
    );
    *cp.host.inline_mut(LEGACY).unwrap() = Value::String(doc.text().into());
    *cp.host.inline_mut(TREE).unwrap() = serde_json::to_value(TreeMetadata {
        legacy: Some(LegacySeed {
            seed_len: cp.messages.len(),
            leaf_ordinal: doc.leaf_ordinal(),
            preview_message: doc.preview_message(),
            count: crate::count::LegacyCount::from_document(doc).unwrap(),
        }),
        ..Default::default()
    })
    .unwrap();
    cp
}
fn preserve(before: &Checkpoint) -> Checkpoint {
    let runtime = Runtime::open(before.clone(), Box::new(MemoryStore)).unwrap();
    runtime
        .transaction(|cp| {
            let edit = prepare(cp, "operator")?;
            cp.edit(edit, Durability::Volatile)
        })
        .unwrap();
    runtime.snapshot().unwrap()
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_legacy_lines_once_and_runtime_occurrences_separate(seed in 1usize..9, suffix in 0usize..9, positions in prop::collection::vec(0usize..9,0..8)) {
        let doc = source(seed, true);
        let mut before = imported(&doc);
        for _ in 0..suffix { before.messages.push(message()); }
        let mut tree = active_tree(&before).unwrap();
        let mut positions: Vec<_> = positions.into_iter().map(|n| seed + n % (suffix+1)).collect();
        positions.sort();
        tree.records = positions.iter().map(|p| PlacedEntry { before_message:*p,parent:RecordParent::Chain,entry:SessionEntry::Custom { id:"same".into(),parent_id:None,timestamp:"then".into(),custom_type:"test".into(),data:None } }).collect();
        *before.host.inline_mut(TREE).unwrap() = serde_json::to_value(&tree).unwrap();
        validate_active(&before).unwrap();
        let legacy = project_legacy(&doc);
        prop_assert_eq!(legacy.len(),seed);
        for (ordinal,node) in legacy.iter().enumerate() {
            prop_assert_eq!(node.id.ordinal,ordinal);
            prop_assert_eq!(node.source_id,format!("m{ordinal}"));
        }
        let active = project_imported_tree(&before.messages,&tree,BranchIdentity::Active,&doc).unwrap();
        prop_assert_eq!(active.len(),suffix+positions.len());
        for (i,node) in active.iter().enumerate() {
            prop_assert_eq!(node.id.ordinal,seed+i);
            prop_assert_eq!(node.source_id,"same");
            let parent = if i == 0 { legacy.last().unwrap().id.clone() } else { active[i-1].id.clone() };
            prop_assert_eq!(&node.parent,&TreeParent::Chain(parent));
        }
        let after = preserve(&before);
        let later_messages: Records<_> = vec![message()].into();
        let mut later_tree = TreeMetadata::default();
        later_tree.parents.insert(0,Some("m0".into()));
        let later = project_imported_tree(&later_messages,&later_tree,BranchIdentity::Active,&doc).unwrap();
        prop_assert_eq!(&later[0].parent,&TreeParent::Source(Some("m0")));
        validate_commit(Some(&before),&after).unwrap();
        let summary = &index(&after).unwrap().branches[0];
        let branch = Branch::decode(&after.host.read_text(&summary.namespace).unwrap().unwrap()).unwrap();
        prop_assert_eq!(&branch.messages,&before.messages);
        prop_assert_eq!(&branch.tree,&tree);
        prop_assert_eq!(after.host.inline(LEGACY).unwrap().as_str(),Some(doc.text()));
        prop_assert_eq!(summary.leaf_ordinal,Some(seed+suffix+positions.len()-1));
        let kept = project_imported_tree(&branch.messages,&branch.tree,BranchIdentity::Archive(summary.namespace.clone()),&doc).unwrap();
        prop_assert_eq!(kept.len(),active.len());
        let all: BTreeSet<_> = legacy.iter().chain(active.iter()).chain(kept.iter()).map(|n| n.id.clone()).collect();
        prop_assert_eq!(all.len(),seed+2*active.len());
        if active.is_empty() {
            prop_assert_eq!(display_leaf(&branch.messages,&branch.tree,BranchIdentity::Archive(summary.namespace.clone())).unwrap(),Some(legacy.last().unwrap().id.clone()));
        }
    }

    #[test]
    fn prop_tree_annotations_cannot_enter_seed(seed in 1usize..16, at in 0usize..17) {
        let position = at % (seed+1);
        let base = TreeMetadata { legacy: Some(LegacySeed {seed_len:seed,leaf_ordinal:Some(0),preview_message:None,count:crate::count::LegacyCount {rule:1,value:0}}), ..Default::default() };
        let mut timestamp=base.clone(); timestamp.timestamps.insert(position,"then".into());
        let mut parent=base.clone(); parent.parents.insert(position,None);
        let mut record=base; record.records.push(PlacedEntry {before_message:position,parent:RecordParent::Chain,entry:SessionEntry::Custom{id:"record".into(),parent_id:None,timestamp:"then".into(),custom_type:"test".into(),data:None}});
        for tree in [timestamp,parent,record] { prop_assert_eq!(tree.validate(seed+1).is_ok(),position==seed); }
    }

    #[test]
    fn prop_source_namespace_is_permanent(extra in ".{1,32}") {
        let before=imported(&source(2,true));
        let mut removed=before.clone(); removed.host.as_object_mut().unwrap().remove(LEGACY);
        prop_assert!(validate_commit(Some(&before),&removed).is_err());
        let mut replaced=before.clone(); *replaced.host.inline_mut(LEGACY).unwrap()=Value::String(format!("{}{}",before.host.inline(LEGACY).unwrap().as_str().unwrap(),extra));
        prop_assert!(validate_commit(Some(&before),&replaced).is_err());
        let mut ordinary=before.clone(); ordinary.host.as_object_mut().unwrap().remove(LEGACY); ordinary.host.as_object_mut().unwrap().remove(TREE);
        prop_assert!(validate_commit(Some(&ordinary),&before).is_err());
    }
}

#[test]
fn settings_only_is_kept_but_null_origins_stay_empty() {
    for selected in [false, true] {
        for messages in [0, 2] {
            if selected && messages != 0 {
                continue;
            }
            let doc = source(messages, selected);
            let before = imported(&doc);
            let after = preserve(&before);
            validate_commit(Some(&before), &after).unwrap();
            assert_eq!(
                after.host.inline(LEGACY).unwrap().as_str(),
                Some(doc.text())
            );
            if selected {
                let index = index(&after).unwrap();
                assert_eq!(index.branches.len(), 1);
                assert_eq!(index.branches[0].leaf_ordinal, None);
                let branch = Branch::decode(
                    &after
                        .host
                        .read_text(&index.branches[0].namespace)
                        .unwrap()
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(branch.tree.legacy, active_tree(&before).unwrap().legacy);
                assert_eq!(
                    display_leaf(
                        &branch.messages,
                        &branch.tree,
                        BranchIdentity::Archive(index.branches[0].namespace.clone())
                    )
                    .unwrap(),
                    Some(PresentationId {
                        branch: BranchIdentity::Legacy,
                        ordinal: 0
                    })
                );
                assert!(active_tree(&after).unwrap().legacy.is_none());
            } else {
                assert_eq!(after, before, "empty clear must add no marker or archive");
            }
        }
    }
}

#[test]
fn seed_transition_refusals_and_legacy_decode_cost() {
    let before = imported(&source(2, true));
    let mut without = before.clone();
    without.host.as_object_mut().unwrap().remove(TREE);
    assert!(validate_commit(Some(&before), &without).is_err());
    assert!(validate_commit(Some(&without), &before).is_err());
    for seed in [
        LegacySeed {
            seed_len: 1,
            leaf_ordinal: Some(1),
            preview_message: None,
            count: crate::count::LegacyCount { rule: 1, value: 0 },
        },
        LegacySeed {
            seed_len: 2,
            leaf_ordinal: Some(0),
            preview_message: None,
            count: crate::count::LegacyCount { rule: 1, value: 0 },
        },
    ] {
        let mut changed = before.clone();
        let mut tree = active_tree(&changed).unwrap();
        tree.legacy = Some(seed);
        *changed.host.inline_mut(TREE).unwrap() = serde_json::to_value(tree).unwrap();
        assert!(validate_commit(Some(&before), &changed).is_err());
    }
    let mut after = before.clone();
    after.messages.push(message());
    let mut tree = active_tree(&after).unwrap();
    tree.timestamps.insert(2, "new".into());
    *after.host.inline_mut(TREE).unwrap() = serde_json::to_value(tree).unwrap();
    legacy::LEGACY_DECODES.with(|n| n.set(0));
    validate_commit(Some(&before), &after).unwrap();
    assert_eq!(legacy::LEGACY_DECODES.with(|n| n.get()), 0);
    let decoded: Checkpoint = serde_json::from_slice(&serde_json::to_vec(&after).unwrap()).unwrap();
    validate_commit(Some(&after), &decoded).unwrap();
    assert_eq!(legacy::LEGACY_DECODES.with(|n| n.get()), 1);
    validate_commit(None, &decoded).unwrap();
    assert_eq!(legacy::LEGACY_DECODES.with(|n| n.get()), 2);
    validate_active(&decoded).unwrap();
    assert_eq!(legacy::LEGACY_DECODES.with(|n| n.get()), 3);
}

#[test]
fn overrides_resolve_only_in_legacy_provenance() {
    let doc = source(1, true);
    let mut cp = imported(&doc);
    cp.messages.push(message());
    cp.messages.push(message());
    let mut tree = active_tree(&cp).unwrap();
    tree.parents.insert(2, Some("m0".into()));
    let nodes = project_imported_tree(&cp.messages, &tree, BranchIdentity::Active, &doc).unwrap();
    assert_eq!(
        nodes[1].parent,
        TreeParent::Chain(PresentationId {
            branch: BranchIdentity::Legacy,
            ordinal: 0
        })
    );
    tree.parents.insert(2, Some("same".into()));
    assert!(project_imported_tree(&cp.messages, &tree, BranchIdentity::Active, &doc).is_err());
}

#[test]
fn stored_source_and_seed_must_validate_together() {
    let before = imported(&source(2, true));
    for value in [
        Value::Null,
        json!(42),
        json!("missing header"),
        json!(format!(
            "{}{{",
            before.host.inline(LEGACY).unwrap().as_str().unwrap()
        )),
    ] {
        let mut bad = before.clone();
        *bad.host.inline_mut(LEGACY).unwrap() = value;
        assert!(validate_active(&bad).is_err());
        assert!(validate_commit(None, &bad).is_err());
    }
    let mut no_source = before.clone();
    no_source.host.as_object_mut().unwrap().remove(LEGACY);
    assert!(validate_active(&no_source).is_err());
    for seed in [
        LegacySeed {
            seed_len: 3,
            leaf_ordinal: Some(1),
            preview_message: None,
            count: crate::count::LegacyCount { rule: 1, value: 0 },
        },
        LegacySeed {
            seed_len: 2,
            leaf_ordinal: None,
            preview_message: None,
            count: crate::count::LegacyCount { rule: 1, value: 0 },
        },
        LegacySeed {
            seed_len: 2,
            leaf_ordinal: Some(0),
            preview_message: None,
            count: crate::count::LegacyCount { rule: 1, value: 0 },
        },
    ] {
        let mut bad = before.clone();
        *bad.host.inline_mut(TREE).unwrap() = serde_json::to_value(TreeMetadata {
            legacy: Some(seed),
            ..Default::default()
        })
        .unwrap();
        assert!(validate_active(&bad).is_err());
    }
    let mut after = preserve(&before);
    let key = index(&after).unwrap().branches[0].namespace.clone();
    let mut kept = Branch::decode(&after.host.read_text(&key).unwrap().unwrap()).unwrap();
    kept.messages.truncate(1);
    kept.input_turns.retain(|i| *i < 1);
    // Bypass encode's validation to exercise the commit guard against a fault.
    *after.host.inline_mut(&key).unwrap() = serde_json::to_string(&kept).unwrap().into();
    assert!(validate_commit(Some(&before), &after).is_err());
}

#[test]
fn open_and_first_commit_never_decode_kept_branches() {
    for with_source in [false, true] {
        for count in [0, 5, 20] {
            let mut cp = if with_source {
                imported(&source(1, true))
            } else {
                Checkpoint::new_closed(
                    Id("lane".into()),
                    "scope".into(),
                    vec![message()],
                    Limits::default(),
                )
            };
            for _ in 0..count {
                cp = preserve(&cp);
                cp.messages.push(message());
            }
            for first_commit in [false, true] {
                BRANCH_DECODES.with(|n| n.set(0));
                if first_commit {
                    validate_commit(None, &cp).unwrap();
                } else {
                    validate_active(&cp).unwrap();
                }
                assert_eq!(
                    BRANCH_DECODES.with(|n| n.get()),
                    0,
                    "source={with_source}, branches={count}, first_commit={first_commit}"
                );
            }
        }
    }
}

#[test]
fn complete_retained_source_needs_no_final_newline() {
    let doc = source(1, true);
    let text = doc.text().trim_end_matches('\n');
    let prefix = LegacyDocument::decode(text.as_bytes(), "source").unwrap();
    assert!(prefix.complete());
    let cp = imported(&prefix);
    validate_active(&cp).unwrap();
    validate_commit(None, &cp).unwrap();
    assert_eq!(cp.host.inline(LEGACY).unwrap().as_str(), Some(text));
}
