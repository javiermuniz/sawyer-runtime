use super::*;
use crate::{
    owned::{Initial, SessionService},
    runtime_import,
    session::{build_session_context, legacy::LegacyDocument},
};
use proptest::prelude::*;
use sawyer_runtime::{
    protocol::{Error, Id, Limits},
    repository::native,
};
use serde_json::json;
use std::{fs, path::Path, sync::Arc};
fn profile() -> SawyerProfile {
    SawyerProfile::new("scope".into(), Limits::default())
}
fn initial() -> Initial {
    Initial {
        created_at: "created".into(),
        cwd: "cwd".into(),
        name: Some("initial".into()),
        parent_id: None,
        parent_session_path: None,
        settings: Settings {
            model: Some(ModelRef {
                provider: "provider".into(),
                model_id: "initial".into(),
            }),
            thinking_level: Some("low".into()),
            active_tool_names: Some(vec!["read".into()]),
        },
    }
}
fn initial_cp() -> Checkpoint {
    SessionService::new(
        "unused".into(),
        "".into(),
        "scope".into(),
        Limits::default(),
    )
    .initial_checkpoint("id", &initial())
    .unwrap()
}
fn update(index: usize, kind: u8, text: &str) -> MetadataUpdate {
    let id = format!("e{index}");
    let timestamp = format!("time-{index}");
    match kind {
        0 => MetadataUpdate::SessionInfo {
            id,
            timestamp,
            name: Some(text.into()),
        },
        1 => MetadataUpdate::ModelChange {
            id,
            timestamp,
            provider: "provider".into(),
            model_id: text.into(),
        },
        2 => MetadataUpdate::ThinkingLevelChange {
            id,
            timestamp,
            thinking_level: text.into(),
        },
        _ => MetadataUpdate::ActiveToolsChange {
            id,
            timestamp,
            active_tool_names: vec![text.into()],
        },
    }
}
fn legacy_entry(index: usize, kind: u8, text: &str) -> SessionEntry {
    let id = format!("e{index}");
    let timestamp = format!("time-{index}");
    match kind {
        0 => SessionEntry::SessionInfo {
            id,
            parent_id: None,
            timestamp,
            name: Some(text.into()),
        },
        1 => SessionEntry::ModelChange {
            id,
            parent_id: None,
            timestamp,
            provider: "provider".into(),
            model_id: text.into(),
        },
        2 => SessionEntry::ThinkingLevelChange {
            id,
            parent_id: None,
            timestamp,
            thinking_level: text.into(),
        },
        _ => SessionEntry::ActiveToolsChange {
            id,
            parent_id: None,
            timestamp,
            active_tool_names: vec![text.into()],
        },
    }
}
fn imported() -> (Checkpoint, Vec<SessionEntry>) {
    let entries = vec![
        legacy_entry(100, 0, "imported"),
        legacy_entry(101, 1, "imported-model"),
    ];
    let mut bytes = format!(
        "{}\n",
        json!({"type":"session","version":3,"id":"id","cwd":"old","timestamp":"old"})
    );
    for e in &entries {
        bytes.push_str(&serde_json::to_string(e).unwrap());
        bytes.push('\n');
    }
    let doc = LegacyDocument::decode(bytes.as_bytes(), "id").unwrap();
    (
        runtime_import::convert(&doc, "scope", Limits::default()).unwrap(),
        entries,
    )
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_effective_metadata_is_the_record_fold(import in any::<bool>(), commands in proptest::collection::vec((0u8..4,"(?s).{0,30}"),0..20)) {
        let (mut cp,original)=if import {imported()} else {(initial_cp(),vec![])};
        let start_header = Header::deserialize(cp.host.inline(HEADER).unwrap()).unwrap();
        let start_settings = Settings::deserialize(cp.host.inline(archive::SETTINGS).unwrap()).unwrap();
        let mut expected_name=start_header.name.clone();let mut expected=start_settings.clone();
        for (index,(kind,text)) in commands.iter().enumerate() {
            match kind {0=>{if !text.trim().is_empty(){expected_name=Some(text.trim().into());}},1=>expected.model=Some(ModelRef {provider:"provider".into(),model_id:text.clone()}),2=>expected.thinking_level=Some(text.clone()),_=>expected.active_tool_names=Some(vec![text.clone()])};
            apply(&mut cp,update(index,*kind,text),&profile()).unwrap();
            prop_assert_eq!(cp.host.inline(HEADER).unwrap()["name"].clone(),json!(expected_name));
            prop_assert_eq!(cp.host.inline(HEADER).unwrap()["updated_at"].clone(),json!(format!("time-{index}")));
            prop_assert_eq!(cp.host.inline(archive::SETTINGS).unwrap().clone(),serde_json::to_value(&expected).unwrap());
            let tree=archive::active_tree(&cp).unwrap();
            let nodes=archive::project_tree(&cp.messages,&tree,archive::BranchIdentity::Active).unwrap();
            prop_assert_eq!(nodes.len(),index+1);
            let mut records=original.clone();
            for (ordinal,node) in nodes.iter().enumerate() {
                prop_assert_eq!(node.source_id,format!("e{ordinal}"));
                let archive::TreeEntry::Record(record)=&node.entry else {unreachable!()};records.push((*record).clone());
                if let SessionEntry::SessionInfo {name:Some(name),..}=record {prop_assert_eq!(name,name.trim());}
            }
            let replay=build_session_context(&records);
            prop_assert_eq!(replay.model.or(start_settings.model.clone()),expected.model.clone());
            prop_assert_eq!(replay.thinking_level.or(start_settings.thinking_level.clone()),expected.thinking_level.clone());
            prop_assert_eq!(replay.active_tool_names.or(start_settings.active_tool_names.clone()),expected.active_tool_names.clone());
            let replay_name=records.iter().rev().find_map(|r|match r {SessionEntry::SessionInfo {name:Some(n),..} if !n.trim().is_empty()=>Some(n.trim().to_owned()),_=>None}).or(start_header.name.clone());
            prop_assert_eq!(replay_name,expected_name.clone());
        }
    }
}

#[test]
fn duplicate_active_record_message_and_legacy_ids_refuse_without_mutation() {
    for kind in ["record", "message", "legacy", "empty"] {
        let mut cp = if kind == "legacy" {
            imported().0
        } else {
            initial_cp()
        };
        let id = match kind {
            "record" => {
                apply(&mut cp, update(0, 0, "old"), &profile()).unwrap();
                "e0"
            }
            "message" => {
                cp.messages.push(
                    sawyer_runtime_host::codec::encode(
                        Id("message".into()),
                        &sawyer_runtime_messages::Message::User(
                            sawyer_runtime_messages::UserMessage {
                                content: sawyer_runtime_messages::UserContent::Text("hi".into()),
                                timestamp: 0,
                            },
                        ),
                    )
                    .unwrap(),
                );
                "message"
            }
            "legacy" => "e100",
            _ => "",
        };
        let before = cp.clone();
        let new = MetadataUpdate::SessionInfo {
            id: id.into(),
            timestamp: "time-1".into(),
            name: Some("new".into()),
        };
        assert!(matches!(
            apply(&mut cp, new, &profile()),
            Err(MetadataError::DuplicateId(_))
        ));
        assert_eq!(cp, before);
    }
}

#[test]
fn name_and_model_replace_while_thinking_tools_and_empty_name_append() {
    let root = tempfile::tempdir().unwrap();
    let p = Arc::new(profile());
    let repo = native::open_for_create(root.path(), Path::new(""), "id", p.clone()).unwrap();
    repo.create(initial_cp()).unwrap();
    let rt = repo.runtime().unwrap();
    let path = root.path().join(".runtime/id.session");
    for (index, (kind, text, append)) in [
        (0, " renamed ", false),
        (1, "next-model", false),
        (2, "high", true),
        (3, "write", true),
        (0, "   ", true),
    ]
    .into_iter()
    .enumerate()
    {
        let before = fs::read(&path).unwrap();
        rt.transaction(|cp| {
            apply(cp, update(index, kind, text), &p).map_err(|e| Error::Operation(e.to_string()))
        })
        .unwrap();
        let after = fs::read(&path).unwrap();
        assert_eq!(after.starts_with(&before), append, "kind {kind}");
    }
    let cp = rt.snapshot().unwrap();
    assert_eq!(cp.host.inline(HEADER).unwrap()["name"], json!("renamed"));
    drop(rt);
    drop(repo);
    let repo = native::open(root.path(), Path::new(""), "id", p).unwrap();
    assert_eq!(&*repo.read_checkpoint().unwrap().unwrap(), &cp);
}
