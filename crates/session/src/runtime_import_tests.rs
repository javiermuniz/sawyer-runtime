use super::*;
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::Phase,
    protocol::{Content, Role, Terminal},
};
use serde_json::json;

const HEADER_LINE: &str = r#"{ "type":"session", "version":3, "id":"source", "timestamp":"created", "cwd":"cwd", "parentSession":"old/parent.jsonl", "opaque":9007199254740993123456789 }"#;
fn document(entries: &[Value]) -> LegacyDocument<'static> {
    let mut text = format!("{HEADER_LINE}\n");
    for entry in entries {
        text.push_str(&entry.to_string());
        text.push('\n');
    }
    LegacyDocument::decode(text.as_bytes(), "source").unwrap()
}
fn node(id: &str, parent: Option<&str>, fields: Value) -> Value {
    let mut value = json!({"id":id,"parentId":parent,"timestamp":"entry-time"});
    value
        .as_object_mut()
        .unwrap()
        .extend(fields.as_object().unwrap().clone());
    value
}
fn user(text: &str, timestamp: usize) -> Value {
    json!({"role":"user","timestamp":timestamp,"content":text})
}
fn converted(doc: &LegacyDocument) -> Checkpoint {
    convert(doc, "host-scope", Limits::default()).unwrap()
}
fn valid(doc: &LegacyDocument, cp: &Checkpoint) -> Result<(), String> {
    validate_import(doc, cp, "host-scope", &Limits::default())
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_generated_tree_replay_matches_independent_ordinal_oracle(commands in prop::collection::vec((any::<u8>(),0u8..5,"[a-z]{0,20}"),0..28), selected in any::<u8>()) {
        let mut entries=Vec::new(); let mut parents=Vec::new();
        for (i,(pick,kind,text)) in commands.iter().enumerate() {
            let parent=(usize::from(*pick)%(i+1)).checked_sub(1);
            let parent_id=parent.map(|p|format!("e{p}"));
            let fields=match kind {
                0=>json!({"type":"message","message":user(text,i)}),
                1=>json!({"type":"model_change","provider":"test","modelId":text}),
                2=>json!({"type":"thinking_level_change","thinkingLevel":text}),
                3=>json!({"type":"active_tools_change","activeToolNames":[text]}),
                _=>json!({"type":"session_info","name":text}),
            };
            entries.push(node(&format!("e{i}"),parent_id.as_deref(),fields)); parents.push(parent);
        }
        let leaf=(usize::from(selected)%(commands.len()+1)).checked_sub(1);
        let target=leaf.map(|i|format!("e{i}"));
        entries.push(node("leaf",None,json!({"type":"leaf","targetId":target})));
        // Oracle traverses generator indices, never the parsed document.
        let mut path=Vec::new(); let mut cursor=leaf;
        while let Some(i)=cursor { path.push(i); cursor=parents[i]; } path.reverse();
        let mut expected=Vec::new(); let mut model=None; let mut thinking=None; let mut tools=None;
        for i in path {
            match commands[i].1 {
                0=>expected.push(i),
                1=>model=Some(json!({"provider":"test","modelId":commands[i].2})),
                2=>thinking=Some(commands[i].2.clone()),
                3=>tools=Some(vec![commands[i].2.clone()]), _=>{}
            }
        }
        let name=commands.iter().rev().find_map(|(_,kind,text)|(*kind==4 && !text.is_empty()).then(||text.clone()));
        let doc=document(&entries); let cp=converted(&doc); valid(&doc,&cp).unwrap();
        prop_assert_eq!(cp.host.inline(archive::LEGACY).unwrap().as_str(),Some(doc.text()));
        prop_assert_eq!(cp.host.inline(HEADER).unwrap()["name"].clone(),json!(name));
        prop_assert_eq!(cp.host.inline(HEADER).unwrap()["parent_session_path"].clone(),json!("old/parent.jsonl"));
        prop_assert_eq!(cp.host.inline(archive::SETTINGS).unwrap().clone(),json!({"model":model,"thinking_level":thinking,"active_tool_names":tools}));
        prop_assert_eq!(cp.messages.len(),expected.len());
        for (message,i) in cp.messages.iter().zip(expected) {
            prop_assert_eq!(&message.id.0,&format!("e{i}"));
            prop_assert_eq!(message.role,Role::User);
            prop_assert_eq!(&message.content,&vec![Content::Text(commands[i].2.clone())]);
            prop_assert_eq!(serde_json::to_value(crate::runtime_adapter::decode(message).unwrap()).unwrap(),user(&commands[i].2,i));
        }
        prop_assert!(cp.input_turns().is_empty());
        prop_assert_eq!(cp.host.inline(archive::TREE).unwrap()["legacy"]["leaf_ordinal"].clone(),json!(leaf));
    }

    #[test]
    fn prop_current_header_commit_retains_identity_and_origin(name in ".{0,60}",cwd in ".{0,60}") {
        let doc=document(&[]); let cp=converted(&doc);
        let mut next=cp.clone(); next.host.inline_mut(HEADER).unwrap()["name"]=json!(name); next.host.inline_mut(HEADER).unwrap()["updated_at"]=json!("later");
        prop_assert!(validate_header_commit(Some(&cp),&next).is_ok());
        for field in ["id","created_at","cwd","parent_id","parent_session_path"] {
            let mut bad=cp.clone();bad.host.inline_mut(HEADER).unwrap()[field]=json!(if field=="cwd" { format!("changed-{cwd}") } else { "changed".into() });
            prop_assert!(validate_header_commit(Some(&cp),&bad).is_err());
        }
    }
}

#[test]
fn mixed_replay_versions_keep_source_identity_and_content() {
    let doc = document(&[
        node("a", None, json!({"type":"message","message":user("old",1)})),
        node(
            "b",
            Some("a"),
            json!({"type":"message","message":user("new",2)}),
        ),
    ]);
    let mut cp = converted(&doc);
    let old = serde_json::from_value(user("old", 1)).unwrap();
    cp.messages[0] = crate::runtime_adapter::encode(Id("a".into()), &old).unwrap();
    let mut restored: Checkpoint =
        serde_json::from_slice(&serde_json::to_vec(&cp).unwrap()).unwrap();
    valid(&doc, &restored).unwrap();
    assert_eq!(
        crate::runtime_codec::user_text(&restored.messages[0]),
        Some("old")
    );
    assert_eq!(
        crate::runtime_codec::user_text(&restored.messages[1]),
        Some("new")
    );
    restored.messages[0].id = Id("wrong".into());
    assert!(valid(&doc, &restored).is_err());
}

#[test]
fn candidate_mutations_refuse_each_import_dimension() {
    let doc = document(&[node(
        "m",
        None,
        json!({"type":"message","message":user("original",1)}),
    )]);
    let cp = converted(&doc);
    valid(&doc, &cp).unwrap();
    let original = serde_json::to_value(&cp).unwrap();
    let mutations = [
        ("/lane", json!("other")),
        ("/scope", json!("other")),
        ("/run", json!(1)),
        ("/owner_generation", json!(1)),
        ("/owner_active", json!(true)),
        ("/next_operation", json!(1)),
        ("/next_control", json!(1)),
        ("/next_event", json!(1)),
        ("/policy_revision", json!("other")),
        ("/epoch", json!(1)),
        ("/rounds", json!(1)),
        ("/dispatched", json!(1)),
        ("/retry_context", json!(true)),
        ("/paused", json!(true)),
        ("/cancel_requested", json!(true)),
        ("/budget_blocked", json!(true)),
        ("/limits/rounds", json!(1)),
        ("/messages/0/id", json!("other")),
        ("/messages/0/role", json!("Assistant")),
        ("/messages/0/content", json!([])),
        ("/messages/0/metadata/runtime.replay.v3", json!(987654321)),
        ("/host/sawyer.header.v1/id", json!("other")),
        ("/host/sawyer.header.v1/name", json!("other")),
        ("/host/sawyer.header.v1/cwd", json!("other")),
        ("/host/sawyer.header.v1/created_at", json!("other")),
        ("/host/sawyer.header.v1/updated_at", json!("other")),
        ("/host/sawyer.header.v1/parent_id", json!("other")),
        ("/host/sawyer.header.v1/parent_session_path", json!("other")),
        ("/host/sawyer.settings.v1/thinking_level", json!("high")),
        ("/host/sawyer.tree.v1/legacy/seed_len", json!(0)),
        ("/host/sawyer.tree.v1/legacy/leaf_ordinal", Value::Null),
        ("/host/sawyer.legacy.v1", json!("different bytes")),
        ("/input_turns", json!([0])),
    ];
    for (path, value) in mutations {
        let mut changed = original.clone();
        *changed.pointer_mut(path).unwrap() = value;
        let candidate: Checkpoint = serde_json::from_value(changed).unwrap();
        assert!(valid(&doc, &candidate).is_err(), "{path}");
    }
    for key in ["unexpected", archive::INDEX, "sawyer.archive.v1:source:0"] {
        let mut extra = cp.clone();
        *extra.host.inline_mut(key).unwrap() = json!({});
        assert!(valid(&doc, &extra).is_err(), "{key}");
    }
}

#[test]
fn synthetic_ids_and_compaction_cut_are_source_ids() {
    let entries = vec![
        node(
            "old",
            None,
            json!({"type":"message","message":user("discard",1)}),
        ),
        node(
            "kept",
            Some("old"),
            json!({"type":"message","message":user("kept",2)}),
        ),
        node(
            "compact",
            Some("kept"),
            json!({"type":"compaction","summary":"summary","firstKeptEntryId":"kept","tokensBefore":99}),
        ),
        node(
            "custom",
            Some("compact"),
            json!({"type":"custom_message","customType":"test","content":"custom","display":true}),
        ),
        node(
            "branch",
            Some("custom"),
            json!({"type":"branch_summary","fromId":"old","summary":"branch"}),
        ),
    ];
    let doc = document(&entries);
    let cp = converted(&doc);
    valid(&doc, &cp).unwrap();
    assert_eq!(
        cp.messages
            .iter()
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>(),
        vec!["compact", "kept", "custom", "branch"]
    );
    let expected=["The conversation history before this point was compacted into the following summary:\n\n<summary>\nsummary\n</summary>","kept","custom","The following is a summary of a branch that this conversation came back from:\n\n<summary>\nbranch</summary>"];
    for (message, text) in cp.messages.iter().zip(expected) {
        assert_eq!(message.content, vec![Content::Text(text.into())]);
    }
    // A cut whose target follows the compaction does not reverse a slice.
    let mut reversed = entries;
    reversed[2]["firstKeptEntryId"] = json!("branch");
    let doc = document(&reversed);
    let cp = converted(&doc);
    valid(&doc, &cp).unwrap();
    assert_eq!(
        cp.messages
            .iter()
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>(),
        vec!["compact", "custom", "branch"]
    );
}

#[test]
fn orphan_and_partial_assistants_remain_history_without_execution() {
    for stop_reason in [
        sawyer_runtime_messages::StopReason::ToolUse,
        sawyer_runtime_messages::StopReason::Aborted,
        sawyer_runtime_messages::StopReason::Error,
    ] {
        let assistant = sawyer_runtime_messages::AssistantMessage {
            stop_reason,
            content: vec![sawyer_runtime_messages::AssistantContent::ToolCall(
                sawyer_runtime_messages::ToolCall {
                    id: "orphan".into(),
                    name: "tool".into(),
                    arguments: json!({"exact":[1,"opaque"]}),
                    thought_signature: Some("signed".into()),
                },
            )],
            model: "model".into(),
            provider: "test".into(),
            responses_replay: Some(Box::new(sawyer_runtime_messages::types::ResponsesReplay {
                version: 1,
                endpoint: "responses".into(),
                items: vec![
                    json!({"type":"reasoning","encrypted_content":"opaque","future":{"z":[null,4.25],"a":true}}),
                ],
            })),
            ..Default::default()
        };
        let original = sawyer_runtime_messages::Message::Assistant(assistant);
        let doc = document(&[node(
            "assistant",
            None,
            json!({"type":"message","message":original}),
        )]);
        let cp = converted(&doc);
        valid(&doc, &cp).unwrap();
        assert_eq!(
            serde_json::to_value(crate::runtime_adapter::decode(&cp.messages[0]).unwrap()).unwrap(),
            serde_json::to_value(&original).unwrap()
        );
        assert!(cp.tools.is_empty());
        assert_eq!(cp.phase, Phase::Terminal(Terminal::Completed));
    }
}

#[test]
fn prefix_import_retains_exact_source_and_has_no_extra_host_state() {
    let whole = format!(
        "{HEADER_LINE}\r\n{}\r\n",
        node(
            "m",
            None,
            json!({"type":"message","message":user("source",1)})
        )
    );
    let torn = format!("{whole}{{\"type\":\"message\",\"id\":\"unfinished\"");
    let doc = LegacyDocument::decode(torn.as_bytes(), "source").unwrap();
    assert!(!doc.complete());
    let cp = converted(&doc);
    valid(&doc, &cp).unwrap();
    assert_eq!(
        cp.host.inline(archive::LEGACY).unwrap().as_str(),
        Some(whole.as_str())
    );
    assert_eq!(cp.host.as_object().unwrap().records().len(), 4);
    assert_eq!(cp.host.inline(HEADER).unwrap()["id"], json!("source"));
    assert_eq!(
        cp.host.inline(HEADER).unwrap()["updated_at"],
        json!("entry-time")
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_each_accepted_source_entry_emits_at_most_once(commands in prop::collection::vec((any::<u8>(),0u8..4,any::<u8>()),0..30),selected in any::<u8>()) {
        let mut entries=Vec::new();
        for (i,(pick,kind,cut)) in commands.iter().enumerate() {
            let parent=(usize::from(*pick)%(i+1)).checked_sub(1).map(|p|format!("e{p}"));
            let fields=match kind {
                0=>json!({"type":"message","message":user("plain",i)}),
                1=>json!({"type":"custom_message","customType":"test","content":"custom","display":true}),
                2=>json!({"type":"branch_summary","fromId":parent.clone().unwrap_or_else(|| "origin".into()),"summary":"branch"}),
                _=>json!({"type":"compaction","summary":"summary","firstKeptEntryId":format!("e{}",usize::from(*cut)%(commands.len()+1)),"tokensBefore":1}),
            };
            entries.push(node(&format!("e{i}"),parent.as_deref(),fields));
        }
        let target=(usize::from(selected)%(commands.len()+1)).checked_sub(1).map(|i|format!("e{i}"));
        entries.push(node("leaf",None,json!({"type":"leaf","targetId":target})));
        let doc=document(&entries);
        let replay=doc.context_messages();
        let ids:BTreeSet<_>=replay.iter().map(|(id,_)|id.as_str()).collect();
        prop_assert_eq!(ids.len(),replay.len());
        let source_ids:BTreeSet<_>=(0..commands.len()).map(|i|format!("e{i}")).collect();
        prop_assert!(ids.iter().all(|id|source_ids.contains(*id)));
        // Valid accepted trees must never hit the converter's duplicate guard.
        let cp=convert(&doc,"host-scope",Limits::default()).unwrap();
        valid(&doc,&cp).unwrap();
    }
}

#[test]
fn root_branch_summary_has_a_string_origin_and_can_replay() {
    let doc = document(&[node(
        "root",
        None,
        json!({"type":"branch_summary","fromId":"origin","summary":"branch"}),
    )]);
    let cp = converted(&doc);
    valid(&doc, &cp).unwrap();
    assert_eq!(cp.messages.len(), 1);
    assert_eq!(cp.messages[0].id.0, "root");
}

#[test]
fn creation_cwd_is_not_rewritten_by_a_metadata_commit() {
    let cp = converted(&document(&[]));
    let mut after = cp.clone();
    after.host.inline_mut(HEADER).unwrap()["cwd"] = json!("changed-");
    assert!(validate_header_commit(Some(&cp), &after).is_err());
}

#[test]
fn validated_legacy_entries_all_supply_an_id_to_the_summary_lookup() {
    let mut entries = vec![node(
        "m",
        None,
        json!({"type":"message","message":user("old",0)}),
    )];
    let forms = [
        json!({"type":"thinking_level_change","thinkingLevel":"low"}),
        json!({"type":"model_change","provider":"p","modelId":"m"}),
        json!({"type":"active_tools_change","activeToolNames":[]}),
        json!({"type":"branch_summary","fromId":"m","summary":"branch"}),
        json!({"type":"custom","customType":"fixture"}),
        json!({"type":"custom_message","customType":"fixture","content":"text","display":true}),
        json!({"type":"label","targetId":"m","label":"named"}),
        json!({"type":"session_info","name":"session"}),
        json!({"type":"leaf","targetId":"m"}),
    ];
    for (i, fields) in forms.into_iter().enumerate() {
        entries.push(node(&format!("other{i}"), Some("m"), fields));
    }
    entries.push(node("c",Some("m"),json!({"type":"compaction","summary":"the summary","firstKeptEntryId":"m","tokensBefore":2})));
    let cp = converted(&document(&entries));
    assert_eq!(imported_summary_leaf(&cp).unwrap(), Some(true));
    for row in entries {
        let mut missing = row.clone();
        missing.as_object_mut().unwrap().remove("id");
        assert!(
            serde_json::from_value::<SessionEntry>(missing).is_err(),
            "{row}"
        );
    }
}
