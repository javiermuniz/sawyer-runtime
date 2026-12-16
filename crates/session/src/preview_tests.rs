use super::*;
use crate::{
    runtime_archive as archive, runtime_import, runtime_profile::ListHeader,
    session::legacy::LegacyDocument,
};
use proptest::prelude::*;
use sawyer_runtime::protocol::{Durability, Limits};
use serde_json::{json, Value};

fn imported(entries: &[Value]) -> Checkpoint {
    let mut source = String::from("{\"type\":\"session\",\"version\":3,\"id\":\"source\",\"cwd\":\"cwd\",\"timestamp\":\"created\"}\n");
    for entry in entries {
        source.push_str(&entry.to_string());
        source.push('\n');
    }
    let doc = LegacyDocument::decode(source.as_bytes(), "source").unwrap();
    runtime_import::convert(&doc, "scope", Limits::default()).unwrap()
}
fn user(id: &str, parent: Option<&str>, content: Value) -> Value {
    json!({"type":"message","id":id,"parentId":parent,"timestamp":"then","message":{"role":"user","timestamp":1,"content":content}})
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn prop_preview_obeys_unicode_first_line_bound(chars in prop::collection::vec(any::<char>(),0..300)) {
        let text:String=chars.into_iter().collect();
        let trimmed = text.trim();
        let first = trimmed.split('\n').next().unwrap_or("").trim();
        let expected: String=first.chars().take(60).collect();
        let projected = Preview::from_text(&text);
        let label = if first.is_empty() { "(no messages)".into() }
            else if first.chars().count()>60 { format!("{expected}…") } else { expected };
        prop_assert_eq!(projected.label(), label);
        prop_assert!(projected.valid());
        prop_assert!(serde_json::to_vec(&projected).unwrap().len()<500);
    }
}

#[test]
fn synthetic_seed_summaries_are_skipped_by_source_kind() {
    let mut cp = imported(&[
        user("old", None, json!("old user")),
        user("kept", Some("old"), json!("genuine retained user")),
        json!({"type":"compaction","id":"compact","parentId":"kept","timestamp":"then","summary":"synthetic summary","firstKeptEntryId":"kept","tokensBefore":10}),
    ]);
    assert_eq!(
        cp.host.inline(archive::TREE).unwrap()["legacy"]["preview_message"],
        json!(1)
    );
    assert_eq!(
        ListHeader::project(&cp).unwrap().preview.label(),
        "genuine retained user"
    );
    archive::validate_active(&cp).unwrap();
    for value in [json!(0), json!(2), Value::Null] {
        cp.host.inline_mut(archive::TREE).unwrap()["legacy"]["preview_message"] = value;
        assert!(archive::validate_active(&cp).is_err());
    }
}

#[test]
fn summary_only_seed_has_no_preview_and_literal_user_summary_is_kept() {
    let summary = json!({"type":"branch_summary","id":"summary","parentId":null,"timestamp":"then","fromId":"origin","summary":"synthetic"});
    let mut cp = imported(&[summary]);
    assert_eq!(Preview::project(&cp).unwrap(), Preview::Empty);
    let message = sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
        content: sawyer_runtime_messages::UserContent::Text(
            crate::replay::COMPACTION_SUMMARY_PREFIX.into(),
        ),
        timestamp: 0,
    });
    cp.messages.push(
        crate::runtime_adapter::encode(sawyer_runtime::protocol::Id("new".into()), &message)
            .unwrap(),
    );
    assert_ne!(Preview::project(&cp).unwrap(), Preview::Empty);
}

#[test]
fn image_only_empty_and_header_only_are_explicit_empty() {
    for cp in [
        imported(&[]),
        imported(&[user(
            "image",
            None,
            json!([{"type":"image","data":"a","mimeType":"image/png"}]),
        )]),
        imported(&[user("blank", None, json!(" \n\t"))]),
    ] {
        assert_eq!(Preview::project(&cp).unwrap(), Preview::Empty);
    }
}

#[test]
fn preserve_clear_starts_empty_and_kept_branch_view_does_not_change_preview() {
    let mut cp = imported(&[user("m", None, json!("before clear"))]);
    let request = archive::prepare(&cp, "operator").unwrap();
    cp.edit(request, Durability::Volatile).unwrap();
    assert_eq!(Preview::project(&cp).unwrap(), Preview::Empty);
    let index = archive::index(&cp).unwrap();
    let branch = archive::read_branch(&cp, &index.branches[0].namespace).unwrap();
    assert_eq!(branch.tree.legacy.unwrap().preview_message, Some(0));
    assert_eq!(Preview::project(&cp).unwrap(), Preview::Empty);
}

#[test]
fn truncated_preview_can_end_in_whitespace() {
    // Reduced from prop_preview_obeys_unicode_first_line_bound's saved case:
    // the boundary lands on whitespace even though the full line is trimmed.
    let text = format!("{}\ta", "a".repeat(59));
    let preview = Preview::from_text(&text);
    assert_eq!(preview.label(), format!("{}\t…", "a".repeat(59)));
    assert!(preview.valid());
}

#[test]
fn whitespace_after_the_limit_decides_cut_without_changing_the_prefix() {
    for suffix in [
        " ".repeat(10000),
        format!("{}z", " ".repeat(10000)),
        format!("{}\nnext", " ".repeat(10000)),
    ] {
        let source = format!("{}{}", "a".repeat(59), suffix);
        let line = source.trim().lines().next().unwrap().trim();
        let expected = if line.chars().count() > 60 {
            format!("{}…", line.chars().take(60).collect::<String>())
        } else {
            line.into()
        };
        assert_eq!(Preview::from_text(&source).label(), expected);
    }
}

#[test]
fn compaction_changes_context_but_keeps_stored_preview() {
    use sawyer_runtime::{
        checkpoint::Effect,
        context::ContextAnswer,
        protocol::{Id, Role},
    };
    let original = imported(&[
        user("first", None, json!("first genuine user")),
        json!({"type":"message","id":"answer","parentId":"first","timestamp":"then","message":sawyer_runtime_messages::Message::Assistant(sawyer_runtime_messages::AssistantMessage::default())}),
        user("next", Some("answer"), json!("next user")),
    ]);
    let mut cp = Checkpoint::new(
        Id("source".into()),
        "scope".into(),
        original.messages.to_vec(),
        Limits::default(),
    );
    cp.host = original.host;
    cp.configure_context(vec![], 0).unwrap();
    let before = Preview::project(&cp).unwrap();
    let owner = cp.claim_owner().unwrap();
    let Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
        panic!("context request")
    };
    let summary = sawyer_runtime::protocol::Message {
        id: Id("summary".into()),
        role: Role::User,
        content: vec![sawyer_runtime::protocol::Content::Text(
            "compaction summary".into(),
        )],
        metadata: Default::default(),
    };
    assert!(cp
        .context_result(
            &request,
            ContextAnswer::Compacted {
                start: 0,
                cut: 1,
                summary: vec![summary]
            }
        )
        .unwrap());
    assert_eq!(cp.messages.len(), 3);
    assert_eq!(Preview::project(&cp).unwrap(), before);
    cp.host.inline_mut(runtime_import::HEADER).unwrap()["name"] = json!("new name");
    cp.host.inline_mut(archive::SETTINGS).unwrap()["model"] =
        json!({"provider":"provider","modelId":"model"});
    assert_eq!(Preview::project(&cp).unwrap(), before);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_preview_boundary_cases_match_the_picker(
        scalar in prop_oneof![Just('x'),Just('é'),Just('界'),Just('😀')],
        extra in any::<bool>(), whitespace in "[ \\t]{0,200}", leading in "[ \\t\\n\\r]{0,40}",
    ) {
        let prefix:String=std::iter::repeat_n(scalar,60).collect();
        for text in [format!("{leading}{prefix}{}",if extra {"z"} else {""}),format!("{leading}{prefix}{whitespace}\nignored"),format!("{leading}{prefix}{whitespace}z")] {
            let line=text.trim().lines().next().unwrap_or("").trim();
            let expected=if line.chars().count()>60 {format!("{}…",line.chars().take(60).collect::<String>())} else {line.into()};
            prop_assert_eq!(Preview::from_text(&text).label(),expected);
        }
    }
}

#[test]
fn seed_preview_at_native_user_boundary_is_refused_as_outside_seed() {
    let mut cp = imported(&[user("seed", None, json!("first"))]);
    cp.messages.push(
        crate::runtime_adapter::encode(
            sawyer_runtime::protocol::Id("native".into()),
            &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
                content: sawyer_runtime_messages::UserContent::Text("native".into()),
                timestamp: 0,
            }),
        )
        .unwrap(),
    );
    cp.host.inline_mut(archive::TREE).unwrap()["legacy"]["preview_message"] = json!(1);
    assert_eq!(
        Preview::project(&cp).unwrap_err(),
        "legacy preview ordinal is outside seed"
    );
}

#[test]
fn kept_seed_preview_ordinals_have_golden_wire_forms() {
    for (entries, raw, expected) in [
        (
            vec![user("m", None, json!("preview"))],
            include_str!("fixtures/runtime_archive_v4_context_seed_text.json"),
            Some(0),
        ),
        (
            vec![
                json!({"type":"branch_summary","id":"summary","parentId":null,"timestamp":"then","fromId":"origin","summary":"synthetic"}),
            ],
            include_str!("fixtures/runtime_archive_v4_context_seed_summary.json"),
            None,
        ),
    ] {
        let mut cp = imported(&entries);
        cp.edit(
            archive::prepare(&cp, "operator").unwrap(),
            Durability::Volatile,
        )
        .unwrap();
        let index = archive::index(&cp).unwrap();
        let branch = archive::read_branch(&cp, &index.branches[0].namespace).unwrap();
        let old = archive::Branch::decode(raw).unwrap();
        let mut golden = serde_json::from_str::<Value>(raw).unwrap();
        assert_eq!(serde_json::to_value(&old).unwrap(), golden);
        assert_eq!(old.version, 4);
        assert_eq!(
            crate::runtime_adapter::decode(&old.messages[0]).unwrap(),
            crate::runtime_adapter::decode(&branch.messages[0]).unwrap()
        );
        // A new seal changes only the branch version and the user residual.
        golden["version"] = json!(5);
        let timestamp = golden["messages"][0]["metadata"]["runtime.replay.v2"]["timestamp"].clone();
        golden["messages"][0]["metadata"] = json!({"runtime.replay.v3":timestamp});
        assert_eq!(serde_json::to_value(&branch).unwrap(), golden);
        let seed = branch.tree.legacy.unwrap();
        assert_eq!(seed.seed_len, 1);
        assert_eq!(seed.preview_message, expected);
        assert!(
            serde_json::from_str::<Value>(raw).unwrap()["tree"]["legacy"]
                .get("preview_message")
                .is_some()
        );
    }
}

#[test]
fn context_off_v4_seed_goldens_remain_readable() {
    for raw in [
        include_str!("fixtures/runtime_archive_v4_seed_text.json"),
        include_str!("fixtures/runtime_archive_v4_seed_summary.json"),
    ] {
        let branch = archive::Branch::decode(raw).unwrap();
        assert!(branch.context.is_none());
        assert_eq!(
            serde_json::to_value(branch).unwrap(),
            serde_json::from_str::<Value>(raw).unwrap()
        );
    }
}
