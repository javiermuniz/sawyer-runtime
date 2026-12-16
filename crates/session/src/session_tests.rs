use super::*;
use sawyer_runtime_messages::{AssistantMessage, StopReason, UserContent, UserMessage};
fn user(text: &str) -> Message {
    Message::User(UserMessage {
        content: UserContent::Text(text.to_string()),
        timestamp: 0,
    })
}
fn assistant(provider: &str, model: &str) -> Message {
    Message::Assistant(AssistantMessage {
        provider: provider.to_string(),
        model: model.to_string(),
        stop_reason: StopReason::Stop,
        ..Default::default()
    })
}
fn user_text(message: &Message) -> String {
    match message {
        Message::User(UserMessage {
            content: UserContent::Text(t),
            ..
        }) => t.clone(),
        _ => panic!("expected a user text message"),
    }
}
fn msg_entry(id: &str, parent: Option<&str>, message: Message) -> SessionEntry {
    SessionEntry::Message {
        id: id.to_string(),
        parent_id: parent.map(str::to_string),
        timestamp: "t".to_string(),
        message: Box::new(message),
    }
}
#[test]
fn message_entry_round_trips_with_pi_field_names() {
    let entry = SessionEntry::Message {
        id: "0190abcd".to_string(),
        parent_id: None,
        timestamp: "2021-01-01T00:00:00.000Z".to_string(),
        message: Box::new(user("hello")),
    };
    let json = serde_json::to_value(&entry).unwrap();
    assert_eq!(json["type"], "message");
    assert_eq!(json["id"], "0190abcd");
    assert!(json["parentId"].is_null());
    assert_eq!(json["message"]["role"], "user");

    let back: SessionEntry = serde_json::from_value(json).unwrap();
    assert_eq!(back, entry);
}
#[test]
fn leaf_entry_serializes_null_target() {
    let entry = SessionEntry::Leaf {
        id: "aaaa1111".to_string(),
        parent_id: Some("bbbb2222".to_string()),
        timestamp: "2021-01-01T00:00:00.000Z".to_string(),
        target_id: None,
    };
    let json = serde_json::to_value(&entry).unwrap();
    assert_eq!(json["type"], "leaf");
    assert_eq!(json["parentId"], "bbbb2222");
    // Nullable, not optional: present as null.
    assert!(json.as_object().unwrap().contains_key("targetId"));
    assert!(json["targetId"].is_null());
}
#[test]
fn model_change_uses_camel_case_model_id() {
    let entry = SessionEntry::ModelChange {
        id: "c0ffee00".to_string(),
        parent_id: None,
        timestamp: "2021-01-01T00:00:00.000Z".to_string(),
        provider: "anthropic".to_string(),
        model_id: "claude-opus-4-8".to_string(),
    };
    let json = serde_json::to_value(&entry).unwrap();
    assert_eq!(json["type"], "model_change");
    assert_eq!(json["modelId"], "claude-opus-4-8");
}
#[test]
fn build_context_collects_messages_and_state() {
    let path = vec![
        SessionEntry::ThinkingLevelChange {
            id: "1".to_string(),
            parent_id: None,
            timestamp: "t".to_string(),
            thinking_level: "high".to_string(),
        },
        SessionEntry::ActiveToolsChange {
            id: "2".to_string(),
            parent_id: Some("1".to_string()),
            timestamp: "t".to_string(),
            active_tool_names: vec!["read".to_string(), "bash".to_string()],
        },
        SessionEntry::Message {
            id: "3".to_string(),
            parent_id: Some("2".to_string()),
            timestamp: "t".to_string(),
            message: Box::new(user("hi")),
        },
        SessionEntry::Message {
            id: "4".to_string(),
            parent_id: Some("3".to_string()),
            timestamp: "t".to_string(),
            message: Box::new(assistant("lattis", "qwen3")),
        },
    ];
    let ctx = build_session_context(&path);
    assert_eq!(ctx.thinking_level.as_deref(), Some("high"));
    assert_eq!(
        ctx.active_tool_names.as_deref(),
        Some(&["read".to_string(), "bash".to_string()][..])
    );
    // Model is implied by the assistant message.
    assert_eq!(
        ctx.model,
        Some(ModelRef {
            provider: "lattis".to_string(),
            model_id: "qwen3".to_string()
        })
    );
    assert_eq!(ctx.messages.len(), 2);
}
#[test]
fn explicit_model_change_then_assistant_message_wins() {
    let path = vec![
        SessionEntry::ModelChange {
            id: "1".to_string(),
            parent_id: None,
            timestamp: "t".to_string(),
            provider: "lattis".to_string(),
            model_id: "qwen3".to_string(),
        },
        SessionEntry::Message {
            id: "2".to_string(),
            parent_id: Some("1".to_string()),
            timestamp: "t".to_string(),
            message: Box::new(assistant("anthropic", "claude-opus-4-8")),
        },
    ];
    let ctx = build_session_context(&path);
    assert_eq!(ctx.model.unwrap().model_id, "claude-opus-4-8");
}
#[test]
fn empty_context_has_no_thinking_level() {
    let ctx = build_session_context::<SessionEntry>(&[]);
    assert_eq!(ctx.thinking_level, None);
    assert!(ctx.model.is_none());
    assert!(ctx.active_tool_names.is_none());
    assert!(ctx.messages.is_empty());
}
#[test]
fn compaction_replay_drops_old_keeps_recent_and_summary() {
    use crate::replay::COMPACTION_SUMMARY_PREFIX;
    let path = vec![
        msg_entry("e1", None, user("old prompt")),
        msg_entry("e2", Some("e1"), assistant("lattis", "qwen3")),
        msg_entry("e3", Some("e2"), user("kept prompt")),
        SessionEntry::Compaction {
            id: "e4".to_string(),
            parent_id: Some("e3".to_string()),
            timestamp: "t".to_string(),
            summary: "THE SUMMARY".to_string(),
            first_kept_entry_id: "e3".to_string(),
            tokens_before: 1234,
            details: None,
            from_hook: None,
        },
        msg_entry("e5", Some("e4"), user("after compaction")),
    ];
    let ctx = build_session_context(&path);
    // summary message + kept (e3) + after (e5); old prompt + assistant dropped.
    assert_eq!(ctx.messages.len(), 3);
    assert!(user_text(&ctx.messages[0]).starts_with(COMPACTION_SUMMARY_PREFIX));
    assert!(user_text(&ctx.messages[0]).contains("THE SUMMARY"));
    assert_eq!(user_text(&ctx.messages[1]), "kept prompt");
    assert_eq!(user_text(&ctx.messages[2]), "after compaction");
    // Model is still derived from the (pre-compaction) assistant message.
    assert_eq!(ctx.model.unwrap().model_id, "qwen3");
}
#[test]
fn branch_summary_becomes_a_wrapped_user_message() {
    use crate::replay::BRANCH_SUMMARY_PREFIX;
    let path = vec![
        msg_entry("e1", None, user("hi")),
        SessionEntry::BranchSummary {
            id: "e2".to_string(),
            parent_id: Some("e1".to_string()),
            timestamp: "t".to_string(),
            from_id: "e1".to_string(),
            summary: "BRANCH RECAP".to_string(),
            details: None,
            from_hook: None,
        },
    ];
    let ctx = build_session_context(&path);
    assert_eq!(ctx.messages.len(), 2);
    assert!(user_text(&ctx.messages[1]).starts_with(BRANCH_SUMMARY_PREFIX));
    assert!(user_text(&ctx.messages[1]).contains("BRANCH RECAP"));
}
