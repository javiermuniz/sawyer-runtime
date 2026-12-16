//! Synthetic cache contracts for the Lattis chat-completions wire.

use super::*;
use crate::types::{Modality, ModelCost, ThinkingContent};

// STANDARD base64 of {"id":"rs_test","summary":[],"encrypted_content":"synthetic-ciphertext"}.
// The wire treats the prefixed envelope as opaque text.
const ENVELOPE: &str = "lattis1:eyJpZCI6InJzX3Rlc3QiLCJzdW1tYXJ5IjpbXSwiZW5jcnlwdGVkX2NvbnRlbnQiOiJzeW50aGV0aWMtY2lwaGVydGV4dCJ9";

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(128))]
    #[test]
    fn prop_opaque_redaction_requires_configured_prefix(
        chars in proptest::collection::vec(proptest::char::any(), 0..128)
    ) {
        let opaque = format!("accepted:{}", chars.into_iter().collect::<String>());
        let blocks = vec![AssistantContent::Thinking(ThinkingContent {
            thinking: String::new(), thinking_signature: Some(opaque.clone()), redacted: Some(true),
        })];
        let configured = openai_assistant_message_with_options(&blocks, Some("accepted:")).unwrap();
        proptest::prop_assert_eq!(&configured["reasoning_details"], &json!([
            {"type":"reasoning.encrypted","data":opaque}
        ]));
        proptest::prop_assert_eq!(openai_assistant_message_with_options(&blocks, None), None);
        proptest::prop_assert_eq!(openai_assistant_message_with_options(&blocks, Some("other:")), None);
    }
}

fn model() -> Model {
    Model {
        id: "synthetic-model".into(),
        name: "synthetic-model".into(),
        api: crate::types::api::OPENAI_COMPLETIONS.into(),
        provider: "lattis".into(),
        base_url: "http://127.0.0.1:1".into(),
        reasoning: true,
        thinking_level_map: None,
        input: vec![Modality::Text],
        cost: ModelCost::default(),
        context_window: 200_000,
        max_tokens: 8192,
        headers: None,
        compat: None,
    }
}

fn decode(delta: Value, usage: Value) -> AssistantMessage {
    let sse = format!(
        "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
        json!({"choices": [{"index": 0, "delta": delta}]}),
        json!({
            "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
            "usage": usage,
        }),
    );
    let bytes: Vec<Result<Vec<u8>, std::io::Error>> = vec![Ok(sse.into_bytes())];
    let events = futures::executor::block_on(
        map_openai_sse(
            futures::stream::iter(bytes),
            SseContext {
                api: "fixture-api".into(),
                provider: "lattis".into(),
                requested_model: "synthetic-model".into(),
            },
        )
        .collect::<Vec<_>>(),
    );
    match events.last().expect("terminal event") {
        E::Done { message, .. } => message.clone(),
        other => panic!("expected Done, got {other:?}"),
    }
}

fn decode_deltas(deltas: impl IntoIterator<Item = Value>) -> AssistantMessage {
    let mut decoder = OpenAiSseDecoder::new(&SseContext {
        api: "fixture-api".into(),
        provider: "lattis".into(),
        requested_model: "synthetic-model".into(),
    });
    for delta in deltas {
        decoder.push_chunk(&json!({"choices": [{"delta": delta}]}));
    }
    decoder.push_chunk(&json!({"choices": [{"delta": {}, "finish_reason": "stop"}]}));
    let events = decoder.finish();
    let E::Done { message, .. } = events.last().expect("terminal event") else {
        panic!("expected Done")
    };
    message.clone()
}

#[test]
fn signature_fragments_stay_with_summary() {
    let message = decode_deltas([
        json!({"reasoning_content": "summary"}),
        json!({"reasoning_details": [{"type": "reasoning.text", "signature": "a"}]}),
        json!({"reasoning_details": [{"type": "reasoning.text", "signature": "b"}]}),
    ]);
    assert_eq!(message.content.len(), 1);
    let AssistantContent::Thinking(block) = &message.content[0] else {
        panic!("expected thinking")
    };
    assert_eq!(block.thinking, "summary");
    assert_eq!(block.thinking_signature.as_deref(), Some("ab"));
}

#[test]
fn text_reasoning_text_preserves_block_order() {
    let message = decode_deltas([
        json!({"content": "before"}),
        json!({"reasoning_content": "middle"}),
        json!({"content": "after"}),
    ]);
    assert!(matches!(message.content.as_slice(), [
        AssistantContent::Text(before),
        AssistantContent::Thinking(middle),
        AssistantContent::Text(after),
    ] if before.text == "before" && middle.thinking == "middle" && after.text == "after"));
}

#[test]
fn only_tagged_redacted_history_replays_as_encrypted_reasoning() {
    for data in ["native-anthropic-ciphertext", ENVELOPE] {
        let body = replay(vec![
            AssistantContent::Thinking(ThinkingContent {
                thinking: String::new(),
                thinking_signature: Some(data.into()),
                redacted: Some(true),
            }),
            answer(),
        ]);
        if data == ENVELOPE {
            assert_eq!(
                body["messages"][0]["reasoning_details"],
                json!([
                    {"type": "reasoning.encrypted", "data": ENVELOPE}
                ])
            );
        } else {
            assert!(body["messages"][0].get("reasoning_details").is_none());
        }
    }
}

fn replay(content: Vec<AssistantContent>) -> Value {
    let context = Context {
        messages: vec![Message::Assistant(AssistantMessage {
            content,
            api: crate::types::api::OPENAI_COMPLETIONS.into(),
            provider: "lattis".into(),
            model: "synthetic-model".into(),
            ..Default::default()
        })],
        ..Default::default()
    };
    build_openai_request_body(&model(), &context, &StreamOptions::default(), None)
}

fn answer() -> AssistantContent {
    AssistantContent::Text(TextContent {
        text: "Synthetic answer.".into(),
        ..Default::default()
    })
}

#[test]
fn session_id_sets_prompt_cache_key() {
    let options = StreamOptions {
        session_id: Some("synthetic-session-key".into()),
        ..Default::default()
    };
    let body = build_openai_request_body(&model(), &Context::default(), &options, None);
    assert_eq!(body["prompt_cache_key"], "synthetic-session-key");
}

#[test]
fn absent_session_omits_prompt_cache_key() {
    let body = build_openai_request_body(
        &model(),
        &Context::default(),
        &StreamOptions::default(),
        None,
    );
    assert!(body.get("prompt_cache_key").is_none());
}

#[test]
fn decodes_lattis_encrypted_reasoning_details() {
    let message = decode(
        json!({
            "reasoning_details": [{"type": "reasoning.encrypted", "data": ENVELOPE}],
            "content": "Synthetic answer.",
        }),
        Value::Null,
    );
    assert!(
        message.content.iter().any(|block| matches!(
            block,
            AssistantContent::Thinking(t)
                if t.redacted == Some(true) && t.thinking_signature.as_deref() == Some(ENVELOPE)
        )),
        "encrypted reasoning envelope must survive decoding: {:?}",
        message.content
    );
}

#[test]
fn replays_lattis_encrypted_reasoning_details() {
    let body = replay(vec![
        AssistantContent::Thinking(ThinkingContent {
            thinking: String::new(),
            thinking_signature: Some(ENVELOPE.into()),
            redacted: Some(true),
        }),
        answer(),
    ]);
    assert_eq!(body["messages"][0]["content"], "Synthetic answer.");
    assert_eq!(
        body["messages"][0]["reasoning_details"],
        json!([{"type": "reasoning.encrypted", "data": ENVELOPE}]),
    );
}

#[test]
fn decodes_signed_reasoning_details() {
    let message = decode(
        json!({
            "reasoning_details": [{
                "type": "reasoning.text", "text": "Synthetic summary.",
                "signature": "synthetic-signature",
            }],
            "content": "Synthetic answer.",
        }),
        Value::Null,
    );
    assert!(
        message.content.iter().any(|block| matches!(
            block,
            AssistantContent::Thinking(t)
                if t.thinking == "Synthetic summary."
                    && t.thinking_signature.as_deref() == Some("synthetic-signature")
        )),
        "signed reasoning must survive decoding: {:?}",
        message.content
    );
}

#[test]
fn replays_signed_reasoning_details() {
    let body = replay(vec![
        AssistantContent::Thinking(ThinkingContent {
            thinking: "Synthetic summary.".into(),
            thinking_signature: Some("synthetic-signature".into()),
            redacted: None,
        }),
        answer(),
    ]);
    assert_eq!(
        body["messages"][0]["reasoning_details"],
        json!([{
            "type": "reasoning.text", "text": "Synthetic summary.",
            "signature": "synthetic-signature",
        }]),
    );
}

#[test]
fn duplicate_reasoning_fields_emit_one_summary() {
    let message = decode(
        json!({
            "reasoning_content": "Synthetic summary.",
            "reasoning_details": [{"type": "reasoning.text", "text": "Synthetic summary.", "signature": "sig"}],
        }),
        Value::Null,
    );
    let summaries: Vec<_> = message
        .content
        .iter()
        .filter_map(|b| match b {
            AssistantContent::Thinking(t) => Some(t.thinking.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(summaries, vec!["Synthetic summary."]);
}

#[test]
fn reasoning_roundtrip_preserves_order_and_opaque_bytes() {
    // Bound the combinations without another test dependency.
    for count in 1..=8 {
        // Preserve tagged bytes without interpreting the daemon's envelope payload.
        for opaque in [
            "lattis1:",
            "lattis1:not-base64",
            "lattis1:opaque\n\"\\",
            "lattis1:密文",
        ] {
            let details: Vec<_> = (0..count).map(|index| {
                if index % 2 == 0 {
                    json!({"type": "reasoning.encrypted", "data": format!("{opaque}{index}")})
                } else {
                    json!({"type": "reasoning.text", "text": format!("summary {index}"), "signature": format!("sig{index}")})
                }
            }).collect();
            let message = decode(json!({"reasoning_details": details}), Value::Null);
            let stored = serde_json::to_vec(&Message::Assistant(message.clone())).unwrap();
            let Message::Assistant(resumed) = serde_json::from_slice::<Message>(&stored).unwrap()
            else {
                panic!("assistant turn");
            };
            assert_eq!(resumed, message);
            let body = replay(resumed.content);
            assert_eq!(body["messages"][0]["reasoning_details"], json!(details));
            assert!(body["messages"][0]["content"].is_null());
        }
    }
}

#[test]
fn stable_turn_and_resume_keys_are_child_distinct() {
    for parent in ["session", "session-2", "opaque key"] {
        let options = StreamOptions {
            session_id: Some(parent.into()),
            ..Default::default()
        };
        let mut context = Context::default();
        for turn in 0..8 {
            context
                .messages
                .push(Message::User(crate::types::UserMessage {
                    content: UserContent::Text(format!("turn {turn}")),
                    timestamp: 0,
                }));
            let resumed: Vec<Message> =
                serde_json::from_value(serde_json::to_value(&context.messages).unwrap()).unwrap();
            context.messages = resumed;
            assert_eq!(
                build_openai_request_body(&model(), &context, &options, None)["prompt_cache_key"],
                parent
            );
        }
        let child = StreamOptions {
            session_id: Some(format!("{parent}-child")),
            ..Default::default()
        };
        assert_ne!(
            build_openai_request_body(&model(), &context, &child, None)["prompt_cache_key"],
            parent
        );
    }
    let empty = StreamOptions {
        session_id: Some(String::new()),
        ..Default::default()
    };
    assert!(
        build_openai_request_body(&model(), &Context::default(), &empty, None)
            .get("prompt_cache_key")
            .is_none()
    );
}

#[test]
fn streaming_reasoning_lifecycle_and_tool_turn() {
    let mut decoder = OpenAiSseDecoder::new(&SseContext {
        api: "fixture-api".into(),
        provider: "lattis".into(),
        requested_model: "synthetic-model".into(),
    });
    let mut events = Vec::new();
    for delta in [
        json!({"reasoning_content": "first "}),
        json!({"reasoning_content": "second"}),
        json!({"reasoning_details": [{"type": "reasoning.text", "signature": "signed"}]}),
        json!({"reasoning_details": [{"type": "reasoning.encrypted", "data": ENVELOPE}]}),
        json!({"tool_calls": [{"index": 0, "id": "call", "function": {"name": "read", "arguments": "{}"}}]}),
    ] {
        events.extend(decoder.push_chunk(&json!({"choices": [{"delta": delta}]})));
    }
    events.extend(
        decoder.push_chunk(&json!({"choices": [{"delta": {}, "finish_reason": "tool_calls"}]})),
    );
    events.extend(decoder.finish());
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, E::ThinkingStart { .. }))
            .count(),
        2
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, E::ThinkingEnd { .. }))
            .count(),
        2
    );
    let visible: String = events
        .iter()
        .filter_map(|e| match e {
            E::ThinkingDelta { delta, .. } | E::TextDelta { delta, .. } => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(visible, "first second");
    let E::Done { message, reason } = events.last().unwrap() else {
        panic!("done")
    };
    assert_eq!(*reason, StopReason::ToolUse);
    let body = replay(message.content.clone());
    assert_eq!(
        body["messages"][0]["reasoning_details"],
        json!([
            {"type": "reasoning.text", "text": "first second", "signature": "signed"},
            {"type": "reasoning.encrypted", "data": ENVELOPE},
        ])
    );
    assert_eq!(body["messages"][0]["tool_calls"][0]["id"], "call");
}

#[test]
fn usage_counts_cached_tokens_once() {
    let message = decode(
        json!({"content": "Synthetic answer."}),
        json!({
            "prompt_tokens": 1000,
            "completion_tokens": 20,
            "prompt_tokens_details": {"cached_tokens": 700, "cache_write_tokens": 100},
        }),
    );
    assert_eq!(message.usage.input, 200);
    assert_eq!(message.usage.cache_read, 700);
    assert_eq!(message.usage.cache_write, 100);
    assert_eq!(message.usage.output, 20);
    assert_eq!(message.usage.total_tokens, 1020);
}
