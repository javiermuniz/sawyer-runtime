//! Round-trip serde tests for the core message and model types.
//!
//! Each test parses a hand-authored JSON fixture, re-serializes it, and asserts semantic JSON equality.
//! This locks field names, discriminant tags, and optional field omission against attribute drift.

use serde::de::DeserializeOwned;
use serde::Serialize;
use serde_json::{json, Value};

use super::*;

/// Parse `fixture` into `T`, re-serialize, and require the result to equal the
/// fixture (order-independent JSON comparison). Also checks value stability
/// across a second round-trip.
fn round_trip<T>(fixture: Value)
where
    T: Serialize + DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let parsed: T = serde_json::from_value(fixture.clone()).expect("fixture deserializes into T");
    let reserialized = serde_json::to_value(&parsed).expect("T serializes");
    assert_eq!(
        reserialized, fixture,
        "re-serialized JSON must match the fixture (serde attribute drift?)"
    );
    let reparsed: T =
        serde_json::from_value(reserialized).expect("re-serialized JSON deserializes");
    assert_eq!(parsed, reparsed, "value must be stable across round-trips");
}

#[test]
fn content_blocks() {
    round_trip::<InputContent>(json!({ "type": "text", "text": "hello" }));
    round_trip::<InputContent>(json!({
        "type": "text", "text": "with sig", "textSignature": "abc"
    }));
    round_trip::<InputContent>(json!({
        "type": "image", "data": "aGVsbG8=", "mimeType": "image/png"
    }));
    round_trip::<AssistantContent>(json!({
        "type": "thinking", "thinking": "let me think", "thinkingSignature": "sig", "redacted": false
    }));
    round_trip::<AssistantContent>(json!({
        "type": "toolCall",
        "id": "call_1",
        "name": "read",
        "arguments": { "path": "/etc/hosts", "limit": 100 },
        "thoughtSignature": "g-sig"
    }));
}

#[test]
fn user_message_string_content() {
    round_trip::<Message>(json!({
        "role": "user",
        "content": "what files are here?",
        "timestamp": 1_718_800_000_000_i64
    }));
}

#[test]
fn user_message_block_content() {
    round_trip::<Message>(json!({
        "role": "user",
        "content": [
            { "type": "text", "text": "look at this" },
            { "type": "image", "data": "Zm9v", "mimeType": "image/jpeg" }
        ],
        "timestamp": 1_718_800_000_001_i64
    }));
}

#[test]
fn assistant_message_full() {
    round_trip::<Message>(json!({
        "role": "assistant",
        "content": [
            { "type": "thinking", "thinking": "planning" },
            { "type": "text", "text": "I'll read the file." },
            { "type": "toolCall", "id": "tc_1", "name": "read", "arguments": { "path": "a.txt" } }
        ],
        "api": "anthropic-messages",
        "provider": "anthropic",
        "model": "claude-opus-4-8",
        "responseId": "msg_123",
        "usage": {
            "input": 1200,
            "output": 350,
            "cacheRead": 800,
            "cacheWrite": 0,
            "totalTokens": 1550,
            "cost": { "input": 0.012, "output": 0.0175, "cacheRead": 0.0008, "cacheWrite": 0.0, "total": 0.0303 }
        },
        "stopReason": "toolUse",
        "timestamp": 1_718_800_000_002_i64
    }));
}

#[test]
fn responses_replay_preserves_complete_native_items() {
    let items = json!([
        {"type": "reasoning", "id": "rs_1", "summary": [],
         "encrypted_content": "opaque+/=\\\"\n密文", "status": "completed"},
        {"type": "message", "id": "msg_1", "role": "assistant", "phase": "commentary",
         "content": [{"type": "output_text", "text": "Reading", "annotations": []}]},
        {"type": "function_call", "id": "fc_1", "call_id": "call_distinct_1",
         "name": "read", "arguments": "{\"path\":\"a.txt\"}", "status": "completed"},
        {"type": "message", "id": "msg_2", "phase": "final_answer",
         "content": [{"type": "output_text", "text": "Done"}],
         "future_field": {"null": null, "bool": true, "number": 42, "array": [1, "two"]}}
    ]);
    let mut fixture =
        serde_json::to_value(Message::Assistant(AssistantMessage::default())).unwrap();
    fixture["api"] = json!("openai-responses");
    fixture["provider"] = json!("openai");
    fixture["model"] = json!("requested-model");
    fixture["responsesReplay"] = json!({
        "version": 1, "endpoint": "https://api.example.test/v1/responses", "items": items
    });
    round_trip::<Message>(fixture.clone());
    let Message::Assistant(message) = serde_json::from_value::<Message>(fixture).unwrap() else {
        panic!("expected assistant");
    };
    assert!(
        message.content.is_empty(),
        "replay must not populate visible content"
    );
    assert_eq!(
        message.responses_replay.unwrap().items,
        items.as_array().unwrap().clone()
    );
}

#[test]
fn responses_replay_absent_and_null_remain_optional() {
    let fixture = serde_json::to_value(AssistantMessage::default()).unwrap();
    assert!(fixture.get("responsesReplay").is_none());
    let old: AssistantMessage = serde_json::from_value(fixture.clone()).unwrap();
    assert_eq!(old.responses_replay, None);
    assert_eq!(serde_json::to_value(&old).unwrap(), fixture);
    let mut explicit_null = fixture.clone();
    explicit_null["responsesReplay"] = Value::Null;
    let parsed: AssistantMessage = serde_json::from_value(explicit_null).unwrap();
    assert_eq!(parsed.responses_replay, None);
    assert_eq!(serde_json::to_value(parsed).unwrap(), fixture);
}

#[test]
fn prop_responses_replay_preserves_versions_and_opaque_values() {
    for version in u8::MIN..=u8::MAX {
        round_trip::<ResponsesReplay>(json!({
            "version": version,
            "endpoint": "https://example.test/responses?scope=a%2Fb",
            "items": [null, false, -1, u64::MAX, "\\\"\n\u{0000}密文", [], {},
                      {"unknown": [true, {"nested": version}]}]
        }));
    }
}

#[test]
fn assistant_message_error_with_diagnostics() {
    round_trip::<Message>(json!({
        "role": "assistant",
        "content": [],
        "api": "openai-completions",
        "provider": "openrouter",
        "model": "x",
        "diagnostics": [
            { "type": "retry", "timestamp": 1_718_800_000_003_i64,
              "error": { "name": "Error", "message": "boom", "code": 529 } }
        ],
        "usage": {
            "input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 0,
            "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 }
        },
        "stopReason": "error",
        "errorMessage": "overloaded",
        "timestamp": 1_718_800_000_004_i64
    }));
}

#[test]
fn tool_result_message() {
    round_trip::<Message>(json!({
        "role": "toolResult",
        "toolCallId": "tc_1",
        "toolName": "read",
        "content": [ { "type": "text", "text": "file contents" } ],
        "isError": false,
        "timestamp": 1_718_800_000_005_i64
    }));
}

#[test]
fn usage_with_cache_write_1h() {
    round_trip::<Usage>(json!({
        "input": 10, "output": 20, "cacheRead": 5, "cacheWrite": 8, "cacheWrite1h": 3,
        "totalTokens": 38,
        "cost": { "input": 0.1, "output": 0.2, "cacheRead": 0.01, "cacheWrite": 0.02, "total": 0.33 }
    }));
}

#[test]
fn conversation_array() {
    // A small transcript, the shape a session JSONL stores per line.
    round_trip::<Vec<Message>>(json!([
        { "role": "user", "content": "hi", "timestamp": 1_i64 },
        {
            "role": "assistant", "content": [ { "type": "text", "text": "hello" } ],
            "api": "anthropic-messages", "provider": "anthropic", "model": "m",
            "usage": { "input": 1, "output": 1, "cacheRead": 0, "cacheWrite": 0, "totalTokens": 2,
                       "cost": { "input": 0.0, "output": 0.0, "cacheRead": 0.0, "cacheWrite": 0.0, "total": 0.0 } },
            "stopReason": "stop", "timestamp": 2_i64
        }
    ]));
}

#[test]
fn context_with_tools() {
    round_trip::<Context>(json!({
        "systemPrompt": "you are sawyer",
        "messages": [ { "role": "user", "content": "go", "timestamp": 1_i64 } ],
        "tools": [
            {
                "name": "read",
                "description": "Read a file",
                "parameters": {
                    "type": "object",
                    "properties": { "path": { "type": "string" } },
                    "required": ["path"]
                }
            }
        ]
    }));
}

#[test]
fn model_with_compat_and_thinking_map() {
    round_trip::<Model>(json!({
        "id": "claude-opus-4-8",
        "name": "Claude Opus 4.8",
        "api": "anthropic-messages",
        "provider": "anthropic",
        "baseUrl": "https://api.anthropic.com",
        "reasoning": true,
        "thinkingLevelMap": { "off": null, "low": "4000", "high": "16000" },
        "input": ["text", "image"],
        "cost": { "input": 5.0, "output": 25.0, "cacheRead": 0.5, "cacheWrite": 6.25 },
        "contextWindow": 200000,
        "maxTokens": 64000,
        "headers": { "anthropic-beta": "context-1m-2025-08-07" },
        "compat": { "supportsTemperature": false, "supportsLongCacheRetention": true }
    }));
}

#[test]
fn model_minimal_no_optionals() {
    // Verifies optional fields are omitted (not emitted as null) when absent.
    round_trip::<Model>(json!({
        "id": "m",
        "name": "M",
        "api": "openai-completions",
        "provider": "groq",
        "baseUrl": "https://api.groq.com",
        "reasoning": false,
        "input": ["text"],
        "cost": { "input": 0.1, "output": 0.2, "cacheRead": 0.0, "cacheWrite": 0.0 },
        "contextWindow": 131072,
        "maxTokens": 8192
    }));
}

#[test]
fn enums_serialize_to_expected_strings() {
    assert_eq!(
        serde_json::to_value(StopReason::ToolUse).unwrap(),
        json!("toolUse")
    );
    assert_eq!(
        serde_json::to_value(ThinkingLevel::Xhigh).unwrap(),
        json!("xhigh")
    );
    assert_eq!(
        serde_json::to_value(ModelThinkingLevel::Off).unwrap(),
        json!("off")
    );
    assert_eq!(
        serde_json::to_value(Transport::WebsocketCached).unwrap(),
        json!("websocket-cached")
    );
    assert_eq!(
        serde_json::to_value(CacheRetention::Short).unwrap(),
        json!("short")
    );
    assert_eq!(
        serde_json::to_value(Modality::Image).unwrap(),
        json!("image")
    );
    assert_eq!(
        serde_json::to_value(MaxTokensField::MaxCompletionTokens).unwrap(),
        json!("max_completion_tokens")
    );
    assert_eq!(
        serde_json::to_value(ThinkingFormat::QwenChatTemplate).unwrap(),
        json!("qwen-chat-template")
    );
}
