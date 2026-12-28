use super::*;
use crate::sse::drive_with_abort;
use crate::types::{Message, Modality, ModelCost, Usage, UserMessage};
use futures::executor::block_on;
const FIXTURE_API: &str = "fixture-api";

fn drive(sse: &str) -> Vec<AssistantMessageEvent> {
    let bytes: Vec<Result<Vec<u8>, std::io::Error>> = vec![Ok(sse.as_bytes().to_vec())];
    let stream = futures::stream::iter(bytes);
    let ctx = RequestMetadata::new("endpoint", FIXTURE_API, "anthropic", "claude");
    block_on(map_anthropic_sse(stream, ctx).collect())
}

fn ev(name: &str, data: Value) -> String {
    format!("event: {name}\ndata: {data}\n\n")
}

#[test]
fn maps_text_stream_and_usage() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"msg_1","model":"claude","usage":{"input_tokens":10,"output_tokens":1,"cache_read_input_tokens":2,"cache_creation_input_tokens":3}}}),
    ) + &ev(
        "content_block_start",
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
    ) + &ev(
        "content_block_delta",
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"Hel"}}),
    ) + &ev(
        "content_block_delta",
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"lo"}}),
    ) + &ev(
        "content_block_stop",
        json!({"type":"content_block_stop","index":0}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"},"usage":{"output_tokens":5}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));

    let events = drive(&sse);
    assert!(matches!(events.first(), Some(E::Start { .. })));
    let text: String = events
        .iter()
        .filter_map(|e| match e {
            E::TextDelta { delta, .. } => Some(delta.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(text, "Hello");
    match events.last().expect("done") {
        E::Done { reason, message } => {
            assert_eq!(*reason, StopReason::Stop);
            assert_eq!(message.response_id.as_deref(), Some("msg_1"));
            assert_eq!(
                message.content,
                vec![AssistantContent::Text(TextContent {
                    text: "Hello".to_string(),
                    text_signature: None
                })]
            );
            assert_eq!(
                message.usage,
                Usage {
                    input: 10,
                    output: 5,
                    cache_read: 2,
                    cache_write: 3,
                    cache_write1h: None,
                    total_tokens: 20,
                    cost: Default::default(),
                }
            );
        }
        other => panic!("expected Done, got {other:?}"),
    }
}

#[test]
fn maps_tool_use_stream() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":1}}}),
    ) + &ev(
        "content_block_start",
        json!({"type":"content_block_start","index":0,"content_block":{"type":"tool_use","id":"toolu_1","name":"read","input":{}}}),
    ) + &ev(
        "content_block_delta",
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"{\"path\":"}}),
    ) + &ev(
        "content_block_delta",
        json!({"type":"content_block_delta","index":0,"delta":{"type":"input_json_delta","partial_json":"\"a.txt\"}"}}),
    ) + &ev(
        "content_block_stop",
        json!({"type":"content_block_stop","index":0}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"tool_use"}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));

    let events = drive(&sse);
    match events.last().expect("done") {
        E::Done { reason, message } => {
            assert_eq!(*reason, StopReason::ToolUse);
            assert_eq!(
                message.content,
                vec![AssistantContent::ToolCall(ToolCall {
                    id: "toolu_1".to_string(),
                    name: "read".to_string(),
                    arguments: json!({ "path": "a.txt" }),
                    thought_signature: None,
                })]
            );
        }
        other => panic!("expected Done, got {other:?}"),
    }
}

#[test]
fn maps_thinking_with_signature() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":1}}}),
    ) + &ev(
        "content_block_start",
        json!({"type":"content_block_start","index":0,"content_block":{"type":"thinking","thinking":""}}),
    ) + &ev(
        "content_block_delta",
        json!({"type":"content_block_delta","index":0,"delta":{"type":"thinking_delta","thinking":"hmm"}}),
    ) + &ev(
        "content_block_delta",
        json!({"type":"content_block_delta","index":0,"delta":{"type":"signature_delta","signature":"sig123"}}),
    ) + &ev(
        "content_block_stop",
        json!({"type":"content_block_stop","index":0}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));

    let events = drive(&sse);
    match events.last().expect("done") {
        E::Done { message, .. } => {
            assert_eq!(
                message.content,
                vec![AssistantContent::Thinking(ThinkingContent {
                    thinking: "hmm".to_string(),
                    thinking_signature: Some("sig123".to_string()),
                    redacted: None,
                })]
            );
        }
        other => panic!("expected Done, got {other:?}"),
    }
}

#[test]
fn maps_error_event() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":0}}}),
    ) + &ev(
        "error",
        json!({"type":"error","error":{"type":"overloaded_error","message":"overloaded"}}),
    );
    let events = drive(&sse);
    match events.last().expect("error") {
        E::Error { reason, error } => {
            assert_eq!(*reason, StopReason::Error);
            assert_eq!(error.error_message.as_deref(), Some("overloaded"));
        }
        other => panic!("expected Error, got {other:?}"),
    }
}

#[test]
fn synthesizes_error_when_stream_ends_early() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{}}}),
    ) + &ev(
        "content_block_start",
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
    );
    let events = drive(&sse);
    assert!(matches!(events.last(), Some(E::Error { .. })));
}

#[test]
fn split_across_chunks_still_parses() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":1}}}),
    ) + &ev(
        "content_block_start",
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
    ) + &ev(
        "content_block_delta",
        json!({"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"hi"}}),
    ) + &ev(
        "content_block_stop",
        json!({"type":"content_block_stop","index":0}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));
    // Split the SSE into 7-byte chunks to exercise cross-chunk buffering.
    let chunks: Vec<Result<Vec<u8>, std::io::Error>> =
        sse.as_bytes().chunks(7).map(|c| Ok(c.to_vec())).collect();
    let ctx = RequestMetadata::new("endpoint", FIXTURE_API, "anthropic", "claude");
    let events =
        block_on(map_anthropic_sse(futures::stream::iter(chunks), ctx).collect::<Vec<_>>());
    match events.last().expect("done") {
        E::Done { message, .. } => assert_eq!(
            message.content,
            vec![AssistantContent::Text(TextContent {
                text: "hi".to_string(),
                text_signature: None
            })]
        ),
        other => panic!("expected Done, got {other:?}"),
    }
}

#[test]
fn multibyte_text_split_across_chunks_stays_exact() {
    let text = "café ☕ 日本語 🦀";
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":1}}}),
    ) + &ev(
        "content_block_start",
        json!({"type":"content_block_start","index":0,"content_block":{"type":"text","text":""}}),
    ) + &format!(
        "event: content_block_delta\ndata: {{\"type\":\"content_block_delta\",\"index\":0,\"delta\":{{\"type\":\"text_delta\",\"text\":\"{text}\"}}}}\n\n"
    ) + &ev(
        "content_block_stop",
        json!({"type":"content_block_stop","index":0}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"end_turn"}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));
    // Every chunk size from 1 to 5 bytes splits some character of the text.
    for size in 1..=5 {
        let chunks: Vec<Result<Vec<u8>, std::io::Error>> = sse
            .as_bytes()
            .chunks(size)
            .map(|c| Ok(c.to_vec()))
            .collect();
        let ctx = RequestMetadata::new("endpoint", FIXTURE_API, "anthropic", "claude");
        let events =
            block_on(map_anthropic_sse(futures::stream::iter(chunks), ctx).collect::<Vec<_>>());
        match events.last().expect("done") {
            E::Done { message, .. } => assert_eq!(
                message.content,
                vec![AssistantContent::Text(TextContent {
                    text: text.to_string(),
                    text_signature: None
                })],
                "chunk size {size}"
            ),
            other => panic!("expected Done, got {other:?}"),
        }
    }
}

#[test]
fn converts_tool_loop_to_anthropic_messages() {
    let context = Context {
        system_prompt: Some("be helpful".to_string()),
        messages: vec![
            Message::User(UserMessage {
                content: UserContent::Text("read a.txt".to_string()),
                timestamp: 0,
            }),
            Message::Assistant(AssistantMessage {
                content: vec![AssistantContent::ToolCall(ToolCall {
                    id: "tc1".to_string(),
                    name: "read".to_string(),
                    arguments: json!({ "path": "a.txt" }),
                    thought_signature: None,
                })],
                stop_reason: StopReason::ToolUse,
                ..Default::default()
            }),
            Message::ToolResult(ToolResultMessage {
                tool_call_id: "tc1".to_string(),
                tool_name: "read".to_string(),
                content: vec![InputContent::Text(TextContent {
                    text: "file body".to_string(),
                    text_signature: None,
                })],
                details: None,
                is_error: false,
                timestamp: 0,
            }),
        ],
        tools: None,
    };

    let messages = to_anthropic_messages(&context, None).unwrap();
    assert_eq!(messages.len(), 3);
    assert_eq!(messages[0]["role"], "user");
    assert_eq!(messages[1]["role"], "assistant");
    assert_eq!(messages[1]["content"][0]["type"], "tool_use");
    // The tool result becomes a user message carrying a tool_result block.
    assert_eq!(messages[2]["role"], "user");
    assert_eq!(messages[2]["content"][0]["type"], "tool_result");
    assert_eq!(messages[2]["content"][0]["tool_use_id"], "tc1");
}

#[test]
fn request_body_has_required_fields_and_thinking() {
    let model = test_model(true);
    let context = Context {
        messages: vec![Message::User(UserMessage {
            content: UserContent::Text("hi".to_string()),
            timestamp: 0,
        })],
        ..Default::default()
    };
    let body = build_request_body(
        &model,
        &context,
        &StreamOptions::default(),
        Some(crate::types::ThinkingLevel::High),
    )
    .unwrap();
    assert_eq!(body["model"], "claude");
    assert_eq!(body["stream"], true);
    assert!(body["messages"].is_array());
    // High reasoning enables thinking and bumps max_tokens above the budget.
    assert_eq!(body["thinking"]["type"], "enabled");
    assert_eq!(body["thinking"]["budget_tokens"], 16384);
    // The display field makes thinking summaries surface.
    assert_eq!(body["thinking"]["display"], "summarized");
    assert_eq!(body["max_tokens"], 16384 + 1024);
}

fn test_model(reasoning: bool) -> Model {
    Model {
        id: "claude".to_string(),
        name: "claude".to_string(),
        api: FIXTURE_API.to_string(),
        provider: "anthropic".to_string(),
        base_url: "http://fixture.invalid".to_string(),
        reasoning,
        thinking_level_map: None,
        input: vec![Modality::Text],
        cost: ModelCost::default(),
        context_window: 200000,
        max_tokens: 8192,
        headers: None,
        compat: None,
    }
}

fn single_user_context() -> Context {
    Context {
        messages: vec![Message::User(UserMessage {
            content: UserContent::Text("hi".to_string()),
            timestamp: 0,
        })],
        ..Default::default()
    }
}

#[test]
fn xhigh_gets_a_larger_budget_than_high() {
    let model = test_model(true);
    let ctx = single_user_context();
    let high = build_request_body(
        &model,
        &ctx,
        &StreamOptions::default(),
        Some(crate::types::ThinkingLevel::High),
    )
    .unwrap();
    let xhigh = build_request_body(
        &model,
        &ctx,
        &StreamOptions::default(),
        Some(crate::types::ThinkingLevel::Xhigh),
    )
    .unwrap();
    assert_eq!(high["thinking"]["budget_tokens"], 16384);
    assert_eq!(xhigh["thinking"]["budget_tokens"], 32768);
    // Xhigh is strictly larger, not collapsed onto High.
    assert!(
        xhigh["thinking"]["budget_tokens"].as_u64() > high["thinking"]["budget_tokens"].as_u64()
    );
    assert_eq!(xhigh["max_tokens"], 32768 + 1024);
}

#[test]
fn temperature_omitted_when_reasoning_enabled() {
    let model = test_model(true);
    let ctx = single_user_context();
    let options = StreamOptions {
        temperature: Some(0.7),
        ..Default::default()
    };
    // With reasoning: temperature must be dropped.
    let with_thinking = build_request_body(
        &model,
        &ctx,
        &options,
        Some(crate::types::ThinkingLevel::Medium),
    )
    .unwrap();
    assert!(with_thinking.get("temperature").is_none());
    // Without reasoning: temperature passes through.
    let no_thinking = build_request_body(&model, &ctx, &options, None).unwrap();
    assert_eq!(no_thinking["temperature"], 0.7);
}

#[test]
fn cache_control_placed_on_system_tools_and_tail() {
    let model = test_model(false);
    let context = Context {
        system_prompt: Some("be helpful".to_string()),
        messages: vec![Message::User(UserMessage {
            content: UserContent::Text("read a.txt".to_string()),
            timestamp: 0,
        })],
        tools: Some(vec![
            Tool {
                name: "first".to_string(),
                description: "d".to_string(),
                parameters: json!({ "type": "object" }),
            },
            Tool {
                name: "last".to_string(),
                description: "d".to_string(),
                parameters: json!({ "type": "object" }),
            },
        ]),
    };
    // Default retention is "short" -> caching enabled.
    let body = build_request_body(&model, &context, &StreamOptions::default(), None).unwrap();

    // System block carries the breakpoint.
    assert_eq!(body["system"][0]["type"], "text");
    assert_eq!(body["system"][0]["cache_control"]["type"], "ephemeral");
    // Only the LAST tool carries it.
    assert!(body["tools"][0].get("cache_control").is_none());
    assert_eq!(body["tools"][1]["cache_control"]["type"], "ephemeral");
    // The last block of the final (user) message carries it.
    let msgs = body["messages"].as_array().expect("messages array");
    let last = msgs.last().expect("a message");
    assert_eq!(last["role"], "user");
    let last_block = last["content"]
        .as_array()
        .and_then(|a| a.last())
        .expect("block");
    assert_eq!(last_block["cache_control"]["type"], "ephemeral");
}

#[test]
fn cache_control_disabled_for_none_retention() {
    let model = test_model(false);
    let context = Context {
        system_prompt: Some("be helpful".to_string()),
        ..single_user_context()
    };
    let options = StreamOptions {
        cache_retention: Some(CacheRetention::None),
        ..Default::default()
    };
    let body = build_request_body(&model, &context, &options, None).unwrap();
    assert!(body["system"][0].get("cache_control").is_none());
    let msgs = body["messages"].as_array().expect("messages array");
    let last_block = msgs
        .last()
        .and_then(|m| m["content"].as_array())
        .and_then(|a| a.last())
        .expect("block");
    assert!(last_block.get("cache_control").is_none());
}

#[test]
fn transform_borrows_long_history_payloads() {
    let history: Vec<_> = (0..128)
        .map(|timestamp| {
            Message::User(UserMessage {
                content: UserContent::Text("x".repeat(64 * 1024)),
                timestamp,
            })
        })
        .collect();
    let transformed = transform_messages(&history).unwrap();
    assert_eq!(transformed.len(), history.len());
    let mut copied = 0;
    for (source, result) in history.iter().zip(&transformed) {
        let text = |m: &Message| match m {
            Message::User(UserMessage {
                content: UserContent::Text(s),
                ..
            }) => (s.as_ptr(), s.len()),
            other => panic!("expected user text, got {other:?}"),
        };
        let (ptr, len) = text(result);
        if ptr != text(source).0 {
            copied += len;
        }
    }
    assert_eq!(copied, 0, "history text bytes copied by transform");
}

#[test]
fn synthesizes_tool_result_for_orphaned_tool_call() {
    // Assistant emits a tool_use with no following tool_result.
    let messages = vec![
        Message::User(UserMessage {
            content: UserContent::Text("go".to_string()),
            timestamp: 0,
        }),
        Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::ToolCall(ToolCall {
                id: "orphan".to_string(),
                name: "read".to_string(),
                arguments: json!({}),
                thought_signature: None,
            })],
            stop_reason: StopReason::ToolUse,
            ..Default::default()
        }),
    ];
    let transformed = transform_messages(&messages).unwrap();
    // A synthetic error tool result is appended.
    match transformed.last().expect("synthetic result") {
        std::borrow::Cow::Owned(Message::ToolResult(tr)) => {
            assert_eq!(tr.tool_call_id, "orphan");
            assert!(tr.is_error);
            assert_eq!(
                tr.content,
                vec![InputContent::Text(TextContent {
                    text: "No result provided".to_string(),
                    text_signature: None,
                })]
            );
        }
        other => panic!("expected synthetic ToolResult, got {other:?}"),
    }
}

#[test]
fn skips_errored_and_aborted_assistant_messages() {
    let messages = vec![
        Message::User(UserMessage {
            content: UserContent::Text("a".to_string()),
            timestamp: 0,
        }),
        Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::Text(TextContent {
                text: "partial".to_string(),
                text_signature: None,
            })],
            stop_reason: StopReason::Error,
            ..Default::default()
        }),
        Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::Text(TextContent {
                text: "interrupted".to_string(),
                text_signature: None,
            })],
            stop_reason: StopReason::Aborted,
            ..Default::default()
        }),
        Message::User(UserMessage {
            content: UserContent::Text("b".to_string()),
            timestamp: 0,
        }),
    ];
    let transformed = transform_messages(&messages).unwrap();
    // Both incomplete assistant turns are dropped; only the two user turns remain.
    assert_eq!(transformed.len(), 2);
    assert!(transformed
        .iter()
        .all(|m| matches!(m, std::borrow::Cow::Borrowed(Message::User(_)))));
}

#[test]
fn maps_refusal_stop_to_error_event() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":1}}}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"refusal","stop_details":{"type":"refusal","explanation":"nope, unsafe"}}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));
    let events = drive(&sse);
    match events.last().expect("terminal") {
        E::Error { reason, error } => {
            assert_eq!(*reason, StopReason::Error);
            assert_eq!(error.error_message.as_deref(), Some("nope, unsafe"));
        }
        other => panic!("expected Error, got {other:?}"),
    }
}

#[test]
fn maps_sensitive_stop_to_error_event() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":1}}}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"sensitive"}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));
    let events = drive(&sse);
    match events.last().expect("terminal") {
        E::Error { reason, error } => {
            assert_eq!(*reason, StopReason::Error);
            assert!(error.error_message.is_some());
        }
        other => panic!("expected Error, got {other:?}"),
    }
}

#[test]
fn maps_pause_turn_stop_to_done() {
    let sse = ev(
        "message_start",
        json!({"type":"message_start","message":{"id":"m","model":"claude","usage":{"input_tokens":1,"output_tokens":1}}}),
    ) + &ev(
        "message_delta",
        json!({"type":"message_delta","delta":{"stop_reason":"pause_turn"}}),
    ) + &ev("message_stop", json!({"type":"message_stop"}));
    let events = drive(&sse);
    match events.last().expect("terminal") {
        E::Done { reason, .. } => assert_eq!(*reason, StopReason::Stop),
        other => panic!("expected Done, got {other:?}"),
    }
}

#[test]
fn abort_during_stream_yields_aborted_event() {
    // An in-memory mapped stream that emits Start then hangs forever.
    let start = futures::stream::once(async {
        E::Start {
            partial: AssistantMessage::default(),
        }
    });
    let mapped = start.chain(futures::stream::pending::<AssistantMessageEvent>());

    let signal = crate::options::AbortSignal::new();
    signal.abort(); // pre-aborted: the hang must lose the race to abort.

    let events = block_on(
        drive_with_abort(
            mapped,
            Some(signal),
            RequestMetadata::new("endpoint", FIXTURE_API, "anthropic", "claude"),
        )
        .collect::<Vec<_>>(),
    );
    // A pre-aborted stream must not poll the provider, even if Start is ready.
    assert_eq!(events.len(), 1);
    match events.last().expect("aborted") {
        E::Error { reason, error } => {
            assert_eq!(*reason, StopReason::Aborted);
            assert_eq!(error.api, FIXTURE_API);
            assert_eq!(error.provider, "anthropic");
            assert_eq!(error.model, "claude");
        }
        other => panic!("expected aborted Error, got {other:?}"),
    }
}
