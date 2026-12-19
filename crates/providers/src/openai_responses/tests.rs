use super::{request, wire};
use crate::event::AssistantMessageEvent as E;
use crate::options::StreamOptions;
use crate::sse::SseContext;
use crate::types::*;
use futures::StreamExt;
use serde_json::{json, Value};

fn model() -> Model {
    serde_json::from_value(json!({"id":"gpt-test","name":"test","api":"openai-responses","provider":"test","baseUrl":"http://localhost","reasoning":true,"input":["text"],"cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},"contextWindow":10000,"maxTokens":1000})).unwrap()
}
fn items() -> Vec<Value> {
    vec![
        json!({"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"Plan"}],"encrypted_content":"synthetic-placeholder"}),
        json!({"type":"message","id":"msg_1","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"héllo"}]}),
        json!({"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":"{ \"path\": \"a\" }","status":"completed"}),
    ]
}
async fn run(events: Vec<Value>, split: usize) -> Vec<crate::event::AssistantMessageEvent> {
    let data = events
        .iter()
        .map(|e| {
            format!(
                "event: {}\r\ndata: {e}\r\n\r\n",
                e["type"].as_str().unwrap()
            )
        })
        .collect::<String>();
    let chunks = data
        .as_bytes()
        .chunks(split)
        .map(|b| Ok(b.to_vec()))
        .collect::<Vec<_>>();
    wire::map(
        futures::stream::iter(chunks),
        SseContext {
            api: "fixture-api".into(),
            provider: "test".into(),
            requested_model: "gpt-test".into(),
        },
        "http://localhost/v1/responses".into(),
    )
    .collect()
    .await
}
#[tokio::test]
async fn final_output_is_lossless_for_every_byte_boundary() {
    for split in 1..90 {
        let events = run(vec![json!({"type":"response.completed","response":{"id":"resp","model":"resolved","status":"completed","output":items(),"usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":30},"output_tokens":20,"output_tokens_details":{"reasoning_tokens":10},"total_tokens":120}}})],split).await;
        let message = events.last().unwrap().final_message().unwrap();
        assert_eq!(message.stop_reason, StopReason::ToolUse);
        assert_eq!(message.responses_replay.as_ref().unwrap().items, items());
        assert_eq!(message.usage.input, 70);
        assert_eq!(message.usage.output, 20);
        let body = request::build(
            &model(),
            &Context {
                messages: vec![Message::Assistant(message.clone())],
                ..Default::default()
            },
            &StreamOptions::default(),
            None,
            "http://localhost/v1/responses",
        );
        assert_eq!(&body["input"].as_array().unwrap()[..3], items());
        assert_eq!(body["input"][3]["call_id"], "call_1");
    }
}
#[test]
fn request_keeps_only_first_matching_result_and_fills_missing_calls() {
    let calls = |ids: &[&str], stop_reason| {
        Message::Assistant(AssistantMessage {
            content: ids
                .iter()
                .map(|id| {
                    AssistantContent::ToolCall(ToolCall {
                        id: (*id).into(),
                        name: "read".into(),
                        arguments: json!({}),
                        thought_signature: None,
                    })
                })
                .collect(),
            stop_reason,
            ..Default::default()
        })
    };
    let result = |id: &str, text: &str| {
        Message::ToolResult(ToolResultMessage {
            tool_call_id: id.into(),
            tool_name: "read".into(),
            content: vec![InputContent::Text(TextContent {
                text: text.into(),
                text_signature: None,
            })],
            details: None,
            is_error: false,
            timestamp: 0,
        })
    };
    let context = Context {
        messages: vec![
            result("a", "early"),
            calls(&["a", "b"], StopReason::ToolUse),
            result("a", "first"),
            result("a", "duplicate"),
            Message::User(UserMessage {
                content: UserContent::Text("next".into()),
                timestamp: 0,
            }),
            result("b", "late"),
            calls(&["c"], StopReason::Aborted),
            result("c", "aborted"),
        ],
        ..Default::default()
    };
    let body = request::build(
        &model(),
        &context,
        &StreamOptions::default(),
        None,
        "endpoint",
    );
    assert_eq!(
        body["input"],
        json!([
            {"type":"function_call","call_id":"a","name":"read","arguments":"{}"},
            {"type":"function_call","call_id":"b","name":"read","arguments":"{}"},
            {"type":"function_call_output","call_id":"a","output":[{"type":"input_text","text":"first"}]},
            {"type":"function_call_output","call_id":"b","output":[{"type":"input_text","text":"No result provided"}]},
            {"role":"user","content":[{"type":"input_text","text":"next"}]},
        ])
    );
}

#[tokio::test]
async fn incomplete_never_releases_tool_calls() {
    let events = run(vec![json!({"type":"response.output_item.done","output_index":0,"item":items()[2]}),json!({"type":"response.incomplete","response":{"output":items(),"incomplete_details":{"reason":"max_output_tokens"}}})],1).await;
    assert!(!events
        .iter()
        .any(|e| matches!(e, crate::event::AssistantMessageEvent::ToolcallEnd { .. })));
    let message = events.last().unwrap().final_message().unwrap();
    assert_eq!(message.stop_reason, StopReason::Error);
    assert_eq!(
        message.failure.as_ref().unwrap().class,
        FailureClass::OutputLimit
    );
    assert!(message.responses_replay.is_none());
    assert!(!message
        .content
        .iter()
        .any(|c| matches!(c, AssistantContent::ToolCall(_))));
}
#[tokio::test]
async fn only_the_structured_incomplete_token_reason_is_an_output_limit() {
    for event in [
        json!({"type":"response.incomplete","response":{"incomplete_details":{"reason":"content_filter"}}}),
        json!({"type":"response.incomplete","response":{"error":{"message":"max_output_tokens"}}}),
        json!({"type":"response.failed","response":{"incomplete_details":{"reason":"max_output_tokens"}}}),
    ] {
        let events = run(vec![event], 1).await;
        let message = events.last().unwrap().final_message().unwrap();
        assert_eq!(message.stop_reason, StopReason::Error);
        assert_eq!(
            message.failure.as_ref().unwrap().class,
            FailureClass::Permanent
        );
    }
}

#[tokio::test]
async fn replay_requires_identity_and_unchanged_projection() {
    let events = run(
        vec![json!({"type":"response.completed","response":{"output":items()}})],
        7,
    )
    .await;
    let original = events.last().unwrap().final_message().unwrap();
    for variant in 0..6 {
        let mut message = original.clone();
        match variant {
            0 => message.api = "other".into(),
            1 => message.provider = "other".into(),
            2 => message.model = "other".into(),
            3 => message.responses_replay.as_mut().unwrap().endpoint = "other".into(),
            4 => message.responses_replay.as_mut().unwrap().version = 2,
            _ => {
                message.content.remove(0);
            }
        }
        let body = request::build(
            &model(),
            &Context {
                messages: vec![Message::Assistant(message)],
                ..Default::default()
            },
            &StreamOptions::default(),
            None,
            "http://localhost/v1/responses",
        );
        assert!(!body.to_string().contains("synthetic-placeholder"));
        assert!(!body.to_string().contains("fc_1"));
        assert!(body.to_string().contains("call_1"));
    }
}

#[tokio::test]
async fn active_visible_item_streams_before_item_done() {
    for reasoning in [false, true] {
        let (item, delta) = if reasoning {
            (
                json!({"type":"reasoning","summary":[]}),
                json!({"type":"response.reasoning_summary_text.delta","output_index":1,"summary_index":0,"delta":"Plan"}),
            )
        } else {
            (
                json!({"type":"message","content":[]}),
                json!({"type":"response.output_text.delta","output_index":1,"content_index":0,"delta":"Plan"}),
            )
        };
        let (sender, receiver) = futures::channel::mpsc::unbounded();
        let stream = wire::map(
            receiver,
            SseContext {
                api: "fixture-api".into(),
                provider: "test".into(),
                requested_model: "gpt-test".into(),
            },
            "endpoint".into(),
        );
        futures::pin_mut!(stream);
        for event in [
            json!({"type":"response.output_item.done","output_index":0,"item":items()[1]}),
            json!({"type":"response.output_item.added","output_index":1,"item":item}),
            delta,
        ] {
            sender
                .unbounded_send(Ok(format!("data: {event}\n\n").into_bytes()))
                .unwrap();
        }
        // Keep the input open without sending item.done or response.completed.
        let observed = tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while let Some(event) = stream.next().await {
                match event {
                    E::TextDelta {
                        content_index: 1,
                        delta,
                        ..
                    } if !reasoning => return delta,
                    E::ThinkingDelta {
                        content_index: 1,
                        delta,
                        ..
                    } if reasoning => return delta,
                    _ => {}
                }
            }
            panic!("stream ended before the active delta")
        })
        .await
        .expect("active delta must not wait for item.done");
        assert_eq!(observed, "Plan");
    }
}

#[tokio::test]
async fn unfinished_predecessor_can_append_parts_without_shifting_later_items() {
    let first = json!({"type":"message","content":[
        {"type":"output_text","text":"first"},
        {"type":"output_text","text":""},
        {"type":"output_text","text":"last"}
    ]});
    let events = run(vec![
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","content":[]}}),
        json!({"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"first"}),
        json!({"type":"response.output_item.done","output_index":1,"item":items()[0]}),
        json!({"type":"response.output_text.delta","output_index":0,"content_index":2,"delta":"last"}),
        json!({"type":"response.output_item.done","output_index":0,"item":first}),
        json!({"type":"response.completed","response":{"output":[first,items()[0]]}}),
    ], 1).await;
    assert_event_indices(&events);
    assert_eq!(
        events.last().unwrap().final_message().unwrap().stop_reason,
        StopReason::Stop
    );
    assert!(events.iter().any(
        |event| matches!(event, E::ThinkingDelta { content_index: 3, delta, .. } if delta == "Plan")
    ));
}

#[tokio::test]
async fn ordered_items_and_terminal_output_do_not_duplicate() {
    let events=run(vec![
        json!({"type":"response.created","response":{"id":"resp"}}),
        json!({"type":"response.output_item.added","output_index":1,"item":{"type":"message","content":[]}}),
        json!({"type":"response.output_text.delta","output_index":1,"content_index":0,"delta":"hé"}),
        json!({"type":"response.output_text.delta","output_index":1,"content_index":0,"delta":"llo"}),
        json!({"type":"response.output_item.done","output_index":2,"item":items()[2]}),
        json!({"type":"response.output_item.done","output_index":0,"item":items()[0]}),
        json!({"type":"response.output_item.done","output_index":1,"item":items()[1]}),
        json!({"type":"response.completed","response":{"output":items()}}),
    ],1).await;
    assert_eq!(
        events.last().unwrap().final_message().unwrap().content,
        wire::project(&items()).unwrap()
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, crate::event::AssistantMessageEvent::ToolcallEnd { .. }))
            .count(),
        1
    );
    let mut so_far = crate::PartialAccumulator::new();
    for event in events.iter().filter(|e| !e.is_terminal()) {
        so_far.apply(event);
        assert!(!serde_json::to_string(&so_far.message().content)
            .unwrap()
            .contains("synthetic-placeholder"));
    }
}

#[tokio::test]
async fn truncated_and_failed_streams_are_structured_errors() {
    for events in [
        vec![],
        vec![
            json!({"type":"response.failed","response":{"error":{"code":"server_error","message":"failed"}}}),
        ],
        vec![json!({"type":"error","code":"rate_limit_exceeded","message":"limited"})],
    ] {
        let events = run(events, 1).await;
        let message = events.last().unwrap().final_message().unwrap();
        assert_eq!(message.api, api::OPENAI_RESPONSES);
        assert_eq!(message.stop_reason, StopReason::Error);
        assert!(message.failure.is_some());
        assert!(message.responses_replay.is_none());
    }
}

#[tokio::test]
async fn multiline_data_is_supported() {
    let data=b"data: {\"type\":\"response.completed\",\n data: ignored\ndata: \"response\":{\"output\":[]}}\n\n";
    let events: Vec<_> = wire::map(
        futures::stream::iter(data.iter().map(|b| Ok(vec![*b])).collect::<Vec<_>>()),
        SseContext {
            api: "fixture-api".into(),
            provider: "test".into(),
            requested_model: "test".into(),
        },
        "endpoint".into(),
    )
    .collect()
    .await;
    assert_eq!(
        events.last().unwrap().final_message().unwrap().stop_reason,
        StopReason::Stop
    );
}

#[test]
fn tool_results_are_unique_and_missing_results_are_synthesized() {
    let call = wire::project(&items()[2..]).unwrap();
    let result = ToolResultMessage {
        tool_call_id: "call_1".into(),
        tool_name: "read".into(),
        content: vec![InputContent::Text(TextContent {
            text: "result".into(),
            ..Default::default()
        })],
        details: None,
        is_error: false,
        timestamp: 0,
    };
    let mut dangling = result.clone();
    dangling.tool_call_id = "dangling".into();
    for with_result in [false, true] {
        let mut messages = vec![
            Message::ToolResult(dangling.clone()),
            Message::Assistant(AssistantMessage {
                content: call.clone(),
                ..Default::default()
            }),
        ];
        if with_result {
            messages.extend([
                Message::ToolResult(result.clone()),
                Message::ToolResult(result.clone()),
            ]);
        }
        let body = request::build(
            &model(),
            &Context {
                messages,
                ..Default::default()
            },
            &StreamOptions::default(),
            None,
            "endpoint",
        );
        let input = body["input"].as_array().unwrap();
        assert_eq!(input.len(), 2);
        assert_eq!(input[1]["call_id"], "call_1");
        assert_eq!(input[1]["type"], "function_call_output");
    }
}

#[tokio::test]
async fn malformed_or_partial_arguments_fail_closed() {
    for arguments in ["{", "", "not json", "null", "[]", "1", "\"text\""] {
        let mut item = items()[2].clone();
        item["arguments"] = json!(arguments);
        let events = run(
            vec![json!({"type":"response.completed","response":{"output":[item]}})],
            3,
        )
        .await;
        assert_eq!(
            events.last().unwrap().final_message().unwrap().stop_reason,
            StopReason::Error
        );
        assert!(!events
            .iter()
            .any(|e| matches!(e, crate::event::AssistantMessageEvent::ToolcallEnd { .. })));
    }
}

#[tokio::test]
async fn prop_stable_indices_and_text_are_published_once() {
    for output in [vec![items()[2].clone(), items()[1].clone()], items()] {
        for split in 1..40 {
            let mut input =
                vec![json!({"type":"response.output_item.done","output_index":1,"item":output[1]})];
            input.push(
                json!({"type":"response.output_item.done","output_index":0,"item":output[0]}),
            );
            input.push(json!({"type":"response.completed","response":{"output":output}}));
            let events = run(input, split).await;
            assert_event_indices(&events);
        }
    }
}

fn assert_event_indices(events: &[E]) {
    let mut starts = std::collections::BTreeMap::new();
    let mut ends = std::collections::BTreeMap::new();
    let mut text = std::collections::BTreeMap::<usize, String>::new();
    for event in events {
        let start = match event {
            E::TextStart { content_index, .. } => Some((*content_index, "text")),
            E::ThinkingStart { content_index, .. } => Some((*content_index, "thinking")),
            E::ToolcallStart { content_index, .. } => Some((*content_index, "tool")),
            _ => None,
        };
        if let Some((index, kind)) = start {
            assert!(starts.insert(index, kind).is_none());
        }
        let end = match event {
            E::TextEnd {
                content_index,
                content,
                ..
            } => {
                assert_eq!(
                    text.get(content_index).map(String::as_str).unwrap_or(""),
                    content
                );
                Some((*content_index, "text"))
            }
            E::ThinkingEnd { content_index, .. } => Some((*content_index, "thinking")),
            E::ToolcallEnd { content_index, .. } => Some((*content_index, "tool")),
            E::TextDelta {
                content_index,
                delta,
                ..
            } => {
                text.entry(*content_index).or_default().push_str(delta);
                None
            }
            _ => None,
        };
        if let Some((index, kind)) = end {
            assert!(ends.insert(index, kind).is_none());
        }
    }
    assert_eq!(starts, ends);
    assert_eq!(events.iter().filter(|e| e.is_terminal()).count(), 1);
}

#[tokio::test]
async fn published_content_cannot_be_replaced_or_removed() {
    for final_text in [Some("different"), Some("hé"), None, Some("héllo suffix")] {
        let output = final_text
            .map(|text| json!({"type":"message","content":[{"type":"output_text","text":text}]}))
            .into_iter()
            .collect::<Vec<_>>();
        let events = run(
            vec![
                json!({"type":"response.output_item.done","output_index":0,"item":items()[1]}),
                json!({"type":"response.completed","response":{"output":output}}),
            ],
            3,
        )
        .await;
        let message = events.last().unwrap().final_message().unwrap();
        assert_eq!(
            message.stop_reason,
            if final_text == Some("héllo suffix") {
                StopReason::Stop
            } else {
                StopReason::Error
            }
        );
    }
}

#[tokio::test]
async fn unsupported_outputs_and_duplicate_calls_fail_closed() {
    for output in [
        vec![json!({"type":"web_search_call"})],
        vec![items()[2].clone(), items()[2].clone()],
    ] {
        let events = run(
            vec![json!({"type":"response.completed","response":{"output":output}})],
            7,
        )
        .await;
        assert_eq!(
            events.last().unwrap().final_message().unwrap().stop_reason,
            StopReason::Error
        );
        assert!(!events
            .iter()
            .any(|e| matches!(e, E::ToolcallStart { .. } | E::ToolcallEnd { .. })));
    }
}

#[tokio::test]
async fn refusal_is_visible() {
    let events = run(vec![
        json!({"type":"response.output_item.added","output_index":0,"item":{"type":"message","content":[]}}),
        json!({"type":"response.refusal.delta","output_index":0,"content_index":0,"delta":"No"}),
        json!({"type":"response.completed","response":{"output":[{"type":"message","content":[{"type":"refusal","refusal":"No"}]}]}}),
    ], 1).await;
    let message = events.last().unwrap().final_message().unwrap();
    assert!(matches!(&message.content[..], [AssistantContent::Text(t)] if t.text == "No"));
    assert_event_indices(&events);
}

#[tokio::test]
async fn eof_flushes_final_json_and_rejects_malformed_json() {
    for (data, expected) in [
        (
            "data: {\"type\":\"response.completed\",\"response\":{\"output\":[]}}",
            StopReason::Stop,
        ),
        ("data: {broken", StopReason::Error),
    ] {
        let events: Vec<_> = wire::map(
            futures::stream::iter(vec![Ok(data.as_bytes().to_vec())]),
            SseContext {
                api: "fixture-api".into(),
                provider: "test".into(),
                requested_model: "test".into(),
            },
            "endpoint".into(),
        )
        .collect()
        .await;
        assert_eq!(
            events.last().unwrap().final_message().unwrap().stop_reason,
            expected
        );
    }
}

#[tokio::test]
async fn completion_without_output_requires_done_items() {
    for done in [false, true] {
        let events = run(vec![json!({"type":if done { "response.output_item.done" } else { "response.output_item.added" },"output_index":0,"item":items()[1]}), json!({"type":"response.completed","response":{}})], 2).await;
        assert_eq!(
            events.last().unwrap().final_message().unwrap().stop_reason,
            if done {
                StopReason::Stop
            } else {
                StopReason::Error
            }
        );
    }
}

#[tokio::test]
async fn usage_survives_error_and_terminal_is_unique() {
    for kind in ["response.completed", "response.failed"] {
        let events = run(vec![json!({"type":kind,"response":{"output":[],"usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":20,"cache_write_tokens":10},"output_tokens":5}}}), json!({"type":"response.completed","response":{"output":[]}})], 3).await;
        let message = events.last().unwrap().final_message().unwrap();
        assert_eq!(message.usage.input, 70);
        assert_eq!(message.usage.cache_write, 10);
        assert_eq!(message.usage.total_tokens, 105);
        assert_eq!(events.iter().filter(|e| e.is_terminal()).count(), 1);
    }
}

#[tokio::test]
async fn large_replay_roundtrip_requires_consistent_projection() {
    let text = "é".repeat(32 * 1024);
    let output = vec![json!({"type":"message","content":[{"type":"output_text","text":text}]})];
    let events = run(
        vec![
            json!({"type":"response.output_item.done","output_index":0,"item":output[0]}),
            json!({"type":"response.completed","response":{"output":output}}),
        ],
        1023,
    )
    .await;
    assert_event_indices(&events);
    let mut so_far = crate::PartialAccumulator::new();
    for event in events.iter().filter(|e| !e.is_terminal()) {
        so_far.apply(event);
        assert!(so_far.message().responses_replay.is_none());
    }
    let original = events.last().unwrap().final_message().unwrap();
    assert_eq!(original.responses_replay.as_ref().unwrap().items, output);
    for stale in [false, true] {
        let mut message = original.clone();
        if stale {
            let AssistantContent::Text(t) = &mut message.content[0] else {
                panic!("expected text")
            };
            t.text = "edited".into();
        }
        let body = request::build(
            &model(),
            &Context {
                messages: vec![Message::Assistant(message)],
                ..Default::default()
            },
            &StreamOptions::default(),
            None,
            "http://localhost/v1/responses",
        );
        if stale {
            assert!(!body.to_string().contains(&text));
            assert!(body.to_string().contains("edited"));
        } else {
            assert_eq!(body["input"][0], output[0]);
        }
    }
}

#[tokio::test]
async fn opaque_reasoning_only_is_valid() {
    let events = run(vec![json!({"type":"response.completed","response":{"output":[{"type":"reasoning","summary":[],"encrypted_content":"opaque"}]}})], 1).await;
    let message = events.last().unwrap().final_message().unwrap();
    assert_eq!(message.stop_reason, StopReason::Stop);
    assert!(message.content.is_empty());
    assert!(message.responses_replay.is_some());
}

#[test]
fn request_is_stateless_and_uses_native_tools() {
    let body = request::build(
        &model(),
        &Context {
            system_prompt: Some("system".into()),
            tools: Some(vec![Tool {
                name: "read".into(),
                description: "Read".into(),
                parameters: json!({"type":"object"}),
            }]),
            ..Default::default()
        },
        &StreamOptions {
            max_tokens: Some(17),
            session_id: Some("session".into()),
            ..Default::default()
        },
        Some(ThinkingLevel::Xhigh),
        "http://localhost/v1/responses",
    );
    assert_eq!(body["store"], false);
    assert_eq!(body["input"][0]["role"], "developer");
    assert_eq!(body["tools"][0]["strict"], false);
    assert_eq!(body["reasoning"]["effort"], "xhigh");
    assert_eq!(body["max_output_tokens"], 17);
    assert_eq!(body["prompt_cache_key"], "session");
    assert!(body.get("previous_response_id").is_none());
}
