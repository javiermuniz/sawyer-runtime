use futures::executor::block_on;
use proptest::prelude::*;
use sawyer_runtime_messages::*;
use serde_json::{json, Value};

fn text() -> impl Strategy<Value = String> {
    prop::collection::vec(any::<char>(), 0..48).prop_map(|chars| chars.into_iter().collect())
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn prop_complete_json_agrees_with_strict_parser(s in text(), n in any::<i64>(), b in any::<bool>()) {
        let expected=json!({"s":s,"nested":[n,b,null,{"escaped":"\n\t\\\""}]});
        let encoded=serde_json::to_string(&expected).unwrap();
        prop_assert_eq!(json_partial::parse_streaming_json(Some(&encoded)), expected.clone());
        prop_assert_eq!(json_partial::parse_json_with_repair::<Value>(&encoded).unwrap(), expected);
    }
    #[test]
    fn prop_unicode_prefixes_do_not_panic(s in text(), take in 0usize..64) {
        let prefix: String=s.chars().take(take).collect();
        let _=json_partial::parse_streaming_json(Some(&prefix));
        let _=json_partial::parse_json_with_repair::<Value>(&prefix);
    }
    #[test]
    fn prop_supported_schema_coercion_matches_generated_values(n in 0u32..100000, b in any::<bool>(), spelling in any::<bool>()) {
        let tool=Tool{name:"fixture".into(),description:String::new(),parameters:json!({
            "type":"object","required":["n","b"],"properties":{
            "n":{"type":"integer"},"b":{"type":"boolean"},"tag":{"type":"string","default":"default"}}})};
        let call=ToolCall{id:"call".into(),name:"fixture".into(),arguments:json!({
            "n":if spelling {json!(n.to_string())} else {json!(n)},
            "b":if spelling {json!(b.to_string())} else {json!(b)}}),thought_signature:None};
        // The generator owns the expected typed values and default. It does not
        // call the validator's coercion or schema walker to produce its oracle.
        prop_assert_eq!(validate_tool_arguments(&tool,&call).unwrap(), json!({"n":n,"b":b,"tag":"default"}));
        let invalid=ToolCall{arguments:json!({"n":[],"b":b}),..call};
        prop_assert!(validate_tool_arguments(&tool,&invalid).is_err());
    }
    #[test]
    fn prop_text_event_chunks_fold_in_order(chunks in prop::collection::vec(text(),0..12)) {
        let expected=chunks.concat();
        let mut accumulator=PartialAccumulator::new();
        accumulator.apply(&AssistantMessageEvent::Start{partial:AssistantMessage::default()});
        accumulator.apply(&AssistantMessageEvent::TextStart{content_index:0});
        for delta in chunks { accumulator.apply(&AssistantMessageEvent::TextDelta{content_index:0,delta}); }
        let message=accumulator.into_message();
        prop_assert_eq!(message.content,vec![AssistantContent::Text(TextContent{text:expected,text_signature:None})]);
    }
}

#[test]
fn eof_preserves_partial_text_and_returns_an_error() {
    let stream = AssistantMessageEventStream::new(futures::stream::iter(vec![
        AssistantMessageEvent::Start {
            partial: AssistantMessage {
                response_id: Some("response".into()),
                ..Default::default()
            },
        },
        AssistantMessageEvent::TextStart { content_index: 0 },
        AssistantMessageEvent::TextDelta {
            content_index: 0,
            delta: "partial".into(),
        },
    ]));
    let message = block_on(stream.into_message());
    assert_eq!(message.stop_reason, StopReason::Error);
    assert_eq!(message.response_id.as_deref(), Some("response"));
    assert_eq!(
        message.content,
        vec![AssistantContent::Text(TextContent {
            text: "partial".into(),
            text_signature: None
        })]
    );
    assert_eq!(
        message.error_message.as_deref(),
        Some("stream ended without a terminal event")
    );
}
#[test]
fn terminal_message_replaces_partial_header_and_content() {
    let final_message = AssistantMessage {
        response_id: Some("final".into()),
        content: vec![AssistantContent::Thinking(ThinkingContent {
            thinking: "final thinking".into(),
            thinking_signature: Some("opaque".into()),
            redacted: Some(false),
        })],
        ..Default::default()
    };
    let stream = AssistantMessageEventStream::new(futures::stream::iter(vec![
        AssistantMessageEvent::Start {
            partial: AssistantMessage {
                response_id: Some("partial".into()),
                ..Default::default()
            },
        },
        AssistantMessageEvent::Done {
            reason: StopReason::Stop,
            message: final_message.clone(),
        },
    ]));
    assert_eq!(block_on(stream.into_message()), final_message);
}
