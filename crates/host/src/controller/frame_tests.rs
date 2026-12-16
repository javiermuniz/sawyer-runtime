use super::*;
use proptest::prelude::*;
use sawyer_runtime_messages::{AssistantContent, AssistantMessage, TextContent, ToolCall};
use serde_json::json;

fn operation() -> OperationId {
    OperationId {
        lane: Id("lane".into()),
        owner: 2,
        run: 3,
        sequence: 4,
    }
}
fn model(event: AssistantMessageEvent) -> HostFrame {
    HostFrame::Model {
        operation: operation(),
        event: Box::new(event),
    }
}
fn start() -> HostFrame {
    model(AssistantMessageEvent::Start {
        partial: AssistantMessage {
            timestamp: 123,
            api: "fixture".into(),
            provider: "fixture".into(),
            model: "fixture".into(),
            ..Default::default()
        },
    })
}

#[test]
fn no_started_output_has_no_invented_partial() {
    let mut progress = Progress::new(operation());
    progress.observe(&model(AssistantMessageEvent::TextDelta {
        content_index: 0,
        delta: "out of order".into(),
    }));
    progress.observe(&HostFrame::Tool {
        operation: operation(),
        output: ToolOutput::text("tool progress"),
    });
    let result = progress.interrupted();
    assert!(!result.output_started);
    assert!(result.partial.is_none());
    assert!(!result.reset_supported);
}

#[test]
fn foreign_operations_and_terminal_frames_do_not_replace_visible_partial() {
    let mut progress = Progress::new(operation());
    progress.observe(&start());
    progress.observe(&model(AssistantMessageEvent::TextDelta {
        content_index: 0,
        delta: "visible".into(),
    }));
    let mut foreign = operation();
    foreign.sequence += 1;
    progress.observe(&HostFrame::Model {
        operation: foreign,
        event: Box::new(AssistantMessageEvent::Start {
            partial: AssistantMessage::default(),
        }),
    });
    progress.observe(&model(AssistantMessageEvent::Done {
        reason: StopReason::Stop,
        message: AssistantMessage::default(),
    }));
    let Message::Assistant(message) =
        crate::projection::decode(&progress.interrupted().partial.unwrap()).unwrap()
    else {
        panic!("assistant")
    };
    assert_eq!(
        message.content,
        vec![AssistantContent::Text(TextContent {
            text: "visible".into(),
            text_signature: None
        })]
    );
    assert_eq!(message.timestamp, 123);
    assert_eq!(
        message.error_message.as_deref(),
        Some("model operation interrupted")
    );
    assert_eq!(message.stop_reason, StopReason::Aborted);
}

#[test]
fn completed_call_removes_only_its_raw_argument_fragments() {
    let mut progress = Progress::new(operation());
    progress.observe(&start());
    for i in 0..2 {
        progress.observe(&model(AssistantMessageEvent::ToolcallStart {
            content_index: i,
            id: format!("call-{i}"),
            name: "fixture".into(),
        }));
        progress.observe(&model(AssistantMessageEvent::ToolcallDelta {
            content_index: i,
            delta: "{\"x\":".into(),
        }));
    }
    progress.observe(&model(AssistantMessageEvent::ToolcallEnd {
        content_index: 0,
        tool_call: ToolCall {
            id: "call-0".into(),
            name: "fixture".into(),
            arguments: json!({"x":1}),
            thought_signature: Some("opaque".into()),
        },
    }));
    let partial = progress.interrupted().partial.unwrap();
    assert_eq!(
        partial.metadata[crate::codec::INTERRUPTED_TOOL_ARGUMENTS],
        json!({"1":"{\"x\":"})
    );
    let Message::Assistant(message) = crate::projection::decode(&partial).unwrap() else {
        panic!("assistant")
    };
    let AssistantContent::ToolCall(call) = &message.content[0] else {
        panic!("call")
    };
    assert_eq!(call.arguments, json!({"x":1}));
    assert_eq!(call.thought_signature.as_deref(), Some("opaque"));
}

proptest! {
    #[test]
    fn prop_interruption_keeps_visible_text_and_unfinished_arguments(
        text in prop::collection::vec(".{0,32}", 0..12),
        arguments in prop::collection::vec(".{0,32}", 1..12),
    ) {
        let mut progress = Progress::new(operation());
        progress.observe(&start());
        progress.observe(&model(AssistantMessageEvent::TextStart { content_index: 0 }));
        for delta in &text {
            progress.observe(&model(AssistantMessageEvent::TextDelta { content_index: 0, delta: delta.clone() }));
        }
        progress.observe(&model(AssistantMessageEvent::ToolcallStart { content_index: 1, id: "call".into(), name: "fixture".into() }));
        for delta in &arguments {
            progress.observe(&model(AssistantMessageEvent::ToolcallDelta { content_index: 1, delta: delta.clone() }));
        }
        let result = progress.interrupted();
        prop_assert!(result.output_started);
        prop_assert!(!result.reset_supported);
        let partial = result.partial.unwrap();
        prop_assert_eq!(&partial.id.0, "2:3:4:interrupted");
        prop_assert_eq!(&partial.metadata[crate::codec::INTERRUPTED_TOOL_ARGUMENTS], &json!({"1": arguments.concat()}));
        let Message::Assistant(message) = crate::projection::decode(&partial).unwrap() else { panic!("assistant") };
        prop_assert_eq!(&message.content[0], &AssistantContent::Text(TextContent { text: text.concat(), text_signature: None }));
        let AssistantContent::ToolCall(call) = &message.content[1] else { panic!("call") };
        prop_assert_eq!(&call.arguments, &json!({}));
        prop_assert_eq!(message.timestamp, 123);
    }
}

proptest! {
    #[test]
    fn prop_argument_buffer_move_preserves_closed_open_and_reopened_fragments(
        first in prop::collection::vec(".{0,32}", 1..8),
        later in prop::collection::vec(".{0,32}", 1..8),
        closed in any::<bool>(),
        reopened in any::<bool>(),
    ) {
        let mut progress = Progress::new(operation());
        let mut reference = PartialAccumulator::new();
        let mut feed = |event: AssistantMessageEvent| {
            reference.apply(&event);
            progress.observe(&model(event));
        };
        feed(AssistantMessageEvent::Start { partial: AssistantMessage { timestamp: 123, ..Default::default() } });
        feed(AssistantMessageEvent::ToolcallStart { content_index: 0, id: "call".into(), name: "fixture".into() });
        for delta in &first { feed(AssistantMessageEvent::ToolcallDelta { content_index: 0, delta: delta.clone() }); }
        if closed {
            feed(AssistantMessageEvent::ToolcallEnd { content_index: 0, tool_call: ToolCall { id: "call".into(), name: "fixture".into(), arguments: json!({"done":true}), thought_signature: Some("opaque".into()) } });
        }
        // This malformed continuation is still data: preserve the old raw-map
        // behavior rather than retaining the completed call's earlier prefix.
        if reopened {
            for delta in &later { feed(AssistantMessageEvent::ToolcallDelta { content_index: 0, delta: delta.clone() }); }
        }
        let mut expected = reference.into_message();
        expected.stop_reason = StopReason::Aborted;
        expected.error_message = Some("model operation interrupted".into());
        let raw = progress.interrupted().partial.unwrap();
        prop_assert_eq!(crate::projection::decode(&raw).unwrap(), Message::Assistant(expected));
        if closed && !reopened {
            prop_assert!(!raw.metadata.contains_key(crate::codec::INTERRUPTED_TOOL_ARGUMENTS));
        } else {
            let text = match (closed, reopened) {
                (true,true) => later.concat(),
                (false,true) => first.concat() + &later.concat(),
                _ => first.concat(),
            };
            prop_assert_eq!(&raw.metadata[crate::codec::INTERRUPTED_TOOL_ARGUMENTS], &json!({"0":text}));
        }
    }
}
