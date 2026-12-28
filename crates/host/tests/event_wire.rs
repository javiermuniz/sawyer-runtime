use sawyer_runtime_host::{AgentEvent as E, AgentEventStream};
use sawyer_runtime_interfaces::ToolOutput as AgentToolResult;
use sawyer_runtime_messages::{AssistantMessageEvent, Message};
use serde_json::json;
#[test]
fn all_event_variants_keep_the_native_json_shape() {
    let user: Message =
        serde_json::from_value(json!({"role":"user","content":"input","timestamp":123})).unwrap();
    let tool = serde_json::from_value(json!({"role":"toolResult","toolCallId":"call","toolName":"tool","content":[{"type":"text","text":"result"}],"details":null,"isError":true,"timestamp":456})).unwrap();
    let events = vec![
        E::AgentStart,
        E::RunBlocked {
            reason: "blocked".into(),
        },
        E::RunError {
            error: "failed".into(),
        },
        E::ToolRecoveryRequired {
            tool_call_id: "call".into(),
            tool_name: "tool".into(),
            reason: "lost".into(),
        },
        E::AgentEnd {
            messages: vec![user.clone()],
        },
        E::TurnStart,
        E::TurnEnd {
            message: user.clone(),
            tool_results: vec![tool],
        },
        E::MessageStart {
            message: user.clone(),
        },
        E::MessageUpdate {
            assistant_message_event: Box::new(AssistantMessageEvent::TextDelta {
                content_index: 2,
                delta: "chunk".into(),
            }),
        },
        E::MessageEnd { message: user },
        E::ToolExecutionStart {
            tool_call_id: "call".into(),
            tool_name: "tool".into(),
            args: json!({"path":"x"}),
        },
        E::ToolExecutionUpdate {
            tool_call_id: "call".into(),
            tool_name: "tool".into(),
            args: json!({"path":"x"}),
            partial_result: AgentToolResult::text("partial"),
        },
        E::ToolExecutionEnd {
            tool_call_id: "call".into(),
            tool_name: "tool".into(),
            result: AgentToolResult::text("result"),
            is_error: true,
        },
        E::ToolExecutionSkipped {
            tool_call_id: "call".into(),
            tool_name: "tool".into(),
            cause: sawyer_runtime::protocol::SkipCauseCode::InvalidArguments,
            reason: "invalid".into(),
            is_error: true,
        },
        E::CompactionStart { overflow: true },
        E::Compaction {
            tokens_before: 100,
            tokens_after: 40,
            omitted_messages: 3,
            truncated_items: 2,
        },
        E::CompactionFailed {
            error: "no summary".into(),
        },
        E::Retry {
            attempt: 2,
            max_attempts: 4,
            delay_ms: 1000,
            error_message: "retry".into(),
        },
        E::MaxTurns { max_turns: 5 },
        E::Truncated {
            max_tokens: Some(100),
            has_text: true,
        },
        E::Truncated {
            max_tokens: None,
            has_text: false,
        },
    ];
    assert_eq!(events.len(), 21);
    assert_eq!(
        serde_json::to_string_pretty(&events).unwrap(),
        include_str!("fixtures/agent_events.json").trim_end()
    );
}

#[test]
fn into_messages_keeps_the_last_terminal_value() {
    let message: Message =
        serde_json::from_value(json!({"role":"user","content":"terminal","timestamp":123}))
            .unwrap();
    let stream = AgentEventStream::new(futures::stream::iter(vec![
        E::AgentEnd { messages: vec![] },
        E::MessageStart {
            message: message.clone(),
        },
        E::AgentEnd {
            messages: vec![message.clone()],
        },
    ]));
    assert_eq!(
        futures::executor::block_on(stream.into_messages()),
        vec![message]
    );
}
#[test]
fn into_messages_without_agent_end_is_empty() {
    let stream = AgentEventStream::new(futures::stream::iter(vec![E::AgentStart]));
    assert!(futures::executor::block_on(stream.into_messages()).is_empty());
}
