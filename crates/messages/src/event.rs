//! Streaming event protocol: [`AssistantMessageEvent`].
//!
//! A provider stream emits `Start`, then incremental `*_start`, `*_delta`, and
//! `*_end` events per content block.
//! It finishes with `Done` (final successful message) or `Error` (final message
//! with `stop_reason` `Error` or `Aborted` and an `error_message`).
//!
//! Only `Start` carries a snapshot (the empty message with its header fields).
//! Each later event carries only the new delta to avoid quadratic copying.
//! Consumers that need the accumulated message feed events into a [`PartialAccumulator`].

use serde::{Deserialize, Serialize};
use serde_json::json;

use crate::json_partial::parse_streaming_json;
use crate::types::{
    AssistantContent, AssistantMessage, StopReason, TextContent, ThinkingContent, ToolCall,
};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[non_exhaustive]
pub enum AssistantMessageEvent {
    /// The message header (api, provider, model), with no content yet.
    Start { partial: AssistantMessage },
    #[serde(rename_all = "camelCase")]
    TextStart { content_index: usize },
    #[serde(rename_all = "camelCase")]
    TextDelta { content_index: usize, delta: String },
    #[serde(rename_all = "camelCase")]
    TextEnd {
        content_index: usize,
        content: String,
    },
    #[serde(rename_all = "camelCase")]
    ThinkingStart { content_index: usize },
    #[serde(rename_all = "camelCase")]
    ThinkingDelta { content_index: usize, delta: String },
    #[serde(rename_all = "camelCase")]
    ThinkingEnd {
        content_index: usize,
        content: String,
    },
    /// A tool call opened. `id` and `name` are what the provider sent so far.
    /// `ToolcallEnd` carries the final values.
    #[serde(rename_all = "camelCase")]
    ToolcallStart {
        content_index: usize,
        #[serde(default)]
        id: String,
        #[serde(default)]
        name: String,
    },
    /// A fragment of the call's JSON arguments text.
    #[serde(rename_all = "camelCase")]
    ToolcallDelta { content_index: usize, delta: String },
    #[serde(rename_all = "camelCase")]
    ToolcallEnd {
        content_index: usize,
        tool_call: ToolCall,
    },
    Done {
        reason: StopReason,
        message: AssistantMessage,
    },
    Error {
        reason: StopReason,
        error: AssistantMessage,
    },
}

impl AssistantMessageEvent {
    /// The final message carried by terminal (`Done`/`Error`) events.
    pub fn final_message(&self) -> Option<&AssistantMessage> {
        match self {
            AssistantMessageEvent::Done { message, .. } => Some(message),
            AssistantMessageEvent::Error { error, .. } => Some(error),
            _ => None,
        }
    }

    /// Take the final message out of a terminal event, with no copy.
    pub fn into_final_message(self) -> Option<AssistantMessage> {
        match self {
            AssistantMessageEvent::Done { message, .. } => Some(message),
            AssistantMessageEvent::Error { error, .. } => Some(error),
            _ => None,
        }
    }

    /// Whether this is a terminal event (`Done` or `Error`).
    pub fn is_terminal(&self) -> bool {
        matches!(
            self,
            AssistantMessageEvent::Done { .. } | AssistantMessageEvent::Error { .. }
        )
    }
}

/// Rebuilds the message so far from a stream's events.
///
/// The result has the content that the events carried. Fields that only the
/// final message has (signatures, usage, the stop reason) stay at the values of
/// the `Start` header until a terminal event replaces the whole message.
#[derive(Clone, Debug, Default)]
pub struct PartialAccumulator {
    message: AssistantMessage,
    /// The JSON arguments text of each tool call so far, by content index.
    tool_args: Vec<String>,
    parse_arguments: bool,
}

impl PartialAccumulator {
    pub fn new() -> Self {
        Self::default()
    }

    /// Parse unfinished JSON tool-call arguments after each `ToolcallDelta`.
    /// Each parse reads all accumulated argument text so far.
    /// Without this option, call arguments stay `{}` until `ToolcallEnd`.
    pub fn with_streaming_arguments(mut self) -> Self {
        self.parse_arguments = true;
        self
    }

    /// Start again from a message header (the `Start` snapshot).
    pub fn reset(&mut self, header: &AssistantMessage) {
        self.message = header.clone();
        self.tool_args.clear();
    }

    /// The message so far.
    pub fn message(&self) -> &AssistantMessage {
        &self.message
    }

    pub fn into_message(self) -> AssistantMessage {
        self.message
    }

    /// Consume the fold and move its raw argument buffers out, indexed by
    /// content position. Buffers include completed calls; the caller tracks
    /// which calls remain open. This preserves unfinished text without a
    /// second accumulating copy and does not change `into_message`.
    pub fn into_message_with_argument_text(self) -> (AssistantMessage, Vec<String>) {
        (self.message, self.tool_args)
    }

    /// Make `content[index]` exist. Providers number blocks 0, 1, 2 in order,
    /// so the padding runs only for an event that came without its start.
    fn slot(&mut self, index: usize, make: impl Fn() -> AssistantContent) -> &mut AssistantContent {
        while self.message.content.len() <= index {
            self.message.content.push(make());
        }
        &mut self.message.content[index]
    }

    fn args_buf(&mut self, index: usize) -> &mut String {
        if self.tool_args.len() <= index {
            self.tool_args.resize(index + 1, String::new());
        }
        &mut self.tool_args[index]
    }

    pub fn apply(&mut self, event: &AssistantMessageEvent) {
        use AssistantMessageEvent as E;
        let text = || AssistantContent::Text(TextContent::default());
        let thinking = || AssistantContent::Thinking(ThinkingContent::default());
        let call = || {
            AssistantContent::ToolCall(ToolCall {
                id: String::new(),
                name: String::new(),
                arguments: json!({}),
                thought_signature: None,
            })
        };
        match event {
            E::Start { partial } => self.reset(partial),
            E::TextStart { content_index } => {
                self.slot(*content_index, text);
            }
            E::TextDelta {
                content_index,
                delta,
            } => {
                if let AssistantContent::Text(block) = self.slot(*content_index, text) {
                    block.text.push_str(delta);
                }
            }
            E::TextEnd {
                content_index,
                content,
            } => {
                if let AssistantContent::Text(block) = self.slot(*content_index, text) {
                    block.text.clone_from(content);
                }
            }
            E::ThinkingStart { content_index } => {
                self.slot(*content_index, thinking);
            }
            E::ThinkingDelta {
                content_index,
                delta,
            } => {
                if let AssistantContent::Thinking(block) = self.slot(*content_index, thinking) {
                    block.thinking.push_str(delta);
                }
            }
            E::ThinkingEnd {
                content_index,
                content,
            } => {
                if let AssistantContent::Thinking(block) = self.slot(*content_index, thinking) {
                    block.thinking.clone_from(content);
                }
            }
            E::ToolcallStart {
                content_index,
                id,
                name,
            } => {
                if let AssistantContent::ToolCall(block) = self.slot(*content_index, call) {
                    block.id.clone_from(id);
                    block.name.clone_from(name);
                }
            }
            E::ToolcallDelta {
                content_index,
                delta,
            } => {
                self.args_buf(*content_index).push_str(delta);
                if self.parse_arguments {
                    let parsed = parse_streaming_json(Some(&self.tool_args[*content_index]));
                    if let AssistantContent::ToolCall(block) = self.slot(*content_index, call) {
                        block.arguments = parsed;
                    }
                } else {
                    self.slot(*content_index, call);
                }
            }
            E::ToolcallEnd {
                content_index,
                tool_call,
            } => {
                *self.slot(*content_index, call) = AssistantContent::ToolCall(tool_call.clone());
            }
            E::Done { message, .. } => self.message = message.clone(),
            E::Error { error, .. } => self.message = error.clone(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn consuming_argument_reader_moves_open_and_closed_buffers_without_changing_message() {
        let mut fold = PartialAccumulator::new();
        fold.apply(&AssistantMessageEvent::Start {
            partial: AssistantMessage {
                timestamp: 123,
                ..Default::default()
            },
        });
        for index in 0..2 {
            fold.apply(&AssistantMessageEvent::ToolcallStart {
                content_index: index,
                id: format!("call-{index}"),
                name: "fixture".into(),
            });
            fold.apply(&AssistantMessageEvent::ToolcallDelta {
                content_index: index,
                delta: format!("{{\"field{index}\":"),
            });
        }
        fold.apply(&AssistantMessageEvent::ToolcallEnd {
            content_index: 0,
            tool_call: ToolCall {
                id: "call-0".into(),
                name: "fixture".into(),
                arguments: json!({"field0": 1}),
                thought_signature: Some("opaque".into()),
            },
        });
        let expected = fold.clone().into_message();
        let pointers: Vec<_> = fold.tool_args.iter().map(|text| text.as_ptr()).collect();
        let (message, text) = fold.into_message_with_argument_text();
        assert_eq!(message, expected);
        assert_eq!(text, ["{\"field0\":", "{\"field1\":"]);
        assert_eq!(
            text.iter().map(|text| text.as_ptr()).collect::<Vec<_>>(),
            pointers
        );
    }

    #[test]
    fn tags_and_fields_serialize_as_expected() {
        let partial = AssistantMessage::default();

        let delta = AssistantMessageEvent::TextDelta {
            content_index: 2,
            delta: "hi".to_string(),
        };
        let value = serde_json::to_value(&delta).expect("serialize");
        assert_eq!(value["type"], json!("text_delta"));
        assert_eq!(value["contentIndex"], json!(2));
        assert_eq!(value["delta"], json!("hi"));
        let back: AssistantMessageEvent = serde_json::from_value(value).expect("round trip");
        assert_eq!(back, delta);

        let end = AssistantMessageEvent::ToolcallEnd {
            content_index: 0,
            tool_call: ToolCall {
                id: "tc".to_string(),
                name: "read".to_string(),
                arguments: json!({ "path": "a" }),
                thought_signature: None,
            },
        };
        let value = serde_json::to_value(&end).expect("serialize");
        assert_eq!(value["type"], json!("toolcall_end"));
        assert_eq!(value["toolCall"]["name"], json!("read"));

        let done = AssistantMessageEvent::Done {
            reason: StopReason::Stop,
            message: partial,
        };
        let value = serde_json::to_value(&done).expect("serialize");
        assert_eq!(value["type"], json!("done"));
        assert_eq!(value["reason"], json!("stop"));
    }

    /// Events from RPC clients or stored sessions can include an extra `partial` field.
    /// Deserialization ignores that field and still succeeds.
    #[test]
    fn reads_events_that_carry_a_partial() {
        let value = json!({
            "type": "text_delta", "contentIndex": 1, "delta": "x",
            "partial": serde_json::to_value(AssistantMessage::default()).expect("serialize"),
        });
        let event: AssistantMessageEvent = serde_json::from_value(value).expect("read");
        assert_eq!(
            event,
            AssistantMessageEvent::TextDelta {
                content_index: 1,
                delta: "x".to_string()
            }
        );
        let value = json!({ "type": "toolcall_start", "contentIndex": 0 });
        let event: AssistantMessageEvent = serde_json::from_value(value).expect("read");
        assert!(matches!(
            event,
            AssistantMessageEvent::ToolcallStart { ref id, ref name, .. }
                if id.is_empty() && name.is_empty()
        ));
    }

    #[test]
    fn accumulator_rebuilds_the_message_from_deltas() {
        use AssistantMessageEvent as E;
        let header = AssistantMessage {
            model: "m".to_string(),
            ..Default::default()
        };
        let tool_call = ToolCall {
            id: "tc".to_string(),
            name: "write".to_string(),
            arguments: json!({ "path": "a", "content": "héllo" }),
            thought_signature: None,
        };
        let events = vec![
            E::Start {
                partial: header.clone(),
            },
            E::ThinkingStart { content_index: 0 },
            E::ThinkingDelta {
                content_index: 0,
                delta: "hm".to_string(),
            },
            E::ThinkingEnd {
                content_index: 0,
                content: "hm".to_string(),
            },
            E::TextStart { content_index: 1 },
            E::TextDelta {
                content_index: 1,
                delta: "he".to_string(),
            },
            E::TextDelta {
                content_index: 1,
                delta: "llo".to_string(),
            },
            E::ToolcallStart {
                content_index: 2,
                id: "tc".to_string(),
                name: "write".to_string(),
            },
            E::ToolcallDelta {
                content_index: 2,
                delta: r#"{"path":"a","con"#.to_string(),
            },
        ];
        let mut plain = PartialAccumulator::new();
        let mut parsing = PartialAccumulator::new().with_streaming_arguments();
        for event in &events {
            plain.apply(event);
            parsing.apply(event);
        }
        assert_eq!(plain.message().model, "m");
        assert_eq!(plain.message().content.len(), 3);
        assert!(matches!(
            &plain.message().content[1],
            AssistantContent::Text(t) if t.text == "hello"
        ));
        // Without the option the arguments wait for the end of the call.
        assert!(matches!(
            &plain.message().content[2],
            AssistantContent::ToolCall(c) if c.name == "write" && c.arguments == json!({})
        ));
        assert!(matches!(
            &parsing.message().content[2],
            AssistantContent::ToolCall(c) if c.arguments == json!({ "path": "a" })
        ));
        let end = E::ToolcallEnd {
            content_index: 2,
            tool_call: tool_call.clone(),
        };
        plain.apply(&end);
        assert_eq!(
            plain.message().content[2],
            AssistantContent::ToolCall(tool_call)
        );
    }
}
