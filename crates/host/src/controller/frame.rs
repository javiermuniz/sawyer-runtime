//! Private presentation frames. An operation cannot submit a public terminal
//! AgentEvent; the owned wrapper renders final messages from committed records.
use sawyer_runtime::{
    protocol::{Id, OperationId},
    runner::{InterruptedOutput, ModelProgress},
};
use sawyer_runtime_interfaces::ToolOutput;
use sawyer_runtime_messages::{AssistantMessageEvent, Message, PartialAccumulator, StopReason};
use std::collections::BTreeMap;

/// An impossible authorization input is an internal fault, never a denial.
#[derive(Debug, thiserror::Error)]
pub(crate) enum Fault {
    #[error("incomplete typed replay call")]
    InvalidArguments,
}

pub(crate) enum HostFrame {
    Fault(Fault),
    Model {
        operation: OperationId,
        event: Box<AssistantMessageEvent>,
    },
    Tool {
        operation: OperationId,
        output: ToolOutput,
    },
    CompactionStart {
        operation: OperationId,
        overflow: bool,
    },
}

/// The runner owns this accumulator, not the typed renderer. Only deltas that
/// crossed the runner's output boundary contribute to an interrupted partial.
/// Raw incomplete arguments retain the native adapter's lossless metadata.
pub(crate) struct Progress {
    operation: OperationId,
    partial: PartialAccumulator,
    started: bool,
    arguments: BTreeMap<usize, ArgumentSpan>,
}
// Offsets only. Keeping an offset after End also preserves the previous
// behavior for a malformed producer that emits another delta at that index.
#[derive(Default)]
struct ArgumentSpan {
    bytes: usize,
    open_from: Option<usize>,
}

/// Build the message ID for a committed assistant message in a run and round.
pub(super) fn assistant_message_id(run: u64, round: u64) -> Id {
    Id(format!("{run}:{round}:assistant"))
}

/// Raw failures belong to an operation, not a model round (which may retry).
pub(super) fn interrupted_id(operation: &OperationId) -> Id {
    Id(format!(
        "{}:{}:{}:interrupted",
        operation.owner, operation.run, operation.sequence
    ))
}

impl Progress {
    pub(crate) fn new(operation: OperationId) -> Self {
        Self {
            operation,
            partial: PartialAccumulator::new(),
            started: false,
            arguments: BTreeMap::new(),
        }
    }
}
impl ModelProgress<HostFrame> for Progress {
    fn observe(&mut self, frame: &HostFrame) {
        let HostFrame::Model { operation, event } = frame else {
            return;
        };
        if operation != &self.operation || event.is_terminal() {
            return;
        }
        match event.as_ref() {
            AssistantMessageEvent::Start { .. } => {
                self.started = true;
                self.arguments.clear();
            }
            _ if !self.started => return,
            AssistantMessageEvent::ToolcallDelta {
                content_index,
                delta,
            } => {
                let span = self.arguments.entry(*content_index).or_default();
                span.open_from.get_or_insert(span.bytes);
                span.bytes += delta.len();
            }
            AssistantMessageEvent::ToolcallEnd { content_index, .. } => {
                if let Some(span) = self.arguments.get_mut(content_index) {
                    span.open_from = None;
                }
            }
            _ => {}
        }
        self.partial.apply(event);
    }

    fn interrupted(self) -> InterruptedOutput {
        let partial = if self.started {
            let (mut message, arguments) = self.partial.into_message_with_argument_text();
            let raw_arguments: serde_json::Map<String, serde_json::Value> = arguments
                .into_iter()
                .enumerate()
                .filter_map(|(index, mut text)| {
                    let from = self.arguments.get(&index)?.open_from?;
                    // Every offset is a sum of complete UTF-8 delta lengths from
                    // this same fold. Drain moves bytes in place; no payload clone.
                    text.drain(..from);
                    Some((index.to_string(), serde_json::Value::String(text)))
                })
                .collect();
            message.stop_reason = StopReason::Aborted;
            message.error_message = Some(
                include_str!("../../prompts/model-interrupted.md")
                    .trim_end()
                    .into(),
            );
            crate::codec::encode(
                interrupted_id(&self.operation),
                &Message::Assistant(message),
            )
            .ok()
            .map(|mut message| {
                if !raw_arguments.is_empty() {
                    message.metadata.insert(
                        crate::codec::INTERRUPTED_TOOL_ARGUMENTS.into(),
                        serde_json::Value::Object(raw_arguments),
                    );
                }
                message
            })
        } else {
            None
        };
        InterruptedOutput {
            output_started: self.started,
            partial,
            reset_supported: false,
        }
    }
}

#[cfg(test)]
#[path = "frame_tests.rs"]
mod tests;
