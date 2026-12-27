//! The assistant surface has no accumulator. It forwards correlated progress
//! and pulls final payloads only from the wrapper's committed observation.
use crate::events::AgentEvent;
use sawyer_runtime::{
    checkpoint::{Checkpoint, Phase},
    protocol::{self as rt, OperationId},
};
use sawyer_runtime_messages::{AssistantContent, AssistantMessageEvent, Message, StopReason};
use std::sync::Arc;

#[derive(Default)]
pub(super) struct ModelSurface {
    open: Option<OperationId>,
    rejected_frames: usize,
}
impl ModelSurface {
    pub(super) fn frame(
        &mut self,
        checkpoint: &Checkpoint,
        operation: OperationId,
        event: Box<AssistantMessageEvent>,
    ) -> Option<AgentEvent> {
        if !matches!(&checkpoint.phase, Phase::Model { operation: active, .. } if active == &operation)
            || event.is_terminal()
        {
            self.rejected_frames += 1;
            return None;
        }
        match *event {
            AssistantMessageEvent::Start { partial } => {
                self.open = Some(operation);
                Some(AgentEvent::MessageStart {
                    message: Message::Assistant(partial),
                })
            }
            _ if self.open.as_ref() == Some(&operation) => Some(AgentEvent::MessageUpdate {
                assistant_message_event: event,
            }),
            _ => {
                self.rejected_frames += 1;
                None
            }
        }
    }

    /// The caller must drain this cursor before polling its OwnedRunner again.
    /// `index` is in the saved observation, never an operation's speculative
    /// terminal value. Raw interruption is selected by exact operation identity.
    pub(super) fn committed(
        &mut self,
        checkpoint: &Checkpoint,
        operation: &OperationId,
        source: FinalSource,
        max_tokens: Option<u64>,
    ) -> Result<ModelFinal, String> {
        let message = committed_message(checkpoint, operation, source)?;
        let started = self.open.take().as_ref() == Some(operation);
        Ok(ModelFinal {
            message: Arc::new(crate::projection::display(message)?),
            started,
            max_tokens,
        })
    }

    pub(super) fn rejected_frames(&self) -> usize {
        self.rejected_frames
    }
}

#[derive(Clone, Copy)]
pub(super) enum FinalSource {
    Message { index: usize, event: usize },
    Interruption(usize),
}

/// Common committed-source lookup for MessageEnd and the later TurnEnd.
pub(super) fn committed_message<'a>(
    checkpoint: &'a Checkpoint,
    operation: &OperationId,
    source: FinalSource,
) -> Result<&'a rt::Message, String> {
    let message = match source {
        FinalSource::Message { index, event } => {
            let message = checkpoint
                .messages
                .get(index)
                .ok_or("committed assistant position is absent")?;
            let Some(rt::Event {
                kind:
                    rt::EventKind::ModelResult {
                        operation: receipt,
                        round,
                        ..
                    },
                ..
            }) = checkpoint.events.get(event)
            else {
                return Err("committed assistant receipt is absent".into());
            };
            // This private model adapter assigns successful ids by run and
            // round; the event binds that round to the actual operation.
            if receipt != operation
                || message.id != super::frame::assistant_message_id(operation.run, *round)
            {
                return Err("committed assistant differs from its model receipt".into());
            }
            message
        }
        FinalSource::Interruption(index) => {
            let raw = checkpoint
                .interrupted
                .get(index)
                .ok_or("committed interruption is absent")?;
            if &raw.operation != operation {
                return Err("committed interruption belongs to another operation".into());
            }
            &raw.message
        }
    };
    if checkpoint.lane != operation.lane
        || checkpoint.run != operation.run
        || message.role != rt::Role::Assistant
    {
        return Err("committed assistant identity or role differs".into());
    }
    Ok(message)
}

pub(super) struct ModelFinal {
    pub(super) message: Arc<Message>,
    started: bool,
    max_tokens: Option<u64>,
}
impl ModelFinal {
    pub(super) fn events(&self) -> impl Iterator<Item = AgentEvent> + '_ {
        let start = (!self.started).then(|| AgentEvent::MessageStart {
            message: (*self.message).clone(),
        });
        start
            .into_iter()
            .chain(std::iter::once_with(|| AgentEvent::MessageEnd {
                message: (*self.message).clone(),
            }))
            .chain(self.truncation())
    }

    fn truncation(&self) -> Option<AgentEvent> {
        let Message::Assistant(assistant) = self.message.as_ref() else {
            return None;
        };
        (assistant.stop_reason == StopReason::Length).then(|| AgentEvent::Truncated {
            max_tokens: self.max_tokens,
            has_text: assistant.content.iter().any(
                |block| matches!(block, AssistantContent::Text(text) if !text.text.trim().is_empty()),
            ),
        })
    }
}

#[cfg(test)]
#[path = "render_model_tests.rs"]
mod tests;
