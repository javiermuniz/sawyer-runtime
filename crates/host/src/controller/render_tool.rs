//! Typed projection of positions selected by the committed tool reducer.
//! This module neither selects calls nor authorizes or executes a tool.
use super::presentation::{PresentationState, ToolPosition};
use crate::events::AgentEvent;
use sawyer_runtime::{
    checkpoint::{Checkpoint, ToolRecord, ToolState},
    protocol::{OperationId, ToolOutcome},
};
use sawyer_runtime_interfaces::{ToolExecutionMode, ToolOutput};
use sawyer_runtime_messages::{Message, ToolResultMessage};
use serde_json::Value;
use std::{iter, sync::Arc};

fn record(cp: &Checkpoint, position: ToolPosition) -> Result<&ToolRecord, String> {
    let tool = cp
        .tools
        .get(position.index)
        .ok_or("tool presentation position is absent")?;
    if cp.run != position.run || tool.round != position.round {
        return Err("tool presentation position belongs to another round or run".into());
    }
    Ok(tool)
}
fn arguments(tool: &ToolRecord) -> Result<Value, String> {
    tool.call
        .arguments
        .parsed()
        .map(|value| value.into_owned())
        .ok_or_else(|| "tool presentation arguments have no typed value".into())
}
pub(super) fn start(cp: &Checkpoint, position: ToolPosition) -> Result<AgentEvent, String> {
    let tool = record(cp, position)?;
    if !super::presentation::startable(tool) {
        return Err("tool start requires a committed execution reservation".into());
    }
    Ok(AgentEvent::ToolExecutionStart {
        tool_call_id: tool.call.id.0.clone(),
        tool_name: tool.call.name.clone(),
        args: arguments(tool)?,
    })
}
pub(super) fn recovery(cp: &Checkpoint, position: ToolPosition) -> Result<AgentEvent, String> {
    let tool = record(cp, position)?;
    let ToolState::Uncertain { reason, .. } = &tool.state else {
        return Err("tool recovery position is not uncertain".into());
    };
    Ok(AgentEvent::ToolRecoveryRequired {
        tool_call_id: tool.call.id.0.clone(),
        tool_name: tool.call.name.clone(),
        reason: reason.clone(),
    })
}

#[derive(Default)]
pub(super) struct ToolSurface {
    rejected_frames: usize,
}
impl ToolSurface {
    pub(super) fn progress(
        &mut self,
        state: &mut PresentationState,
        cp: &Checkpoint,
        mode: ToolExecutionMode,
        operation: &OperationId,
        output: ToolOutput,
    ) -> Result<Option<AgentEvent>, String> {
        let round = state.current_round(cp).map_err(|e| e.to_string())?;
        if !state
            .accepts_progress(cp, operation, mode)
            .map_err(|e| e.to_string())?
        {
            self.rejected_frames += 1;
            return Ok(None);
        }
        let tool = cp
            .tools
            .iter()
            .find(|t| t.round == round && t.execution.as_ref() == Some(operation))
            .ok_or("accepted tool progress has no record")?;
        Ok(Some(AgentEvent::ToolExecutionUpdate {
            tool_call_id: tool.call.id.0.clone(),
            tool_name: tool.call.name.clone(),
            args: arguments(tool)?,
            partial_result: output,
        }))
    }
    pub(super) fn rejected_frames(&self) -> usize {
        self.rejected_frames
    }
}

/// A committed receipt or a kernel suppression has a final message. Host
/// preflight policy remains separate; uncertainty has no fabricated result.
pub(super) fn has_final(tool: &ToolRecord) -> bool {
    matches!(
        tool.state,
        ToolState::Done(
            ToolOutcome::Completed { .. }
                | ToolOutcome::Backgrounded { .. }
                | ToolOutcome::NotRun { .. }
        ) | ToolState::Suppressed(_)
    )
}
pub(super) fn completed_message(tool: &ToolRecord) -> Result<ToolResultMessage, String> {
    match &tool.state {
        ToolState::Done(ToolOutcome::Completed { value, error, .. }) => {
            crate::projection::decode_tool_result(&tool.call.id, value, *error, &tool.call.name)
        }
        ToolState::Done(ToolOutcome::Backgrounded { value, .. }) => {
            crate::projection::decode_tool_result(&tool.call.id, value, false, &tool.call.name)
        }
        ToolState::Done(ToolOutcome::NotRun { value, .. }) => {
            crate::projection::decode_tool_result(&tool.call.id, value, true, &tool.call.name)
        }
        ToolState::Suppressed(cause) => {
            let (_, reason, is_error) = cause.projection();
            crate::projection::decode_tool_result(
                &tool.call.id,
                &Value::String(reason.into()),
                is_error,
                &tool.call.name,
            )
        }
        _ => Err("tool position has no committed final result".into()),
    }
}

pub(super) struct ToolFinal {
    pub(super) message: Arc<ToolResultMessage>,
    execution: AgentEvent,
}
impl ToolFinal {
    pub(super) fn new(cp: &Checkpoint, position: ToolPosition) -> Result<Self, String> {
        let tool = record(cp, position)?;
        let message = completed_message(tool)?;
        let tool_call_id = tool.call.id.0.clone();
        let tool_name = tool.call.name.clone();
        let execution = match &tool.state {
            ToolState::Suppressed(cause) => {
                let (cause, reason, is_error) = cause.projection();
                AgentEvent::ToolExecutionSkipped {
                    tool_call_id,
                    tool_name,
                    cause,
                    reason: reason.into(),
                    is_error,
                }
            }
            ToolState::Done(ToolOutcome::Completed { terminate, .. }) => {
                AgentEvent::ToolExecutionEnd {
                    tool_call_id,
                    tool_name,
                    result: ToolOutput {
                        content: message.content.clone(),
                        details: message.details.clone().unwrap_or(Value::Null),
                        terminate: *terminate,
                    },
                    is_error: message.is_error,
                }
            }
            ToolState::Done(ToolOutcome::Backgrounded { .. }) => AgentEvent::ToolExecutionEnd {
                tool_call_id,
                tool_name,
                result: ToolOutput {
                    content: message.content.clone(),
                    details: message.details.clone().unwrap_or(Value::Null),
                    terminate: false,
                },
                is_error: false,
            },
            ToolState::Done(ToolOutcome::NotRun { .. }) => AgentEvent::ToolExecutionEnd {
                tool_call_id,
                tool_name,
                result: ToolOutput {
                    content: message.content.clone(),
                    details: message.details.clone().unwrap_or(Value::Null),
                    terminate: false,
                },
                is_error: message.is_error,
            },
            _ => return Err("tool position has no committed final result".into()),
        };
        Ok(Self {
            message: message.into(),
            execution,
        })
    }

    pub(super) fn events(self) -> impl Iterator<Item = AgentEvent> {
        let start = self.message.clone();
        iter::once(self.execution)
            .chain(iter::once_with(move || AgentEvent::MessageStart {
                message: Message::ToolResult((*start).clone()),
            }))
            .chain(iter::once_with(move || AgentEvent::MessageEnd {
                message: Message::ToolResult(Arc::unwrap_or_clone(self.message)),
            }))
    }
}
#[cfg(test)]
#[path = "render_tool_tests.rs"]
pub(super) mod tests;
