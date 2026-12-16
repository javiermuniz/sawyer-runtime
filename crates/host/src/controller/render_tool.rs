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
        ToolState::Done(ToolOutcome::Completed { .. }) | ToolState::Suppressed(_)
    )
}
pub(super) fn completed_message(tool: &ToolRecord) -> Result<ToolResultMessage, String> {
    match &tool.state {
        ToolState::Done(ToolOutcome::Completed { value, error, .. }) => {
            crate::projection::decode_tool_result(&tool.call.id, value, *error, &tool.call.name)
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

#[derive(Clone, Copy)]
enum Stage {
    End,
    MessageStart,
    MessageEnd,
    Done,
}
pub(super) struct ToolFinal<'a> {
    tool: &'a ToolRecord,
    stage: Stage,
}
impl<'a> ToolFinal<'a> {
    pub(super) fn new(cp: &'a Checkpoint, position: ToolPosition) -> Result<Self, String> {
        let tool = record(cp, position)?;
        if !has_final(tool) {
            return Err("tool position has no committed final result".into());
        }
        Ok(Self {
            tool,
            stage: Stage::End,
        })
    }
    pub(super) fn next(&mut self) -> Result<Option<AgentEvent>, String> {
        match std::mem::replace(&mut self.stage, Stage::Done) {
            Stage::End => {
                if let ToolState::Suppressed(cause) = &self.tool.state {
                    let (cause, reason, is_error) = cause.projection();
                    self.stage = Stage::MessageStart;
                    return Ok(Some(AgentEvent::ToolExecutionSkipped {
                        tool_call_id: self.tool.call.id.0.clone(),
                        tool_name: self.tool.call.name.clone(),
                        cause,
                        reason: reason.into(),
                        is_error,
                    }));
                }
                let message = completed_message(self.tool)?;
                let terminate = match self.tool.state {
                    ToolState::Done(ToolOutcome::Completed { terminate, .. }) => terminate,
                    _ => return Err("tool position has no committed final result".into()),
                };
                self.stage = Stage::MessageStart;
                Ok(Some(AgentEvent::ToolExecutionEnd {
                    tool_call_id: self.tool.call.id.0.clone(),
                    tool_name: self.tool.call.name.clone(),
                    result: ToolOutput {
                        content: message.content,
                        details: message.details.unwrap_or(Value::Null),
                        terminate,
                    },
                    is_error: message.is_error,
                }))
            }
            Stage::MessageStart => {
                let message = completed_message(self.tool)?;
                self.stage = Stage::MessageEnd;
                Ok(Some(AgentEvent::MessageStart {
                    message: Message::ToolResult(message),
                }))
            }
            Stage::MessageEnd => Ok(Some(AgentEvent::MessageEnd {
                message: Message::ToolResult(completed_message(self.tool)?),
            })),
            Stage::Done => Ok(None),
        }
    }
}
#[cfg(test)]
#[path = "render_tool_tests.rs"]
pub(super) mod tests;
