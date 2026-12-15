//! Ordinary-message ordering across results that the tool reducer owns.
//! Indices only: no message copy, result map, checkpoint or pending payload.
use super::presentation::{PresentationState, ToolPosition};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Content, Role},
};
#[derive(Debug, PartialEq, Eq)]
pub(super) enum MessagePlan {
    Message(usize),
    ToolBarrier(ToolPosition),
    CaughtUp,
}
pub(super) struct MessageCursor {
    message: usize,
    tool: usize,
}
impl MessageCursor {
    pub(super) fn position(&self) -> usize {
        self.message
    }
    pub(super) fn bind(state: &PresentationState) -> Self {
        Self {
            message: state.message_baseline(),
            tool: 0,
        }
    }
    #[cfg(test)]
    pub(super) fn next(
        &mut self,
        cp: &Checkpoint,
        state: &PresentationState,
    ) -> Result<MessagePlan, String> {
        self.next_through(cp, state, cp.messages.len())
    }

    pub(super) fn next_through(
        &mut self,
        cp: &Checkpoint,
        state: &PresentationState,
        end: usize,
    ) -> Result<MessagePlan, String> {
        state.check(cp).map_err(|e| e.to_string())?;
        if self.message > cp.messages.len() || self.tool > cp.tools.len() {
            return Err("ordinary message observation moved backwards".into());
        }
        while self.message < end {
            let message = cp
                .messages
                .get(self.message)
                .ok_or("message boundary exceeds observation")?;
            if message.role == Role::Tool {
                let [Content::ToolResult { call, .. }] = message.content.as_slice() else {
                    return Err("ordinary cursor found a malformed tool message".into());
                };
                let Some((index, tool)) =
                    cp.tools.iter().enumerate().skip(self.tool).find(|(_, t)| {
                        &t.call.id == call
                            && message.id.0
                                == format!("{}:{}:{}:result", cp.run, t.round, t.call.id.0)
                    })
                else {
                    return Err("ordinary cursor found a tool message without its record".into());
                };
                let position = ToolPosition {
                    run: cp.run,
                    round: tool.round,
                    index,
                };
                if !state
                    .presented_or_old(cp, index)
                    .map_err(|e| e.to_string())?
                {
                    return Ok(MessagePlan::ToolBarrier(position));
                }
                self.tool = index + 1;
                self.message += 1;
            } else if sawyer_runtime::interrupted::is_interrupted(message) {
                // This is the safe provider-context carrier. The raw committed
                // interruption owns its public surface through StreamResolved.
                self.message += 1;
            } else {
                let index = self.message;
                self.message += 1;
                return Ok(MessagePlan::Message(index));
            }
        }
        Ok(MessagePlan::CaughtUp)
    }
}
#[cfg(test)]
#[path = "message_cursor_tests.rs"]
mod tests;
