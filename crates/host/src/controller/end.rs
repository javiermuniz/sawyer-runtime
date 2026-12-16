//! Invocation-local positions, never message bodies. A position enters this
//! join only after its MessageEnd is yielded. Pairing cannot add an old result.
use super::{presentation::ToolPosition, render_tool};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Id, Role},
};
use sawyer_runtime_messages::Message;

#[derive(Clone, Copy)]
enum Position {
    Message(usize),
    Tool(ToolPosition),
    Interrupted(usize),
}

pub(super) struct EndMessages {
    lane: Id,
    run: u64,
    owner: u64,
    baseline: usize,
    positions: Vec<Position>,
    last_message: Option<usize>,
    last_tool: Option<usize>,
    last_interrupted: Option<usize>,
}
impl EndMessages {
    pub(super) fn bind(cp: &Checkpoint) -> Self {
        Self {
            lane: cp.lane.clone(),
            run: cp.run,
            owner: cp.owner_generation,
            baseline: cp.messages.len(),
            positions: Vec::new(),
            last_message: None,
            last_tool: None,
            last_interrupted: None,
        }
    }
    fn check(&self, cp: &Checkpoint) -> Result<(), String> {
        if cp.lane != self.lane || cp.run != self.run || cp.owner_generation != self.owner {
            return Err("AgentEnd observation belongs to another invocation".into());
        }
        Ok(())
    }
    pub(super) fn message_ended(&mut self, cp: &Checkpoint, index: usize) -> Result<(), String> {
        self.check(cp)?;
        let message = cp.messages.get(index).ok_or("ended message is absent")?;
        if index < self.baseline
            || self.last_message.is_some_and(|last| index <= last)
            || message.role == Role::Tool
            || sawyer_runtime::interrupted::is_interrupted(message)
        {
            return Err("ended ordinary message is old, repeated or not ordinary".into());
        }
        self.last_message = Some(index);
        self.positions.push(Position::Message(index));
        Ok(())
    }
    pub(super) fn tool_ended(
        &mut self,
        cp: &Checkpoint,
        position: ToolPosition,
    ) -> Result<(), String> {
        self.check(cp)?;
        let tool = cp.tools.get(position.index).ok_or("ended tool is absent")?;
        if position.run != self.run
            || position.round != tool.round
            || self.last_tool.is_some_and(|last| position.index <= last)
            || !render_tool::has_final(tool)
        {
            return Err("ended tool is repeated or differs from its committed result".into());
        }
        self.last_tool = Some(position.index);
        self.positions.push(Position::Tool(position));
        Ok(())
    }
    pub(super) fn interrupted_ended(
        &mut self,
        cp: &Checkpoint,
        index: usize,
    ) -> Result<(), String> {
        self.check(cp)?;
        let raw = cp
            .interrupted
            .get(index)
            .ok_or("ended interruption is absent")?;
        if raw.operation.run != self.run
            || raw.operation.lane != self.lane
            || self.last_interrupted.is_some_and(|last| index <= last)
        {
            return Err("ended interruption is repeated or belongs to another invocation".into());
        }
        self.last_interrupted = Some(index);
        self.positions.push(Position::Interrupted(index));
        Ok(())
    }
    /// A retry closes its attempt on the wire but native AgentEnd omits that
    /// failed attempt. Keep its ordinal floor so it cannot be emitted again.
    pub(super) fn retry(&mut self, cp: &Checkpoint, round: u64) -> Result<(), String> {
        self.check(cp)?;
        if let Some(Position::Interrupted(index)) = self.positions.last() {
            let raw = cp
                .interrupted
                .get(*index)
                .ok_or("retried interruption is absent")?;
            let matches = cp.events.iter().rev().take_while(|event| event.run == self.run).any(|event| {
                matches!(&event.kind,
                sawyer_runtime::protocol::EventKind::ModelIntent { operation, round: r, .. } | sawyer_runtime::protocol::EventKind::ModelRetry { operation, round: r, .. }
                    if operation == &raw.operation && *r == round)
            });
            if matches {
                self.positions.pop();
            }
        }
        Ok(())
    }
    pub(super) fn messages(&self, cp: &Checkpoint) -> Result<Vec<Message>, String> {
        self.check(cp)?;
        self.positions
            .iter()
            .map(|position| match *position {
                Position::Message(index) => crate::projection::display(
                    cp.messages.get(index).ok_or("AgentEnd message is absent")?,
                ),
                Position::Tool(position) => {
                    let tool = cp
                        .tools
                        .get(position.index)
                        .ok_or("AgentEnd tool is absent")?;
                    if tool.round != position.round {
                        return Err("AgentEnd tool round differs".into());
                    }
                    render_tool::completed_message(tool).map(Message::ToolResult)
                }
                Position::Interrupted(index) => crate::projection::decode(
                    &cp.interrupted
                        .get(index)
                        .ok_or("AgentEnd interruption is absent")?
                        .message,
                ),
            })
            .collect()
    }
    pub(super) fn failure_shown(&self) -> bool {
        matches!(self.positions.last(), Some(Position::Interrupted(_)))
    }
}
