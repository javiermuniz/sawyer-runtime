//! Per-turn visible positions. Results enter this cursor only after their
//! MessageEnd was yielded, never merely because the reducer selected a final.
//! Projection reads the saved committed observation; no result body is cached.
use super::{
    presentation::ToolPosition,
    render_model::{committed_message, FinalSource},
    render_tool::{completed_message, has_final},
};
use crate::events::AgentEvent;
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{EventKind, OperationId},
};

pub(super) struct VisibleTurn {
    operation: OperationId,
    round: u64,
    source: FinalSource,
    results: Vec<ToolPosition>,
}
impl VisibleTurn {
    /// Bind an assistant source only after its committed final was emitted, or
    /// as context for a resumed tool round (without replaying its message).
    /// The caller owns TurnStart/TurnEnd ordering and invokes this once for the
    /// attempt that ends the turn; retried failures have no turn of their own.
    pub(super) fn new(
        cp: &Checkpoint,
        operation: OperationId,
        round: u64,
        intent: usize,
        source: FinalSource,
    ) -> Result<Self, String> {
        let Some(event) = cp.events.get(intent) else {
            return Err("turn model intent is absent".into());
        };
        if !matches!(&event.kind, EventKind::ModelIntent { operation: expected, round: expected_round, .. } | EventKind::ModelRetry { operation: expected, round: expected_round, .. } if expected == &operation && *expected_round == round)
        {
            return Err("turn differs from its model intent".into());
        }
        committed_message(cp, &operation, source)?;
        Ok(Self {
            operation,
            round,
            source,
            results: Vec::new(),
        })
    }

    /// Called after the last sub-event of ToolFinal, before the next poll.
    /// Resumed old results and recovery notices never call this method.
    pub(super) fn message_ended(
        &mut self,
        cp: &Checkpoint,
        position: ToolPosition,
    ) -> Result<(), String> {
        self.check(cp, position)?;
        if self
            .results
            .last()
            .is_some_and(|p| p.index >= position.index)
        {
            return Err("turn results are not in presentation order".into());
        }
        self.results.push(position);
        Ok(())
    }

    fn check(&self, cp: &Checkpoint, position: ToolPosition) -> Result<(), String> {
        if cp.lane != self.operation.lane
            || cp.run != self.operation.run
            || position.run != self.operation.run
            || position.round != self.round
        {
            return Err("turn result belongs to another lane, run or round".into());
        }
        let tool = cp
            .tools
            .get(position.index)
            .ok_or("turn result is absent")?;
        if tool.round != self.round {
            return Err("turn result record belongs to another round".into());
        }
        if !has_final(tool) {
            return Err("turn result has no committed final result".into());
        }
        Ok(())
    }

    pub(super) fn end(self, cp: &Checkpoint) -> Result<AgentEvent, String> {
        let message =
            crate::projection::display(committed_message(cp, &self.operation, self.source)?)?;
        let mut tool_results = Vec::with_capacity(self.results.len());
        for position in &self.results {
            self.check(cp, *position)?;
            tool_results.push(completed_message(&cp.tools[position.index])?);
        }
        Ok(AgentEvent::TurnEnd {
            message,
            tool_results,
        })
    }
}

#[cfg(test)]
#[path = "render_turn_tests.rs"]
mod tests;
