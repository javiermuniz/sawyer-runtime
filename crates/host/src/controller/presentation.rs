//! Pull-driven observation of committed tool facts. This type never dispatches
//! a tool and retains no arguments, result body or checkpoint. Indices refer
//! to append-only records in the bound run; the owner prevents history edits.
use sawyer_runtime::{
    checkpoint::{Checkpoint, Phase, ToolRecord, ToolState},
    protocol::{Id, OperationId},
};
use sawyer_runtime_interfaces::ToolExecutionMode;
use std::collections::BTreeSet;

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub(crate) enum PresentationError {
    #[error("presentation snapshot belongs to another lane, run or owner")]
    Identity,
    #[error("presentation snapshot precedes an observed checkpoint")]
    OlderSnapshot,
}

/// A borrowed projection is resolved from this position only when it is pulled.
/// Provider call ids alone are insufficient: they may repeat in later rounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ToolPosition {
    pub run: u64,
    pub round: u64,
    pub index: usize,
}

#[derive(Clone, Debug)]
pub(crate) struct PresentationState {
    lane: Id,
    run: u64,
    owner: u64,
    round: u64,
    // A reserved model round has no tool identities yet. The kernel can take
    // that reservation back after resolving a failed stream (overflow/control).
    speculative_round: bool,
    floor: usize,
    message_baseline: usize,
    seen_messages: usize,
    seen_events: usize,
    began: bool,
    ended: bool,
    failed: bool,
    error_reported: bool,
    // Only the active round. Earlier rounds are represented by floor/round.
    old: BTreeSet<usize>,
    starts: BTreeSet<usize>,
    finals: BTreeSet<usize>,
    recovery: BTreeSet<usize>,
}

fn settled(tool: &ToolRecord) -> bool {
    matches!(tool.state, ToolState::Done(_) | ToolState::Suppressed(_))
}
pub(super) fn startable(tool: &ToolRecord) -> bool {
    tool.execution.is_some() && matches!(tool.state, ToolState::Running(_) | ToolState::Done(_))
}
fn uncertain(tool: &ToolRecord) -> bool {
    matches!(tool.state, ToolState::Uncertain { .. })
}
impl PresentationState {
    /// Bind only to the runner's Started snapshot, after successor pairing.
    pub(crate) fn bind(snapshot: &Checkpoint) -> Self {
        let floor = snapshot
            .tools
            .iter()
            .position(|t| t.round == snapshot.rounds)
            .unwrap_or(snapshot.tools.len());
        Self {
            lane: snapshot.lane.clone(),
            run: snapshot.run,
            owner: snapshot.owner_generation,
            round: snapshot.rounds,
            speculative_round: matches!(
                snapshot.phase,
                Phase::Model { .. } | Phase::ModelFailed { .. }
            ) && floor == snapshot.tools.len(),
            floor,
            message_baseline: snapshot.messages.len(),
            seen_messages: snapshot.messages.len(),
            seen_events: snapshot.events.len(),
            began: !matches!(snapshot.phase, Phase::Terminal(_)),
            ended: false,
            failed: false,
            error_reported: false,
            old: snapshot
                .tools
                .iter()
                .enumerate()
                .skip(floor)
                .filter(|(_, t)| settled(t))
                .map(|(i, _)| i)
                .collect(),
            starts: BTreeSet::new(),
            finals: BTreeSet::new(),
            recovery: BTreeSet::new(),
        }
    }

    pub(crate) fn message_baseline(&self) -> usize {
        self.message_baseline
    }
    pub(crate) fn began(&self) -> bool {
        self.began
    }

    /// The ordinary-message cursor cannot pass a paired tool message until its
    /// record was presented here or belongs to the observer's old baseline.
    /// Earlier rounds can leave the reducer only after their finals drained.
    pub(crate) fn presented_or_old(
        &self,
        snapshot: &Checkpoint,
        index: usize,
    ) -> Result<bool, PresentationError> {
        self.check(snapshot)?;
        Ok(index < snapshot.tools.len()
            && (index < self.floor || self.old.contains(&index) || self.finals.contains(&index)))
    }

    /// Select batch mode for the round being presented, which can precede
    /// snapshot.rounds when a combined commit already reserved the next model.
    pub(crate) fn current_round(
        &mut self,
        snapshot: &Checkpoint,
    ) -> Result<u64, PresentationError> {
        self.observe(snapshot)?;
        Ok(self.round)
    }

    pub(super) fn check(&self, snapshot: &Checkpoint) -> Result<(), PresentationError> {
        if snapshot.lane != self.lane
            || snapshot.run != self.run
            || snapshot.owner_generation != self.owner
        {
            return Err(PresentationError::Identity);
        }
        let rollback = self.speculative_round
            && snapshot.rounds.checked_add(1) == Some(self.round)
            && matches!(snapshot.phase, Phase::Ready | Phase::Terminal(_))
            && snapshot.tools.len() == self.floor;
        if (snapshot.rounds < self.round && !rollback)
            || snapshot.messages.len() < self.seen_messages
            || snapshot.events.len() < self.seen_events
            || snapshot.tools.len() < self.floor
        {
            return Err(PresentationError::OlderSnapshot);
        }
        Ok(())
    }

    fn pending_final(&self, snapshot: &Checkpoint) -> bool {
        snapshot
            .tools
            .iter()
            .enumerate()
            .skip(self.floor)
            .take_while(|(_, t)| t.round == self.round)
            .any(|(i, t)| settled(t) && !self.old.contains(&i) && !self.finals.contains(&i))
    }

    fn observe(&mut self, snapshot: &Checkpoint) -> Result<(), PresentationError> {
        self.check(snapshot)?;
        if snapshot.rounds < self.round {
            // check() admitted only the one-step rollback of an observed model
            // reservation. No tool round or presentation set moves backward.
            debug_assert!(
                self.old.is_empty()
                    && self.starts.is_empty()
                    && self.finals.is_empty()
                    && self.recovery.is_empty()
            );
            self.round = snapshot.rounds;
        }
        // complete_and_advance may reserve the next model in the transaction
        // that completes this round. Drain its committed finals first. Keeping
        // a cursor here also handles a snapshot beyond one notification.
        if snapshot.rounds > self.round
            && !self.pending_final(snapshot)
            && snapshot
                .tools
                .iter()
                .skip(self.floor)
                .take_while(|t| t.round == self.round)
                .all(settled)
        {
            let next = snapshot
                .tools
                .iter()
                .enumerate()
                .skip(self.floor)
                .find(|(_, t)| t.round > self.round);
            self.floor = next.map_or(snapshot.tools.len(), |(i, _)| i);
            self.round = next.map_or(snapshot.rounds, |(_, t)| t.round);
            self.old.clear();
            self.starts.clear();
            self.finals.clear();
            self.recovery.clear();
        }
        self.seen_messages = snapshot.messages.len();
        self.seen_events = snapshot.events.len();
        self.speculative_round = self.round == snapshot.rounds
            && matches!(
                snapshot.phase,
                Phase::Model { .. } | Phase::ModelFailed { .. }
            )
            && self.floor == snapshot.tools.len();
        debug_assert!(
            !self.speculative_round
                || (self.old.is_empty()
                    && self.starts.is_empty()
                    && self.finals.is_empty()
                    && self.recovery.is_empty())
        );
        Ok(())
    }

    fn terminal(&self, snapshot: &Checkpoint) -> bool {
        self.failed || matches!(snapshot.phase, Phase::Terminal(_))
    }
    fn position(&self, index: usize) -> ToolPosition {
        ToolPosition {
            run: self.run,
            round: self.round,
            index,
        }
    }
    fn preceding_presented(&self, snapshot: &Checkpoint, index: usize) -> bool {
        snapshot
            .tools
            .iter()
            .enumerate()
            .take(index)
            .skip(self.floor)
            .filter(|(i, _)| !self.old.contains(i))
            .all(|(i, t)| {
                if settled(t) {
                    self.finals.contains(&i)
                } else {
                    self.terminal(snapshot)
                }
            })
    }

    /// A start requires a committed execution reservation.
    pub(crate) fn next_start(
        &mut self,
        snapshot: &Checkpoint,
        mode: ToolExecutionMode,
    ) -> Result<Option<ToolPosition>, PresentationError> {
        self.observe(snapshot)?;
        if !self.began || self.ended {
            return Ok(None);
        }
        for (i, tool) in snapshot.tools.iter().enumerate().skip(self.floor) {
            if tool.round != self.round {
                break;
            }
            if self.old.contains(&i) || self.starts.contains(&i) || !startable(tool) {
                continue;
            }
            // After a failed commit there may still be pending/running records
            // in the last committed snapshot. Flush starts only for a final
            // that can actually follow; never announce untouched later work.
            if self.terminal(snapshot) && !settled(tool) {
                continue;
            }
            if mode == ToolExecutionMode::Sequential && !self.preceding_presented(snapshot, i) {
                return Ok(None);
            }
            self.starts.insert(i);
            return Ok(Some(self.position(i)));
        }
        Ok(None)
    }

    /// A final emits the execution end or skip before the paired tool messages.
    /// Projection is deferred to the wrapper and uses this exact committed row.
    pub(crate) fn next_final(
        &mut self,
        snapshot: &Checkpoint,
        mode: ToolExecutionMode,
    ) -> Result<Option<ToolPosition>, PresentationError> {
        self.observe(snapshot)?;
        if !self.began || self.ended {
            return Ok(None);
        }
        let terminal = self.terminal(snapshot);
        if mode == ToolExecutionMode::Parallel
            && !terminal
            && snapshot
                .tools
                .iter()
                .skip(self.floor)
                .take_while(|t| t.round == self.round)
                .any(|t| !settled(t))
        {
            return Ok(None);
        }
        for (i, tool) in snapshot.tools.iter().enumerate().skip(self.floor) {
            if tool.round != self.round {
                break;
            }
            if self.old.contains(&i) || self.finals.contains(&i) {
                continue;
            }
            if !settled(tool) {
                if terminal {
                    continue;
                }
                return Ok(None);
            }
            if !matches!(tool.state, ToolState::Suppressed(_)) && !self.starts.contains(&i) {
                return Ok(None);
            }
            self.finals.insert(i);
            return Ok(Some(self.position(i)));
        }
        Ok(None)
    }

    pub(crate) fn next_recovery(
        &mut self,
        snapshot: &Checkpoint,
    ) -> Result<Option<ToolPosition>, PresentationError> {
        self.observe(snapshot)?;
        if self.ended {
            return Ok(None);
        }
        for (i, tool) in snapshot.tools.iter().enumerate().skip(self.floor) {
            if tool.round != self.round {
                break;
            }
            if uncertain(tool) && self.recovery.insert(i) {
                return Ok(Some(self.position(i)));
            }
        }
        Ok(None)
    }

    pub(crate) fn accepts_progress(
        &mut self,
        snapshot: &Checkpoint,
        operation: &OperationId,
        mode: ToolExecutionMode,
    ) -> Result<bool, PresentationError> {
        self.observe(snapshot)?;
        if !self.began || self.ended || self.failed {
            return Ok(false);
        }
        let Some((i, _)) = snapshot
            .tools
            .iter()
            .enumerate()
            .skip(self.floor)
            .take_while(|(_, t)| t.round == self.round)
            .find(|(_, t)| t.execution.as_ref() == Some(operation))
        else {
            return Ok(false);
        };
        Ok(self.accepts_progress_at(snapshot, i, mode))
    }

    // The model covers this presentation decision, not operation correlation.
    // The public-to-wrapper entry above resolves the real execution identity.
    fn accepts_progress_at(
        &self,
        snapshot: &Checkpoint,
        i: usize,
        mode: ToolExecutionMode,
    ) -> bool {
        let Some(tool) = snapshot.tools.get(i) else {
            return false;
        };
        if !self.began
            || self.ended
            || self.failed
            || tool.round != self.round
            || !self.starts.contains(&i)
            || !matches!(tool.state, ToolState::Running(_))
            || tool.execution.is_none()
        {
            return false;
        }
        mode == ToolExecutionMode::Sequential
            || snapshot
                .tools
                .iter()
                .enumerate()
                .skip(self.floor)
                .take_while(|(_, t)| t.round == self.round)
                .all(|(i, t)| self.old.contains(&i) || !startable(t) || self.starts.contains(&i))
    }

    /// The wrapper drops runner/owner first, then passes its last committed
    /// snapshot to the selectors. Do not read a now-fenced Runtime here.
    pub(crate) fn fail(&mut self) {
        if !self.ended {
            self.failed = true;
        }
    }

    pub(crate) fn report_error(
        &mut self,
        snapshot: &Checkpoint,
    ) -> Result<bool, PresentationError> {
        self.observe(snapshot)?;
        if !self.failed || self.ended || self.error_reported || self.pending_final(snapshot) {
            return Ok(false);
        }
        self.error_reported = true;
        Ok(true)
    }

    /// Some(true) emits AgentEnd; Some(false) closes NoWork with no AgentEnd.
    /// None means not ready, or already ended. RunError precedes AgentEnd.
    pub(crate) fn end(&mut self, snapshot: &Checkpoint) -> Result<Option<bool>, PresentationError> {
        self.observe(snapshot)?;
        if self.ended
            || !self.terminal(snapshot)
            || self.pending_final(snapshot)
            || (self.failed && !self.error_reported)
        {
            return Ok(None);
        }
        self.ended = true;
        Ok(Some(self.began))
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod trace;

#[cfg(test)]
mod runtime_tests;

#[cfg(test)]
mod facts;

#[cfg(test)]
mod runner_projection;

#[cfg(test)]
mod round_trace;
