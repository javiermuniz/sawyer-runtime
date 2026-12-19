//! The sole typed event pump. The runner schedules; this module drains one
//! immutable observation completely before asking that runner for more work.
use super::{
    catalog::ToolCatalog,
    drain::{self, ToolPlan},
    end::EndMessages,
    frame::{assistant_message_id, HostFrame},
    lists::Lists,
    message_cursor::{MessageCursor, MessagePlan},
    owned::OwnedRunner,
    presentation::{PresentationState, ToolPosition},
    render_model::{FinalSource, ModelFinal, ModelSurface},
    render_tool::{self, ToolFinal, ToolSurface},
    render_turn::VisibleTurn,
};
use crate::{compaction::CompactionPrompts, AgentEvent, AgentEventStream};
use futures::StreamExt;
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::*,
    runner::{Host, Output},
    store::Owner,
};
use sawyer_runtime_interfaces::ToolExecutionMode;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

pub struct Prompts {
    pub system: Arc<str>,
    pub summarize: Arc<str>,
    pub update: Arc<str>,
    pub retry: Arc<str>,
    pub omitted: Arc<str>,
    pub summary_prefix: Arc<str>,
    pub summary_suffix: Arc<str>,
}
impl Prompts {
    pub(super) fn borrowed(&self) -> CompactionPrompts<'_> {
        CompactionPrompts {
            system: &self.system,
            summarize: &self.summarize,
            update: &self.update,
            retry: &self.retry,
            omitted: &self.omitted,
            summary_prefix: &self.summary_prefix,
            summary_suffix: &self.summary_suffix,
        }
    }
}
pub(super) struct Options {
    pub diagnostics: Arc<super::diagnostics::Counters>,
    pub lists: Arc<Lists>,
    pub mode: ToolExecutionMode,
    pub max_tokens: Option<u64>,
    pub compaction: Option<Arc<Prompts>>,
}
/// Trace seam for observing secondary projection errors during failure flush.
/// Production code uses the zero-sized [`NoopProjectionSink`].
pub(super) trait ProjectionSink: Send + Sync + 'static {
    fn on_projection_error(&self, _error: &str) {}
}

#[derive(Clone, Copy, Default)]
pub(super) struct NoopProjectionSink;
impl ProjectionSink for NoopProjectionSink {}

#[derive(Default)]
pub(super) struct Diagnostics {
    pub snapshot_reads: AtomicUsize,
    pub counts: Arc<super::diagnostics::Counters>,
}
enum ContextNotice {
    Compacted {
        before: usize,
        after: usize,
        omitted: usize,
        truncated: usize,
    },
    Failed(String),
}
impl ContextNotice {
    fn event(self) -> AgentEvent {
        match self {
            Self::Compacted {
                before,
                after,
                omitted,
                truncated,
            } => AgentEvent::Compaction {
                tokens_before: before,
                tokens_after: after,
                omitted_messages: omitted,
                truncated_items: truncated,
            },
            Self::Failed(error) => AgentEvent::CompactionFailed { error },
        }
    }
}
struct State {
    presentation: PresentationState,
    messages: MessageCursor,
    end: EndMessages,
    model: ModelSurface,
    tool: ToolSurface,
    event: usize,
    turn_open: bool,
    turn: Option<VisibleTurn>,
    context_notice: Option<ContextNotice>,
    /// The round whose calls the pump saw, with the catalog of the list at
    /// that first observation.
    round_catalog: Option<(u64, Arc<ToolCatalog>)>,
}
fn assistant(cp: &Checkpoint, round: u64) -> Result<(usize, usize, OperationId, usize), String> {
    let expected = assistant_message_id(cp.run, round);
    let index = cp
        .messages
        .iter()
        .rposition(|m| m.id == expected)
        .ok_or("turn assistant is absent")?;
    let (event, operation) = cp
        .events
        .iter()
        .enumerate()
        .rev()
        .find_map(|(i, e)| match &e.kind {
            EventKind::ModelResult {
                operation,
                round: r,
                ..
            } if *r == round && operation.run == cp.run => Some((i, operation.clone())),
            _ => None,
        })
        .ok_or("turn result receipt is absent")?;
    let intent = intent(cp, &operation)?.0;
    Ok((index, event, operation, intent))
}
fn intent(cp: &Checkpoint, operation: &OperationId) -> Result<(usize, u64), String> {
    cp.events
        .iter()
        .enumerate()
        .rev()
        .find_map(|(i, e)| match &e.kind {
            EventKind::ModelIntent {
                operation: op,
                round,
                ..
            }
            | EventKind::ModelRetry {
                operation: op,
                round,
                ..
            } if op == operation => Some((i, *round)),
            _ => None,
        })
        .ok_or_else(|| "model intent is absent".into())
}
impl State {
    fn bind(cp: &Checkpoint) -> Self {
        let presentation = PresentationState::bind(cp);
        Self {
            messages: MessageCursor::bind(&presentation),
            presentation,
            end: EndMessages::bind(cp),
            model: ModelSurface::default(),
            tool: ToolSurface::default(),
            event: cp.events.len(),
            turn_open: false,
            turn: None,
            context_notice: None,
            round_catalog: None,
        }
    }
    /// The catalog that gives the batch mode of the round `round` to the
    /// order of its events. It is the catalog of the list at the first
    /// observation of the calls of the round. A change of the list does not
    /// change the order of the events of a round that the pump shows. This
    /// catalog selects no tool and gives no grant.
    fn round_catalog(
        &mut self,
        lists: &Lists,
        cp: &Checkpoint,
        round: u64,
    ) -> Result<Arc<ToolCatalog>, String> {
        let seen = self.round_catalog.as_ref();
        if let Some((_, catalog)) = seen.filter(|(known, _)| *known == round) {
            return Ok(catalog.clone());
        }
        let list = lists
            .resolve(&cp.policy_revision)
            .or_else(|| lists.current())
            .ok_or(super::host::UNKNOWN_LIST)?;
        if cp.tools.iter().any(|tool| tool.round == round) {
            self.round_catalog = Some((round, list.catalog.clone()));
        }
        Ok(list.catalog.clone())
    }
    fn begin_turn(&mut self) -> Option<AgentEvent> {
        if self.turn_open || !self.presentation.began() {
            return None;
        }
        self.turn_open = true;
        Some(AgentEvent::TurnStart)
    }
    fn end_turn(&mut self, cp: &Checkpoint) -> Result<Option<AgentEvent>, String> {
        self.turn_open = false;
        self.turn.take().map(|turn| turn.end(cp)).transpose()
    }
    fn drain_tools<'a>(&'a mut self, cp: &'a Checkpoint, options: &'a Options) -> Drain<'a> {
        Drain {
            state: self,
            cp,
            options,
            stage: DrainStage::Tools {
                active: None,
                after: AfterTools::Done,
            },
        }
    }
    fn drain_committed<'a>(&'a mut self, cp: &'a Checkpoint, options: &'a Options) -> Drain<'a> {
        Drain {
            state: self,
            cp,
            options,
            stage: DrainStage::CommittedStart,
        }
    }
}

enum AfterOrdinary {
    Committed,
    ModelResultTools,
}

enum AfterTools {
    Done,
    Committed,
    Intent {
        emit_notice: bool,
    },
    OrdinaryBarrier {
        through: usize,
        after: AfterOrdinary,
        emitted: bool,
    },
    OrdinaryNonAssistant {
        index: usize,
        through: usize,
        after: AfterOrdinary,
    },
}

enum ActiveTool<'a> {
    Plan(ToolPlan),
    Final {
        position: ToolPosition,
        cursor: ToolFinal<'a>,
        record_end: bool,
    },
}

enum ModelTarget {
    Ordinary {
        index: usize,
        operation: OperationId,
        round: u64,
        source: FinalSource,
        through: usize,
        after: AfterOrdinary,
    },
    Interrupted {
        index: usize,
        operation: OperationId,
        source: FinalSource,
    },
}

impl ModelTarget {
    fn operation(&self) -> &OperationId {
        match self {
            Self::Ordinary { operation, .. } | Self::Interrupted { operation, .. } => operation,
        }
    }
    fn source(&self) -> FinalSource {
        match self {
            Self::Ordinary { source, .. } | Self::Interrupted { source, .. } => *source,
        }
    }
}

/// Synchronous drain state machine over one immutable checkpoint observation.
enum DrainStage<'a> {
    CommittedStart,
    Committed,
    IntentBegin {
        emit_notice: bool,
    },
    IntentNotice,
    Ordinary {
        through: usize,
        after: AfterOrdinary,
    },
    OrdinaryNonAssistantBegin {
        index: usize,
        through: usize,
        after: AfterOrdinary,
    },
    OrdinaryNonAssistantStart {
        index: usize,
        through: usize,
        after: AfterOrdinary,
    },
    OrdinaryNonAssistantEnd {
        index: usize,
        through: usize,
        after: AfterOrdinary,
    },
    OrdinaryNonAssistantRecord {
        index: usize,
        through: usize,
        after: AfterOrdinary,
    },
    ModelStart(ModelTarget),
    Model {
        cursor: ModelFinal<'a>,
        target: ModelTarget,
        record_end: bool,
    },
    Tools {
        active: Option<ActiveTool<'a>>,
        after: AfterTools,
    },
    Done,
}

struct Drain<'a> {
    state: &'a mut State,
    cp: &'a Checkpoint,
    options: &'a Options,
    stage: DrainStage<'a>,
}

impl Drain<'_> {
    fn next_event(&mut self) -> Result<Option<AgentEvent>, String> {
        loop {
            match std::mem::replace(&mut self.stage, DrainStage::Done) {
                DrainStage::Done => return Ok(None),
                DrainStage::CommittedStart => {
                    self.state
                        .presentation
                        .check(self.cp)
                        .map_err(|e| e.to_string())?;
                    self.stage = DrainStage::Committed;
                }
                DrainStage::Committed => {
                    let Some(event) = self.cp.events.get(self.state.event) else {
                        self.stage = DrainStage::Tools {
                            active: None,
                            after: AfterTools::Done,
                        };
                        continue;
                    };
                    self.state.event += 1;
                    if event.run != self.cp.run {
                        self.stage = DrainStage::Committed;
                        continue;
                    }
                    match &event.kind {
                        EventKind::Applied { id, sequence } => {
                            let message = self
                                .cp
                                .controls
                                .records()
                                .binary_search_by_key(sequence, |c| c.sequence)
                                .ok()
                                .and_then(|index| self.cp.controls.get(index))
                                .filter(|c| &c.id == id)
                                .and_then(|c| match &c.kind {
                                    ControlKind::Steer(m)
                                    | ControlKind::FollowUp(m)
                                    | ControlKind::Observation(m) => Some(m),
                                    _ => None,
                                });
                            if let Some(message) = message {
                                let index = self
                                    .cp
                                    .messages
                                    .iter()
                                    .enumerate()
                                    .skip(self.state.messages.position())
                                    .find_map(|(i, m)| (m.id == message.id).then_some(i))
                                    .ok_or("applied input is absent")?;
                                self.stage = DrainStage::Ordinary {
                                    through: index + 1,
                                    after: AfterOrdinary::Committed,
                                };
                            } else {
                                self.stage = DrainStage::Committed;
                            }
                        }
                        EventKind::ModelIntent { .. } | EventKind::ContextIntent { .. } => {
                            let emit_notice = matches!(event.kind, EventKind::ModelIntent { .. });
                            if self.state.turn.is_some() {
                                self.stage = DrainStage::Tools {
                                    active: None,
                                    after: AfterTools::Intent { emit_notice },
                                };
                            } else {
                                self.stage = DrainStage::IntentBegin { emit_notice };
                            }
                        }
                        EventKind::ModelResult { round, .. } => {
                            let index = assistant(self.cp, *round)?.0;
                            self.stage = DrainStage::Ordinary {
                                through: index + 1,
                                after: AfterOrdinary::ModelResultTools,
                            };
                        }
                        EventKind::StreamResolved {
                            model,
                            resolution: StreamResolution::Keep,
                            ..
                        } => {
                            if let Some(index) = self
                                .cp
                                .interrupted
                                .iter()
                                .rposition(|raw| &raw.operation == model)
                            {
                                let target = ModelTarget::Interrupted {
                                    index,
                                    operation: model.clone(),
                                    source: FinalSource::Interruption(index),
                                };
                                self.stage = DrainStage::ModelStart(target);
                                if let Some(event) = self.state.begin_turn() {
                                    return Ok(Some(event));
                                }
                            } else {
                                self.stage = DrainStage::Committed;
                            }
                        }
                        EventKind::ModelRetry {
                            operation,
                            round,
                            delay_ms,
                            message,
                            ..
                        } => {
                            self.state.end.retry(self.cp, *round)?;
                            self.state.turn = None;
                            // ModelRetry carries no attempt field. Count only this
                            // attempt chain, stopping at its original ModelIntent.
                            let attempt = self.cp.events.records()[..self.state.event]
                                .iter()
                                .rev()
                                .take_while(|event| {
                                    !matches!(
                                        &event.kind,
                                        EventKind::ModelIntent {
                                            operation: prior,
                                            round: r,
                                            ..
                                        } if prior.run == operation.run && r == round
                                    )
                                })
                                .filter(|event| {
                                    matches!(
                                        &event.kind,
                                        EventKind::ModelRetry {
                                            operation: prior,
                                            round: r,
                                            ..
                                        } if prior.run == operation.run && r == round
                                    )
                                })
                                .count();
                            let max_attempts = usize::try_from(self.cp.limits.model_retries)
                                .map_err(|_| "retry limit cannot be represented in an event")?;
                            self.stage = DrainStage::Committed;
                            return Ok(Some(AgentEvent::Retry {
                                attempt,
                                max_attempts,
                                delay_ms: *delay_ms,
                                error_message: message.clone(),
                            }));
                        }
                        EventKind::ContextResult {
                            answer: sawyer_runtime::context::ContextAnswer::Compacted { .. },
                            ..
                        } => {
                            let prompts = self.options.compaction.as_ref().ok_or(
                                "committed compaction has no supplied presentation prompts",
                            )?;
                            if let Some(info) = crate::context::committed_compaction(
                                event,
                                self.cp,
                                &prompts.borrowed(),
                            )? {
                                if self.state.context_notice.is_some() {
                                    return Err(
                                        "a second context notice precedes a model reservation"
                                            .to_string(),
                                    );
                                }
                                self.state.context_notice = Some(ContextNotice::Compacted {
                                    before: info.tokens_before,
                                    after: info.tokens_after,
                                    omitted: info.omission.omitted_messages,
                                    truncated: info.omission.truncated_items,
                                });
                            }
                            self.stage = DrainStage::Committed;
                        }
                        EventKind::ContextFailed { reason, .. } => {
                            if self.state.context_notice.is_some() {
                                return Err("a second context notice precedes a model reservation"
                                    .to_string());
                            }
                            self.state.context_notice = Some(ContextNotice::Failed(reason.clone()));
                            self.stage = DrainStage::Committed;
                        }
                        _ => {
                            self.stage = DrainStage::Committed;
                        }
                    }
                }
                DrainStage::IntentBegin { emit_notice } => {
                    self.stage = if emit_notice {
                        DrainStage::IntentNotice
                    } else {
                        DrainStage::Committed
                    };
                    if let Some(event) = self.state.begin_turn() {
                        return Ok(Some(event));
                    }
                }
                DrainStage::IntentNotice => {
                    self.stage = DrainStage::Committed;
                    if let Some(notice) = self.state.context_notice.take() {
                        return Ok(Some(notice.event()));
                    }
                }
                DrainStage::Ordinary { through, after } => {
                    match self.state.messages.next_through(
                        self.cp,
                        &self.state.presentation,
                        through,
                    )? {
                        MessagePlan::CaughtUp => {
                            self.stage = match after {
                                AfterOrdinary::Committed => DrainStage::Committed,
                                AfterOrdinary::ModelResultTools => DrainStage::Tools {
                                    active: None,
                                    after: AfterTools::Committed,
                                },
                            };
                        }
                        MessagePlan::ToolBarrier(_) => {
                            self.stage = DrainStage::Tools {
                                active: None,
                                after: AfterTools::OrdinaryBarrier {
                                    through,
                                    after,
                                    emitted: false,
                                },
                            };
                        }
                        MessagePlan::Message(index) => {
                            if self.cp.messages[index].role == Role::Assistant {
                                // This stage runs for the active Applied or ModelResult
                                // event. Do not scan historical events for its source.
                                let receipt = self
                                    .state
                                    .event
                                    .checked_sub(1)
                                    .ok_or("assistant receipt cursor is absent")?;
                                let (operation, round) = match &self.cp.events[receipt].kind {
                                    EventKind::ModelResult {
                                        operation, round, ..
                                    } if self.cp.messages[index].id
                                        == assistant_message_id(operation.run, *round) =>
                                    {
                                        (operation.clone(), *round)
                                    }
                                    _ => {
                                        return Err(
                                            "assistant message has no committed result receipt"
                                                .to_string(),
                                        );
                                    }
                                };
                                let target = ModelTarget::Ordinary {
                                    index,
                                    operation,
                                    round,
                                    source: FinalSource::Message {
                                        index,
                                        event: receipt,
                                    },
                                    through,
                                    after,
                                };
                                self.stage = DrainStage::ModelStart(target);
                                if let Some(event) = self.state.begin_turn() {
                                    return Ok(Some(event));
                                }
                            } else if self.state.turn.is_some() {
                                self.stage = DrainStage::Tools {
                                    active: None,
                                    after: AfterTools::OrdinaryNonAssistant {
                                        index,
                                        through,
                                        after,
                                    },
                                };
                            } else {
                                self.stage = DrainStage::OrdinaryNonAssistantBegin {
                                    index,
                                    through,
                                    after,
                                };
                            }
                        }
                    }
                }
                DrainStage::OrdinaryNonAssistantBegin {
                    index,
                    through,
                    after,
                } => {
                    self.stage = DrainStage::OrdinaryNonAssistantStart {
                        index,
                        through,
                        after,
                    };
                    if let Some(event) = self.state.begin_turn() {
                        return Ok(Some(event));
                    }
                }
                DrainStage::OrdinaryNonAssistantStart {
                    index,
                    through,
                    after,
                } => {
                    let message = crate::projection::decode(&self.cp.messages[index])?;
                    self.stage = DrainStage::OrdinaryNonAssistantEnd {
                        index,
                        through,
                        after,
                    };
                    return Ok(Some(AgentEvent::MessageStart { message }));
                }
                DrainStage::OrdinaryNonAssistantEnd {
                    index,
                    through,
                    after,
                } => {
                    let message = crate::projection::decode(&self.cp.messages[index])?;
                    self.stage = DrainStage::OrdinaryNonAssistantRecord {
                        index,
                        through,
                        after,
                    };
                    return Ok(Some(AgentEvent::MessageEnd { message }));
                }
                DrainStage::OrdinaryNonAssistantRecord {
                    index,
                    through,
                    after,
                } => {
                    self.state.end.message_ended(self.cp, index)?;
                    self.stage = DrainStage::Ordinary { through, after };
                }
                DrainStage::ModelStart(target) => {
                    let cursor = self.state.model.committed(
                        self.cp,
                        target.operation(),
                        target.source(),
                        self.options.max_tokens,
                    )?;
                    self.stage = DrainStage::Model {
                        cursor,
                        target,
                        record_end: false,
                    };
                }
                DrainStage::Model {
                    mut cursor,
                    target,
                    record_end,
                } => {
                    if record_end {
                        match &target {
                            ModelTarget::Ordinary { index, .. } => {
                                self.state.end.message_ended(self.cp, *index)?;
                            }
                            ModelTarget::Interrupted { index, .. } => {
                                self.state.end.interrupted_ended(self.cp, *index)?;
                            }
                        }
                    }
                    match cursor.next()? {
                        Some(event) => {
                            let ended = matches!(event, AgentEvent::MessageEnd { .. });
                            self.stage = DrainStage::Model {
                                cursor,
                                target,
                                record_end: ended,
                            };
                            return Ok(Some(event));
                        }
                        None => match target {
                            ModelTarget::Ordinary {
                                operation,
                                round,
                                source,
                                through,
                                after,
                                ..
                            } => {
                                let intent_index = intent(self.cp, &operation)?.0;
                                self.state.turn = Some(VisibleTurn::new(
                                    self.cp,
                                    operation,
                                    round,
                                    intent_index,
                                    source,
                                )?);
                                self.stage = DrainStage::Ordinary { through, after };
                            }
                            ModelTarget::Interrupted {
                                operation, source, ..
                            } => {
                                let (intent_index, round) = intent(self.cp, &operation)?;
                                self.state.turn = Some(VisibleTurn::new(
                                    self.cp,
                                    operation,
                                    round,
                                    intent_index,
                                    source,
                                )?);
                                self.stage = DrainStage::Committed;
                            }
                        },
                    }
                }
                DrainStage::Tools { active, mut after } => match active {
                    None => {
                        let round = self
                            .state
                            .presentation
                            .current_round(self.cp)
                            .map_err(|e| e.to_string())?;
                        let catalog =
                            self.state
                                .round_catalog(&self.options.lists, self.cp, round)?;
                        match drain::next_tool(
                            &mut self.state.presentation,
                            self.cp,
                            &catalog,
                            self.options.mode,
                        )
                        .map_err(|e| e.to_string())?
                        {
                            Some(plan) => {
                                let position = match &plan {
                                    ToolPlan::Start(p)
                                    | ToolPlan::Final(p)
                                    | ToolPlan::Recovery(p) => *p,
                                };
                                if self.state.presentation.began() && self.state.turn.is_none() {
                                    let (index, event, operation, intent_index) =
                                        assistant(self.cp, position.round)?;
                                    if index >= self.state.presentation.message_baseline() {
                                        return Err(
                                            "new tool round precedes its assistant MessageEnd"
                                                .to_string(),
                                        );
                                    }
                                    self.state.turn = Some(VisibleTurn::new(
                                        self.cp,
                                        operation,
                                        position.round,
                                        intent_index,
                                        FinalSource::Message { index, event },
                                    )?);
                                }
                                if let Some(event) = self.state.begin_turn() {
                                    if let AfterTools::OrdinaryBarrier { emitted, .. } = &mut after
                                    {
                                        *emitted = true;
                                    }
                                    self.stage = DrainStage::Tools {
                                        active: Some(ActiveTool::Plan(plan)),
                                        after,
                                    };
                                    return Ok(Some(event));
                                }
                                self.stage = DrainStage::Tools {
                                    active: Some(ActiveTool::Plan(plan)),
                                    after,
                                };
                            }
                            None => match after {
                                AfterTools::Done => return Ok(None),
                                AfterTools::Committed => {
                                    self.stage = DrainStage::Committed;
                                }
                                AfterTools::Intent { emit_notice } => {
                                    self.stage = DrainStage::IntentBegin { emit_notice };
                                    if let Some(event) = self.state.end_turn(self.cp)? {
                                        return Ok(Some(event));
                                    }
                                }
                                AfterTools::OrdinaryBarrier {
                                    through,
                                    after,
                                    emitted,
                                } => {
                                    if !emitted {
                                        return Err(
                                            "ordinary message is blocked by an unpresented tool result"
                                                .to_string(),
                                        );
                                    }
                                    self.stage = DrainStage::Ordinary { through, after };
                                }
                                AfterTools::OrdinaryNonAssistant {
                                    index,
                                    through,
                                    after,
                                } => {
                                    self.stage = DrainStage::OrdinaryNonAssistantBegin {
                                        index,
                                        through,
                                        after,
                                    };
                                    if let Some(event) = self.state.end_turn(self.cp)? {
                                        return Ok(Some(event));
                                    }
                                }
                            },
                        }
                    }
                    Some(ActiveTool::Plan(plan)) => match plan {
                        ToolPlan::Start(position) => {
                            let event = render_tool::start(self.cp, position)?;
                            if let AfterTools::OrdinaryBarrier { emitted, .. } = &mut after {
                                *emitted = true;
                            }
                            self.stage = DrainStage::Tools {
                                active: None,
                                after,
                            };
                            return Ok(Some(event));
                        }
                        ToolPlan::Recovery(position) => {
                            let event = render_tool::recovery(self.cp, position)?;
                            if let AfterTools::OrdinaryBarrier { emitted, .. } = &mut after {
                                *emitted = true;
                            }
                            self.stage = DrainStage::Tools {
                                active: None,
                                after,
                            };
                            return Ok(Some(event));
                        }
                        ToolPlan::Final(position) => {
                            let cursor = ToolFinal::new(self.cp, position)?;
                            self.stage = DrainStage::Tools {
                                active: Some(ActiveTool::Final {
                                    position,
                                    cursor,
                                    record_end: false,
                                }),
                                after,
                            };
                        }
                    },
                    Some(ActiveTool::Final {
                        position,
                        mut cursor,
                        record_end,
                    }) => {
                        if record_end {
                            self.state.end.tool_ended(self.cp, position)?;
                            if let Some(turn) = &mut self.state.turn {
                                turn.message_ended(self.cp, position)?;
                            }
                        }
                        match cursor.next()? {
                            Some(event) => {
                                let ended = matches!(event, AgentEvent::MessageEnd { .. });
                                if let AfterTools::OrdinaryBarrier { emitted, .. } = &mut after {
                                    *emitted = true;
                                }
                                self.stage = DrainStage::Tools {
                                    active: Some(ActiveTool::Final {
                                        position,
                                        cursor,
                                        record_end: ended,
                                    }),
                                    after,
                                };
                                return Ok(Some(event));
                            }
                            None => {
                                self.stage = DrainStage::Tools {
                                    active: None,
                                    after,
                                };
                            }
                        }
                    }
                },
            }
        }
    }
}

/// Private until the typed Host and the full wire/allocation fixtures are in.
/// Construction captures the actual owned runner even before the first poll.
pub(super) fn run<H>(
    owner: Owner,
    host: Arc<H>,
    options: Options,
) -> (AgentEventStream, Arc<Diagnostics>)
where
    H: Host<Event = HostFrame> + Send + Sync + 'static,
    H::Progress: Send,
    H::Operation: Send,
    H::Delay: Send,
{
    run_with_sink(owner, host, options, NoopProjectionSink)
}

pub(super) fn run_with_sink<H, S>(
    owner: Owner,
    host: Arc<H>,
    options: Options,
    sink: S,
) -> (AgentEventStream, Arc<Diagnostics>)
where
    H: Host<Event = HostFrame> + Send + Sync + 'static,
    H::Progress: Send,
    H::Operation: Send,
    H::Delay: Send,
    S: ProjectionSink,
{
    let mut runner = OwnedRunner::new(owner, host);
    let diagnostics = Arc::new(Diagnostics {
        counts: options.diagnostics.clone(),
        snapshot_reads: AtomicUsize::new(0),
    });
    let stats = diagnostics.clone();
    let stream = AgentEventStream::new(async_stream::stream! {
        let mut state:Option<State>=None;
        let mut last=None;
        let mut terminal=None;
        let failure='run:loop {
            let Some(output)=runner.next().await else {break Some("execution stream ended without a terminal result".to_string());};
            stats.snapshot_reads.store(runner.snapshot_reads(),Ordering::Relaxed);
            match output {
                Output::Error(error)=>break Some(error.to_string()),
                Output::Started{..}=>{
                    let Some(cp)=runner.last_snapshot().cloned() else {break Some("runner start has no committed observation".into());};
                    if options.lists.resolve(&cp.policy_revision).is_none() {
                        break Some(super::host::UNKNOWN_LIST.into());
                    }
                    // Retain the bound observation before yielding anything.
                    // A projection error during this initial recovery drain
                    // must still close the AgentStart already seen by callers.
                    let bound=state.insert(State::bind(&cp));
                    last=Some(cp.clone());
                    if bound.presentation.began(){yield AgentEvent::AgentStart;}
                    {
                        let mut drain = bound.drain_tools(&cp, &options);
                        while let Some(event) = drain.next_event().transpose() {
                            match event {
                                Ok(event) => yield event,
                                Err(e) => break 'run Some(e),
                            }
                        }
                    }
                }
                Output::Host(frame)=>{
                    let (Some(state),Some(cp))=(&mut state,&last) else {break Some("host frame precedes runner start".into());};
                    match frame {
                        HostFrame::Fault(error)=>break Some(error.to_string()),
                        HostFrame::Model{operation,event}=>{if let Some(event)=state.model.frame(cp,operation,event){yield event;}},
                        HostFrame::Tool{operation,output}=>{
                            let round=match state.presentation.current_round(cp){Ok(round)=>round,Err(e)=>break Some(e.to_string())};
                            let catalog=match state.round_catalog(&options.lists,cp,round){Ok(catalog)=>catalog,Err(e)=>break Some(e)};
                            let mode=catalog.round_mode(cp,round,options.mode);
                            match state.tool.progress(&mut state.presentation,cp,mode,&operation,output){Ok(Some(event))=>yield event,Ok(None)=>{},Err(e)=>break Some(e)}
                        }
                    }
                }
                Output::NoWork(reason)=>{
                    if reason==SuccessorBlock::Budget {yield AgentEvent::RunBlocked{reason:include_str!("../../prompts/execution-budget-exhausted.md").trim_end().into()};}
                    break None;
                }
                Output::Runtime(_)|Output::Finished(_)=>{
                    let Some(cp)=runner.last_snapshot().cloned() else {break Some("runner output has no committed observation".into());};
                    last=Some(cp.clone());
                    let Some(state)=&mut state else {break Some("committed output precedes runner start".into());};
                    {
                        let mut drain = state.drain_committed(&cp, &options);
                        while let Some(event) = drain.next_event().transpose() {
                            match event {
                                Ok(event) => yield event,
                                Err(e) => break 'run Some(e),
                            }
                        }
                    }
                    if let Output::Finished(outcome)=output {terminal=Some(outcome);break None;}
                }
            }
        };
        // This also covers projection errors: release before failure flush.
        drop(runner);
        let (Some(mut state),Some(cp))=(state,last) else {if let Some(error)=failure {yield AgentEvent::RunError{error};}return;};
        stats.counts.rejected_frames.store(state.model.rejected_frames()+state.tool.rejected_frames(),Ordering::Relaxed);
        if failure.is_some(){state.presentation.fail();}
        if let Some(error)=failure {
            let mut projection_failed=false;
            {
                let mut drain = state.drain_tools(&cp, &options);
                while let Some(event) = drain.next_event().transpose() {
                    match event {
                        Ok(event) => yield event,
                        Err(error) => {
                            projection_failed = true;
                            sink.on_projection_error(&error);
                            break;
                        }
                    }
                }
            }
            if let Some(notice)=state.context_notice.take(){yield notice.event();}
            match state.end_turn(&cp){Ok(Some(event))=>yield event,Ok(None)=>{},Err(error)=>{projection_failed=true;sink.on_projection_error(&error)}}
            let modeled_failure=if projection_failed {false} else {
                match state.presentation.report_error(&cp){Ok(reported)=>reported,Err(error)=>{sink.on_projection_error(&error.to_string());false}}
            };
            yield AgentEvent::RunError{error};
            // Projectability is outside the reducer model. A fatal adapter
            // closure cannot mark undecodable pending finals as presented, but
            // must close the public invocation after its original RunError.
            let close=if modeled_failure {
                match state.presentation.end(&cp){Ok(Some(began))=>began,Ok(None)=>state.presentation.began(),Err(error)=>{sink.on_projection_error(&error.to_string());state.presentation.began()}}
            } else {state.presentation.began()};
            if close {
                let messages=match state.end.messages(&cp){
                    Ok(messages)=>messages,
                    Err(error)=>{sink.on_projection_error(&error);Vec::new()},
                };
                yield AgentEvent::AgentEnd{messages};
            }
            return;
        } else if let Some(outcome)=terminal {
            if let Some(notice)=state.context_notice.take(){yield notice.event();}
            match state.end_turn(&cp){Ok(Some(event))=>yield event,Ok(None)=>{},Err(error)=>yield AgentEvent::RunError{error}}
            if outcome==Terminal::Budget && cp.rounds >= cp.limits.rounds {
                    match usize::try_from(cp.limits.rounds) {
                        Ok(max_turns) => yield AgentEvent::MaxTurns{max_turns},
                        Err(_) => yield AgentEvent::RunError{error:"round limit cannot be represented in an event".into()},
                    }
            }
            if let Terminal::Failed(error)=outcome {if !state.end.failure_shown(){yield AgentEvent::RunError{error};}}
        }
        match state.presentation.end(&cp) {
            Ok(Some(true))=>match state.end.messages(&cp){Ok(messages)=>yield AgentEvent::AgentEnd{messages},Err(error)=>yield AgentEvent::RunError{error}},
            Ok(_)=>{},Err(error)=>yield AgentEvent::RunError{error: error.to_string()},
        }
    });
    (stream, diagnostics)
}

#[cfg(test)]
#[path = "pump_tests.rs"]
mod tests;
