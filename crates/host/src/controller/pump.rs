//! The runner schedules work. The pump drains each immutable observation
//! before it polls the runner again.
use super::{
    catalog::ToolCatalog,
    drain::{self, ToolPlan},
    end::EndMessages,
    frame::{assistant_message_id, HostFrame},
    lists::Lists,
    message_cursor::{MessageCursor, MessagePlan},
    owned::OwnedRunner,
    presentation::{PresentationState, ToolPosition},
    render_model::{FinalSource, ModelSurface},
    render_tool::{self, ToolFinal, ToolSurface},
    render_turn::VisibleTurn,
};
use crate::{compaction::CompactionPrompts, AgentEvent, AgentEventStream};
use async_stream::{stream, try_stream};
use futures::{Stream, StreamExt};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    context::ContextAnswer,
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
    compaction_started: Option<OperationId>,
    rejected_context_frames: usize,
    round_catalog: Option<(u64, Arc<ToolCatalog>)>,
}

fn assistant_index(cp: &Checkpoint, round: u64) -> Result<usize, String> {
    let expected = assistant_message_id(cp.run, round);
    cp.messages
        .iter()
        .rposition(|m| m.id == expected)
        .ok_or_else(|| "turn assistant is absent".into())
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
            compaction_started: None,
            rejected_context_frames: 0,
            round_catalog: None,
        }
    }

    /// The first observation of a round fixes its batch mode. A later list
    /// change cannot reorder events. This catalog grants no tool access.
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

    fn resume_turn(&mut self, cp: &Checkpoint, position: ToolPosition) -> Result<(), String> {
        if !self.presentation.began() || self.turn.is_some() {
            return Ok(());
        }
        let index = assistant_index(cp, position.round)?;
        let (event, operation) = cp
            .events
            .iter()
            .enumerate()
            .rev()
            .find_map(|(i, e)| match &e.kind {
                EventKind::ModelResult {
                    operation, round, ..
                } if *round == position.round && operation.run == cp.run => Some((i, operation)),
                _ => None,
            })
            .ok_or("turn result receipt is absent")?;
        let (intent, _) = intent(cp, operation)?;
        if index >= self.presentation.message_baseline() {
            return Err("new tool round precedes its assistant MessageEnd".into());
        }
        self.turn = Some(VisibleTurn::new(
            cp,
            operation.clone(),
            position.round,
            intent,
            FinalSource::Message { index, event },
            None,
        )?);
        Ok(())
    }

    fn notice(&mut self, notice: ContextNotice) -> Result<(), String> {
        if self.context_notice.is_some() {
            return Err("a second context notice precedes a model reservation".into());
        }
        self.context_notice = Some(notice);
        Ok(())
    }

    fn retry(
        &mut self,
        cp: &Checkpoint,
        operation: &OperationId,
        round: u64,
        delay_ms: u64,
        message: &str,
    ) -> Result<AgentEvent, String> {
        self.end.retry(cp, round)?;
        self.turn = None;
        // ModelRetry has no attempt field. Count back to the original intent.
        let mut attempt = 0;
        for event in cp.events.records()[..self.event].iter().rev() {
            match &event.kind {
                EventKind::ModelIntent {
                    operation: prior,
                    round: r,
                    ..
                } if prior.run == operation.run && *r == round => break,
                EventKind::ModelRetry {
                    operation: prior,
                    round: r,
                    ..
                } if prior.run == operation.run && *r == round => attempt += 1,
                _ => {}
            }
        }
        Ok(AgentEvent::Retry {
            attempt,
            max_attempts: usize::try_from(cp.limits.model_retries)
                .map_err(|_| "retry limit cannot be represented in an event")?,
            delay_ms,
            error_message: message.into(),
        })
    }
}

/// These streams borrow one snapshot. Each yield suspends the drain before
/// the next selection, so a slow consumer cannot build a queue of payloads.
#[derive(Clone, Copy)]
struct Observation<'a> {
    cp: &'a Checkpoint,
    options: &'a Options,
}

impl<'a> Observation<'a> {
    fn catalog(self, state: &mut State) -> Result<(u64, Arc<ToolCatalog>), String> {
        let round = state
            .presentation
            .current_round(self.cp)
            .map_err(|e| e.to_string())?;
        Ok((
            round,
            state.round_catalog(&self.options.lists, self.cp, round)?,
        ))
    }

    fn frame(self, state: &mut State, frame: HostFrame) -> Result<Option<AgentEvent>, String> {
        match frame {
            HostFrame::Fault(error) => Err(error.to_string()),
            HostFrame::Model { operation, event } => {
                Ok(state.model.frame(self.cp, operation, event))
            }
            HostFrame::Tool { operation, output } => {
                let (round, catalog) = self.catalog(state)?;
                let mode = catalog.round_mode(self.cp, round, self.options.mode);
                state
                    .tool
                    .progress(&mut state.presentation, self.cp, mode, &operation, output)
            }
            HostFrame::CompactionStart {
                operation,
                overflow,
            } => {
                let active = self
                    .cp
                    .context
                    .as_ref()
                    .and_then(|c| c.active.as_ref())
                    .is_some_and(|req| req.operation == operation && req.overflow == overflow);
                if !active
                    || !state.presentation.began()
                    || state.compaction_started.as_ref() == Some(&operation)
                {
                    state.rejected_context_frames += 1;
                    return Ok(None);
                }
                state.compaction_started = Some(operation);
                Ok(Some(AgentEvent::CompactionStart { overflow }))
            }
        }
    }

    fn next_tool(self, state: &mut State) -> Result<Option<ToolPlan>, String> {
        let (_, catalog) = self.catalog(state)?;
        drain::next_tool(
            &mut state.presentation,
            self.cp,
            &catalog,
            self.options.mode,
        )
        .map_err(|e| e.to_string())
    }

    fn tools(self, state: &'a mut State) -> impl Stream<Item = Result<AgentEvent, String>> + 'a {
        try_stream! {
            let cp = self.cp;
            while let Some(plan) = self.next_tool(state)? {
                let position = match plan {
                    ToolPlan::Start(p) | ToolPlan::Recovery(p) | ToolPlan::Final(p) => p,
                };
                state.resume_turn(cp, position)?;
                if let Some(event) = state.begin_turn() {
                    yield event;
                }
                match plan {
                    ToolPlan::Start(p) => yield render_tool::start(cp, p)?,
                    ToolPlan::Recovery(p) => yield render_tool::recovery(cp, p)?,
                    ToolPlan::Final(p) => {
                        let receipt = ToolFinal::new(cp, p)?;
                        let message = receipt.message.clone();
                        for event in receipt.events() {
                            yield event;
                        }
                        // MessageEnd is the last event of a tool final.
                        state.end.tool_ended(cp, p, message.clone())?;
                        if let Some(turn) = &mut state.turn {
                            turn.message_ended(cp, p, message)?;
                        }
                    }
                }
            }
        }
    }

    fn close_turn(
        self,
        state: &'a mut State,
    ) -> impl Stream<Item = Result<AgentEvent, String>> + 'a {
        try_stream! {
            if state.turn.is_some() {
                for await event in self.tools(state) {
                    yield event?;
                }
                if let Some(event) = state.end_turn(self.cp)? {
                    yield event;
                }
            }
        }
    }

    fn model(
        self,
        state: &'a mut State,
        operation: &'a OperationId,
        round: Option<u64>,
        source: FinalSource,
    ) -> impl Stream<Item = Result<AgentEvent, String>> + 'a {
        try_stream! {
            let cp = self.cp;
            if let Some(event) = state.begin_turn() {
                yield event;
            }
            let receipt = state.model.committed(cp, operation, source, self.options.max_tokens)?;
            for event in receipt.events() {
                let ended = matches!(event, AgentEvent::MessageEnd { .. });
                yield event;
                if ended {
                    let message = receipt.message.clone();
                    match source {
                        FinalSource::Message { index, .. } => {
                            state.end.message_ended(cp, index, Some(message))?;
                        }
                        FinalSource::Interruption(index) => {
                            state.end.interrupted_ended(cp, index, message)?;
                        }
                    }
                }
            }
            let (intent, intent_round) = intent(cp, operation)?;
            state.turn = Some(VisibleTurn::new(
                cp,
                operation.clone(),
                round.unwrap_or(intent_round),
                intent,
                source,
                Some(receipt.message),
            )?);
        }
    }

    fn ordinary(
        self,
        state: &'a mut State,
        through: usize,
        receipt: usize,
    ) -> impl Stream<Item = Result<AgentEvent, String>> + 'a {
        try_stream! {
            let cp = self.cp;
            loop {
                match state.messages.next_through(cp, &state.presentation, through)? {
                    MessagePlan::CaughtUp => break,
                    MessagePlan::ToolBarrier(_) => {
                        let mut emitted = false;
                        for await event in self.tools(state) {
                            yield event?;
                            emitted = true;
                        }
                        if !emitted {
                            Err("ordinary message is blocked by an unpresented tool result")?;
                        }
                    }
                    MessagePlan::Message(index) if cp.messages[index].role == Role::Assistant => {
                        // Only the active receipt can introduce this assistant.
                        let (operation, round) = match &cp.events[receipt].kind {
                            EventKind::ModelResult { operation, round, .. }
                                if cp.messages[index].id == assistant_message_id(operation.run, *round) => {
                                    (operation, *round)
                                }
                            _ => Err("assistant message has no committed result receipt")?,
                        };
                        let source = FinalSource::Message { index, event: receipt };
                        for await event in self.model(state, operation, Some(round), source) {
                            yield event?;
                        }
                    }
                    MessagePlan::Message(index) => {
                        for await event in self.close_turn(state) {
                            yield event?;
                        }
                        if let Some(event) = state.begin_turn() {
                            yield event;
                        }
                        let message = crate::projection::decode(&cp.messages[index])?;
                        yield AgentEvent::MessageStart { message: message.clone() };
                        yield AgentEvent::MessageEnd { message };
                        state.end.message_ended(cp, index, None)?;
                    }
                }
            }
        }
    }

    fn applied(self, id: &Id, sequence: u64, from: usize) -> Result<Option<usize>, String> {
        let controls = self.cp.controls.records();
        let Some(control) = controls
            .binary_search_by_key(&sequence, |c| c.sequence)
            .ok()
            .and_then(|index| controls.get(index))
            .filter(|c| &c.id == id)
        else {
            return Ok(None);
        };
        let message = match &control.kind {
            ControlKind::Steer(m) | ControlKind::FollowUp(m) | ControlKind::Observation(m) => m,
            _ => return Ok(None),
        };
        let index = self
            .cp
            .messages
            .iter()
            .enumerate()
            .skip(from)
            .find_map(|(i, m)| (m.id == message.id).then_some(i))
            .ok_or("applied input is absent")?;
        Ok(Some(index + 1))
    }

    fn compaction(self, state: &mut State, event: &Event) -> Result<(), String> {
        let prompts = self
            .options
            .compaction
            .as_ref()
            .ok_or("committed compaction has no supplied presentation prompts")?;
        if let Some(info) =
            crate::context::committed_compaction(event, self.cp, &prompts.borrowed())?
        {
            state.notice(ContextNotice::Compacted {
                before: info.tokens_before,
                after: info.tokens_after,
                omitted: info.omission.omitted_messages,
                truncated: info.omission.truncated_items,
            })?;
        }
        Ok(())
    }

    fn committed(
        self,
        state: &'a mut State,
    ) -> impl Stream<Item = Result<AgentEvent, String>> + 'a {
        try_stream! {
            let cp = self.cp;
            state.presentation.check(cp).map_err(|e| e.to_string())?;
            while let Some(event) = cp.events.get(state.event) {
                let receipt = state.event;
                state.event += 1;
                if event.run != cp.run {
                    continue;
                }
                match &event.kind {
                    EventKind::Applied { id, sequence } => {
                        if let Some(end) = self.applied(id, *sequence, state.messages.position())? {
                            for await event in self.ordinary(state, end, receipt) {
                                yield event?;
                            }
                        }
                    }
                    EventKind::ModelIntent { .. } | EventKind::ContextIntent { .. } => {
                        for await event in self.close_turn(state) {
                            yield event?;
                        }
                        if let Some(event) = state.begin_turn() {
                            yield event;
                        }
                        if matches!(event.kind, EventKind::ModelIntent { .. }) {
                            if let Some(notice) = state.context_notice.take() {
                                yield notice.event();
                            }
                        }
                    }
                    EventKind::ModelResult { operation, round, .. } => {
                        let index = assistant_index(cp, *round)?;
                        intent(cp, operation)?;
                        for await event in self.ordinary(state, index + 1, receipt) {
                            yield event?;
                        }
                        for await event in self.tools(state) {
                            yield event?;
                        }
                    }
                    EventKind::StreamResolved { model, resolution: StreamResolution::Keep, .. } => {
                        if let Some(index) = cp.interrupted.iter().rposition(|raw| &raw.operation == model) {
                            let source = FinalSource::Interruption(index);
                            for await event in self.model(state, model, None, source) {
                                yield event?;
                            }
                        }
                    }
                    EventKind::ModelRetry { operation, round, delay_ms, message, .. } => {
                        yield state.retry(cp, operation, *round, *delay_ms, message)?;
                    }
                    EventKind::ContextResult { answer: ContextAnswer::Compacted { .. }, .. } => {
                        self.compaction(state, event)?;
                    }
                    EventKind::ContextFailed { reason, .. } => {
                        state.notice(ContextNotice::Failed(reason.clone()))?;
                    }
                    _ => {}
                }
            }
            for await event in self.tools(state) {
                yield event?;
            }
        }
    }

    fn failure(
        self,
        mut state: State,
        error: String,
        sink: &'a impl ProjectionSink,
    ) -> impl Stream<Item = AgentEvent> + 'a {
        stream! {
            let cp = self.cp;
            state.presentation.fail();
            let mut projection_failed = false;
            for await event in self.tools(&mut state) {
                match event {
                    Ok(event) => yield event,
                    Err(error) => {
                        projection_failed = true;
                        sink.on_projection_error(&error);
                        break;
                    }
                }
            }
            if let Some(notice) = state.context_notice.take() {
                yield notice.event();
            }
            match state.end_turn(cp) {
                Ok(Some(event)) => yield event,
                Ok(None) => {}
                Err(error) => {
                    projection_failed = true;
                    sink.on_projection_error(&error);
                }
            }
            let reported = !projection_failed && state.presentation.report_error(cp)
                .unwrap_or_else(|error| {
                    sink.on_projection_error(&error.to_string());
                    false
                });
            yield AgentEvent::RunError { error };
            // A bad payload cannot satisfy the reducer's end guard. Still close
            // a started invocation with only the messages that reached MessageEnd.
            let mut close = state.presentation.began();
            if reported {
                match state.presentation.end(cp) {
                    Ok(Some(began)) => close = began,
                    Ok(None) => {}
                    Err(error) => sink.on_projection_error(&error.to_string()),
                }
            }
            if close {
                let messages = state.end.messages(cp).unwrap_or_else(|error| {
                    sink.on_projection_error(&error);
                    Vec::new()
                });
                yield AgentEvent::AgentEnd { messages };
            }
        }
    }

    fn finish(
        self,
        mut state: State,
        terminal: Option<Terminal>,
    ) -> impl Stream<Item = AgentEvent> + 'a {
        stream! {
            let cp = self.cp;
            if let Some(outcome) = terminal {
                if let Some(notice) = state.context_notice.take() {
                    yield notice.event();
                }
                match state.end_turn(cp) {
                    Ok(Some(event)) => yield event,
                    Ok(None) => {}
                    Err(error) => yield AgentEvent::RunError { error },
                }
                match outcome {
                    Terminal::Budget if cp.rounds >= cp.limits.rounds => {
                        match usize::try_from(cp.limits.rounds) {
                            Ok(max_turns) => yield AgentEvent::MaxTurns { max_turns },
                            Err(_) => yield AgentEvent::RunError {
                                error: "round limit cannot be represented in an event".into(),
                            },
                        }
                    }
                    Terminal::Budget | Terminal::Completed | Terminal::Cancelled => {}
                    Terminal::Failed(error) => {
                        if !state.end.failure_shown() {
                            yield AgentEvent::RunError { error };
                        }
                    }
                    _ => {
                        if !state.end.failure_shown() {
                            yield AgentEvent::RunError {
                                error: "unsupported terminal outcome".into(),
                            };
                        }
                    }
                }
            }
            match state.presentation.end(cp) {
                Ok(Some(true)) => match state.end.messages(cp) {
                    Ok(messages) => yield AgentEvent::AgentEnd { messages },
                    Err(error) => yield AgentEvent::RunError { error },
                },
                Ok(_) => {}
                Err(error) => yield AgentEvent::RunError { error: error.to_string() },
            }
        }
    }
}

#[derive(Default)]
struct Invocation {
    state: Option<State>,
    terminal: Option<Terminal>,
}

impl Invocation {
    fn drive<'a>(
        &'a mut self,
        runner: &'a mut OwnedRunner,
        options: &'a Options,
        stats: &'a Diagnostics,
    ) -> impl Stream<Item = Result<AgentEvent, String>> + 'a {
        try_stream! {
            loop {
                let output = runner.next().await
                    .ok_or("execution stream ended without a terminal result")?;
                stats.snapshot_reads.store(runner.snapshot_reads(), Ordering::Relaxed);
                match output {
                    Output::Error(error) => Err(error.to_string())?,
                    Output::Started { .. } => {
                        let cp = runner.last_snapshot()
                            .ok_or("runner start has no committed observation")?;
                        options.lists.resolve(&cp.policy_revision)
                            .ok_or(super::host::UNKNOWN_LIST)?;
                        // Bind before AgentStart so a failed recovery still closes the invocation.
                        let state = self.state.insert(State::bind(cp));
                        if state.presentation.began() {
                            yield AgentEvent::AgentStart;
                        }
                        let observation = Observation { cp, options };
                        for await event in observation.tools(state) {
                            yield event?;
                        }
                    }
                    Output::Host(frame) => {
                        let state = self.state.as_mut().ok_or("host frame precedes runner start")?;
                        let cp = runner.last_snapshot().ok_or("host frame precedes runner start")?;
                        let observation = Observation { cp, options };
                        if let Some(event) = observation.frame(state, frame)? {
                            yield event;
                        }
                    }
                    Output::NoWork(reason) => {
                        if reason == SuccessorBlock::Budget {
                            yield AgentEvent::RunBlocked {
                                reason: include_str!("../../prompts/execution-budget-exhausted.md")
                                    .trim_end().into(),
                            };
                        }
                        break;
                    }
                    Output::Runtime(_) | Output::Finished(_) => {
                        let cp = runner.last_snapshot()
                            .ok_or("runner output has no committed observation")?;
                        let state = self.state.as_mut()
                            .ok_or("committed output precedes runner start")?;
                        let observation = Observation { cp, options };
                        for await event in observation.committed(state) {
                            yield event?;
                        }
                        if let Output::Finished(outcome) = output {
                            self.terminal = Some(outcome);
                            break;
                        }
                    }
                    _ => Err("unsupported runner output".to_string())?,
                }
            }
        }
    }
}

/// The stream owns the runner even before the first poll.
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
    let stream = AgentEventStream::new(stream! {
        let mut invocation = Invocation::default();
        let mut failure = None;
        for await event in invocation.drive(&mut runner, &options, &stats) {
            match event {
                Ok(event) => yield event,
                Err(error) => {
                    failure = Some(error);
                    break;
                }
            }
        }
        // Keep the last committed snapshot but release ownership before any failure flush.
        let last = runner.last_snapshot().cloned();
        drop(runner);
        let (Some(state), Some(cp)) = (invocation.state, last) else {
            if let Some(error) = failure {
                yield AgentEvent::RunError { error };
            }
            return;
        };
        let rejected = state.model.rejected_frames()
            + state.tool.rejected_frames()
            + state.rejected_context_frames;
        stats.counts.rejected_frames.store(rejected, Ordering::Relaxed);
        let observation = Observation { cp: &cp, options: &options };
        if let Some(error) = failure {
            for await event in observation.failure(state, error, &sink) {
                yield event;
            }
        } else {
            for await event in observation.finish(state, invocation.terminal) {
                yield event;
            }
        }
    });
    (stream, diagnostics)
}

#[cfg(test)]
#[path = "pump_tests.rs"]
mod tests;
