//! Execution boundary for an already committed dispatch. Neither a cached Tool
//! nor a persisted Grant authorizes itself: the snapshot of the dispatch, the
//! tool list of its grant, and the injected host-policy verifier must all
//! agree before invoking the tool.
use super::{
    api::Delay,
    catalog::extract_run_in_background,
    execution,
    frame::HostFrame,
    jobs::{self, JobDelivery, JobSupervisor},
    lists::{Entry, Lists},
    tool_result,
};
use futures::{future::BoxFuture, stream::BoxStream, FutureExt, StreamExt};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{
        Dispatch, EffectClass, Grant, JobRecord, JobState, NotRunCode, OperationId, ToolOutcome,
    },
    runner::{Completion, Frame},
};
use sawyer_runtime_interfaces::{
    nested::{NestedStartGate, STARTS_SEALED},
    AbortSignal, TimeoutPolicy, Tool, ToolBehavior, ToolEvent, ToolExecutionMode, ToolInvocation,
    ToolOutput,
};
use sawyer_runtime_messages::ToolResultMessage;
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc, Mutex, PoisonError},
    task::Poll,
    time::Duration,
};

/// The start gate and the abort signal have different lifetimes. A seal
/// blocks new tool entries. Only the end of the family sends an abort.
#[derive(Clone, Default)]
struct Family {
    gate: NestedStartGate,
    abort: AbortSignal,
}

/// Each model dispatch owns one family.
///
/// The signal is set when the tool of the parent call ends. A nested call
/// that still runs then gets an abort request, and its tool gives its own
/// receipt, as it does at a cancel of the run. Without this, the result of
/// the parent waits for a nested call that nothing stops.
#[derive(Default)]
pub(crate) struct Families(Mutex<BTreeMap<OperationId, Family>>);
impl Families {
    fn open(&self, parent: &OperationId) -> NestedStartGate {
        let family = Family::default();
        let gate = family.gate.clone();
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(parent.clone(), family);
        gate
    }
    fn of(&self, parent: &OperationId) -> Option<Family> {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(parent)
            .cloned()
    }
    fn end(&self, parent: &OperationId) {
        let ended = self
            .0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(parent);
        if let Some(family) = ended {
            family.abort.abort();
        }
    }
}

pub(crate) type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;
/// Trusted, effect-free policy check of the exact grant, including host data.
/// Required explicitly; no allow-all or acceptance of foreign stored data.
pub(crate) type VerifyGrant = Arc<dyn Fn(&Grant) -> bool + Send + Sync>;

pub(crate) struct Inputs {
    pub lists: Arc<Lists>,
    pub mode: ToolExecutionMode,
    pub verify: VerifyGrant,
    pub signal: AbortSignal,
    pub clock: Clock,
    pub delay: Delay,
    pub job_timeout: Option<Duration>,
    pub sync_grace: Duration,
    pub jobs: Option<JobSupervisor>,
    pub diagnostics: Arc<Diagnostics>,
    pub families: Arc<Families>,
}
pub(crate) use super::diagnostics::Counters as Diagnostics;
/// The committed record of this dispatch: a call of the model, or a nested call.
enum Record {
    Model,
    /// `parent` is the dispatch of the call that made this call.
    Nested {
        parent: OperationId,
    },
}

fn record(snapshot: &Checkpoint, dispatch: &Dispatch) -> Option<Record> {
    Some(match snapshot.running_record(dispatch)? {
        None => Record::Model,
        Some(parent) => Record::Nested {
            parent: parent.clone(),
        },
    })
}

/// The cause of a call with a dispatch reservation that the controller does
/// not start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NotRun {
    /// A change of the tool list committed after the dispatch reservation.
    ListChanged,
    /// A steer or a cancel committed after the dispatch reservation.
    Interrupted,
    /// The tool of the parent call ended before the start of its nested
    /// call.
    ParentEnded,
    /// The parent stopped new calls before this tool entered.
    Sealed,
    /// One more input of the dispatch does not bind the session, or the
    /// tool does not accept the arguments. This is an internal error.
    Mismatch,
}
impl NotRun {
    /// Return the stable public cause code for this unstarted dispatch.
    pub(crate) fn code(self) -> NotRunCode {
        match self {
            Self::ListChanged => NotRunCode::ListChanged,
            Self::Interrupted => NotRunCode::Interrupted,
            Self::ParentEnded => NotRunCode::ParentEnded,
            Self::Sealed => NotRunCode::ParentSealed,
            Self::Mismatch => NotRunCode::Mismatch,
        }
    }

    /// The one text of each cause. The model gets it as the result of the
    /// call.
    pub(crate) fn text(self) -> &'static str {
        match self {
            Self::ListChanged => include_str!("../../prompts/tool-not-run-list-changed.md"),
            Self::Interrupted => include_str!("../../prompts/tool-not-run-interrupted.md"),
            Self::Sealed => STARTS_SEALED,
            Self::ParentEnded | Self::Mismatch => {
                include_str!("../../prompts/tool-execution-mismatch.md")
            }
        }
        .trim_end()
    }
}

/// The record of the dispatch, and the tool list of its grant. The list is
/// the one that checked the call for the grant.
///
/// `snapshot` is the session at the read of the runner, after the commit of
/// the dispatch reservation. A change of the list, a steer, or a cancel can
/// commit between the two. The grant then does not bind the session, and
/// the tool does not start: no tool starts under a list that is not the list
/// of its grant. `specs/kernel/tool_list.qnt` has this rule.
fn bound(
    snapshot: &Checkpoint,
    dispatch: &Dispatch,
    inputs: &Inputs,
) -> Result<(Record, Arc<Entry>), NotRun> {
    let op = &dispatch.operation;
    let grant = &dispatch.grant;
    let record = record(snapshot, dispatch).ok_or(NotRun::Mismatch)?;
    let same_run = snapshot.owner_active
        && op.lane == snapshot.lane
        && op.run == snapshot.run
        && op.owner == snapshot.owner_generation
        && grant.authorization.lane == snapshot.lane
        && grant.authorization.run == snapshot.run
        && grant.authorization.owner == snapshot.owner_generation
        && grant.run == snapshot.run
        && grant.round == snapshot.rounds
        && grant.scope == snapshot.scope;
    if !same_run {
        return Err(NotRun::Mismatch);
    }
    if grant.policy_revision != snapshot.policy_revision {
        return Err(NotRun::ListChanged);
    }
    if grant.epoch != snapshot.epoch {
        return Err(NotRun::Interrupted);
    }
    let list = inputs
        .lists
        .resolve(&grant.policy_revision)
        .ok_or(NotRun::Mismatch)?;
    let nested = matches!(record, Record::Nested { .. }).then_some(grant.call.name.as_str());
    let mode = list
        .catalog
        .call_mode(snapshot, grant.round, nested, inputs.mode);
    if (!grant.parallel || mode == ToolExecutionMode::Parallel) && (inputs.verify)(grant) {
        Ok((record, list))
    } else {
        Err(NotRun::Mismatch)
    }
}
fn not_run(dispatch: &Dispatch, cause: NotRun, timestamp: i64) -> ToolOutcome {
    let text = cause.text();
    let message = ToolResultMessage {
        tool_call_id: dispatch.grant.call.id.0.clone(),
        tool_name: dispatch.grant.call.name.clone(),
        content: ToolOutput::text(text).content,
        details: Some(serde_json::Value::Null),
        is_error: true,
        timestamp,
    };
    let value = serde_json::to_value(&message)
        .unwrap_or_else(|_| serde_json::Value::String(text.to_string()));
    ToolOutcome::NotRun {
        value,
        code: cause.code(),
    }
}
/// Set `own` when the run signal is set, or when the tool of the parent
/// ends.
fn linked(
    run: AbortSignal,
    family: AbortSignal,
    own: AbortSignal,
) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        let (mut run, mut family) = (Box::pin(run.wait()), Box::pin(family.wait()));
        futures::future::poll_fn(|cx| {
            if run.as_mut().poll(cx).is_ready() || family.as_mut().poll(cx).is_ready() {
                Poll::Ready(())
            } else {
                Poll::Pending
            }
        })
        .await;
        own.abort();
    })
}
fn owned_tool_stream(
    tool: Arc<dyn Tool>,
    invocation: ToolInvocation,
    signal: AbortSignal,
) -> BoxStream<'static, ToolEvent> {
    Box::pin(async_stream::stream! {
        let mut stream = tool.execute(invocation, signal);
        while let Some(event) = stream.next().await {
            yield event;
        }
    })
}

fn known_error_outcome(call_id: &str, name: &str, text: String, clock: &Clock) -> ToolOutcome {
    let message = ToolResultMessage {
        tool_call_id: call_id.to_owned(),
        tool_name: name.to_owned(),
        content: ToolOutput::text(&text).content,
        details: Some(Value::Null),
        is_error: true,
        timestamp: (clock)(),
    };
    let value = serde_json::to_value(&message).unwrap_or(Value::String(text));
    ToolOutcome::Completed {
        value,
        error: true,
        terminate: false,
    }
}

fn backgrounded_outcome(
    call_id: &str,
    tool_name: &str,
    job: JobRecord,
    clock: &Clock,
    auto_after: Option<Duration>,
) -> ToolOutcome {
    let intro = match auto_after {
        Some(limit) => format!(
            "Tool {tool_name} is still running after {}s and was moved to the background as job {}.",
            limit.as_secs(),
            job.id.0
        ),
        None => format!("Started background job {} ({tool_name}).", job.id.0),
    };
    let text = format!(
        "{intro} This is not the final result. Continue independent work, or finish your turn. \
         You will receive the output automatically when it finishes. Do not poll."
    );
    let mut output = ToolOutput::text(text);
    output.details = json!({
        "kind": "background_job",
        "id": job.id.0,
        "short_id": job.short_id,
        "tool_name": tool_name,
        "status": if job.state == JobState::Queued { "queued" } else { "running" },
    });
    let message = ToolResultMessage {
        tool_call_id: call_id.to_owned(),
        tool_name: tool_name.to_owned(),
        content: output.content,
        details: Some(output.details),
        is_error: false,
        timestamp: (clock)(),
    };
    let value = serde_json::to_value(&message).unwrap_or(Value::String(intro));
    ToolOutcome::Backgrounded {
        job: Box::new(job),
        value,
    }
}

fn delay_ms(duration: Duration) -> u64 {
    duration.as_millis().min(u128::from(u64::MAX)) as u64
}

fn linked_single(run: AbortSignal, own: AbortSignal) -> Pin<Box<dyn Future<Output = ()> + Send>> {
    Box::pin(async move {
        run.wait().await;
        own.abort();
    })
}

enum ForegroundStep {
    Event(Option<ToolEvent>),
    Detach(Option<Duration>),
}

enum SyncStep {
    Frame(Option<Frame<HostFrame>>),
    TimedOut,
}

struct Prepared {
    tool: Arc<dyn Tool>,
    invocation: ToolInvocation,
    record: Record,
    family: Option<AbortSignal>,
    behavior: ToolBehavior,
    timeout_policy: TimeoutPolicy,
    delivery: JobDelivery,
    requested_background: bool,
    effect: EffectClass,
    round: u64,
}

pub(crate) fn perform(
    inputs: Arc<Inputs>,
    dispatch: Dispatch,
    snapshot: Arc<Checkpoint>,
) -> BoxStream<'static, Frame<HostFrame>> {
    Box::pin(async_stream::stream! {
        let prepared: Result<Prepared, Result<NotRun, String>> =
            bound(&snapshot, &dispatch, &inputs)
                .map_err(Ok)
                .and_then(|(record, list)| {
                    let call = &dispatch.grant.call;
                    let entry = list.catalog.get(&call.name).ok_or(Ok(NotRun::Mismatch))?;
                    let raw_arguments = call.arguments.parsed().ok_or(Ok(NotRun::Mismatch))?;
                    let is_nested = matches!(record, Record::Nested { .. });
                    let bg_enabled = inputs.jobs.is_some() && !is_nested;
                    let (stripped, requested_background) = extract_run_in_background(
                        entry.behavior,
                        entry.inject_background_param,
                        bg_enabled,
                        &raw_arguments,
                    )
                    .map_err(Err)?;
                    let arguments = sawyer_runtime_messages::validation::validate_execution_arguments(
                        &call.name,
                        &entry.definition.parameters,
                        &stripped,
                    )
                    .map_err(|_| Ok(NotRun::Mismatch))?;
                    // A nested call runs only while the tool of its parent executes.
                    let family = match &record {
                        Record::Nested { parent } => {
                            let family =
                                inputs.families.of(parent).ok_or(Ok(NotRun::ParentEnded))?;
                            if family.gate.is_sealed() {
                                return Err(Ok(NotRun::Sealed));
                            }
                            Some(family.abort)
                        }
                        Record::Model => None,
                    };
                    Ok(Prepared {
                        tool: entry.tool.clone(),
                        invocation: ToolInvocation {
                            call_id: call.id.0.clone(),
                            arguments,
                            job_id: None,
                        },
                        record,
                        family,
                        behavior: entry.behavior,
                        timeout_policy: entry.timeout_policy,
                        delivery: entry.delivery,
                        requested_background,
                        effect: dispatch.grant.effect.clone(),
                        round: dispatch.grant.round,
                    })
                });
        // No snapshot or original argument payload retained across invocation.
        drop(snapshot);
        let Prepared {
            tool,
            mut invocation,
            record,
            family,
            behavior,
            timeout_policy,
            delivery,
            requested_background,
            effect,
            round,
        } = match prepared {
            Ok(prepared) => prepared,
            Err(Ok(cause)) => {
                if cause == NotRun::Mismatch {
                    inputs.diagnostics.mismatches.fetch_add(1, Ordering::Relaxed);
                }
                let outcome = not_run(&dispatch, cause, (inputs.clock)());
                drop(dispatch);
                yield Frame::complete(Completion::Tool(outcome));
                return;
            }
            Err(Err(error)) => {
                let outcome = known_error_outcome(
                    &dispatch.grant.call.id.0,
                    &dispatch.grant.call.name,
                    error,
                    &inputs.clock,
                );
                drop(dispatch);
                yield Frame::complete(Completion::Tool(outcome));
                return;
            }
        };
        let (operation, name) = {
            let Dispatch { operation, grant } = dispatch;
            (operation, grant.call.name)
        };
        let call_id = invocation.call_id.clone();
        let is_model = matches!(record, Record::Model);

        // Path 1: AlwaysAsync or Async with run_in_background: true.
        if is_model && requested_background {
            if let Some(jobs) = &inputs.jobs {
                let job_id = jobs.allocate_id();
                invocation.job_id = Some(job_id.clone());
                let label = tool
                    .label_for(&invocation.arguments)
                    .unwrap_or_else(|| jobs::default_label(&name, &invocation.arguments));
                let tool_for_job = tool.clone();
                let factory: jobs::StreamFactory =
                    Box::new(move |sig| owned_tool_stream(tool_for_job, invocation, sig));
                let outcome = match jobs.enqueue_background(
                    job_id,
                    call_id.clone(),
                    name.clone(),
                    label,
                    round,
                    delivery,
                    factory,
                ) {
                    Ok(record) => {
                        backgrounded_outcome(&call_id, &name, record, &inputs.clock, None)
                    }
                    Err(error) => known_error_outcome(&call_id, &name, error, &inputs.clock),
                };
                yield Frame::complete(Completion::Tool(outcome));
                return;
            }
        }

        // Path 2: Async tool called synchronously with a live JobSupervisor.
        if is_model && behavior == ToolBehavior::Async {
            if let Some(jobs) = &inputs.jobs {
                let job_id = jobs.allocate_id();
                invocation.job_id = Some(job_id.clone());
                let label = tool
                    .label_for(&invocation.arguments)
                    .unwrap_or_else(|| jobs::default_label(&name, &invocation.arguments));
                let job_signal = AbortSignal::new();
                let (fg_guard, mut detach_rx) = jobs.register_foreground(job_id.clone());
                let mut stream = owned_tool_stream(tool.clone(), invocation, job_signal.clone());
                let mut run_wait = Box::pin(inputs.signal.wait());
                let mut run_aborted = inputs.signal.aborted();
                if run_aborted {
                    job_signal.abort();
                }
                let mut timer: Option<BoxFuture<'static, ()>> = inputs
                    .job_timeout
                    .filter(|_| !run_aborted)
                    .map(|limit| (inputs.delay)(delay_ms(limit)));
                let mut last_progress: Option<ToolOutput> = None;
                let mut last_details = Value::Null;
                let detached = loop {
                    let step = futures::future::poll_fn(|cx| {
                        if !run_aborted && run_wait.as_mut().poll(cx).is_ready() {
                            run_aborted = true;
                            job_signal.abort();
                            timer = None;
                        }
                        if let Poll::Ready(event) = stream.poll_next_unpin(cx) {
                            return Poll::Ready(ForegroundStep::Event(event));
                        }
                        if !run_aborted {
                            if let Poll::Ready(Ok(())) = detach_rx.poll_unpin(cx) {
                                return Poll::Ready(ForegroundStep::Detach(None));
                            }
                            if timer
                                .as_mut()
                                .is_some_and(|pending| pending.as_mut().poll(cx).is_ready())
                            {
                                return Poll::Ready(ForegroundStep::Detach(inputs.job_timeout));
                            }
                        }
                        Poll::Pending
                    })
                    .await;
                    match step {
                        ForegroundStep::Event(Some(ToolEvent::Progress(output))) => {
                            if !output.details.is_null() {
                                last_details = output.details.clone();
                            }
                            last_progress = Some(output.clone());
                            yield Frame::Output(HostFrame::Tool {
                                operation: operation.clone(),
                                output,
                            });
                        }
                        ForegroundStep::Event(Some(ToolEvent::Complete(completion))) => {
                            drop(stream);
                            drop(fg_guard);
                            let outcome = tool_result::complete_named(
                                &call_id,
                                &name,
                                completion,
                                inputs.clock.as_ref(),
                            )
                            .unwrap_or_else(|_| {
                                inputs.diagnostics.receipt_errors.fetch_add(1, Ordering::Relaxed);
                                ToolOutcome::Uncertain {
                                    reason: include_str!("../../prompts/tool-receipt-unavailable.md")
                                        .trim_end()
                                        .into(),
                                }
                            });
                            yield Frame::complete(Completion::Tool(outcome));
                            return;
                        }
                        ForegroundStep::Event(None) => {
                            drop(fg_guard);
                            return;
                        }
                        ForegroundStep::Detach(auto_after) => {
                            break auto_after;
                        }
                    }
                };
                drop(fg_guard);
                drop(run_wait);
                let last_output = last_progress
                    .as_ref()
                    .map(jobs::render_output_text)
                    .filter(|text| !text.is_empty())
                    .map(|text| jobs::truncate_tail(&text, 2000, 50 * 1024))
                    .unwrap_or_default();
                let job_record = jobs.handoff_running(
                    job_id,
                    call_id.clone(),
                    name.clone(),
                    label,
                    round,
                    delivery,
                    job_signal,
                    last_output,
                    last_details,
                    stream,
                );
                let outcome =
                    backgrounded_outcome(&call_id, &name, job_record, &inputs.clock, detached);
                yield Frame::complete(Completion::Tool(outcome));
                return;
            }
        }

        // Path 3: Sync tool, nested call, or Async tool with backgrounding disabled.
        let progress = is_model;
        let enforce_timeout =
            is_model && timeout_policy == TimeoutPolicy::RuntimeDefault && inputs.job_timeout.is_some();
        let drop_safe = tool.abort_by_drop() || effect == EffectClass::ReadOnly;
        let (signal, at_end, mut link, timeout_signal) = match family {
            None if enforce_timeout => {
                let gate = inputs.families.open(&operation);
                let (families, parent) = (inputs.families.clone(), operation.clone());
                let own = AbortSignal::new();
                (
                    own.clone(),
                    execution::AtEnd::new(gate, move || families.end(&parent)),
                    Some(linked_single(inputs.signal.clone(), own.clone())),
                    Some(own),
                )
            }
            None => {
                let gate = inputs.families.open(&operation);
                let (families, parent) = (inputs.families.clone(), operation.clone());
                (
                    inputs.signal.clone(),
                    execution::AtEnd::new(gate, move || families.end(&parent)),
                    None,
                    None,
                )
            }
            Some(family) => {
                let own = AbortSignal::new();
                (
                    own.clone(),
                    execution::AtEnd::nothing(),
                    Some(linked(inputs.signal.clone(), family, own)),
                    None,
                )
            }
        };
        let mut stream = execution::perform(
            tool,
            invocation,
            operation,
            name.clone(),
            signal,
            inputs.clock.clone(),
            inputs.diagnostics.clone(),
            progress,
            at_end,
        );
        let mut timer: Option<BoxFuture<'static, ()>> = enforce_timeout
            .then(|| inputs.job_timeout)
            .flatten()
            .map(|limit| (inputs.delay)(delay_ms(limit)));
        let mut in_grace = false;
        loop {
            let step = futures::future::poll_fn(|cx| {
                if link
                    .as_mut()
                    .is_some_and(|pending| pending.as_mut().poll(cx).is_ready())
                {
                    link = None;
                }
                if let Poll::Ready(frame) = stream.poll_next_unpin(cx) {
                    return Poll::Ready(SyncStep::Frame(frame));
                }
                if timer
                    .as_mut()
                    .is_some_and(|pending| pending.as_mut().poll(cx).is_ready())
                {
                    return Poll::Ready(SyncStep::TimedOut);
                }
                Poll::Pending
            })
            .await;
            match step {
                SyncStep::Frame(Some(frame)) => yield frame,
                SyncStep::Frame(None) => break,
                SyncStep::TimedOut if !in_grace => {
                    in_grace = true;
                    if let Some(sig) = &timeout_signal {
                        sig.abort();
                    }
                    if inputs.sync_grace.is_zero() {
                        drop(stream);
                        let secs = inputs.job_timeout.map_or(0, |d| d.as_secs());
                        let outcome = if drop_safe {
                            known_error_outcome(
                                &call_id,
                                &name,
                                format!("Tool {name} timed out after {secs} seconds"),
                                &inputs.clock,
                            )
                        } else {
                            ToolOutcome::Uncertain {
                                reason: format!(
                                    "tool {name} timed out after {secs} seconds; effect unknown"
                                ),
                            }
                        };
                        yield Frame::complete(Completion::Tool(outcome));
                        return;
                    }
                    timer = Some((inputs.delay)(delay_ms(inputs.sync_grace)));
                }
                SyncStep::TimedOut => {
                    drop(stream);
                    let secs = inputs.job_timeout.map_or(0, |d| d.as_secs());
                    let outcome = if drop_safe {
                        known_error_outcome(
                            &call_id,
                            &name,
                            format!("Tool {name} timed out after {secs} seconds"),
                            &inputs.clock,
                        )
                    } else {
                        ToolOutcome::Uncertain {
                            reason: format!(
                                "tool {name} timed out after {secs} seconds; effect unknown"
                            ),
                        }
                    };
                    yield Frame::complete(Completion::Tool(outcome));
                    return;
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
