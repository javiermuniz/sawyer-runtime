//! Execution boundary for an already committed dispatch. Neither a cached Tool
//! nor a persisted Grant authorizes itself: the snapshot of the dispatch, the
//! tool list of its grant, and the injected host-policy verifier must all
//! agree before invoking the tool.
use super::{
    execution,
    frame::HostFrame,
    lists::{Entry, Lists},
};
use futures::{stream::BoxStream, StreamExt};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Dispatch, Grant, NotRunCode, OperationId, ToolOutcome},
    runner::{Completion, Frame},
};
use sawyer_runtime_interfaces::{
    nested::{NestedStartGate, STARTS_SEALED},
    AbortSignal, ToolExecutionMode, ToolInvocation, ToolOutput,
};
use sawyer_runtime_messages::ToolResultMessage;
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc, Mutex, PoisonError},
    task::Poll,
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
pub(crate) fn perform(
    inputs: Arc<Inputs>,
    dispatch: Dispatch,
    snapshot: Arc<Checkpoint>,
) -> BoxStream<'static, Frame<HostFrame>> {
    Box::pin(async_stream::stream! {
        let prepared = bound(&snapshot, &dispatch, &inputs).and_then(|(record, list)| {
            let call = &dispatch.grant.call;
            let entry = list.catalog.get(&call.name).ok_or(NotRun::Mismatch)?;
            let arguments = call.arguments.parsed().ok_or(NotRun::Mismatch)?;
            let arguments = sawyer_runtime_messages::validation::validate_execution_arguments(&call.name, &entry.definition.parameters, &arguments)
                .map_err(|_| NotRun::Mismatch)?;
            // A nested call runs only while the tool of its parent executes.
            // No family means that this tool ended: no abort request can
            // reach the nested call, so it gets the receipt of a call that
            // did not run.
            let family = match &record {
                Record::Nested { parent } => {
                    let family = inputs.families.of(parent).ok_or(NotRun::ParentEnded)?;
                    // This atomic read decides entry. Do not yield before the
                    // first poll of the tool. A later seal cannot stop it.
                    if family.gate.is_sealed() {
                        return Err(NotRun::Sealed);
                    }
                    Some(family.abort)
                },
                Record::Model => None,
            };
            Ok((entry.tool.clone(), ToolInvocation {call_id: call.id.0.clone(), arguments}, record, family))
        });
        // No snapshot or original argument payload retained across invocation.
        drop(snapshot);
        let (tool, invocation, record, family) = match prepared {
            Ok(prepared) => prepared,
            Err(cause) => {
                // An internal error only. Each other cause is a normal
                // order of two steps: a commit came before the start.
                if cause == NotRun::Mismatch {
                    inputs.diagnostics.mismatches.fetch_add(1, Ordering::Relaxed);
                }
                let outcome = not_run(&dispatch, cause, (inputs.clock)());
                drop(dispatch);
                yield Frame::complete(Completion::Tool(outcome));
                return;
            }
        };
        let (operation, name) = {
            let Dispatch { operation, grant } = dispatch;
            (operation, grant.call.name)
        };
        // The controller shows no progress for a nested call. Its parent call
        // owns the display of the whole operation.
        let progress = matches!(record, Record::Model);
        let (signal, at_end, mut link) = match family {
            None => {
                let gate = inputs.families.open(&operation);
                let (families, parent) = (inputs.families.clone(), operation.clone());
                (inputs.signal.clone(), execution::AtEnd::new(gate, move || families.end(&parent)), None)
            }
            // A nested call has an abort signal of its own. It is set by
            // the signal of the run, and by the end of the parent tool.
            Some(family) => {
                let own = AbortSignal::new();
                (own.clone(), execution::AtEnd::nothing(), Some(linked(inputs.signal.clone(), family, own)))
            }
        };
        let mut stream = execution::perform(tool, invocation, operation, name, signal, inputs.clock.clone(), inputs.diagnostics.clone(), progress, at_end);
        loop {
            let frame = futures::future::poll_fn(|cx| {
                if link.as_mut().is_some_and(|pending| pending.as_mut().poll(cx).is_ready()) {
                    link = None;
                }
                stream.poll_next_unpin(cx)
            })
            .await;
            let Some(frame) = frame else { break };
            yield frame;
        }
    })
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
