//! Execution boundary for an already committed dispatch. Neither a cached Tool
//! nor a persisted Grant authorizes itself: the current snapshot, fixed catalog
//! and injected host-policy verifier must all agree before invoking the tool.
use super::{catalog::ToolCatalog, execution, frame::HostFrame};
use futures::{stream::BoxStream, StreamExt};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Dispatch, Grant, OperationId, ToolOutcome},
    runner::{Completion, Frame},
};
use sawyer_runtime_interfaces::{AbortSignal, ToolExecutionMode, ToolInvocation, ToolOutput};
use sawyer_runtime_messages::ToolResultMessage;
use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{atomic::Ordering, Arc, Mutex, PoisonError},
    task::Poll,
};

/// One abort signal for the nested calls of each call of the model whose
/// tool executes. The key is the dispatch of that call.
///
/// The signal is set when the tool of the parent call ends. A nested call
/// that still runs then gets an abort request, and its tool gives its own
/// receipt, as it does at a cancel of the run. Without this, the result of
/// the parent waits for a nested call that nothing stops.
#[derive(Default)]
pub(crate) struct Families(Mutex<BTreeMap<OperationId, AbortSignal>>);
impl Families {
    fn open(&self, parent: &OperationId) {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(parent.clone(), AbortSignal::new());
    }
    fn of(&self, parent: &OperationId) -> Option<AbortSignal> {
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
        if let Some(signal) = ended {
            signal.abort();
        }
    }
}

pub(crate) type Clock = Arc<dyn Fn() -> i64 + Send + Sync>;
/// Trusted, effect-free policy check of the exact grant, including host data.
/// Required explicitly; no allow-all or acceptance of foreign stored data.
pub(crate) type VerifyGrant = Arc<dyn Fn(&Grant) -> bool + Send + Sync>;

pub(crate) struct Inputs {
    pub catalog: Arc<ToolCatalog>,
    pub mode: ToolExecutionMode,
    pub policy_revision: Arc<str>,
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

fn bound(snapshot: &Checkpoint, dispatch: &Dispatch, inputs: &Inputs) -> Option<Record> {
    let op = &dispatch.operation;
    let grant = &dispatch.grant;
    let record = record(snapshot, dispatch)?;
    let nested = matches!(record, Record::Nested { .. }).then_some(grant.call.name.as_str());
    let mode = inputs
        .catalog
        .call_mode(snapshot, grant.round, nested, inputs.mode);
    (snapshot.owner_active
        && op.lane == snapshot.lane
        && op.run == snapshot.run
        && op.owner == snapshot.owner_generation
        && grant.authorization.lane == snapshot.lane
        && grant.authorization.run == snapshot.run
        && grant.authorization.owner == snapshot.owner_generation
        && grant.run == snapshot.run
        && grant.round == snapshot.rounds
        && grant.epoch == snapshot.epoch
        && grant.scope == snapshot.scope
        && grant.policy_revision == snapshot.policy_revision
        && grant.policy_revision == inputs.policy_revision.as_ref()
        && (!grant.parallel || mode == ToolExecutionMode::Parallel)
        && (inputs.verify)(grant))
    .then_some(record)
}
fn not_run(dispatch: &Dispatch, timestamp: i64) -> ToolOutcome {
    let text = include_str!("../../prompts/tool-execution-mismatch.md").trim_end();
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
    ToolOutcome::Completed {
        value,
        error: true,
        terminate: false,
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
    snapshot: Checkpoint,
) -> BoxStream<'static, Frame<HostFrame>> {
    Box::pin(async_stream::stream! {
        let prepared = bound(&snapshot, &dispatch, &inputs).and_then(|record| {
            inputs.catalog.get(&dispatch.grant.call.name).and_then(|entry| {
                let arguments = dispatch.grant.call.arguments.parsed()?;
                sawyer_runtime_messages::validation::validate_execution_arguments(&dispatch.grant.call.name, &entry.definition.parameters, &arguments)
                    .ok().map(|arguments| (entry.tool.clone(), ToolInvocation {call_id: dispatch.grant.call.id.0.clone(), arguments}, record))
            })
        });
        // No snapshot or original argument payload retained across invocation.
        drop(snapshot);
        // A nested call runs only while the tool of its parent executes. No
        // family means that this tool ended: no abort request can reach the
        // nested call, so it gets the receipt of a call that did not run.
        let family = match &prepared {
            Some((_, _, Record::Nested { parent })) => inputs.families.of(parent).map(Some),
            Some((_, _, Record::Model)) => Some(None),
            None => {
                inputs.diagnostics.mismatches.fetch_add(1, Ordering::Relaxed);
                None
            }
        };
        let (Some((tool, invocation, record)), Some(family)) = (prepared, family) else {
            let outcome = not_run(&dispatch, (inputs.clock)());
            drop(dispatch);
            yield Frame::complete(Completion::Tool(outcome));
            return;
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
                inputs.families.open(&operation);
                let (families, parent) = (inputs.families.clone(), operation.clone());
                (inputs.signal.clone(), execution::AtEnd::new(move || families.end(&parent)), None)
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
