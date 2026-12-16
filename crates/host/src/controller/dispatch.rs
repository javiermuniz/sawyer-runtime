//! Execution boundary for an already committed dispatch. Neither a cached Tool
//! nor a persisted Grant authorizes itself: the current snapshot, fixed catalog
//! and injected host-policy verifier must all agree before invoking the tool.
use super::{catalog::ToolCatalog, execution, frame::HostFrame};
use futures::{stream::BoxStream, StreamExt};
use sawyer_runtime::{
    checkpoint::{Checkpoint, ToolState},
    protocol::{Dispatch, Grant, ToolOutcome},
    runner::{Completion, Frame},
};
use sawyer_runtime_interfaces::{AbortSignal, ToolExecutionMode, ToolInvocation, ToolOutput};
use sawyer_runtime_messages::ToolResultMessage;
use std::sync::{atomic::Ordering, Arc};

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
}
pub(crate) use super::diagnostics::Counters as Diagnostics;
fn bound(snapshot: &Checkpoint, dispatch: &Dispatch, inputs: &Inputs) -> bool {
    let op = &dispatch.operation;
    let grant = &dispatch.grant;
    snapshot.owner_active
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
        && snapshot.tools.iter().any(|record| {
            record.round == grant.round
                && record.epoch == grant.epoch
                && record.call == grant.call
                && record.authorization.as_ref() == Some(&grant.authorization)
                && record.execution.as_ref() == Some(op)
                && matches!(&record.state, ToolState::Running(current) if current == dispatch)
        })
        && (!grant.parallel
            || inputs
                .catalog
                .round_mode(snapshot, grant.round, inputs.mode)
                == ToolExecutionMode::Parallel)
        && (inputs.verify)(grant)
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
pub(crate) fn perform(
    inputs: Arc<Inputs>,
    dispatch: Dispatch,
    snapshot: Checkpoint,
) -> BoxStream<'static, Frame<HostFrame>> {
    Box::pin(async_stream::stream! {
        let prepared = if bound(&snapshot, &dispatch, &inputs) {
            inputs.catalog.get(&dispatch.grant.call.name).and_then(|entry| {
                let arguments = dispatch.grant.call.arguments.parsed()?;
                sawyer_runtime_messages::validation::validate_execution_arguments(&dispatch.grant.call.name, &entry.definition.parameters, &arguments)
                    .ok().map(|arguments| (entry.tool.clone(), ToolInvocation {call_id: dispatch.grant.call.id.0.clone(), arguments}))
            })
        } else { None };
        // No snapshot or original argument payload retained across invocation.
        drop(snapshot);
        let Some((tool, invocation)) = prepared else {
            inputs.diagnostics.mismatches.fetch_add(1, Ordering::Relaxed);
            let outcome = not_run(&dispatch, (inputs.clock)());
            drop(dispatch);
            yield Frame::complete(Completion::Tool(outcome));
            return;
        };
        let (operation, name) = {
            let Dispatch { operation, grant } = dispatch;
            (operation, grant.call.name)
        };
        let mut stream = execution::perform(tool, invocation, operation, name, inputs.signal.clone(), inputs.clock.clone(), inputs.diagnostics.clone());
        while let Some(frame) = stream.next().await { yield frame; }
    })
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
