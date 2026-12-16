//! Private composition of the reviewed operations. No production consumer uses
//! this entry before the reviewed Sawyer adoption packet.
use super::{
    authorization::{self, Authorizer, Identity, PreflightFailure},
    dispatch,
    frame::{HostFrame, Progress},
    model, pump,
};
use crate::AgentEventStream;
use futures::{
    future::BoxFuture,
    stream::{self, BoxStream},
    StreamExt,
};
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    protocol::{OperationId, SuppressionCause},
    runner::{Authorization, Completion, Frame, Host},
    store::Owner,
};
use std::sync::Arc;

pub(super) type Delay = Arc<dyn Fn(u64) -> BoxFuture<'static, ()> + Send + Sync>;

pub(super) struct ControllerHost {
    pub model: Arc<model::Inputs>,
    pub context: Arc<super::context_operation::Inputs>,
    pub dispatch: Arc<dispatch::Inputs>,
    pub authorizer: Arc<dyn Authorizer>,
    pub delay: Delay,
}
impl Host for ControllerHost {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = BoxFuture<'static, ()>;
    fn model_progress(&self, operation: &OperationId) -> Progress {
        Progress::new(operation.clone())
    }
    fn delay(&self, milliseconds: u64) -> Self::Delay {
        (self.delay)(milliseconds)
    }
    fn perform(&self, effect: Effect, snapshot: Checkpoint) -> Self::Operation {
        match effect {
            Effect::Model {
                operation, round, ..
            } => model::perform(
                self.model.clone(),
                self.dispatch.catalog.clone(),
                operation,
                round,
                snapshot,
            ),
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => {
                // A nested call is not in the batch of the model. It has the
                // restriction of its own tool and of its parent's round.
                // The committed record says whether a running tool made the
                // call, and which call that tool executes.
                let caller = snapshot.nested_caller(&operation);
                let nested = caller.is_some().then_some(call.name.as_str());
                let mode =
                    self.dispatch
                        .catalog
                        .call_mode(&snapshot, round, nested, self.dispatch.mode);
                let parent = caller.flatten();
                // Release the checkpoint before the policy can wait. The exact
                // effect identity remains the sole input to grant construction.
                drop(snapshot);
                let identity = Identity {
                    operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    parent,
                };
                let name = identity.call.name.clone();
                let future = authorization::authorize_checked(
                    identity,
                    self.dispatch.catalog.clone(),
                    mode,
                    self.authorizer.clone(),
                );
                stream::once(async move {
                    match future.await {
                        Ok(answer) => Frame::complete(Completion::Authorization(answer)),
                        Err(PreflightFailure::UnknownTool) => {
                            Frame::complete(Completion::Authorization(Authorization::Refused(
                                SuppressionCause::UnknownTool(missing_tool(&name)),
                            )))
                        }
                        Err(PreflightFailure::Arguments(error)) => {
                            Frame::complete(Completion::Authorization(Authorization::Refused(
                                SuppressionCause::InvalidParameters(error.message),
                            )))
                        }
                        Err(PreflightFailure::Check(error)) => {
                            Frame::complete(Completion::Authorization(Authorization::Refused(
                                SuppressionCause::CheckFailed(error.to_string()),
                            )))
                        }
                        Err(PreflightFailure::InvalidArguments) => {
                            Frame::Output(HostFrame::Fault(super::frame::Fault::InvalidArguments))
                        }
                    }
                })
                .boxed()
            }
            Effect::Execute(dispatch) => {
                dispatch::perform(self.dispatch.clone(), dispatch, snapshot)
            }
            Effect::ResolveStream { resolution, .. } => {
                stream::once(async move { Frame::complete(model::resolve(resolution)) }).boxed()
            }
            Effect::PrepareContext(request) => super::context_operation::perform(
                self.context.clone(),
                snapshot,
                request,
                self.dispatch.clock.clone(),
            ),
            // The runner consumes these without creating an operation.
            Effect::Wait | Effect::Finished(_) => stream::empty().boxed(),
        }
    }
}

fn missing_tool(name: &str) -> String {
    include_str!("../../prompts/tool-not-found.md")
        .trim_end()
        .replace("{name}", name)
}

/// One pump, runner and catalog. Limits are read from their enforced sources.
pub(super) fn run_owned(
    owner: Owner,
    host: Arc<ControllerHost>,
    compaction: Option<Arc<pump::Prompts>>,
) -> (AgentEventStream, Arc<pump::Diagnostics>) {
    let options = pump::Options {
        diagnostics: host.dispatch.diagnostics.clone(),
        catalog: host.dispatch.catalog.clone(),
        mode: host.dispatch.mode,
        max_tokens: host.model.max_tokens(),
        policy_revision: Some(host.dispatch.policy_revision.clone()),
        compaction,
    };
    pump::run(owner, host, options)
}

#[cfg(test)]
#[path = "host_tests.rs"]
mod tests;
