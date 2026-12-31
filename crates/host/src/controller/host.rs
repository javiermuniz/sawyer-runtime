//! Private composition of the controller operations.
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
    fn perform(&self, effect: Effect, snapshot: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            // The request has the tools and the system text of one list:
            // the list that the policy revision of its snapshot names.
            Effect::Model {
                operation, round, ..
            } => match self.dispatch.lists.resolve(&snapshot.policy_revision) {
                Some(list) => model::perform(self.model.clone(), list, operation, round, snapshot),
                None => stream::once(async {
                    Frame::complete(Completion::Model(Err(model::failure(UNKNOWN_LIST.into()))))
                })
                .boxed(),
            },
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => {
                // The list of the offer: the policy revision of the effect
                // names it. This is the one lookup for a call of the model
                // and for a nested call. A revision that names no list of
                // the session is not a revision of this controller, so the
                // call gets no decision.
                let Some(list) = self.dispatch.lists.resolve(&policy_revision) else {
                    return stream::once(async {
                        Frame::complete(Completion::Authorization(Authorization::Refused(
                            SuppressionCause::AuthorizationUnavailable,
                        )))
                    })
                    .boxed();
                };
                // A nested call is not in the batch of the model. It has the
                // restriction of its own tool, and not that of its parent.
                // The committed record says whether a running tool made the
                // call, and which call that tool executes.
                let caller = snapshot.nested_caller(&operation);
                let nested = caller.is_some().then_some(call.name.as_str());
                let mode = list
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
                    list.catalog.clone(),
                    mode,
                    self.dispatch.jobs.is_some(),
                    self.authorizer.clone(),
                );
                stream::once(async move {
                    match future.await {
                        Ok(answer) => Frame::complete(Completion::Authorization(answer)),
                        // The list has no such tool. The host knows a tool
                        // that the list withholds, and it gives the reason.
                        Err(PreflightFailure::UnknownTool) => {
                            let cause = match list.withheld(&name) {
                                Some(reason) => SuppressionCause::ToolWithheld(reason.into()),
                                None => SuppressionCause::UnknownTool(missing_tool(&name)),
                            };
                            Frame::complete(Completion::Authorization(Authorization::Refused(
                                cause,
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

/// The session has a policy revision that names no list of the controller.
pub(super) const UNKNOWN_LIST: &str = "controller policy revision does not match the session";

fn missing_tool(name: &str) -> String {
    include_str!("../../prompts/tool-not-found.md")
        .trim_end()
        .replace("{name}", name)
}

/// One pump, runner and set of tool lists. Limits are read from their enforced sources.
pub(super) fn run_owned(
    owner: Owner,
    host: Arc<ControllerHost>,
    compaction: Option<Arc<pump::Prompts>>,
) -> (AgentEventStream, Arc<pump::Diagnostics>) {
    let jobs = host.dispatch.jobs.clone();
    let options = pump::Options {
        diagnostics: host.dispatch.diagnostics.clone(),
        lists: host.dispatch.lists.clone(),
        mode: host.dispatch.mode,
        max_tokens: host.model.max_tokens(),
        compaction,
    };
    let (stream, stats) = pump::run(owner, host, options);
    let Some(jobs) = jobs else {
        return (stream, stats);
    };
    struct ClearDeferredOnDrop(super::jobs::JobSupervisor);
    impl Drop for ClearDeferredOnDrop {
        fn drop(&mut self) {
            self.0.clear_deferred();
        }
    }
    let notified = AgentEventStream::new(async_stream::stream! {
        let guard = ClearDeferredOnDrop(jobs);
        let mut stream = stream;
        while let Some(event) = futures::StreamExt::next(&mut stream).await {
            if let crate::AgentEvent::ToolExecutionEnd { result, .. } = &event {
                if result.details.get("kind").and_then(serde_json::Value::as_str)
                    == Some("background_job")
                {
                    if let Some(id) = result.details.get("id").and_then(serde_json::Value::as_str) {
                        guard.0.on_backgrounded_committed(id);
                    }
                }
            }
            yield event;
        }
        drop(guard);
    });
    (notified, stats)
}

#[cfg(test)]
#[path = "host_tests.rs"]
mod tests;
