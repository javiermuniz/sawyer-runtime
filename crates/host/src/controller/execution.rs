//! One already-authorized, prepared invocation. Grant validation and argument
//! coercion belong to the caller. This bridge grants nothing and retains only
//! receipt identity; the argument value moves into the selected tool.
use super::{frame::HostFrame, tool_result};
use futures::{
    channel::oneshot,
    stream::{BoxStream, FuturesUnordered},
    StreamExt,
};
use sawyer_runtime::{
    protocol::{Arguments, OperationId, ToolOutcome},
    runner::{Completion, Frame, NestedRequest, NestedResult},
};
use sawyer_runtime_interfaces::{
    AbortSignal, NestedCall, NestedCalls, NestedOutcome, Tool, ToolCompletion, ToolEvent,
    ToolInvocation, ToolOutput,
};
use sawyer_runtime_messages::ToolResultMessage;
use std::{
    sync::{atomic::Ordering, Arc},
    task::Poll,
};

pub(crate) use super::diagnostics::Counters as Diagnostics;

/// Seam for encoding a tool completion into a kernel [`ToolOutcome`].
/// Production code uses the zero-sized [`DefaultReceiptEncoder`].
pub(crate) trait ReceiptEncoder: Send + Sync + 'static {
    fn encode(
        &self,
        call_id: &str,
        name: &str,
        completion: ToolCompletion,
        clock: &dyn Fn() -> i64,
    ) -> Option<ToolOutcome>;
}

#[derive(Clone, Copy, Default)]
struct DefaultReceiptEncoder;

impl ReceiptEncoder for DefaultReceiptEncoder {
    fn encode(
        &self,
        call_id: &str,
        name: &str,
        completion: ToolCompletion,
        clock: &dyn Fn() -> i64,
    ) -> Option<ToolOutcome> {
        tool_result::complete_named(call_id, name, completion, clock).ok()
    }
}

/// The reason of an unknown result when the receipt of a tool has no
/// encoding.
fn receipt_unavailable() -> String {
    include_str!("../../prompts/tool-receipt-unavailable.md")
        .trim_end()
        .into()
}

/// The tool ended. It can have a call in the queue of its handle that this
/// bridge did not give to the runner: the tool has the first turn, and a
/// tool on a thread of its own can make a call at each moment. The kernel
/// never saw such a call, so its end is known: the parent ended. Without
/// this answer, the caller gets "unknown" for a call with no effect.
async fn refuse_queued(
    requests: &mut Option<futures::channel::mpsc::UnboundedReceiver<NestedCall>>,
) {
    let Some(mut queue) = requests.take() else {
        return;
    };
    // A later call on the handle is not sent. The handle skips it. The
    // closed queue ends after each call that a sender had started to send,
    // so this loop misses no call and it does not wait for a new one.
    queue.close();
    while let Some(NestedCall { started, reply, .. }) = queue.next().await {
        drop(started);
        let ended = NestedResult::Skipped(sawyer_runtime::protocol::SuppressionCause::ParentEnded);
        let _ = reply.send(nested_outcome(ended));
    }
}

/// The committed end of a nested call, in the terms of the tool interface.
/// A completed value is the receipt that [`tool_result::complete_named`] made.
fn nested_outcome(result: NestedResult) -> NestedOutcome {
    match result {
        NestedResult::Completed { value, error } => {
            match serde_json::from_value::<ToolResultMessage>(value) {
                Ok(message) => NestedOutcome::Completed {
                    output: ToolOutput {
                        content: message.content,
                        details: message.details.unwrap_or_default(),
                        terminate: false,
                    },
                    error,
                },
                Err(_) => NestedOutcome::Unknown {
                    reason: receipt_unavailable(),
                },
            }
        }
        NestedResult::Skipped(cause) => {
            let (code, text, _) = cause.projection();
            let code = serde_json::to_value(code)
                .ok()
                .and_then(|code| code.as_str().map(str::to_owned))
                .unwrap_or_default();
            NestedOutcome::Skipped {
                code,
                text: text.into(),
            }
        }
        NestedResult::Unknown { reason } => NestedOutcome::Unknown { reason },
    }
}

/// One step of the bridge between a tool and the runner.
enum Step {
    Tool(Option<ToolEvent>),
    Call(NestedCall),
    Answered,
}

/// Runs one time when the tool of a call ends: with a result, with no
/// result, or when the runner drops the operation. The controller uses it to
/// send an abort request to each nested call of that tool.
pub(crate) struct AtEnd(Option<Box<dyn FnOnce() + Send>>);
impl AtEnd {
    pub(crate) fn new(action: impl FnOnce() + Send + 'static) -> Self {
        Self(Some(Box::new(action)))
    }
    pub(crate) fn nothing() -> Self {
        Self(None)
    }
    fn run(&mut self) {
        if let Some(action) = self.0.take() {
            action();
        }
    }
}
impl Drop for AtEnd {
    fn drop(&mut self) {
        self.run();
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn perform(
    tool: Arc<dyn Tool>,
    invocation: ToolInvocation,
    operation: OperationId,
    name: String,
    signal: AbortSignal,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    diagnostics: Arc<Diagnostics>,
    progress: bool,
    at_end: AtEnd,
) -> BoxStream<'static, Frame<HostFrame>> {
    perform_with_encoder(
        tool,
        invocation,
        operation,
        name,
        signal,
        clock,
        diagnostics,
        progress,
        at_end,
        DefaultReceiptEncoder,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn perform_with_encoder<E: ReceiptEncoder>(
    tool: Arc<dyn Tool>,
    invocation: ToolInvocation,
    operation: OperationId,
    name: String,
    signal: AbortSignal,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    diagnostics: Arc<Diagnostics>,
    progress: bool,
    at_end: AtEnd,
    encoder: E,
) -> BoxStream<'static, Frame<HostFrame>> {
    Box::pin(async_stream::stream! {
        // A drop of this stream runs the action too.
        let mut at_end = at_end;
        let call_id = invocation.call_id.clone();
        // The tool sends each nested call here. The runner commits the call,
        // and the kernel sends it through authorization and dispatch.
        let (calls, requests) = NestedCalls::channel();
        // `None` when the tool dropped each copy of its handle.
        let mut requests = Some(requests);
        // Each entry gives the committed end of one nested call to the tool.
        let mut answers = FuturesUnordered::new();
        let mut nested = false;
        // Construct only at first poll. No select on abort: even a cancelled
        // changing call needs the opportunity to report its actual receipt.
        let mut stream = tool.execute_nested(invocation, signal, calls);
        loop {
            // The tool has the first turn. A source that ended is not polled
            // again, so this bridge never wakes its own task: a tool that
            // makes no nested call costs one more poll of an empty channel.
            let step = futures::future::poll_fn(|cx| {
                if let Poll::Ready(event) = stream.poll_next_unpin(cx) {
                    return Poll::Ready(Step::Tool(event));
                }
                if let Some(receiver) = &mut requests {
                    match receiver.poll_next_unpin(cx) {
                        Poll::Ready(Some(call)) => return Poll::Ready(Step::Call(call)),
                        Poll::Ready(None) => requests = None,
                        Poll::Pending => {}
                    }
                }
                if !answers.is_empty() && answers.poll_next_unpin(cx).is_ready() {
                    return Poll::Ready(Step::Answered);
                }
                Poll::Pending
            })
            .await;
            match step {
                Step::Answered => {}
                Step::Call(NestedCall { name, arguments, started, reply }) => {
                    nested = true;
                    let (commit, end) = oneshot::channel();
                    // The runner gives the start notice to the tool directly.
                    yield Frame::Nested(Box::new(NestedRequest {
                        name,
                        arguments: Arguments::Complete(arguments),
                        started,
                        reply: commit,
                    }));
                    answers.push(async move {
                        // No answer means that the runner stopped. The call
                        // then has no known end, and the handle reports that.
                        if let Ok(result) = end.await {
                            let _ = reply.send(nested_outcome(result));
                        }
                    });
                }
                // No invented completion on EOF. The existing runner owns that case.
                Step::Tool(None) => {
                    refuse_queued(&mut requests).await;
                    return;
                }
                Step::Tool(Some(ToolEvent::Progress(output))) => {
                    if progress {
                        yield Frame::Output(HostFrame::Tool { operation: operation.clone(), output });
                    }
                }
                Step::Tool(Some(ToolEvent::Complete(completion))) => {
                    // Release the tool's stream (and anything it owns) before
                    // the receipt crosses the runner's commit boundary.
                    drop(stream);
                    refuse_queued(&mut requests).await;
                    if nested {
                        // The receipt of this call commits only after each
                        // nested call has a known end. One that did not start
                        // is suppressed. One that runs gives its receipt first.
                        let (closed, wait) = oneshot::channel();
                        yield Frame::CloseNested(closed);
                        // The runner handles a frame before it polls this
                        // stream again, so the close is committed here: no
                        // call of this tool can start now. Each nested call
                        // that still runs gets an abort request, so that the
                        // wait below does not need a cancel of the run. The
                        // order matters: with the abort first, a call with a
                        // grant could start with no family of abort signals.
                        at_end.run();
                        let _ = wait.await;
                        // The runner gave each nested call its committed
                        // end before it answered the close. Give each end
                        // to the handle: a call that did not start was
                        // suppressed, and its caller must not get "unknown".
                        while answers.next().await.is_some() {}
                    }
                    at_end.run();
                    drop(answers);
                    let outcome = encoder
                        .encode(&call_id, &name, completion, clock.as_ref())
                        .unwrap_or_else(|| {
                            diagnostics.receipt_errors.fetch_add(1, Ordering::Relaxed);
                            ToolOutcome::Uncertain {
                                reason: receipt_unavailable(),
                            }
                        });
                    yield Frame::complete(Completion::Tool(outcome));
                    return;
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "execution_tests.rs"]
mod tests;
