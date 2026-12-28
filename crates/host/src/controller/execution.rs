//! One already-authorized, prepared invocation. Grant validation and argument
//! coercion belong to the caller. This bridge grants nothing and retains only
//! receipt identity; the argument value moves into the selected tool.
use super::{frame::HostFrame, tool_result};
use futures::{
    channel::oneshot,
    future::Either,
    stream::{BoxStream, FuturesUnordered},
    StreamExt,
};
use sawyer_runtime::{
    protocol::{Arguments, NestedEnd, NestedSummary, OperationId, SkipCauseCode, ToolOutcome},
    runner::{Completion, Frame, NestedRequest, NestedResult},
};
use sawyer_runtime_interfaces::{
    nested::NestedStartGate, AbortSignal, ClosedCall, ClosedEnd, HandleRequest, NestedCall,
    NestedCalls, NestedOutcome, Tool, ToolCompletion, ToolEvent, ToolInvocation, ToolOutput,
};
use sawyer_runtime_messages::{InputContent, ToolResultMessage};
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
    requests: &mut Option<futures::channel::mpsc::UnboundedReceiver<HandleRequest>>,
) {
    let Some(mut queue) = requests.take() else {
        return;
    };
    // A later call on the handle is not sent. The handle skips it. The
    // closed queue ends after each call that a sender had started to send,
    // so this loop misses no call and it does not wait for a new one.
    queue.close();
    while let Some(request) = queue.next().await {
        match request {
            HandleRequest::Call(NestedCall { started, reply, .. }) => {
                drop(started);
                let ended =
                    NestedResult::Skipped(sawyer_runtime::protocol::SuppressionCause::ParentEnded);
                let _ = reply.send(nested_outcome(ended));
            }
            // The tool ended, so no reader waits for the list. The dropped
            // sender is the answer "no list".
            HandleRequest::Close(reply) => drop(reply),
            // Drop any unknown request so its reply channel closes as with Close.
            other => drop(other),
        }
    }
}

/// The stable text of a skip cause code.
fn code_text(code: SkipCauseCode) -> String {
    serde_json::to_value(code)
        .ok()
        .and_then(|code| code.as_str().map(str::to_owned))
        .unwrap_or_default()
}

/// One nested call of the list of the kernel, in the terms of the tool
/// interface.
pub(super) fn closed_call(NestedSummary { call, end }: NestedSummary) -> ClosedCall {
    ClosedCall {
        arguments: call
            .arguments
            .parsed()
            .map(std::borrow::Cow::into_owned)
            .unwrap_or_default(),
        id: call.id.0,
        name: call.name,
        end: match end {
            NestedEnd::Completed { error } => ClosedEnd::Completed { error },
            NestedEnd::NotRun(code) => ClosedEnd::NotRun {
                code: code.as_str().into(),
            },
            NestedEnd::Skipped(code) => ClosedEnd::Skipped {
                code: code_text(code),
            },
            NestedEnd::Unknown => ClosedEnd::Unknown,
        },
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
        NestedResult::NotRun { value, code } => {
            let text = serde_json::from_value::<ToolResultMessage>(value)
                .ok()
                .and_then(|message| {
                    message.content.into_iter().find_map(|block| match block {
                        InputContent::Text(text) => Some(text.text),
                        _ => None,
                    })
                })
                .unwrap_or_default();
            NestedOutcome::NotRun {
                code: code.as_str().into(),
                text,
            }
        }
        NestedResult::Skipped(cause) => {
            let (code, text, _) = cause.projection();
            NestedOutcome::Skipped {
                code: code_text(code),
                text: text.into(),
            }
        }
        NestedResult::Unknown { reason } => NestedOutcome::Unknown { reason },
    }
}

/// One step of the bridge between a tool and the runner.
enum Step {
    Tool(Option<ToolEvent>),
    Request(HandleRequest),
    Answered,
}

/// Runs one time when the tool of a call ends: with a result, with no
/// result, or when the runner drops the operation. The controller uses it to
/// send an abort request to each nested call of that tool.
pub(crate) struct AtEnd {
    gate: Option<NestedStartGate>,
    action: Option<Box<dyn FnOnce() + Send>>,
}
impl AtEnd {
    pub(crate) fn new(gate: NestedStartGate, action: impl FnOnce() + Send + 'static) -> Self {
        Self {
            gate: Some(gate),
            action: Some(Box::new(action)),
        }
    }
    pub(crate) fn nothing() -> Self {
        Self {
            gate: None,
            action: None,
        }
    }
    fn run(&mut self) {
        if let Some(action) = self.action.take() {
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
        // and the kernel sends it through authorization and dispatch. A
        // close of the tool comes here too, in the order of the tool.
        let (calls, requests) = match at_end.gate.take() {
            Some(gate) => NestedCalls::requests_with_gate(gate),
            None => NestedCalls::requests(),
        };
        // `None` when the tool dropped each copy of its handle.
        let mut requests = Some(requests);
        // Each entry gives one answer of the runner to the tool: the
        // committed end of one nested call, or the list of a close.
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
                        Poll::Ready(Some(request)) => return Poll::Ready(Step::Request(request)),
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
                Step::Request(HandleRequest::Call(NestedCall { name, arguments, started, reply })) => {
                    nested = true;
                    let (commit, end) = oneshot::channel();
                    // The runner gives the start notice to the tool directly.
                    yield Frame::Nested(Box::new(NestedRequest {
                        name,
                        arguments: Arguments::Complete(arguments),
                        started,
                        reply: commit,
                    }));
                    answers.push(Either::Left(async move {
                        // No answer means that the runner stopped. The call
                        // then has no known end, and the handle reports that.
                        if let Ok(result) = end.await {
                            let _ = reply.send(nested_outcome(result));
                        }
                    }));
                }
                Step::Request(HandleRequest::Close(reply)) => {
                    // The tool still runs. It makes no more nested calls,
                    // and it waits for the end of each one.
                    let (closed, list) = oneshot::channel();
                    yield Frame::CloseNestedList(closed);
                    // The same order as at the end of the tool, for the
                    // same cause: the close is committed here, so no call
                    // of this tool can start now, and each nested call that
                    // still runs gets its abort request.
                    at_end.run();
                    // The wait is not in the path of the tool. The tool has
                    // its turn first in each poll, so a tool that stops its
                    // wait, for example at a cancel of the run, can end.
                    answers.push(Either::Right(async move {
                        // No answer: the runner stopped, or the call of the
                        // tool does not run. The handle then gives no list.
                        if let Ok(nested) = list.await {
                            let _ = reply.send(nested.into_iter().map(closed_call).collect());
                        }
                    }));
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
                Step::Request(_) => {
                    drop(stream);
                    refuse_queued(&mut requests).await;
                    if nested {
                        let (closed, wait) = oneshot::channel();
                        yield Frame::CloseNested(closed);
                        at_end.run();
                        let _ = wait.await;
                        while answers.next().await.is_some() {}
                    }
                    at_end.run();
                    drop(answers);
                    yield Frame::complete(Completion::Tool(ToolOutcome::Uncertain {
                        reason: "unsupported nested handle request".into(),
                    }));
                    return;
                }
            }
        }
    })
}

#[cfg(test)]
#[path = "execution_tests.rs"]
mod tests;
