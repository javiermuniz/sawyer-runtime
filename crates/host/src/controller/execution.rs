//! One already-authorized, prepared invocation. Grant validation and argument
//! coercion belong to the caller. This bridge grants nothing and retains only
//! receipt identity; the argument value moves into the selected tool.
use super::{frame::HostFrame, tool_result};
use futures::{stream::BoxStream, StreamExt};
use sawyer_runtime::{
    protocol::{OperationId, ToolOutcome},
    runner::{Completion, Frame},
};
use sawyer_runtime_interfaces::{AbortSignal, Tool, ToolCompletion, ToolEvent, ToolInvocation};
use std::sync::{atomic::Ordering, Arc};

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

pub(crate) fn perform(
    tool: Arc<dyn Tool>,
    invocation: ToolInvocation,
    operation: OperationId,
    name: String,
    signal: AbortSignal,
    clock: Arc<dyn Fn() -> i64 + Send + Sync>,
    diagnostics: Arc<Diagnostics>,
) -> BoxStream<'static, Frame<HostFrame>> {
    perform_with_encoder(
        tool,
        invocation,
        operation,
        name,
        signal,
        clock,
        diagnostics,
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
    encoder: E,
) -> BoxStream<'static, Frame<HostFrame>> {
    Box::pin(async_stream::stream! {
        let call_id = invocation.call_id.clone();
        // Construct only at first poll. No select on abort: even a cancelled
        // changing call needs the opportunity to report its actual receipt.
        let mut stream = tool.execute(invocation, signal);
        while let Some(event) = stream.next().await {
            match event {
                ToolEvent::Progress(output) => {
                    yield Frame::Output(HostFrame::Tool { operation: operation.clone(), output });
                }
                ToolEvent::Complete(completion) => {
                    // Release the tool's stream (and anything it owns) before
                    // the receipt crosses the runner's commit boundary.
                    drop(stream);
                    let outcome = encoder
                        .encode(&call_id, &name, completion, clock.as_ref())
                        .unwrap_or_else(|| {
                            diagnostics.receipt_errors.fetch_add(1, Ordering::Relaxed);
                            ToolOutcome::Uncertain {
                                reason: include_str!("../../prompts/tool-receipt-unavailable.md")
                                    .trim_end()
                                    .into(),
                            }
                        });
                    yield Frame::complete(Completion::Tool(outcome));
                    return;
                }
            }
        }
        // No invented completion on EOF. The existing runner owns that case.
    })
}

#[cfg(test)]
#[path = "execution_tests.rs"]
mod tests;
