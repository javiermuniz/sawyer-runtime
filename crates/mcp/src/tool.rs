//! Runtime interface adapter; the HTTP module contains no runtime tool types.
use crate::{
    http::{Call, CallToolParams, Event, McpMethod, Outcome},
    projection, CallTimeouts, Connection, Error,
};
use futures::Stream;
use rmcp::model::{CallToolResult, Tool as RemoteTool};
use sawyer_runtime_interfaces::{
    AbortSignal, Tool, ToolCheck, ToolCompletion, ToolDefinition, ToolError, ToolEvent,
    ToolEventStream, ToolInvocation, ToolOutput,
};
use serde_json::{Map, Value};
use std::{future::Future, pin::Pin, sync::Arc, task::Poll};

/// Complete immutable catalog; a refresh never mutates an earlier catalog.
pub type Catalog = Arc<[McpTool]>;

/// A remote tool bound to the connection that returned its exact definition.
/// Dropping the Client, closing the connection or session retirement prevents
/// further submissions through old handles. Clones retain that same connection
/// and definition snapshot. Names are never rewritten here.
#[derive(Clone)]
pub struct McpTool {
    connection: Connection,
    definitions: Arc<[RemoteTool]>,
    index: usize,
}
impl Connection {
    /// Fetch every page before returning any tool. Concurrent refreshes return
    /// independent snapshots; the caller chooses when and which to adopt.
    pub async fn tools(&self) -> Result<Catalog, Error> {
        let definitions = self.catalog().await?;
        Ok((0..definitions.len())
            .map(|index| McpTool {
                connection: self.clone(),
                definitions: definitions.clone(),
                index,
            })
            .collect::<Vec<_>>()
            .into())
    }
}
impl Tool for McpTool {
    fn definition(&self) -> ToolDefinition {
        let remote = &self.definitions[self.index];
        ToolDefinition {
            name: remote.name.to_string(),
            label: remote.title.as_deref().unwrap_or(&remote.name).to_owned(),
            description: remote.description.as_deref().unwrap_or_default().to_owned(),
            parameters: Value::Object((*remote.input_schema).clone()),
        }
    }
    fn check(&self, _arguments: &Value) -> Result<ToolCheck, ToolError> {
        // Hints do not authorize replay or read-only execution. The host may
        // restrict scheduling through its static catalog, independently of hints.
        Ok(ToolCheck::default())
    }
    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        self.execute_call(invocation, signal, None)
    }
}

struct TimedTool {
    tool: McpTool,
    timeouts: Arc<CallTimeouts>,
}
impl Tool for TimedTool {
    fn definition(&self) -> ToolDefinition {
        self.tool.definition()
    }
    fn check(&self, arguments: &Value) -> Result<ToolCheck, ToolError> {
        self.tool.check(arguments)
    }
    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        self.tool
            .execute_call(invocation, signal, Some(&self.timeouts))
    }
}

impl McpTool {
    /// The exact name in the discovered catalog.
    pub fn name(&self) -> &str {
        &self.definitions[self.index].name
    }

    /// Keep this tool's session, authorization and request sequence. The first call
    /// builds an HTTP client shared by the tools with this timeout policy.
    pub fn with_call_timeouts(self, timeouts: Arc<CallTimeouts>) -> impl Tool {
        TimedTool {
            tool: self,
            timeouts,
        }
    }

    fn execute_call<'a>(
        &'a self,
        invocation: ToolInvocation,
        signal: AbortSignal,
        timeouts: Option<&'a CallTimeouts>,
    ) -> ToolEventStream<'a> {
        let mut arguments = Some(invocation.arguments);
        let mut call: Option<Call<CallToolResult>> = None;
        let mut wait = signal.wait();
        let mut aborted = false;
        let mut complete = false;
        Box::pin(futures::stream::poll_fn(move |cx| {
            if complete {
                return Poll::Ready(None);
            }
            if let Some(arguments) = arguments.take() {
                // Treat null as an empty object to match the native MCP shim.
                let arguments = match arguments {
                    Value::Null => Map::new(),
                    Value::Object(map) => map,
                    _ => {
                        complete = true;
                        return Poll::Ready(Some(ToolEvent::Complete(projection::not_submitted())));
                    }
                };
                // No request or permission exists before the first poll. The
                // invocation id is local provenance, never an MCP wire id.
                if signal.aborted() {
                    complete = true;
                    return Poll::Ready(Some(ToolEvent::Complete(projection::not_submitted())));
                }
                let params = CallToolParams {
                    name: &self.definitions[self.index].name,
                    arguments: &arguments,
                };
                match Call::with_timeouts(
                    &self.connection.owner,
                    self.connection.context.clone(),
                    McpMethod::ToolsCall,
                    &params,
                    timeouts,
                ) {
                    Ok(started) => call = Some(started),
                    Err(_) => {
                        complete = true;
                        return Poll::Ready(Some(ToolEvent::Complete(projection::not_submitted())));
                    }
                }
            }
            let Some(call) = &mut call else {
                complete = true;
                return Poll::Ready(Some(ToolEvent::Complete(projection::uncertain())));
            };
            if !aborted && Pin::new(&mut wait).poll(cx).is_ready() {
                // Drops the HTTP future and registers owned cancellation before
                // this surface observes its terminal. It never awaits the send.
                call.abort();
                aborted = true;
            }
            match Pin::new(call).poll_next(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(Some(Event::Progress(progress))) => {
                    let mut details = Map::new();
                    details.insert("progress".into(), Value::from(progress.progress));
                    if let Some(total) = progress.total {
                        details.insert("total".into(), Value::from(total));
                    }
                    let mut output = progress
                        .message
                        .map(ToolOutput::text)
                        .unwrap_or_else(|| ToolOutput::blocks(Vec::new()));
                    output.details = Value::Object(details);
                    Poll::Ready(Some(ToolEvent::Progress(output)))
                }
                Poll::Ready(Some(Event::Complete(outcome))) => {
                    complete = true;
                    let terminal: ToolCompletion = match outcome {
                        Outcome::Known(Ok(result)) => projection::result(result),
                        Outcome::Known(Err(error)) => projection::rpc_error(error),
                        Outcome::NotSubmitted => projection::not_submitted(),
                        Outcome::Uncertain => projection::uncertain(),
                    };
                    Poll::Ready(Some(ToolEvent::Complete(terminal)))
                }
                Poll::Ready(None) => {
                    complete = true;
                    Poll::Ready(Some(ToolEvent::Complete(projection::uncertain())))
                }
            }
        }))
    }
}
