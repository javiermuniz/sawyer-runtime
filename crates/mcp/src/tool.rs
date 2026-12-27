//! Runtime interface adapter; the HTTP module contains no runtime tool types.
use crate::{
    http::{Call, CallToolParams, Event, McpMethod, Outcome},
    projection, CallTimeouts, Connection, Error,
};
use futures::{stream, Stream, StreamExt};
use rmcp::model::{CallToolResult, Tool as RemoteTool};
use sawyer_runtime_interfaces::{
    AbortSignal, AbortWait, Tool, ToolCheck, ToolDefinition, ToolError, ToolEvent, ToolEventStream,
    ToolInvocation, ToolOutput,
};
use serde_json::{Map, Value};
use std::sync::Arc;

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
        // The first poll submits the call. The local invocation ID never goes on the wire.
        stream::once(async move {
            match self.submit(invocation.arguments, &signal, timeouts) {
                Some(call) => call_events(call, signal.wait()).left_stream(),
                None => {
                    stream::iter([ToolEvent::Complete(projection::not_submitted())]).right_stream()
                }
            }
        })
        .flatten()
        .boxed()
    }

    fn submit(
        &self,
        arguments: Value,
        signal: &AbortSignal,
        timeouts: Option<&CallTimeouts>,
    ) -> Option<Call<CallToolResult>> {
        // Treat null as an empty object to match the native MCP shim.
        let arguments = match arguments {
            Value::Null => Map::new(),
            Value::Object(map) => map,
            _ => return None,
        };
        if signal.aborted() {
            return None;
        }
        Call::with_timeouts(
            &self.connection.owner,
            self.connection.context.clone(),
            McpMethod::ToolsCall,
            &CallToolParams {
                name: self.name(),
                arguments: &arguments,
            },
            timeouts,
        )
        .ok()
    }
}

fn call_events(call: Call<CallToolResult>, abort: AbortWait) -> impl Stream<Item = ToolEvent> {
    stream::unfold(Some((call, Some(abort))), |active| async move {
        let (mut call, mut abort) = active?;
        let event = match &mut abort {
            Some(wait) => tokio::select! {
                biased;
                _ = wait => {
                    // Register cancellation once. A previously selected result still wins.
                    abort = None;
                    call.abort();
                    call.next().await
                }
                event = call.next() => event,
            },
            None => call.next().await,
        };
        let terminal = match event {
            Some(Event::Progress(progress)) => {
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
                return Some((ToolEvent::Progress(output), Some((call, abort))));
            }
            Some(Event::Complete(Outcome::Known(Ok(result)))) => projection::result(result),
            Some(Event::Complete(Outcome::Known(Err(error)))) => projection::rpc_error(error),
            Some(Event::Complete(Outcome::NotSubmitted)) => projection::not_submitted(),
            Some(Event::Complete(Outcome::Uncertain)) | None => projection::uncertain(),
        };
        Some((ToolEvent::Complete(terminal), None))
    })
}
