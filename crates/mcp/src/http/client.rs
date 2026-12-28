//! Explicit initialization and bounded connection ownership. The handshake is
//! not a published connection until version/session checks and initialized pass.
use crate::http::{
    catalog::{Candidate, CatalogError},
    catalog_diagnosis::bounded_name,
    operation::{
        Call, ClientInfo, ContextData, EmptyCapabilities, Event, InitializeParams, ListToolsParams,
        McpMethod,
    },
    owners::{try_lock, Group, Owner},
    state::{Outcome, Phase, SendSlot},
    transport::{Endpoint, Failure, Session, Transport, OFFERED_VERSION},
};
use futures::{stream::FuturesUnordered, StreamExt};
use reqwest::header::HeaderMap;
use rmcp::model::{ErrorData, InitializeResult, Tool};
use serde::Deserialize;
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};
use tokio::{
    sync::oneshot,
    time::{sleep_until, timeout, Instant},
};

// The SDK no longer reads execution.taskSupport. This client cannot run required tasks.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListToolsResult {
    tools: Vec<ListedTool>,
    next_cursor: Option<String>,
}

#[derive(Deserialize)]
struct ListedTool {
    execution: Option<Execution>,
    #[serde(flatten)]
    tool: Tool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Execution {
    task_support: Option<TaskSupport>,
}

#[derive(Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
enum TaskSupport {
    Forbidden,
    Optional,
    Required,
}

#[derive(Clone, Copy, Debug)]
pub struct Config {
    /// Optional bound for the complete initialization handshake; no default.
    pub connect_timeout: Option<Duration>,
    /// Bound for notifications, server-request replies and Close as a group.
    /// Defaults to one second; tools/call has no total or idle deadline.
    pub delivery_timeout: Duration,
}
impl Default for Config {
    fn default() -> Self {
        Self {
            connect_timeout: None,
            delivery_timeout: Duration::from_secs(1),
        }
    }
}
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    #[error("invalid MCP connection configuration")]
    Configuration,
    #[error("MCP connection is closed")]
    Closed,
    #[error("MCP initialization timed out")]
    Timeout,
    #[error("invalid or unsupported MCP response")]
    Protocol,
    #[error("MCP endpoint requires authentication (401)")]
    Unauthorized,
    #[error("MCP endpoint refused access (403)")]
    Forbidden,
    #[error("MCP request failed: {0}")]
    Remote(ErrorData),
    #[error("invalid MCP tool definition: {0}")]
    ToolDefinition(String),
    #[error("MCP tool requires unsupported task execution: {0}")]
    UnsupportedTask(String),
    #[error("MCP catalog repeated a pagination cursor")]
    RepeatedCursor,
    #[error("invalid MCP tool definition at index {index}: {name:?}")]
    CatalogEntry { index: usize, name: Option<String> },
    #[error("MCP internal state lock is poisoned")]
    Internal,
}
impl From<Failure> for Error {
    fn from(error: Failure) -> Self {
        match error {
            Failure::Configuration => Self::Configuration,
            Failure::NotSubmitted => Self::Closed,
            Failure::CatalogEntry(fault) => Self::CatalogEntry {
                index: fault.index,
                name: fault.name,
            },
            Failure::LockPoisoned => Self::Internal,
            _ => Self::Protocol,
        }
    }
}
pub struct Client {
    group: Arc<Group>,
    transport: OnceLock<Result<Arc<Transport>, Failure>>,
    contexts: Mutex<BTreeMap<u64, Weak<ContextData>>>,
    config: Config,
}
/// Shared connection ownership. Clones and catalog tools share one session;
/// closing any clone stops new requests from all of them. The Client must live
/// as long as work on its connections; dropping it cancels their requests.
#[derive(Clone)]
pub struct Connection {
    pub(crate) owner: Arc<Owner>,
    pub(crate) context: Arc<ContextData>,
}
impl Client {
    /// Does not build an HTTP pool or load TLS roots until the first connect.
    pub fn new(config: Config) -> Self {
        Self {
            group: Arc::new(Group::default()),
            transport: OnceLock::new(),
            contexts: Mutex::new(BTreeMap::new()),
            config,
        }
    }
    /// Initialize one explicit endpoint with caller-supplied credentials.
    /// No environment, default proxy, redirect, retry or credential lookup.
    pub async fn connect(
        &self,
        url: &str,
        headers: HeaderMap,
        name: &str,
        version: &str,
    ) -> Result<Connection, Error> {
        tokio::runtime::Handle::try_current().map_err(|_| Error::Configuration)?;
        let handshake = self.handshake(url, headers, name, version);
        match self.config.connect_timeout {
            Some(limit) => timeout(limit, handshake)
                .await
                .map_err(|_| Error::Timeout)?,
            None => handshake.await,
        }
    }
    async fn handshake(
        &self,
        url: &str,
        headers: HeaderMap,
        name: &str,
        version: &str,
    ) -> Result<Connection, Error> {
        let endpoint = Arc::new(Endpoint::new(url, headers)?);
        let owner = self.group.connect()?;
        let transport = self
            .transport
            .get_or_init(|| Transport::new().map(Arc::new))
            .clone()?;
        let context = Arc::new(ContextData {
            transport: transport.clone(),
            endpoint: endpoint.clone(),
            session: None,
            send_timeout: self.config.delivery_timeout,
        });
        self.remember(&owner, &context)?;
        let params = InitializeParams {
            protocol_version: OFFERED_VERSION,
            capabilities: EmptyCapabilities {},
            client_info: ClientInfo { name, version },
        };
        let mut call =
            Call::<InitializeResult>::new(&owner, context, McpMethod::Initialize, &params)?;
        let initialized = loop {
            let event = call.next().await;
            if let Some(error) = call.headers().and_then(|h| authentication_error(h.status)) {
                return Err(error);
            }
            match event {
                Some(Event::Progress(_)) => {}
                Some(Event::Complete(Outcome::Known(Ok(result)))) => break result,
                Some(Event::Complete(Outcome::Known(Err(error)))) => {
                    return Err(Error::Remote(error))
                }
                Some(Event::Complete(Outcome::NotSubmitted)) => return Err(Error::Closed),
                _ => return Err(call.failure().map(Error::from).unwrap_or(Error::Protocol)),
            }
        };
        let headers = call.headers().ok_or(Error::Protocol)?;
        let session = Session::new(initialized.protocol_version.as_str(), headers.session?)?;
        drop(call);
        let context = Arc::new(ContextData {
            transport,
            endpoint,
            session: Some(session),
            send_timeout: self.config.delivery_timeout,
        });
        self.remember(&owner, &context)?;
        let (sent, received) = oneshot::channel();
        let slot = SendSlot::initialization(Instant::now() + self.config.delivery_timeout);
        let notification_context = context.clone();
        // Publication still checks the group gate after this send. The pending
        // handshake owner participates in Close and owns this send's timer.
        owner.deliver(slot, async move {
            let response = notification_context
                .transport
                .post(
                    &notification_context.endpoint,
                    notification_context.session.as_ref(),
                    br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#.to_vec(),
                )
                .await;
            let status = response.map(|response| response.status());
            let retired = matches!(&status, Ok(status) if *status == reqwest::StatusCode::NOT_FOUND)
                && notification_context
                    .session
                    .as_ref()
                    .is_some_and(Session::stateful);
            let _ = sent.send(status);
            retired
        });
        match received.await {
            Ok(Ok(status)) if status.is_success() => {}
            Ok(Ok(status)) => return Err(authentication_error(status).unwrap_or(Error::Protocol)),
            _ => return Err(Error::Protocol),
        }
        // This is Connect's publication point. A concurrent Close either owns
        // this gate already (refusal), or closes the successfully published
        // owner afterward. No new session can enter after shutdown.
        match owner.with_live_group(|connection| connection.phase() == Phase::Open) {
            Ok(Some(true)) => {}
            Ok(_) => return Err(Error::Closed),
            Err(_) => return Err(Error::Internal),
        }
        Ok(Connection { owner, context })
    }
    fn remember(&self, owner: &Owner, context: &Arc<ContextData>) -> Result<(), Error> {
        let id = owner
            .with_connection(|connection| connection.id())
            .map_err(|_| Error::Internal)?;
        let mut contexts = try_lock(&self.contexts).map_err(|_| Error::Internal)?;
        contexts.retain(|_, context| context.strong_count() != 0);
        contexts.insert(id, Arc::downgrade(context));
        Ok(())
    }
    /// Stop all owners, then await their best-effort sends concurrently under
    /// one deadline. Repeated closes keep the original deadline and DELETEs.
    pub async fn close(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            self.group.begin_close(Instant::now());
            self.group.expire_close();
            return;
        }
        let deadline = Instant::now() + self.config.delivery_timeout;
        let owners = self.group.begin_close(deadline);
        let deadline = self.group.close_deadline().unwrap_or(deadline);
        // Cancelling a Close wait also releases its remaining cleanup work.
        struct Finish<'a>(&'a Group);
        impl Drop for Finish<'_> {
            fn drop(&mut self) {
                self.0.expire_close();
            }
        }
        let _finish = Finish(&self.group);
        let mut waits = FuturesUnordered::new();
        for (owner, sends) in owners {
            let context = owner
                .with_connection(|connection| connection.id())
                .ok()
                .and_then(|id| {
                    try_lock(&self.contexts)
                        .ok()?
                        .get(&id)
                        .and_then(Weak::upgrade)
                });
            if let Some(context) = context {
                context.close_sends(&owner, sends);
            } else {
                for (_, slot) in sends {
                    slot.finish();
                }
                owner.wake_send_waiters();
            }
            waits.push(async move {
                owner.wait_sends().await;
            });
        }
        tokio::select! {
            _ = sleep_until(deadline) => {},
            _ = async { while waits.next().await.is_some() {} } => {},
        }
    }
}
impl Connection {
    /// Each refresh builds private pages and returns a new immutable catalog.
    /// No completion replaces a previously returned catalog or tool handle.
    pub(crate) async fn catalog(&self) -> Result<Arc<[Tool]>, Error> {
        let mut candidate = Candidate::default();
        let mut cursor = None;
        loop {
            let current_cursor = cursor.take();
            let params = ListToolsParams {
                cursor: current_cursor.as_deref(),
            };
            let mut call = Call::<ListToolsResult>::new(
                &self.owner,
                self.context.clone(),
                McpMethod::ToolsList,
                &params,
            )?;
            let page = loop {
                let event = call.next().await;
                if let Some(error) = call.headers().and_then(|h| authentication_error(h.status)) {
                    return Err(error);
                }
                match event {
                    Some(Event::Progress(_)) => {}
                    Some(Event::Complete(Outcome::Known(Ok(page)))) => break page,
                    Some(Event::Complete(Outcome::Known(Err(error)))) => {
                        return Err(Error::Remote(error))
                    }
                    Some(Event::Complete(Outcome::NotSubmitted)) => return Err(Error::Closed),
                    _ => return Err(call.failure().map(Error::from).unwrap_or(Error::Protocol)),
                }
            };
            let mut tools = Vec::with_capacity(page.tools.len());
            for ListedTool { tool, execution } in page.tools {
                // Validate the MCP input-schema envelope, not the meaning of
                // arbitrary JSON Schema keywords. The host owns evaluation.
                if tool
                    .input_schema
                    .get("type")
                    .and_then(serde_json::Value::as_str)
                    != Some("object")
                    || tool
                        .input_schema
                        .get("properties")
                        .is_some_and(|p| !p.is_object())
                    || tool.input_schema.get("required").is_some_and(|r| {
                        !r.as_array()
                            .is_some_and(|a| a.iter().all(serde_json::Value::is_string))
                    })
                {
                    return Err(Error::ToolDefinition(bounded_name(&tool.name)));
                }
                if execution
                    .as_ref()
                    .is_some_and(|execution| execution.task_support == Some(TaskSupport::Required))
                {
                    return Err(Error::UnsupportedTask(bounded_name(&tool.name)));
                }
                tools.push(tool);
            }
            cursor = page.next_cursor;
            candidate
                .page(tools, cursor.clone(), |tool| tool.name.as_ref())
                .map_err(|error| match error {
                    CatalogError::Tool(name) => Error::ToolDefinition(bounded_name(&name)),
                    CatalogError::Cursor => Error::RepeatedCursor,
                    CatalogError::Incomplete | CatalogError::NotLoading => Error::Protocol,
                })?;
            if cursor.is_none() {
                return candidate.finish().map_err(|_| Error::Protocol);
            }
        }
    }
    pub async fn close(&self) {
        if tokio::runtime::Handle::try_current().is_err() {
            self.owner.begin_close(Instant::now());
            self.owner.expire_close();
            return;
        }
        let deadline = Instant::now() + self.context.send_timeout;
        let sends = self.owner.begin_close(deadline);
        self.context.close_sends(&self.owner, sends);
        struct Finish<'a>(&'a Owner);
        impl Drop for Finish<'_> {
            fn drop(&mut self) {
                self.0.expire_close();
            }
        }
        let _finish = Finish(&self.owner);
        tokio::select! {
            _ = sleep_until(deadline) => {},
            _ = self.owner.wait_sends() => {},
        }
    }
}

fn authentication_error(status: reqwest::StatusCode) -> Option<Error> {
    match status {
        reqwest::StatusCode::UNAUTHORIZED => Some(Error::Unauthorized),
        reqwest::StatusCode::FORBIDDEN => Some(Error::Forbidden),
        _ => None,
    }
}

#[cfg(test)]
#[path = "client_tests.rs"]
mod platform_tests;

#[cfg(test)]
#[path = "catalog_http_tests.rs"]
mod platform_catalog_tests;
