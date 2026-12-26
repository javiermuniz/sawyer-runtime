//! One request, one latest progress value, one terminal. The surface and worker
//! share the reviewed Request state. The worker owns the network stream outside
//! the state lock and drops it when the close signal fires.
use crate::http::{
    owners::{try_lock, LockPoisoned, Managed, Owner},
    state::{Connection, Control, Key, Outcome, Request, SendSlot},
    transport::{CallTimeouts, Endpoint, Failure, Session, Transport},
    wire::{DecodeKind, Envelope},
};
use futures::{stream, task::AtomicWaker, Stream, StreamExt};
use reqwest::{header::HeaderValue, StatusCode};
use rmcp::model::{ErrorData, NumberOrString, ProgressNotificationParam};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::{Map, Value};
use std::{
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, Weak},
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    sync::{oneshot, Notify},
    time::Instant,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum McpMethod {
    Initialize,
    ToolsList,
    ToolsCall,
}

impl McpMethod {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Initialize => "initialize",
            Self::ToolsList => "tools/list",
            Self::ToolsCall => "tools/call",
        }
    }

    pub(crate) fn allows_cancel(self) -> bool {
        match self {
            // The MCP cancellation specification forbids cancelling initialize.
            Self::Initialize => false,
            Self::ToolsList | Self::ToolsCall => true,
        }
    }

    pub(crate) fn decode_kind(self) -> DecodeKind {
        match self {
            Self::ToolsList => DecodeKind::Catalog,
            Self::Initialize | Self::ToolsCall => DecodeKind::Ordinary,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct EmptyCapabilities {}

#[derive(Serialize)]
pub(crate) struct ClientInfo<'a> {
    pub(crate) name: &'a str,
    pub(crate) version: &'a str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct InitializeParams<'a> {
    pub(crate) protocol_version: &'static str,
    pub(crate) capabilities: EmptyCapabilities,
    pub(crate) client_info: ClientInfo<'a>,
}

#[derive(Serialize)]
pub(crate) struct ListToolsParams<'a> {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) cursor: Option<&'a str>,
}

#[derive(Serialize)]
pub(crate) struct CallToolParams<'a> {
    pub(crate) name: &'a str,
    pub(crate) arguments: &'a Map<String, Value>,
}

#[derive(Serialize)]
struct RequestMeta<'a> {
    #[serde(rename = "progressToken")]
    progress_token: &'a str,
}

#[derive(Serialize)]
struct ParamsWithMeta<'a, P> {
    #[serde(flatten)]
    params: &'a P,
    #[serde(rename = "_meta")]
    meta: RequestMeta<'a>,
}

#[derive(Serialize)]
struct OutgoingRequest<'a, P> {
    jsonrpc: &'static str,
    id: &'a str,
    method: &'static str,
    params: ParamsWithMeta<'a, P>,
}

#[derive(Serialize)]
struct CancelParams<'a> {
    #[serde(rename = "requestId")]
    request_id: &'a str,
}

#[derive(Serialize)]
struct CancelNotification<'a> {
    jsonrpc: &'static str,
    method: &'static str,
    params: CancelParams<'a>,
}

#[derive(Serialize)]
struct EmptyResult {}

#[derive(Serialize)]
struct PingReply<'a> {
    jsonrpc: &'static str,
    id: &'a NumberOrString,
    result: EmptyResult,
}

#[derive(Serialize)]
struct RpcErrorObject {
    code: i32,
    message: &'static str,
}

#[derive(Serialize)]
struct MethodNotFoundReply<'a> {
    jsonrpc: &'static str,
    id: &'a NumberOrString,
    error: RpcErrorObject,
}

fn cancel_notification_body(id: u64) -> Result<Vec<u8>, serde_json::Error> {
    let request_id = id.to_string();
    serde_json::to_vec(&CancelNotification {
        jsonrpc: "2.0",
        method: "notifications/cancelled",
        params: CancelParams {
            request_id: &request_id,
        },
    })
}

pub(crate) struct ContextData {
    pub(crate) transport: Arc<Transport>,
    pub(crate) endpoint: Arc<Endpoint>,
    pub(crate) session: Option<Session>,
    pub(crate) send_timeout: Duration,
}
impl ContextData {
    pub(crate) fn close_sends(
        self: &Arc<Self>,
        owner: &Arc<Owner>,
        sends: crate::http::owners::Sends,
    ) {
        for (target, slot) in sends {
            match target {
                crate::http::state::SendTarget::Cancel(key) => {
                    if let Ok(body) = cancel_notification_body(key.id) {
                        self.notify(owner, slot, body);
                    } else {
                        slot.finish();
                    }
                }
                crate::http::state::SendTarget::Delete(_) => {
                    let context = self.clone();
                    if context.session.as_ref().is_some_and(Session::stateful) {
                        owner.deliver(slot, async move {
                            if let Some(session) = &context.session {
                                let _ = context.transport.delete(&context.endpoint, session).await;
                            }
                            false
                        });
                    } else {
                        slot.finish();
                    }
                }
            }
        }
        owner.wake_send_waiters();
    }
    fn retired_status(&self, status: StatusCode) -> bool {
        status == StatusCode::NOT_FOUND && self.session.as_ref().is_some_and(Session::stateful)
    }
    fn notify(self: &Arc<Self>, owner: &Arc<Owner>, slot: SendSlot, body: Vec<u8>) {
        let context = self.clone();
        owner.deliver(slot, async move {
            match context
                .transport
                .post(&context.endpoint, context.session.as_ref(), body)
                .await
            {
                Ok(response) => context.retired_status(response.status()),
                Err(_) => false,
            }
        });
    }
}

#[derive(Clone)]
pub(crate) struct Headers {
    pub(crate) status: StatusCode,
    pub(crate) session: Result<Option<HeaderValue>, Failure>,
}
enum Packet<R> {
    Headers(Headers),
    Message(Result<Envelope<R>, Failure>),
}
type Network<R> = Pin<Box<dyn Stream<Item = Packet<R>> + Send>>;
fn exchange<R: DeserializeOwned + Send + 'static>(
    context: Arc<ContextData>,
    transport: Arc<Transport>,
    body: Vec<u8>,
    kind: DecodeKind,
) -> Network<R> {
    stream::once(async move {
        match transport
            .post(&context.endpoint, context.session.as_ref(), body)
            .await
        {
            Err(error) => {
                Box::pin(stream::once(async move { Packet::Message(Err(error)) })) as Network<R>
            }
            Ok(response) => {
                let header = Headers {
                    status: response.status(),
                    session: response.session_id(),
                };
                let body: Network<R> = match response.messages::<R>(kind) {
                    Ok(messages) => messages.map(Packet::Message).boxed(),
                    Err(error) => stream::once(async move { Packet::Message(Err(error)) }).boxed(),
                };
                stream::once(async move { Packet::Headers(header) })
                    .chain(body)
                    .boxed()
            }
        }
    })
    .flatten()
    .boxed()
}

struct Inner<R> {
    request: Request<Result<R, ErrorData>, ProgressNotificationParam, ()>,
    headers: Option<Headers>,
    failure: Option<Failure>,
}
struct Operation<R> {
    key: Key,
    inner: Mutex<Inner<R>>,
    closed: Notify,
    surface: AtomicWaker,
}
impl<R> Operation<R> {
    fn lock_inner(&self) -> Result<MutexGuard<'_, Inner<R>>, LockPoisoned> {
        try_lock(&self.inner)
    }
    fn notify_stopped(&self) {
        self.closed.notify_one();
        self.surface.wake();
    }
    fn wake_surface(&self) {
        self.surface.wake();
    }
}
impl<R: Send + 'static> Managed for Operation<R> {
    fn key(&self) -> Key {
        self.key
    }
    fn permit(&self, owner: &Connection) -> bool {
        self.lock_inner()
            .is_ok_and(|mut inner| inner.request.permit(owner))
    }
    fn close(&self, allow_cancel: bool, deadline: Instant) -> Option<SendSlot> {
        let cancel = self
            .lock_inner()
            .ok()
            .and_then(|mut inner| inner.request.close(allow_cancel, deadline));
        self.notify_stopped();
        cancel
    }
    fn clear_sends(&self) {
        if let Ok(mut inner) = self.lock_inner() {
            inner.request.clear_sends();
        }
    }
}

pub(crate) enum Event<R> {
    Progress(ProgressNotificationParam),
    Complete(Outcome<Result<R, ErrorData>>),
}
pub(crate) struct Call<R> {
    operation: Arc<Operation<R>>,
    owner: Weak<Owner>,
    context: Arc<ContextData>,
    poisoned_delivered: bool,
}
impl<R: DeserializeOwned + Send + 'static> Call<R> {
    pub(crate) fn new<P: Serialize>(
        owner: &Arc<Owner>,
        context: Arc<ContextData>,
        method: McpMethod,
        params: &P,
    ) -> Result<Self, Failure> {
        Self::with_timeouts(owner, context, method, params, None)
    }

    pub(crate) fn with_timeouts<P: Serialize>(
        owner: &Arc<Owner>,
        context: Arc<ContextData>,
        method: McpMethod,
        params: &P,
        limits: Option<&CallTimeouts>,
    ) -> Result<Self, Failure> {
        let runtime = tokio::runtime::Handle::try_current().map_err(|_| Failure::NotSubmitted)?;
        let transport = match limits {
            Some(limits) => limits.transport()?,
            None => context.transport.clone(),
        };
        let operation = owner.register(method.allows_cancel(), |request| {
            let key = request.key();
            Arc::new(Operation {
                key,
                inner: Mutex::new(Inner {
                    request,
                    headers: None,
                    failure: None,
                }),
                closed: Notify::new(),
                surface: AtomicWaker::new(),
            })
        })?;
        // String ids preserve every u64 without relying on JSON number
        // precision in a remote implementation. Exact echo is required.
        let id = operation.key.id.to_string();
        let body = serde_json::to_vec(&OutgoingRequest {
            jsonrpc: "2.0",
            id: &id,
            method: method.as_str(),
            params: ParamsWithMeta {
                params,
                meta: RequestMeta {
                    progress_token: &id,
                },
            },
        });
        match body {
            Ok(body) if owner.permit(&*operation) => {
                let network = exchange(context.clone(), transport, body, method.decode_kind());
                runtime.spawn(run(
                    operation.clone(),
                    network,
                    Arc::downgrade(owner),
                    context.clone(),
                ));
            }
            _ => {
                operation.close(false, Instant::now());
            }
        }
        Ok(Self {
            operation,
            owner: Arc::downgrade(owner),
            context,
            poisoned_delivered: false,
        })
    }
    pub(crate) fn headers(&self) -> Option<Headers> {
        self.operation
            .lock_inner()
            .ok()
            .and_then(|inner| inner.headers.clone())
    }
    pub(crate) fn failure(&self) -> Option<Failure> {
        match self.operation.lock_inner() {
            Ok(inner) => inner.failure.clone(),
            Err(_) => Some(Failure::LockPoisoned),
        }
    }
}
impl<R> Call<R> {
    pub(crate) fn abort(&self) {
        self.stop(false);
    }
    fn stop(&self, dropped: bool) {
        let deadline = Instant::now() + self.context.send_timeout;
        if let Some(owner) = self.owner.upgrade() {
            let cancel = match owner.with_connection(|connection| {
                let Ok(mut inner) = self.operation.lock_inner() else {
                    return None;
                };
                if dropped {
                    inner.request.drop_surface(connection, deadline)
                } else {
                    inner.request.abort(connection, deadline)
                }
            }) {
                Ok(cancel) => cancel,
                Err(_) => {
                    if let Ok(mut inner) = self.operation.lock_inner() {
                        inner.request.close(false, deadline);
                        if dropped {
                            inner.request.release_surface();
                        }
                    }
                    None
                }
            };
            if let Some(slot) = cancel {
                if let Ok(body) = cancel_notification_body(self.operation.key.id) {
                    self.context.notify(&owner, slot, body);
                } else {
                    slot.finish();
                }
            }
        } else if let Ok(mut inner) = self.operation.lock_inner() {
            inner.request.close(false, deadline);
            if dropped {
                inner.request.release_surface();
            }
        }
        // The cleanup record belongs to the owner before the terminal wake.
        self.operation.notify_stopped();
    }
}
impl<R> Drop for Call<R> {
    fn drop(&mut self) {
        self.stop(true);
    }
}
impl<R> Stream for Call<R> {
    type Item = Event<R>;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.operation.surface.register(cx.waker());
        let Ok(mut inner) = self.operation.lock_inner() else {
            if !self.poisoned_delivered {
                self.poisoned_delivered = true;
                return Poll::Ready(Some(Event::Complete(Outcome::Uncertain)));
            }
            return Poll::Ready(None);
        };
        if let Some(value) = inner.request.take_terminal() {
            return Poll::Ready(Some(Event::Complete(value)));
        }
        if inner.request.delivered() {
            return Poll::Ready(None);
        }
        if let Some(value) = inner.request.take_progress() {
            return Poll::Ready(Some(Event::Progress(value)));
        }
        Poll::Pending
    }
}

async fn run<R: DeserializeOwned + Send + 'static>(
    operation: Arc<Operation<R>>,
    mut network: Network<R>,
    owner: Weak<Owner>,
    context: Arc<ContextData>,
) {
    let closed = operation.closed.notified();
    tokio::pin!(closed);
    closed.as_mut().enable();
    {
        let Ok(mut inner) = operation.lock_inner() else {
            drop(network);
            operation.wake_surface();
            return;
        };
        // Start only after permission and before the first network poll.
        // An abort before this point never sends cancellation.
        if !inner.request.start(|| ()) {
            drop(inner);
            drop(network);
            operation.wake_surface();
            return;
        }
    }
    loop {
        let packet = tokio::select! {
            biased;
            _ = &mut closed => {
                drop(network);
                operation.wake_surface();
                return;
            }
            packet = network.next() => packet,
        };
        match packet {
            Some(Packet::Headers(headers)) => {
                if context.retired_status(headers.status) {
                    if let Some(owner) = owner.upgrade() {
                        owner.retire();
                    }
                }
                if let Ok(mut inner) = operation.lock_inner() {
                    inner.headers = Some(headers);
                } else {
                    drop(network);
                    operation.wake_surface();
                    return;
                }
            }
            Some(Packet::Message(Ok(Envelope::Notification { method, params }))) => {
                if method == "notifications/progress" {
                    if let Some(progress) = params
                        .and_then(|p| serde_json::from_value::<ProgressNotificationParam>(p).ok())
                    {
                        if let Ok(mut inner) = operation.lock_inner() {
                            let key = operation.key;
                            if matches!(&progress.progress_token.0, NumberOrString::String(id) if **id == key.id.to_string())
                            {
                                inner.request.publish_progress(key, progress);
                            }
                        } else {
                            drop(network);
                            operation.wake_surface();
                            return;
                        }
                        operation.wake_surface();
                    }
                }
            }
            Some(Packet::Message(Ok(Envelope::Request { id, method, params }))) => {
                drop(params);
                let body = if method == "ping" {
                    serde_json::to_vec(&PingReply {
                        jsonrpc: "2.0",
                        id: &id,
                        result: EmptyResult {},
                    })
                } else {
                    serde_json::to_vec(&MethodNotFoundReply {
                        jsonrpc: "2.0",
                        id: &id,
                        error: RpcErrorObject {
                            code: -32601,
                            message: "method not found",
                        },
                    })
                };
                drop(method);
                if let (Some(owner), Ok(body)) = (owner.upgrade(), body) {
                    let deadline = Instant::now() + context.send_timeout;
                    let slot = owner
                        .with_live_group(|_| {
                            let Ok(mut inner) = operation.lock_inner() else {
                                return None;
                            };
                            inner
                                .request
                                .register_reply(false, deadline)
                                .then(|| inner.request.reply().clone())
                        })
                        .ok()
                        .flatten()
                        .flatten();
                    if let Some(slot) = slot {
                        let (sent, finished) = oneshot::channel();
                        let context = context.clone();
                        owner.deliver(slot, async move {
                            let retired = match context
                                .transport
                                .post(&context.endpoint, context.session.as_ref(), body)
                                .await
                            {
                                Ok(response) => context.retired_status(response.status()),
                                Err(_) => false,
                            };
                            let _ = sent.send(());
                            retired
                        });
                        // Keep one active reply per stream. Drop the primary
                        // network stream immediately if the call closes.
                        tokio::select! {
                            biased;
                            _ = &mut closed => {
                                drop(network);
                                operation.wake_surface();
                                return;
                            }
                            _ = finished => {}
                        }
                    }
                }
            }
            Some(Packet::Message(Ok(Envelope::Reply { id, result }))) => {
                if let Ok(mut inner) = operation.lock_inner() {
                    let key = operation.key;
                    let matches =
                        matches!(id, NumberOrString::String(id) if *id == key.id.to_string());
                    let peer = if matches {
                        key
                    } else {
                        Key {
                            id: key.id.wrapping_add(1),
                            ..key
                        }
                    };
                    inner.request.response(peer, result);
                }
                drop(network);
                operation.wake_surface();
                return;
            }
            failure @ (None | Some(Packet::Message(Err(_)))) => {
                if let Ok(mut inner) = operation.lock_inner() {
                    inner.failure = match failure {
                        Some(Packet::Message(Err(error))) => Some(error),
                        _ => None,
                    };
                    inner.request.failure();
                }
                drop(network);
                operation.wake_surface();
                return;
            }
        }
    }
}

#[cfg(test)]
#[path = "operation_tests.rs"]
pub(crate) mod platform_tests;
