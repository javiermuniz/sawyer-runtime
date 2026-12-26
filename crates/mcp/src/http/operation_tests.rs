use crate::http::{
    operation::{
        Call, CallToolParams, ClientInfo, ContextData, EmptyCapabilities, Event, InitializeParams,
        McpMethod,
    },
    owners::{try_lock, Group},
    state::{Outcome, SendPhase, SendTarget},
    transport::{Endpoint, Failure, Session, Transport, OFFERED_VERSION},
};
use futures::StreamExt;
use reqwest::header::{HeaderMap, HeaderValue};
use rmcp::model::{CallToolResult, InitializeResult};
use serde_json::{json, Map, Value};
use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};

fn test_lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    try_lock(mutex).expect("test lock")
}

async fn read(socket: &mut TcpStream) -> Value {
    read_with_header(socket).await.0
}
async fn read_with_header(socket: &mut TcpStream) -> (Value, String) {
    let mut bytes = Vec::new();
    loop {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.expect("header");
        bytes.push(byte[0]);
        if bytes.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let header = String::from_utf8(bytes).expect("ASCII");
    let length = header
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("content-length")
                .then(|| value.trim().parse::<usize>().expect("length"))
        })
        .unwrap_or(0);
    let mut body = vec![0; length];
    socket.read_exact(&mut body).await.expect("body");
    (serde_json::from_slice(&body).expect("JSON request"), header)
}
pub(crate) async fn fixture(stateful: bool) -> (TcpListener, Arc<ContextData>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = Endpoint::new(
        &format!("http://{}/mcp", listener.local_addr().expect("address")),
        HeaderMap::new(),
    )
    .expect("endpoint");
    let session = Session::new(
        "2025-06-18",
        stateful.then(|| HeaderValue::from_static("session")),
    )
    .expect("session");
    (
        listener,
        Arc::new(ContextData {
            transport: Arc::new(Transport::new().expect("client")),
            endpoint: Arc::new(endpoint),
            session: Some(session),
            send_timeout: Duration::from_secs(1),
        }),
    )
}
pub(crate) async fn json_response(socket: &mut TcpStream, status: &str, body: Value) {
    let body = serde_json::to_string(&body).expect("JSON");
    socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.expect("response");
}
fn tool_call_params(arguments: &Map<String, Value>) -> CallToolParams<'_> {
    CallToolParams {
        name: "test",
        arguments,
    }
}

#[tokio::test]
async fn abort_after_permission_before_first_network_poll_sends_no_cancel_or_post() {
    let (listener, context) = fixture(true).await;
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let args = Map::new();
    let mut call = Call::<CallToolResult>::new(
        &owner,
        context,
        McpMethod::ToolsCall,
        &tool_call_params(&args),
    )
    .expect("call");
    // tokio::spawn never polls synchronously, and this test has not yielded.
    call.abort();
    assert!(
        !test_lock(&call.operation.inner).request.cancel().active(),
        "no id was submitted"
    );
    assert!(!test_lock(&call.operation.inner).request.started());
    assert!(matches!(
        futures::poll!(call.next()),
        std::task::Poll::Ready(Some(Event::Complete(Outcome::Uncertain)))
    ));
    tokio::task::yield_now().await;
    let accept = listener.accept();
    tokio::pin!(accept);
    assert!(futures::poll!(accept).is_pending());
}

#[tokio::test]
async fn matching_error_on_404_is_known_and_old_owner_refuses_the_next_call() {
    let (listener, context) = fixture(true).await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let request = read(&mut socket).await;
        assert_eq!(request["id"], request["params"]["_meta"]["progressToken"]);
        json_response(
            &mut socket,
            "404 Not Found",
            json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32000,"message":"gone"}}),
        )
        .await;
    });
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let args = Map::new();
    let mut call = Call::<CallToolResult>::new(
        &owner,
        context.clone(),
        McpMethod::ToolsCall,
        &tool_call_params(&args),
    )
    .expect("call");
    assert!(matches!(
        call.next().await,
        Some(Event::Complete(Outcome::Known(Err(_))))
    ));
    assert!(call.next().await.is_none());
    let mut late = Call::<CallToolResult>::new(
        &owner,
        context,
        McpMethod::ToolsCall,
        &tool_call_params(&args),
    )
    .expect("retired call");
    assert!(matches!(
        late.next().await,
        Some(Event::Complete(Outcome::NotSubmitted))
    ));
    server.await.expect("server");
}

#[tokio::test]
async fn matching_rpc_error_is_known_on_auth_redirect_and_server_error_statuses() {
    for status in [
        "401 Unauthorized",
        "403 Forbidden",
        "307 Temporary Redirect",
        "500 Internal Server Error",
    ] {
        let (listener, context) = fixture(false).await;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let request = read(&mut socket).await;
            json_response(&mut socket, status, json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32000,"message":"receipt"}})).await;
        });
        let group = Arc::new(Group::default());
        let owner = group.connect().expect("owner");
        let args = Map::new();
        let mut call = Call::<CallToolResult>::new(
            &owner,
            context,
            McpMethod::ToolsCall,
            &tool_call_params(&args),
        )
        .expect("call");
        assert!(
            matches!(
                call.next().await,
                Some(Event::Complete(Outcome::Known(Err(_))))
            ),
            "valid RPC receipt at {status}"
        );
        server.await.expect("server");
    }
}

#[tokio::test]
async fn abort_of_stalled_headers_drops_http_before_ready_terminal_and_never_waits_for_cancel_send()
{
    let (listener, context) = fixture(true).await;
    let (seen, request_seen) = oneshot::channel();
    let (closed, request_closed) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let request = read(&mut socket).await;
        seen.send(request).expect("seen");
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.expect("EOF"), 0);
        closed.send(()).expect("closed");
        // Listener remains open but never accepts the notification connection.
        futures::future::pending::<()>().await;
    });
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let args = Map::new();
    let mut call = Call::<CallToolResult>::new(
        &owner,
        context,
        McpMethod::ToolsCall,
        &tool_call_params(&args),
    )
    .expect("call");
    request_seen.await.expect("request on wire");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(301)).await;
    assert!(
        futures::poll!(call.next()).is_pending(),
        "no total or idle timeout"
    );
    let start = std::time::Instant::now();
    call.abort();
    assert!(matches!(
        futures::poll!(call.next()),
        std::task::Poll::Ready(Some(Event::Complete(Outcome::Uncertain)))
    ));
    eprintln!("abort_to_ready_terminal_ns={}", start.elapsed().as_nanos());
    assert!(!test_lock(&call.operation.inner).request.owns_request());
    assert!(test_lock(&call.operation.inner).request.cancel().active());
    tokio::time::resume();
    tokio::time::timeout(Duration::from_secs(5), request_closed)
        .await
        .expect("local socket drop")
        .expect("closed");
    drop(owner); // also drops its notification future, no detached send remains.
    assert!(!test_lock(&call.operation.inner).request.cancel().active());
    server.abort();
    let _ = server.await;
}

#[tokio::test]
async fn selected_final_survives_abort_and_foreign_id_is_uncertain() {
    for foreign in [false, true] {
        let (listener, context) = fixture(false).await;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let request = read(&mut socket).await;
            let id = if foreign {
                json!("foreign")
            } else {
                request["id"].clone()
            };
            json_response(&mut socket, "200 OK", json!({"jsonrpc":"2.0","id":id,"result":{"content":[{"type":"text","text":"receipt"}]}})).await;
        });
        let group = Arc::new(Group::default());
        let owner = group.connect().expect("owner");
        let args = Map::new();
        let mut call = Call::<CallToolResult>::new(
            &owner,
            context,
            McpMethod::ToolsCall,
            &tool_call_params(&args),
        )
        .expect("call");
        let result = call.next().await;
        assert!(if foreign {
            matches!(result, Some(Event::Complete(Outcome::Uncertain)))
        } else {
            matches!(result, Some(Event::Complete(Outcome::Known(Ok(_)))))
        });
        call.abort();
        assert!(!test_lock(&call.operation.inner).request.cancel().active());
        assert!(call.next().await.is_none());
        server.await.expect("server");
    }
}

#[tokio::test]
async fn progress_coalesces_and_ping_reply_uses_same_session_without_another_tool_post() {
    let (listener, context) = fixture(true).await;
    let (ping_done, ping_observed) = oneshot::channel();
    let (finish, finished) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut primary, _) = listener.accept().await.expect("accept");
        let request = read(&mut primary).await;
        primary
            .write_all(
                b"HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\n",
            )
            .await
            .expect("SSE headers");
        for (token, progress) in [
            (request["id"].clone(), 1),
            (request["id"].clone(), 2),
            (json!("foreign"), 99),
        ] {
            let message = json!({"jsonrpc":"2.0", "method":"notifications/progress", "params":{"progressToken":token, "progress":progress}});
            primary
                .write_all(format!("data: {message}\n\n").as_bytes())
                .await
                .expect("progress");
        }
        primary
            .write_all(b"data: {\"jsonrpc\":\"2.0\",\"id\":\"ping\",\"method\":\"ping\"}\n\n")
            .await
            .expect("ping");
        let (mut reply, _) = listener.accept().await.expect("reply accept");
        let (reply_body, reply_header) = read_with_header(&mut reply).await;
        assert!(reply_header
            .to_ascii_lowercase()
            .contains("mcp-session-id: session\r\n"));
        assert!(reply_header
            .to_ascii_lowercase()
            .contains("mcp-protocol-version: 2025-06-18\r\n"));
        assert_eq!(reply_body, json!({"jsonrpc":"2.0","id":"ping","result":{}}));
        reply
            .write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .expect("reply status");
        ping_done.send(()).expect("observed");
        finished.await.expect("finish");
        let message = json!({"jsonrpc":"2.0", "id":request["id"], "result":{"content":[]}});
        primary
            .write_all(format!("data: {message}\n\n").as_bytes())
            .await
            .expect("final");
    });
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let args = Map::new();
    let mut call = Call::<CallToolResult>::new(
        &owner,
        context,
        McpMethod::ToolsCall,
        &tool_call_params(&args),
    )
    .expect("call");
    ping_observed.await.expect("ping");
    let Some(Event::Progress(progress)) = call.next().await else {
        panic!("latest progress");
    };
    assert_eq!(progress.progress, 2.0);
    assert!(futures::poll!(call.next()).is_pending());
    finish.send(()).expect("finish");
    assert!(matches!(
        call.next().await,
        Some(Event::Complete(Outcome::Known(Ok(_))))
    ));
    server.await.expect("server");
}

#[tokio::test]
async fn worker_polls_network_outside_operation_lock_and_selects_terminal_packets() {
    use crate::http::{
        operation::{run, Inner, Network, Operation, Packet},
        state::Connection,
        wire::Envelope,
    };
    use futures::task::AtomicWaker;
    use rmcp::model::{ErrorData, NumberOrString, ProgressNotificationParam};
    use std::sync::atomic::{AtomicBool, Ordering};
    use tokio::sync::Notify;

    for ending in 0..3 {
        let (_listener, context) = fixture(false).await;
        let mut owner = Connection::new(1);
        let mut request = owner
            .register::<Result<CallToolResult, ErrorData>, ProgressNotificationParam, ()>()
            .expect("request");
        assert!(request.permit(&owner));
        let key = request.key();
        let id = NumberOrString::String(key.id.to_string().into());
        let operation = Arc::new(Operation {
            key,
            inner: Mutex::new(Inner {
                request,
                headers: None,
                failure: None,
            }),
            closed: Notify::new(),
            surface: AtomicWaker::new(),
        });
        let unlocked_in_poll = Arc::new(AtomicBool::new(false));
        let check_op = operation.clone();
        let check_flag = unlocked_in_poll.clone();
        let mut emitted = false;
        let network: Network<CallToolResult> = Box::pin(futures::stream::poll_fn(move |_| {
            check_flag.store(check_op.inner.try_lock().is_ok(), Ordering::SeqCst);
            if emitted {
                return std::task::Poll::Ready(None);
            }
            emitted = true;
            std::task::Poll::Ready(match ending {
                0 => Some(Packet::Message(Ok(Envelope::Reply {
                    id: id.clone(),
                    result: Ok(CallToolResult::success(Vec::new())),
                }))),
                1 => Some(Packet::Message(Err(Failure::Malformed))),
                _ => None,
            })
        }));
        run(operation.clone(), network, std::sync::Weak::new(), context).await;
        assert!(
            unlocked_in_poll.load(Ordering::SeqCst),
            "network stream was polled while holding the operation lock"
        );
        let mut inner = test_lock(&operation.inner);
        assert!(inner.request.terminal_enabled());
        assert!(!inner.request.owns_request());
        match inner.request.take_terminal() {
            Some(Outcome::Known(Ok(_))) if ending == 0 => {}
            Some(Outcome::Uncertain) if ending != 0 => {}
            other => panic!("wrong selection: {other:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn abort_does_not_wait_on_decode_lock_and_wins_before_late_reply() {
    use futures::FutureExt;
    use serde::Deserialize;
    use std::sync::{mpsc, Mutex};
    type DecodeGate = (mpsc::Sender<()>, mpsc::Receiver<()>);
    static GATE: Mutex<Option<DecodeGate>> = Mutex::new(None);
    struct Observed;
    impl<'de> Deserialize<'de> for Observed {
        fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
            if let Some((entered, resume)) = GATE.lock().expect("gate").take() {
                entered.send(()).expect("decode entry");
                resume
                    .recv_timeout(Duration::from_secs(5))
                    .expect("continue decode");
            }
            CallToolResult::deserialize(de).map(|_| Self)
        }
    }
    let (entry, entered) = mpsc::channel();
    let (resume, resumed) = mpsc::channel();
    *GATE.lock().expect("gate") = Some((entry, resumed));
    let (listener, context) = fixture(false).await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("call");
        let request = read(&mut socket).await;
        json_response(&mut socket, "200 OK", json!({"jsonrpc":"2.0","id":request["id"],"result":{"content":[{"type":"text","text":"x".repeat(1024)}]}})).await;
    });
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let args = Map::new();
    let mut call = Call::<Observed>::new(
        &owner,
        context,
        McpMethod::ToolsCall,
        &tool_call_params(&args),
    )
    .expect("call");
    let operation = call.operation.clone();
    let runtime = tokio::runtime::Handle::current();
    let aborter = std::thread::spawn(move || {
        let _runtime = runtime.enter();
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("entered");
        assert!(
            operation.inner.try_lock().is_ok(),
            "decode must not hold the operation lock"
        );
        call.abort();
        assert!(matches!(
            call.next().now_or_never().expect("immediate terminal"),
            Some(Event::Complete(Outcome::Uncertain))
        ));
        resume.send(()).expect("resume late decode");
        assert!(call.next().now_or_never().is_some_and(|v| v.is_none()));
    });
    server.await.expect("server");
    tokio::task::spawn_blocking(move || aborter.join().expect("abort thread"))
        .await
        .expect("join");
}

#[tokio::test]
async fn poisoned_operation_lock_fences_call_with_uncertain_and_lock_poisoned_failure() {
    let (_listener, context) = fixture(false).await;
    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let args = Map::new();
    let mut call = Call::<CallToolResult>::new(
        &owner,
        context,
        McpMethod::ToolsCall,
        &tool_call_params(&args),
    )
    .expect("call");
    let operation = call.operation.clone();
    let _ = std::thread::spawn(move || {
        let _guard = operation.inner.lock().expect("lock operation");
        panic!("poison operation");
    })
    .join();
    assert!(matches!(
        call.next().await,
        Some(Event::Complete(Outcome::Uncertain))
    ));
    assert_eq!(call.failure(), Some(Failure::LockPoisoned));
    assert!(call.next().await.is_none());
}

fn initialize_params() -> InitializeParams<'static> {
    InitializeParams {
        protocol_version: OFFERED_VERSION,
        capabilities: EmptyCapabilities {},
        client_info: ClientInfo {
            name: "test",
            version: "1",
        },
    }
}

#[tokio::test]
async fn dropping_in_flight_initialize_does_not_register_or_send_cancel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = Endpoint::new(
        &format!("http://{}/mcp", listener.local_addr().expect("address")),
        HeaderMap::new(),
    )
    .expect("endpoint");
    let context = Arc::new(ContextData {
        transport: Arc::new(Transport::new().expect("client")),
        endpoint: Arc::new(endpoint),
        session: None,
        send_timeout: Duration::from_secs(1),
    });
    let (seen, request_seen) = oneshot::channel();
    let (closed, request_closed) = oneshot::channel();
    let (unexpected, unexpected_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("initialize accept");
        let request = read(&mut socket).await;
        assert_eq!(request["method"], "initialize");
        seen.send(()).expect("seen");
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.expect("EOF"), 0);
        closed.send(()).expect("closed");
        if let Ok(Ok((mut follow_up, _))) =
            tokio::time::timeout(Duration::from_millis(100), listener.accept()).await
        {
            let body = read(&mut follow_up).await;
            let _ = follow_up
                .write_all(
                    b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            let _ = unexpected.send(body);
        }
    });

    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let params = initialize_params();
    let call = Call::<InitializeResult>::new(&owner, context, McpMethod::Initialize, &params)
        .expect("initialize call");
    let operation = call.operation.clone();
    request_seen.await.expect("initialize on wire");

    // Drop the call while the connection owner stays alive.
    drop(call);

    assert_eq!(
        test_lock(&operation.inner).request.cancel().phase(),
        SendPhase::None
    );
    assert!(!test_lock(&operation.inner).request.cancel().active());
    tokio::time::timeout(Duration::from_secs(5), request_closed)
        .await
        .expect("primary socket drop")
        .expect("closed");
    owner.wait_sends().await;
    assert!(
        unexpected_rx.await.is_err(),
        "initialize drop must not send notifications/cancelled"
    );
    drop(owner);
    server.await.expect("server");
}

#[tokio::test]
async fn close_cleanup_for_in_flight_initialize_does_not_register_or_send_cancel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let endpoint = Endpoint::new(
        &format!("http://{}/mcp", listener.local_addr().expect("address")),
        HeaderMap::new(),
    )
    .expect("endpoint");
    let context = Arc::new(ContextData {
        transport: Arc::new(Transport::new().expect("client")),
        endpoint: Arc::new(endpoint),
        session: None,
        send_timeout: Duration::from_secs(1),
    });
    let (seen, request_seen) = oneshot::channel();
    let (closed, request_closed) = oneshot::channel();
    let (unexpected, unexpected_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("initialize accept");
        let request = read(&mut socket).await;
        assert_eq!(request["method"], "initialize");
        seen.send(()).expect("seen");
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.expect("EOF"), 0);
        closed.send(()).expect("closed");
        if let Ok(Ok((mut follow_up, _))) =
            tokio::time::timeout(Duration::from_millis(100), listener.accept()).await
        {
            let body = read(&mut follow_up).await;
            let _ = follow_up
                .write_all(
                    b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            let _ = unexpected.send(body);
        }
    });

    let group = Arc::new(Group::default());
    let owner = group.connect().expect("owner");
    let params = initialize_params();
    let call =
        Call::<InitializeResult>::new(&owner, context.clone(), McpMethod::Initialize, &params)
            .expect("initialize call");
    let operation = call.operation.clone();
    request_seen.await.expect("initialize on wire");

    let sends = owner.begin_close(tokio::time::Instant::now() + Duration::from_secs(1));
    assert!(
        !sends
            .iter()
            .any(|(target, _)| matches!(target, SendTarget::Cancel(_))),
        "initialize close must not register a cancel send target"
    );
    assert_eq!(
        test_lock(&operation.inner).request.cancel().phase(),
        SendPhase::None
    );
    assert!(!test_lock(&operation.inner).request.cancel().active());
    context.close_sends(&owner, sends);
    tokio::time::timeout(Duration::from_secs(5), request_closed)
        .await
        .expect("primary socket drop")
        .expect("closed");
    owner.wait_sends().await;
    assert!(
        unexpected_rx.await.is_err(),
        "initialize close must not send notifications/cancelled"
    );
    drop(call);
    drop(owner);
    server.await.expect("server");
}
