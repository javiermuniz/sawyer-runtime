//! Offline checks of the WebSocket transport against a fake server.
//!
//! The fake speaks the public protocol: it keeps the context of its last
//! response per connection, and answers a `previous_response_id` it does not
//! hold with `previous_response_not_found`.

use super::ws::Limits;
use super::OpenAiResponsesProvider;
use crate::event::AssistantMessageEvent as E;
use crate::options::{AbortSignal, StreamOptions};
use crate::types::*;
use futures::{SinkExt, StreamExt};
use sawyer_runtime_interfaces::ApiProvider;
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::handshake::server::{ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::Message as Ws;

/// What the fake does with the next `response.create` frame.
#[derive(Clone, Debug)]
enum Reply {
    /// `response.created`, the items, and `response.completed` with usage.
    Complete(Value),
    /// The same, and `response.completed` a second time.
    CompleteTwice(Value),
    /// `response.created`, a finished tool call item, then a closed socket.
    CloseAfterToolCall,
    /// `response.created`, then silence.
    Stall,
    /// An `error` frame with this code and no response.
    Error(&'static str),
    /// The same code after admission: it cannot authorize a transport retry.
    ErrorAfterCreated(&'static str),
}

#[derive(Debug)]
enum Seen {
    /// A WebSocket upgrade: the connection number and its request headers.
    Upgrade(usize, Vec<(String, String)>),
    /// A frame on a connection.
    Frame(usize, Value),
    /// An HTTP POST body.
    Post(Value),
}

struct Fake {
    url: String,
    seen: mpsc::UnboundedReceiver<Seen>,
    script: Arc<Mutex<VecDeque<Reply>>>,
    close_idle: Arc<tokio::sync::Notify>,
    task: tokio::task::JoinHandle<()>,
}

impl Fake {
    /// `upgrade` is false for a daemon route with no WebSocket (HTTP 404).
    async fn start(upgrade: bool, script: Vec<Reply>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (tx, seen) = mpsc::unbounded_channel();
        let script = Arc::new(Mutex::new(VecDeque::from(script)));
        let shared = script.clone();
        let responses = Arc::new(Mutex::new(0u32));
        let close_idle = Arc::new(tokio::sync::Notify::new());
        let closer = close_idle.clone();
        let task = tokio::spawn(async move {
            let mut connection = 0;
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let mut head = [0u8; 4];
                if socket.peek(&mut head).await.unwrap_or(0) < 4 {
                    continue;
                }
                if &head == b"POST" {
                    tokio::spawn(post(socket, tx.clone(), responses.clone()));
                    continue;
                }
                connection += 1;
                tokio::spawn(websocket(
                    socket,
                    connection,
                    upgrade,
                    tx.clone(),
                    shared.clone(),
                    responses.clone(),
                    closer.clone(),
                ));
            }
        });
        Self {
            url,
            seen,
            script,
            close_idle,
            task,
        }
    }

    /// The server closes its idle connection, as at its age limit.
    async fn close_idle_connection(&self) {
        self.close_idle.notify_waiters();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    fn push(&self, reply: Reply) {
        self.script.lock().unwrap().push_back(reply);
    }

    async fn next(&mut self) -> Seen {
        tokio::time::timeout(Duration::from_secs(5), self.seen.recv())
            .await
            .expect("the fake saw something within the test deadline")
            .unwrap()
    }

    async fn upgrade(&mut self) -> (usize, Vec<(String, String)>) {
        match self.next().await {
            Seen::Upgrade(connection, headers) => (connection, headers),
            other => panic!("expected an upgrade, got {other:?}"),
        }
    }

    async fn frame(&mut self) -> (usize, Value) {
        match self.next().await {
            Seen::Frame(connection, frame) => (connection, frame),
            other => panic!("expected a frame, got {other:?}"),
        }
    }

    fn quiet(&mut self) {
        assert!(self.seen.try_recv().is_err(), "the fake saw nothing more");
    }
}

impl Drop for Fake {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn completed_event(id: &str, output: &Value) -> Value {
    json!({"type":"response.completed","response":{
        "id":id, "model":"gpt-test", "status":"completed", "output":output,
        "usage":{"input_tokens":100,"input_tokens_details":{"cached_tokens":90},"output_tokens":5,"total_tokens":105}
    }})
}

async fn post(mut socket: TcpStream, tx: mpsc::UnboundedSender<Seen>, responses: Arc<Mutex<u32>>) {
    let mut bytes = Vec::new();
    let mut chunk = [0; 4096];
    let (end, length) = loop {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0);
        bytes.extend_from_slice(&chunk[..n]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            let head = std::str::from_utf8(&bytes[..end]).unwrap();
            let length: usize = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
                .unwrap()
                .1
                .trim()
                .parse()
                .unwrap();
            break (end + 4, length);
        }
    };
    while bytes.len() < end + length {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0);
        bytes.extend_from_slice(&chunk[..n]);
    }
    let _ = tx.send(Seen::Post(
        serde_json::from_slice(&bytes[end..end + length]).unwrap(),
    ));
    let id = {
        let mut n = responses.lock().unwrap();
        *n += 1;
        format!("resp_{n}")
    };
    let output = json!([{"type":"message","id":"msg_http","role":"assistant","content":[{"type":"output_text","text":"over http"}]}]);
    let body = format!("data: {}\n\n", completed_event(&id, &output));
    let reply = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    let _ = socket.write_all(reply.as_bytes()).await;
}

async fn websocket(
    socket: TcpStream,
    connection: usize,
    upgrade: bool,
    tx: mpsc::UnboundedSender<Seen>,
    script: Arc<Mutex<VecDeque<Reply>>>,
    responses: Arc<Mutex<u32>>,
    close_idle: Arc<tokio::sync::Notify>,
) {
    let seen = tx.clone();
    #[allow(clippy::result_large_err)]
    let callback =
        move |request: &Request, response: Response| -> Result<Response, ErrorResponse> {
            let headers = request
                .headers()
                .iter()
                .map(|(k, v)| (k.as_str().to_owned(), v.to_str().unwrap_or("").to_owned()))
                .collect();
            let _ = seen.send(Seen::Upgrade(connection, headers));
            if upgrade {
                Ok(response)
            } else {
                let mut refuse = ErrorResponse::new(Some("no subscription".into()));
                *refuse.status_mut() = tokio_tungstenite::tungstenite::http::StatusCode::NOT_FOUND;
                Err(refuse)
            }
        };
    let Ok(mut ws) = tokio_tungstenite::accept_hdr_async(socket, callback).await else {
        return;
    };
    // The connection-local state of the public protocol.
    let mut held: Option<String> = None;
    loop {
        let next = tokio::select! {
            _ = close_idle.notified() => return,
            next = ws.next() => next,
        };
        let Some(Ok(Ws::Text(text))) = next else {
            return;
        };
        let frame: Value = serde_json::from_str(text.as_str()).unwrap();
        let previous = frame["previous_response_id"].as_str().map(str::to_owned);
        let _ = tx.send(Seen::Frame(connection, frame));
        let send = |value: Value| Ws::Text(value.to_string().into());
        if previous.is_some() && previous != held {
            let error = json!({"type":"error","status":400,"error":{
                "type":"invalid_request_error","code":"previous_response_not_found",
                "message":"Previous response not found.","param":"previous_response_id"}});
            ws.send(send(error)).await.unwrap();
            continue;
        }
        let reply = script
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Reply::Complete(text_items("ok")));
        if let Reply::Error(code) = reply {
            let error = json!({"type":"error","status":400,"error":{"type":"invalid_request_error","code":code,"message":code}});
            ws.send(send(error)).await.unwrap();
            continue;
        }
        let id = {
            let mut n = responses.lock().unwrap();
            *n += 1;
            format!("resp_{n}")
        };
        ws.send(send(
            json!({"type":"provider.rate_limits","rate_limits":{}}),
        ))
        .await
        .unwrap();
        ws.send(send(
            json!({"type":"response.created","response":{"id":id,"model":"gpt-test"}}),
        ))
        .await
        .unwrap();
        let twice = matches!(&reply, Reply::CompleteTwice(_));
        match reply {
            Reply::ErrorAfterCreated(code) => {
                ws.send(send(json!({"type":"error","status":400,"error":{
                    "type":"invalid_request_error","code":code,"message":code
                }})))
                .await
                .unwrap();
            }
            Reply::Complete(output) | Reply::CompleteTwice(output) => {
                for (index, item) in output.as_array().unwrap().iter().enumerate() {
                    ws.send(send(json!({"type":"response.output_item.done","output_index":index,"item":item})))
                        .await
                        .unwrap();
                }
                ws.send(send(completed_event(&id, &output))).await.unwrap();
                if twice {
                    ws.send(send(completed_event(&id, &output))).await.unwrap();
                }
                held = Some(id);
            }
            Reply::CloseAfterToolCall => {
                let call = json!({"type":"function_call","id":"fc_x","call_id":"call_x","name":"bash","arguments":"{}","status":"completed"});
                ws.send(send(
                    json!({"type":"response.output_item.done","output_index":0,"item":call}),
                ))
                .await
                .unwrap();
                return;
            }
            Reply::Stall => {
                // Keep the socket open until the client drops it.
                while let Some(Ok(_)) = ws.next().await {}
                return;
            }
            Reply::Error(_) => unreachable!(),
        }
    }
}

fn model(id: &str, websocket: bool) -> Model {
    serde_json::from_value(json!({
        "id":id, "name":"test", "api":"openai-responses", "provider":"test",
        "baseUrl":"http://localhost", "reasoning":true, "input":["text"],
        "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},
        "contextWindow":10000, "maxTokens":1000,
        "compat": {"supportsResponsesWebsocket": websocket, "sendSessionIdHeader": true}
    }))
    .unwrap()
}

fn limits() -> Limits {
    Limits {
        connect: Duration::from_secs(2),
        // Generous: a loaded CI runner must not time out a healthy response.
        idle: Duration::from_secs(5),
        total: Duration::from_secs(10),
        ..Limits::default()
    }
}

fn options(session: &str) -> StreamOptions {
    StreamOptions {
        session_id: Some(session.into()),
        headers: Some([("x-sawyer-session-id".into(), session.into())].into()),
        ..Default::default()
    }
}

fn user(text: &str) -> Message {
    serde_json::from_value(json!({"role":"user","content":text,"timestamp":0})).unwrap()
}

fn tool_result(call: &str, text: &str) -> Message {
    Message::ToolResult(ToolResultMessage {
        tool_call_id: call.into(),
        tool_name: "bash".into(),
        content: vec![InputContent::Text(TextContent {
            text: text.into(),
            ..Default::default()
        })],
        details: None,
        is_error: false,
        timestamp: 0,
    })
}

fn context(messages: Vec<Message>) -> Context {
    Context {
        system_prompt: Some("You are a test.".into()),
        messages,
        ..Default::default()
    }
}

async fn run(
    provider: &OpenAiResponsesProvider,
    model: &Model,
    context: Context,
    options: StreamOptions,
) -> Vec<E> {
    tokio::time::timeout(
        Duration::from_secs(20),
        provider.stream(model, &context, options).collect(),
    )
    .await
    .expect("the provider must finish within the test deadline")
}

/// The final message of a stream with exactly one `Start` and one terminal
/// event, the last one.
fn done(events: &[E]) -> AssistantMessage {
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, E::Start { .. }))
            .count(),
        1
    );
    assert_eq!(events.iter().filter(|e| e.is_terminal()).count(), 1);
    let Some(E::Done { message, .. }) = events.last() else {
        panic!("expected Done, got {:?}", events.last());
    };
    message.clone()
}

fn failed(events: &[E]) -> AssistantMessage {
    assert_eq!(events.iter().filter(|e| e.is_terminal()).count(), 1);
    let Some(E::Error { error, .. }) = events.last() else {
        panic!("expected Error, got {:?}", events.last());
    };
    assert_eq!(error.api, api::OPENAI_RESPONSES);
    assert!(error.responses_replay.is_none());
    assert!(
        !error
            .content
            .iter()
            .any(|c| matches!(c, AssistantContent::ToolCall(_))),
        "a failed response carries no tool call"
    );
    assert!(
        !events.iter().any(|e| matches!(e, E::ToolcallEnd { .. })),
        "a failed response ends no tool call"
    );
    error.clone()
}

async fn turn(provider: &OpenAiResponsesProvider, model: &Model, history: &[Message]) -> Message {
    Message::Assistant(done(
        &run(provider, model, context(history.to_vec()), options("s1")).await,
    ))
}

fn tool_items() -> Value {
    json!([
        {"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"Plan"}],"encrypted_content":"offline-ciphertext"},
        {"type":"message","id":"msg_1","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"Reading"}]},
        {"type":"function_call","id":"fc_1","call_id":"call_1","name":"bash","arguments":"{ \"cmd\": \"ls\" }","status":"completed"}
    ])
}

fn text_items(text: &str) -> Value {
    json!([{"type":"message","id":format!("msg_{text}"),"role":"assistant","content":[{"type":"output_text","text":text}]}])
}

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

/// A tool loop: the second and third requests send only the new items, and
/// the native items of each response stay exact.
#[tokio::test]
async fn a_tool_loop_continues_with_new_items_only() {
    let mut fake = Fake::start(
        true,
        vec![
            Reply::Complete(tool_items()),
            Reply::Complete(text_items("done")),
            Reply::Complete(text_items("again")),
        ],
    )
    .await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let mut history = vec![user("list the files")];

    let first = done(&run(&provider, &model, context(history.clone()), options("s1")).await);
    assert_eq!(first.stop_reason, StopReason::ToolUse);
    assert_eq!(first.response_id.as_deref(), Some("resp_1"));
    assert_eq!(
        first.responses_replay.as_ref().unwrap().items,
        tool_items().as_array().unwrap().clone(),
        "the native items are kept exactly, with the encrypted reasoning"
    );
    assert_eq!((first.usage.input, first.usage.cache_read), (10, 90));
    let (connection, headers) = fake.upgrade().await;
    assert_eq!(header(&headers, "x-lattis-responses-session"), Some("s1"));
    assert_eq!(header(&headers, "x-sawyer-session-id"), Some("s1"));
    assert!(header(&headers, "user-agent")
        .unwrap()
        .starts_with("sawyer/"));
    let (_, frame) = fake.frame().await;
    assert_eq!(frame["type"], "response.create");
    assert_eq!(frame["store"], false);
    assert_eq!(frame["stream"], true);
    assert_eq!(frame["prompt_cache_key"], "s1");
    assert_eq!(frame["include"], json!(["reasoning.encrypted_content"]));
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["input"].as_array().unwrap().len(), 2);

    // The saved session round trip does not change the replay.
    let stored = serde_json::to_vec(&Message::Assistant(first)).unwrap();
    history.push(serde_json::from_slice(&stored).unwrap());
    history.push(tool_result("call_1", "a.txt"));
    let second = done(&run(&provider, &model, context(history.clone()), options("s1")).await);
    let (same, frame) = fake.frame().await;
    assert_eq!(same, connection, "one connection per session");
    assert_eq!(frame["previous_response_id"], "resp_1");
    let input = frame["input"].as_array().unwrap();
    assert_eq!(input.len(), 1, "only the tool result is new: {input:?}");
    assert_eq!(input[0]["type"], "function_call_output");
    assert_eq!(input[0]["call_id"], "call_1");

    history.push(Message::Assistant(second));
    history.push(user("and again"));
    done(&run(&provider, &model, context(history), options("s1")).await);
    let (same, frame) = fake.frame().await;
    assert_eq!(same, connection);
    assert_eq!(frame["previous_response_id"], "resp_2");
    assert_eq!(frame["input"].as_array().unwrap().len(), 1);
    assert_eq!(frame["input"][0]["role"], "user");
    fake.quiet();
}

/// Compaction, an edit, a branch, and a model change send full context on
/// the same connection, with no signal from the agent layer.
#[tokio::test]
async fn a_changed_context_sends_full_context() {
    let mut fake = Fake::start(true, vec![]).await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model_a = model("gpt-test", true);
    let mut history = vec![user("one")];
    history.push(turn(&provider, &model_a, &history).await);
    let (connection, _) = fake.upgrade().await;
    fake.frame().await;

    // Compaction: a summary replaces the history.
    let compacted = vec![user("summary of the work"), user("two")];
    let reply = turn(&provider, &model_a, &compacted).await;
    let (same, frame) = fake.frame().await;
    assert_eq!(same, connection);
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["input"].as_array().unwrap().len(), 3);

    // The next turn continues the compacted context.
    let mut history = compacted;
    history.push(reply);
    history.push(user("three"));
    let reply = turn(&provider, &model_a, &history).await;
    let (_, frame) = fake.frame().await;
    assert_eq!(frame["previous_response_id"], "resp_2");
    assert_eq!(frame["input"].as_array().unwrap().len(), 1);

    // A branch: an earlier point of the history, with another message.
    let mut branch = history[..2].to_vec();
    branch.push(user("another way"));
    turn(&provider, &model_a, &branch).await;
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());

    // A model change after a turn that could continue.
    history.push(reply);
    history.push(user("four"));
    turn(&provider, &model_a, &history).await;
    fake.frame().await;
    let model_b = model("gpt-other", true);
    turn(&provider, &model_b, &history).await;
    let (same, frame) = fake.frame().await;
    assert_eq!(same, connection);
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["model"], "gpt-other");
    fake.quiet();
}

/// A connection the server closed while idle, and a response id the server
/// lost, both recover inside one request with full context.
#[tokio::test]
async fn a_lost_connection_or_response_recovers_with_full_context() {
    let mut fake = Fake::start(true, vec![Reply::Complete(text_items("a"))]).await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let mut history = vec![user("one")];
    history.push(Message::Assistant(done(
        &run(&provider, &model, context(history.clone()), options("s1")).await,
    )));
    fake.upgrade().await;
    fake.frame().await;

    // The server closes the idle socket.
    fake.close_idle_connection().await;
    history.push(user("two"));
    let reply = done(&run(&provider, &model, context(history.clone()), options("s1")).await);
    let mut next = fake.next().await;
    if let Seen::Frame(1, _) = next {
        // The frame reached the old socket before it closed.
        next = fake.next().await;
    }
    let Seen::Upgrade(2, headers) = next else {
        panic!("expected a new connection, got {next:?}");
    };
    assert_eq!(header(&headers, "x-lattis-responses-session"), Some("s1"));
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["input"].as_array().unwrap().len(), 4);

    // The server answers `previous_response_not_found`.
    history.push(Message::Assistant(reply));
    history.push(user("three"));
    fake.push(Reply::Error("previous_response_not_found"));
    let events = run(&provider, &model, context(history.clone()), options("s1")).await;
    done(&events);
    let (connection, frame) = fake.frame().await;
    assert_eq!(connection, 2);
    assert_eq!(frame["previous_response_id"], "resp_2");
    let (connection, _) = fake.upgrade().await;
    assert_eq!(
        connection, 3,
        "the refused request goes to a new connection"
    );
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["input"].as_array().unwrap().len(), 6);
    fake.quiet();
}

/// A response that ends before `response.completed` executes no tool and
/// counts no usage. The retry runs the request one time, with full context.
#[tokio::test]
async fn a_failed_attempt_runs_no_tool_and_counts_no_usage() {
    let mut fake = Fake::start(
        true,
        vec![Reply::CloseAfterToolCall, Reply::Complete(tool_items())],
    )
    .await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let history = vec![user("list the files")];

    let error = failed(&run(&provider, &model, context(history.clone()), options("s1")).await);
    assert_eq!(
        error.failure.as_ref().unwrap().class,
        FailureClass::Transport
    );
    assert_eq!(error.usage, Usage::default());
    fake.upgrade().await;
    fake.frame().await;

    // The agent loop sends the request again.
    let message = done(&run(&provider, &model, context(history), options("s1")).await);
    assert_eq!(message.stop_reason, StopReason::ToolUse);
    let calls = message
        .content
        .iter()
        .filter(|c| matches!(c, AssistantContent::ToolCall(_)))
        .count();
    assert_eq!(calls, 1);
    assert_eq!(message.usage.total_tokens, 105);
    let (connection, _) = fake.upgrade().await;
    assert_eq!(connection, 2);
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());
    fake.quiet();
}

/// A second `response.completed` for one response is not a second terminal
/// event, for this request or the next one.
#[tokio::test]
async fn a_repeated_terminal_event_is_accepted_one_time() {
    let mut fake = Fake::start(
        true,
        vec![
            Reply::CompleteTwice(text_items("a")),
            Reply::Complete(text_items("b")),
        ],
    )
    .await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let mut history = vec![user("one")];
    let first = done(&run(&provider, &model, context(history.clone()), options("s1")).await);
    assert_eq!(first.response_id.as_deref(), Some("resp_1"));
    history.push(Message::Assistant(first));
    history.push(user("two"));
    let second = done(&run(&provider, &model, context(history), options("s1")).await);
    assert_eq!(second.response_id.as_deref(), Some("resp_2"));
    let AssistantContent::Text(text) = &second.content[0] else {
        panic!("expected text");
    };
    assert_eq!(text.text, "b", "the stale completion of resp_1 is not read");
    fake.upgrade().await;
    fake.frame().await;
    let (_, frame) = fake.frame().await;
    assert_eq!(frame["previous_response_id"], "resp_1");
    fake.quiet();
}

/// A cancel drops the socket and the baseline. The next request opens a new
/// connection and sends full context.
#[tokio::test]
async fn a_cancel_closes_the_socket_and_drops_the_baseline() {
    let mut fake = Fake::start(true, vec![Reply::Complete(text_items("a")), Reply::Stall]).await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let mut history = vec![user("one")];
    history.push(Message::Assistant(done(
        &run(&provider, &model, context(history.clone()), options("s1")).await,
    )));
    fake.upgrade().await;
    fake.frame().await;

    history.push(user("two"));
    let signal = AbortSignal::new();
    let stream = provider.stream(
        &model,
        &context(history.clone()),
        StreamOptions {
            signal: Some(signal.clone()),
            ..options("s1")
        },
    );
    let collect = tokio::spawn(stream.collect::<Vec<E>>());
    let (_, frame) = fake.frame().await;
    assert_eq!(frame["previous_response_id"], "resp_1");
    signal.abort();
    let events = tokio::time::timeout(Duration::from_secs(5), collect)
        .await
        .unwrap()
        .unwrap();
    let Some(E::Error { reason, error }) = events.last() else {
        panic!("expected an aborted error");
    };
    assert_eq!(*reason, StopReason::Aborted);
    assert_eq!(error.api, api::OPENAI_RESPONSES);

    done(&run(&provider, &model, context(history), options("s1")).await);
    let (connection, _) = fake.upgrade().await;
    assert_eq!(connection, 2);
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["input"].as_array().unwrap().len(), 4);
    fake.quiet();
}

/// A quiet server ends the request with a timeout, and the socket goes.
#[tokio::test]
async fn an_idle_response_times_out_and_the_next_request_reconnects() {
    let mut fake = Fake::start(true, vec![Reply::Stall]).await;
    let provider = OpenAiResponsesProvider::with_limits(
        &fake.url,
        Limits {
            idle: Duration::from_millis(300),
            ..limits()
        },
    );
    let model = model("gpt-test", true);
    let history = vec![user("one")];
    let error = failed(&run(&provider, &model, context(history.clone()), options("s1")).await);
    assert_eq!(error.failure.as_ref().unwrap().class, FailureClass::Timeout);
    done(&run(&provider, &model, context(history), options("s1")).await);
    assert_eq!(fake.upgrade().await.0, 1);
    fake.frame().await;
    assert_eq!(fake.upgrade().await.0, 2);
    fake.frame().await;
}

/// A process resume has no connection and no baseline: the same session id
/// on a new provider sends full context.
#[tokio::test]
async fn a_process_resume_starts_with_full_context() {
    let mut fake = Fake::start(true, vec![]).await;
    let model = model("gpt-test", true);
    let mut history = vec![user("one")];
    {
        let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
        let reply = done(&run(&provider, &model, context(history.clone()), options("s1")).await);
        let stored = serde_json::to_vec(&Message::Assistant(reply)).unwrap();
        history.push(serde_json::from_slice(&stored).unwrap());
    }
    fake.upgrade().await;
    fake.frame().await;
    history.push(user("two"));
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    done(&run(&provider, &model, context(history), options("s1")).await);
    let (connection, headers) = fake.upgrade().await;
    assert_eq!(connection, 2);
    assert_eq!(
        header(&headers, "x-lattis-responses-session"),
        Some("s1"),
        "the resumed session keeps its identity"
    );
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["input"].as_array().unwrap().len(), 4);
    assert_eq!(frame["prompt_cache_key"], "s1");
}

/// A connection near the server's age limit is replaced before a request.
#[tokio::test]
async fn an_old_connection_is_replaced_before_the_limit() {
    let mut fake = Fake::start(true, vec![]).await;
    let provider = OpenAiResponsesProvider::with_limits(
        &fake.url,
        Limits {
            max_age: Duration::from_millis(50),
            ..limits()
        },
    );
    let model = model("gpt-test", true);
    let mut history = vec![user("one")];
    history.push(Message::Assistant(done(
        &run(&provider, &model, context(history.clone()), options("s1")).await,
    )));
    tokio::time::sleep(Duration::from_millis(80)).await;
    history.push(user("two"));
    done(&run(&provider, &model, context(history), options("s1")).await);
    assert_eq!(fake.upgrade().await.0, 1);
    fake.frame().await;
    assert_eq!(fake.upgrade().await.0, 2);
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());
}

/// A parent and a subagent have their own connections and baselines.
#[tokio::test]
async fn a_subagent_has_its_own_connection() {
    let mut fake = Fake::start(true, vec![]).await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let mut parent = vec![user("parent")];
    parent.push(Message::Assistant(done(
        &run(
            &provider,
            &model,
            context(parent.clone()),
            options("parent"),
        )
        .await,
    )));
    let (parent_connection, _) = fake.upgrade().await;
    fake.frame().await;

    let mut headers = std::collections::BTreeMap::new();
    headers.insert("x-lattis-subagent-id".to_string(), "sub-1".to_string());
    headers.insert("x-sawyer-parent-session-id".into(), "parent".into());
    let child_options = StreamOptions {
        parent_session_id: Some("parent".into()),
        headers: Some(headers),
        ..options("child")
    };
    done(
        &run(
            &provider,
            &model,
            context(vec![user("child")]),
            child_options,
        )
        .await,
    );
    let (child_connection, headers) = fake.upgrade().await;
    assert_ne!(child_connection, parent_connection);
    assert_eq!(
        header(&headers, "x-lattis-responses-session"),
        Some("child")
    );
    assert_eq!(header(&headers, "x-lattis-subagent-id"), Some("sub-1"));
    assert_eq!(
        header(&headers, "x-sawyer-parent-session-id"),
        Some("parent")
    );
    let (_, frame) = fake.frame().await;
    assert!(frame.get("previous_response_id").is_none());
    assert_eq!(frame["prompt_cache_key"], "child");

    // The parent still continues its own response.
    parent.push(user("more"));
    done(&run(&provider, &model, context(parent), options("parent")).await);
    let (connection, frame) = fake.frame().await;
    assert_eq!(connection, parent_connection);
    assert_eq!(frame["previous_response_id"], "resp_1");
    fake.quiet();
}

/// A refused upgrade sends the request over HTTP, and the session stays on
/// HTTP. No event is lost or doubled.
#[tokio::test]
async fn a_failed_upgrade_falls_back_to_http() {
    let mut fake = Fake::start(false, vec![]).await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let history = vec![user("one")];
    for round in 0..2 {
        let message = done(&run(&provider, &model, context(history.clone()), options("s1")).await);
        let AssistantContent::Text(text) = &message.content[0] else {
            panic!("expected text");
        };
        assert_eq!(text.text, "over http");
        assert_eq!(message.usage.total_tokens, 105);
        if round == 0 {
            fake.upgrade().await;
        }
        let Seen::Post(body) = fake.next().await else {
            panic!("expected an HTTP request");
        };
        assert!(body.get("type").is_none());
        assert!(body.get("previous_response_id").is_none());
        assert_eq!(body["input"].as_array().unwrap().len(), 2);
    }
    fake.quiet();
}

/// The daemon's refusal codes: one sends the request over HTTP, the other
/// opens a new connection.
#[tokio::test]
async fn the_daemon_refusal_codes_pick_http_or_a_new_connection() {
    let mut fake = Fake::start(
        true,
        vec![
            Reply::Error("lattis_websocket_reconnect"),
            Reply::Complete(text_items("a")),
            Reply::Error("lattis_websocket_unavailable"),
        ],
    )
    .await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let model = model("gpt-test", true);
    let history = vec![user("one")];
    done(&run(&provider, &model, context(history.clone()), options("s1")).await);
    assert_eq!(fake.upgrade().await.0, 1);
    fake.frame().await;
    assert_eq!(fake.upgrade().await.0, 2);
    fake.frame().await;

    let message = done(&run(&provider, &model, context(history.clone()), options("s2")).await);
    let AssistantContent::Text(text) = &message.content[0] else {
        panic!("expected text");
    };
    assert_eq!(text.text, "over http");
    fake.upgrade().await;
    fake.frame().await;
    assert!(matches!(fake.next().await, Seen::Post(_)));
    fake.quiet();
}

#[tokio::test]
async fn default_client_has_no_server_aliases_or_extra_session_header() {
    for code in ["lattis_websocket_reconnect", "lattis_websocket_unavailable"] {
        let mut fake = Fake::start(true, vec![Reply::Error(code)]).await;
        let provider = OpenAiResponsesProvider::new(
            &fake.url,
            reqwest::Client::new(),
            super::ResponsesOptions::default(),
        );
        let error = failed(
            &run(
                &provider,
                &model("gpt-test", true),
                context(vec![user("one")]),
                options("s1"),
            )
            .await,
        );
        assert_eq!(error.failure.unwrap().class, FailureClass::Permanent);
        let (_, headers) = fake.upgrade().await;
        assert_eq!(header(&headers, "x-lattis-responses-session"), None);
        fake.frame().await;
        fake.quiet();
    }
}

#[tokio::test]
async fn configured_aliases_cannot_retry_after_response_created() {
    for code in ["lattis_websocket_reconnect", "lattis_websocket_unavailable"] {
        let mut fake = Fake::start(true, vec![Reply::ErrorAfterCreated(code)]).await;
        let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
        let error = failed(
            &run(
                &provider,
                &model("gpt-test", true),
                context(vec![user("one")]),
                options("s1"),
            )
            .await,
        );
        assert_eq!(error.failure.unwrap().class, FailureClass::Permanent);
        fake.upgrade().await;
        fake.frame().await;
        fake.quiet();
    }
}

/// A model with no WebSocket capability, a request with no session id, and
/// a request that asks for SSE all use HTTP with no upgrade.
#[tokio::test]
async fn an_unsupported_route_never_tries_the_websocket() {
    let mut fake = Fake::start(true, vec![]).await;
    let provider = OpenAiResponsesProvider::with_limits(&fake.url, limits());
    let history = vec![user("one")];
    let cases = [
        (model("gpt-test", false), options("s1")),
        (model("gpt-test", true), StreamOptions::default()),
        (
            model("gpt-test", true),
            StreamOptions {
                transport: Some(Transport::Sse),
                ..options("s1")
            },
        ),
    ];
    for (model, options) in cases {
        done(&run(&provider, &model, context(history.clone()), options).await);
        assert!(matches!(fake.next().await, Seen::Post(_)));
    }
    fake.quiet();
}

/// Sessions that hold nothing leave the pool.
#[tokio::test]
async fn the_pool_forgets_idle_sessions() {
    let fake = Fake::start(true, vec![]).await;
    let provider = OpenAiResponsesProvider::with_limits(
        &fake.url,
        Limits {
            max_idle: Duration::from_millis(30),
            ..limits()
        },
    );
    let model = model("gpt-test", true);
    for session in ["a", "b", "c"] {
        done(
            &run(
                &provider,
                &model,
                context(vec![user("one")]),
                options(session),
            )
            .await,
        );
    }
    tokio::time::sleep(Duration::from_millis(60)).await;
    done(&run(&provider, &model, context(vec![user("one")]), options("d")).await);
    assert_eq!(provider.pool.len(), 1);
}
