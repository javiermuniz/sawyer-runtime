//! Offline checks of the native provider through its HTTP transport.

use super::OpenAiResponsesProvider;
use crate::event::AssistantMessageEvent as E;
use crate::options::{AbortSignal, StreamOptions};
use crate::types::*;
use futures::StreamExt;
use sawyer_runtime_interfaces::ApiProvider;
use serde_json::{json, Value};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;

fn model() -> Model {
    serde_json::from_value(json!({
        "id":"gpt-test", "name":"test", "api":"openai-responses", "provider":"test",
        "baseUrl":"http://localhost", "reasoning":true, "input":["text"],
        "cost":{"input":0,"output":0,"cacheRead":0,"cacheWrite":0},
        "contextWindow":10000, "maxTokens":1000
    }))
    .unwrap()
}

async fn read_request(socket: &mut TcpStream) -> Value {
    let mut bytes = Vec::new();
    let mut chunk = [0; 4096];
    let header_end = loop {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "request ended before headers");
        bytes.extend_from_slice(&chunk[..n]);
        if let Some(end) = bytes.windows(4).position(|w| w == b"\r\n\r\n") {
            break end + 4;
        }
    };
    let headers = std::str::from_utf8(&bytes[..header_end]).unwrap();
    assert_eq!(headers.lines().next(), Some("POST /v1/responses HTTP/1.1"));
    let length: usize = headers
        .lines()
        .filter_map(|line| line.split_once(':'))
        .find(|(name, _)| name.eq_ignore_ascii_case("content-length"))
        .unwrap()
        .1
        .trim()
        .parse()
        .unwrap();
    while bytes.len() < header_end + length {
        let n = socket.read(&mut chunk).await.unwrap();
        assert_ne!(n, 0, "request ended before body");
        bytes.extend_from_slice(&chunk[..n]);
    }
    serde_json::from_slice(&bytes[header_end..header_end + length]).unwrap()
}

// A stalled reply keeps the socket open until the provider cancels it.
async fn server(
    replies: Vec<(String, bool)>,
) -> (
    String,
    mpsc::UnboundedReceiver<Value>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    let (sent, received) = mpsc::unbounded_channel();
    let task = tokio::spawn(async move {
        for (reply, stall) in replies {
            let (mut socket, _) = listener.accept().await.unwrap();
            let request = read_request(&mut socket).await;
            socket.write_all(reply.as_bytes()).await.unwrap();
            sent.send(request).unwrap();
            if stall {
                let mut buf = [0; 4096];
                while matches!(socket.read(&mut buf).await, Ok(n) if n > 0) {}
            }
        }
    });
    (url, received, task)
}

fn completed(output: Value) -> String {
    let event = json!({"type":"response.completed","response":{
        "id":"resp_test", "model":"gpt-test", "status":"completed", "output":output
    }});
    let body = format!("data: {event}\n\n");
    format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )
}

async fn collect(
    provider: &OpenAiResponsesProvider,
    context: Context,
    options: StreamOptions,
) -> Vec<E> {
    tokio::time::timeout(
        Duration::from_secs(5),
        provider.stream(&model(), &context, options).collect(),
    )
    .await
    .expect("provider must finish within the test deadline")
}

async fn joined(task: tokio::task::JoinHandle<()>) {
    tokio::time::timeout(Duration::from_secs(5), task)
        .await
        .expect("server must finish after the request")
        .unwrap();
}

fn failure(events: &[E], reason: StopReason) -> &AssistantMessage {
    let E::Error {
        reason: actual,
        error,
    } = events.last().expect("terminal event")
    else {
        panic!("expected an error event");
    };
    assert_eq!(*actual, reason);
    assert_eq!(error.stop_reason, reason);
    assert_eq!(error.api, api::OPENAI_RESPONSES);
    assert_eq!(error.provider, "test");
    assert_eq!(error.model, "gpt-test");
    assert!(error.responses_replay.is_none());
    error
}

#[tokio::test]
async fn post_replays_native_items_after_serialization() {
    let items = json!([
        {"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"Plan"}],"encrypted_content":"offline-ciphertext"},
        {"type":"message","id":"msg_1","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"Hello"}]},
        {"type":"function_call","id":"fc_1","call_id":"call_1","name":"read","arguments":"{ \"path\": \"a\" }","status":"completed"}
    ]);
    let (url, mut requests, task) = server(vec![
        (completed(items.clone()), false),
        (completed(json!([])), false),
    ])
    .await;
    let provider = OpenAiResponsesProvider::new(
        url,
        reqwest::Client::new(),
        super::ResponsesOptions::default(),
    );
    let options = StreamOptions {
        session_id: Some("offline-session".into()),
        ..Default::default()
    };
    let events = collect(&provider, Context::default(), options.clone()).await;
    let message = events.last().unwrap().final_message().unwrap();
    assert_eq!(message.stop_reason, StopReason::ToolUse);
    assert_eq!(
        message.responses_replay.as_ref().unwrap().items,
        items.as_array().unwrap().clone()
    );
    let stored = serde_json::to_vec(&Message::Assistant(message.clone())).unwrap();
    let restored: Message = serde_json::from_slice(&stored).unwrap();
    let context = Context {
        messages: vec![
            restored,
            Message::ToolResult(ToolResultMessage {
                tool_call_id: "call_1".into(),
                tool_name: "read".into(),
                content: vec![InputContent::Text(TextContent {
                    text: "file contents".into(),
                    ..Default::default()
                })],
                details: None,
                is_error: false,
                timestamp: 0,
            }),
        ],
        ..Default::default()
    };
    let next = collect(&provider, context, options).await;
    assert!(matches!(next.last(), Some(E::Done { .. })));
    for index in 0..2 {
        let body = requests.recv().await.unwrap();
        assert_eq!(body["store"], false);
        assert_eq!(body["stream"], true);
        assert_eq!(body["prompt_cache_key"], "offline-session");
        assert_eq!(body["include"], json!(["reasoning.encrypted_content"]));
        assert!(body.get("previous_response_id").is_none());
        if index == 1 {
            let input = body["input"].as_array().unwrap();
            assert_eq!(&input[..3], items.as_array().unwrap());
            assert_eq!(input.len(), 4);
            assert_eq!(input[3]["type"], "function_call_output");
            assert_eq!(input[3]["call_id"], "call_1");
            assert_eq!(input[3]["output"][0]["text"], "file contents");
        }
    }
    joined(task).await;
}

#[tokio::test]
async fn shared_timeout_keeps_native_api_and_no_replay() {
    for prefix in [
        "",
        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nTransfer-Encoding: chunked\r\n\r\n",
    ] {
        let (url, _requests, task) = server(vec![(prefix.into(), true)]).await;
        let events = collect(
            &OpenAiResponsesProvider::new(
                url,
                reqwest::Client::new(),
                super::ResponsesOptions::default(),
            ),
            Context::default(),
            StreamOptions {
                timeout_ms: Some(100),
                ..Default::default()
            },
        )
        .await;
        assert_eq!(
            failure(&events, StopReason::Error)
                .failure
                .as_ref()
                .unwrap()
                .class,
            FailureClass::Timeout
        );
        joined(task).await;
    }
}

#[tokio::test]
async fn shared_abort_interrupts_headers_success_and_error_bodies() {
    for prefix in [
        "",
        "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n",
        "HTTP/1.1 429 Too Many Requests\r\nTransfer-Encoding: chunked\r\n\r\n",
    ] {
        let (url, mut requests, task) = server(vec![(prefix.into(), true)]).await;
        let signal = AbortSignal::new();
        let abort = signal.clone();
        let trigger = tokio::spawn(async move {
            requests.recv().await.unwrap();
            abort.abort();
        });
        let events = collect(
            &OpenAiResponsesProvider::new(
                url,
                reqwest::Client::new(),
                super::ResponsesOptions::default(),
            ),
            Context::default(),
            StreamOptions {
                signal: Some(signal),
                ..Default::default()
            },
        )
        .await;
        failure(&events, StopReason::Aborted);
        joined(trigger).await;
        joined(task).await;
    }
}

#[tokio::test]
async fn shared_http_errors_keep_status_and_retry_class() {
    for (status, class) in [
        (401, FailureClass::Permanent),
        (429, FailureClass::RateLimit),
        (503, FailureClass::Service),
    ] {
        let body = r#"{"error":{"message":"offline failure"}}"#;
        let reply = format!("HTTP/1.1 {status} Test\r\nRetry-After: 3\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
        let (url, _requests, task) = server(vec![(reply, false)]).await;
        let events = collect(
            &OpenAiResponsesProvider::new(
                url,
                reqwest::Client::new(),
                super::ResponsesOptions::default(),
            ),
            Context::default(),
            StreamOptions::default(),
        )
        .await;
        let error = failure(&events, StopReason::Error);
        let failure = error.failure.as_ref().unwrap();
        assert_eq!(failure.class, class);
        assert_eq!(failure.status, Some(status));
        assert_eq!(failure.retry_after_ms, Some(3000));
        assert!(error
            .error_message
            .as_ref()
            .unwrap()
            .contains("offline failure"));
        joined(task).await;
    }
}
