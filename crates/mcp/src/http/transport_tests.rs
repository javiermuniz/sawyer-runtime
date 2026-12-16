use crate::http::{
    transport::{CallTimeouts, Endpoint, Failure, Session, Transport},
    wire::{DecodeKind, Envelope},
};
use futures::StreamExt;
use reqwest::{header, StatusCode};
use rmcp::model::CallToolResult;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
    sync::oneshot,
};

async fn server(response: String) -> (Endpoint, oneshot::Receiver<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}/mcp", listener.local_addr().expect("address"));
    let (sent, received) = oneshot::channel();
    tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut bytes = Vec::new();
        let end = loop {
            let mut byte = [0];
            socket.read_exact(&mut byte).await.expect("request header");
            bytes.push(byte[0]);
            if bytes.ends_with(b"\r\n\r\n") {
                break bytes.len();
            }
        };
        let header = String::from_utf8(bytes.clone()).expect("ASCII headers");
        let length = header
            .lines()
            .find_map(|line| {
                let (name, value) = line.split_once(':')?;
                name.eq_ignore_ascii_case("content-length")
                    .then(|| value.trim().parse::<usize>().expect("length"))
            })
            .unwrap_or(0);
        bytes.resize(end + length, 0);
        socket
            .read_exact(&mut bytes[end..])
            .await
            .expect("request body");
        sent.send(String::from_utf8(bytes).expect("fixture request"))
            .expect("receiver");
        socket
            .write_all(response.as_bytes())
            .await
            .expect("response");
    });
    (
        Endpoint::new(&url, header::HeaderMap::new()).expect("endpoint"),
        received,
    )
}

fn response(status: &str, media: &str, body: &str) -> String {
    format!("HTTP/1.1 {status}\r\nContent-Type: {media}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len())
}

#[test]
fn configuration_refuses_credentials_and_transport_header_conflicts_without_echoing_them() {
    for url in [
        "file:///tmp/mcp",
        "http://name:secret@localhost/mcp",
        "http://localhost/mcp#fragment",
    ] {
        assert!(matches!(
            Endpoint::new(url, header::HeaderMap::new()),
            Err(Failure::Configuration)
        ));
    }
    for name in [
        "mcp-session-id",
        "mcp-protocol-version",
        "content-type",
        "accept",
        "host",
        "content-length",
        "transfer-encoding",
        "connection",
        "last-event-id",
    ] {
        let mut headers = header::HeaderMap::new();
        headers.insert(
            header::HeaderName::from_bytes(name.as_bytes()).expect("name"),
            header::HeaderValue::from_static("secret"),
        );
        assert!(matches!(
            Endpoint::new("http://localhost", headers),
            Err(Failure::Configuration)
        ));
    }
    let mut headers = header::HeaderMap::new();
    headers.append(
        header::AUTHORIZATION,
        header::HeaderValue::from_static("secret"),
    );
    let endpoint = Endpoint::new("https://localhost/mcp?key=private", headers.clone())
        .expect("one credential");
    assert!(!format!("{endpoint:?}").contains("secret"));
    assert!(!format!("{endpoint:?}").contains("private"));
    headers.append(
        header::AUTHORIZATION,
        header::HeaderValue::from_static("second"),
    );
    assert!(matches!(
        Endpoint::new("http://localhost", headers),
        Err(Failure::Configuration)
    ));
    for version in ["2025-03-26", "2025-06-18", "2025-11-25"] {
        assert!(Session::new(version, None).is_ok());
    }
    assert!(Session::new("2024-11-05", None).is_err());
    assert!(Session::new("2026-07-28", None).is_err());
    assert!(Session::new(
        "2025-06-18",
        Some(header::HeaderValue::from_static("has space"))
    )
    .is_err());
}

#[tokio::test]
async fn error_status_keeps_typed_receipt_and_negotiated_headers() {
    let body = r#"{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"gone"}}"#;
    let (endpoint, request) = server(response(
        "404 Not Found",
        "application/json; charset=utf-8",
        body,
    ))
    .await;
    let transport = Transport::new().expect("client");
    let session = Session::new(
        "2025-06-18",
        Some(header::HeaderValue::from_static("session")),
    )
    .expect("session");
    let received = transport
        .post(&endpoint, Some(&session), b"{}".to_vec())
        .await
        .expect("headers");
    assert_eq!(received.status(), StatusCode::NOT_FOUND);
    let mut messages = received
        .messages::<CallToolResult>(DecodeKind::Ordinary)
        .expect("JSON");
    assert!(matches!(
        messages.next().await,
        Some(Ok(Envelope::Reply { result: Err(_), .. }))
    ));
    assert!(messages.next().await.is_none());
    let request = request.await.expect("request").to_ascii_lowercase();
    assert!(request.contains("mcp-protocol-version: 2025-06-18\r\n"));
    assert!(request.contains("mcp-session-id: session\r\n"));
    assert!(request.starts_with("post /mcp http/1.1\r\n"));
}

#[tokio::test]
async fn sse_skips_priming_and_comments_then_yields_requests_and_final_in_order() {
    let body = "id: 0\nretry: 3000\n\n: keep-alive\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":\"server\",\"method\":\"ping\"}\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[]}}\n\n";
    let (endpoint, request) = server(response("200 OK", "text/event-stream", body)).await;
    let transport = Transport::new().expect("client");
    let received = transport
        .post(&endpoint, None, b"{}".to_vec())
        .await
        .expect("headers");
    assert!(received.session_id().expect("session header").is_none());
    let mut messages = received
        .messages::<CallToolResult>(DecodeKind::Ordinary)
        .expect("SSE");
    assert!(matches!(
        messages.next().await,
        Some(Ok(Envelope::Request { .. }))
    ));
    assert!(matches!(
        messages.next().await,
        Some(Ok(Envelope::Reply { result: Ok(_), .. }))
    ));
    assert!(messages.next().await.is_none());
    assert!(!request
        .await
        .expect("request")
        .to_ascii_lowercase()
        .contains("mcp-protocol-version:"));
}

#[tokio::test]
async fn redirect_is_not_followed_and_accepted_request_is_not_a_receipt() {
    let (endpoint, request) = server("HTTP/1.1 307 Temporary Redirect\r\nLocation: http://127.0.0.1:1/secret\r\nContent-Length: 0\r\n\r\n".into()).await;
    let transport = Transport::new().expect("client");
    let received = transport
        .post(&endpoint, None, b"{}".to_vec())
        .await
        .expect("redirect returned");
    assert_eq!(received.status(), StatusCode::TEMPORARY_REDIRECT);
    assert!(matches!(
        received.messages::<CallToolResult>(DecodeKind::Ordinary),
        Err(Failure::UnsupportedResponse)
    ));
    request.await.expect("one request");
    let (endpoint, request) = server(response("202 Accepted", "application/json", "")).await;
    let received = transport
        .post(&endpoint, None, b"{}".to_vec())
        .await
        .expect("202");
    assert!(matches!(
        received.messages::<CallToolResult>(DecodeKind::Ordinary),
        Err(Failure::UnsupportedResponse)
    ));
    request.await.expect("request");
}

#[tokio::test]
async fn incomplete_sse_final_is_not_dispatched_and_malformed_event_ends_stream() {
    for (body, malformed) in [
        ("data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[]}}", false),
        ("data: not json\n\ndata: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"content\":[]}}\n\n", true),
    ] {
        let (endpoint, request) = server(response("200 OK", "text/event-stream", body)).await;
        let received = Transport::new().expect("client").post(&endpoint, None, b"{}".to_vec()).await.expect("response");
        let mut messages = received.messages::<CallToolResult>(DecodeKind::Ordinary).expect("SSE");
        if malformed {
            assert!(matches!(messages.next().await, Some(Err(Failure::Malformed))));
        }
        assert!(messages.next().await.is_none());
        request.await.expect("request");
    }
}

#[tokio::test]
async fn delete_carries_session_and_does_not_wait_for_body() {
    let (endpoint, request) =
        server("HTTP/1.1 405 Method Not Allowed\r\nContent-Length: 999999\r\n\r\n".into()).await;
    let session =
        Session::new("2025-11-25", Some(header::HeaderValue::from_static("id"))).expect("session");
    let status = Transport::new()
        .expect("client")
        .delete(&endpoint, &session)
        .await
        .expect("headers only");
    assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    let request = request.await.expect("request").to_ascii_lowercase();
    assert!(request.starts_with("delete /mcp http/1.1\r\n"));
    assert!(request.contains("mcp-protocol-version: 2025-11-25\r\n"));
    assert!(request.contains("mcp-session-id: id\r\n"));
}

#[tokio::test]
async fn call_connect_timeout_expires_during_tls_handshake_before_the_total_deadline() {
    use std::time::Duration;

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback");
    let endpoint = Endpoint::new(
        &format!("https://{}/mcp", listener.local_addr().expect("addr")),
        header::HeaderMap::new(),
    )
    .expect("endpoint");
    let limits = CallTimeouts::new(Duration::from_secs(5), Duration::from_secs(300));
    let transport = limits.transport().expect("client");
    let send = tokio::spawn(async move { transport.post(&endpoint, None, b"{}".to_vec()).await });
    let (mut socket, _) = listener.accept().await.expect("TCP accepted");
    let mut first = [0];
    tokio::io::AsyncReadExt::read_exact(&mut socket, &mut first)
        .await
        .expect("TLS handshake started");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(6)).await;
    let result = tokio::time::timeout(Duration::from_secs(1), send)
        .await
        .expect("connect deadline")
        .expect("task");
    assert!(matches!(result, Err(Failure::Transport)));
}
