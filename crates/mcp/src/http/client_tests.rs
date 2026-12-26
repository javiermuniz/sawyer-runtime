use crate::http::client::{Client, Config, Error};
use reqwest::header::HeaderMap;
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
};

pub(crate) async fn read(socket: &mut TcpStream) -> (String, Value) {
    let mut header = Vec::new();
    loop {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.expect("header");
        header.push(byte[0]);
        if header.ends_with(b"\r\n\r\n") {
            break;
        }
    }
    let header = String::from_utf8(header).expect("ASCII");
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
    let value = if body.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&body).expect("JSON")
    };
    (header, value)
}
struct Server {
    url: String,
    initialized: oneshot::Receiver<()>,
    deletes: watch::Receiver<usize>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}
async fn server(version: &str) -> Server {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}/mcp", listener.local_addr().expect("address"));
    let version = version.to_owned();
    let (done, initialized) = oneshot::channel();
    let (delete_count, deletes) = watch::channel(0);
    let task = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("initialize");
        let (headers, request) = read(&mut socket).await;
        assert!(!headers
            .to_ascii_lowercase()
            .contains("mcp-protocol-version:"));
        assert_eq!(request["method"], "initialize");
        assert_eq!(request["params"]["protocolVersion"], "2025-06-18");
        assert_eq!(request["params"]["capabilities"], json!({}));
        let body = json!({"jsonrpc":"2.0","id":request["id"],"result":{"protocolVersion":version,"capabilities":{"tools":{}},"serverInfo":{"name":"fixture","version":"1"}}}).to_string();
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nMcp-Session-Id: fixture\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.expect("initialize response");
        drop(socket);
        let (mut socket, _) = listener.accept().await.expect("initialized");
        let (headers, notification) = read(&mut socket).await;
        let headers = headers.to_ascii_lowercase();
        assert!(headers.contains("mcp-session-id: fixture\r\n"));
        assert!(headers.contains(&format!("mcp-protocol-version: {version}\r\n")));
        assert_eq!(
            notification,
            json!({"jsonrpc":"2.0","method":"notifications/initialized"})
        );
        socket
            .write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .expect("initialized response");
        drop(socket);
        let _ = done.send(());
        // Accept and count DELETE, but never send its response headers.
        let mut pending = Vec::new();
        loop {
            let (mut socket, _) = listener.accept().await.expect("DELETE");
            let (header, body) = read(&mut socket).await;
            assert!(header.starts_with("DELETE /mcp HTTP/1.1\r\n"));
            assert!(body.is_null());
            pending.push(socket);
            delete_count.send_replace(pending.len());
        }
    });
    Server {
        url,
        initialized,
        deletes,
        task,
    }
}

#[tokio::test]
async fn connect_is_lazy_and_refuses_after_shutdown_before_any_http_or_pool_build() {
    let client = Client::new(Config::default());
    assert!(client.transport.get().is_none());
    client.close().await;
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}/mcp", listener.local_addr().expect("address"));
    assert!(matches!(
        client.connect(&url, HeaderMap::new(), "test", "1").await,
        Err(Error::Closed)
    ));
    assert!(client.transport.get().is_none());
    let accept = listener.accept();
    tokio::pin!(accept);
    assert!(futures::poll!(accept).is_pending());
}

#[tokio::test]
async fn explicit_versions_publish_only_after_initialized_and_unknown_version_refuses() {
    for version in ["2025-03-26", "2025-06-18", "2025-11-25", "2026-07-28"] {
        let mut server = server(version).await;
        let client = Client::new(Config::default());
        let result = client
            .connect(&server.url, HeaderMap::new(), "test", "1")
            .await;
        if version == "2026-07-28" {
            assert!(matches!(result, Err(Error::Protocol)));
            assert!(server.initialized.try_recv().is_err());
        } else {
            let _connection = result.expect("supported version");
            (&mut server.initialized)
                .await
                .expect("initialized observed");
        }
    }
}

#[tokio::test]
async fn repeated_group_close_waits_for_the_original_cleanup_instead_of_expiring_it_early() {
    let mut server = server("2025-06-18").await;
    let client = Client::new(Config::default());
    let _connection = client
        .connect(&server.url, HeaderMap::new(), "test", "1")
        .await
        .expect("connect");
    (&mut server.initialized).await.expect("initialized");
    tokio::time::pause();
    let mut first = Box::pin(client.close());
    assert!(futures::poll!(&mut first).is_pending());
    let mut second = Box::pin(client.close());
    assert!(
        futures::poll!(&mut second).is_pending(),
        "repeated Close must preserve pending cleanup"
    );
    tokio::time::advance(std::time::Duration::from_secs(1)).await;
    first.await;
    second.await;
    assert!(matches!(
        client
            .connect(&server.url, HeaderMap::new(), "test", "1")
            .await,
        Err(Error::Closed)
    ));
}

#[tokio::test]
async fn group_close_of_three_connections_uses_one_deadline_and_one_delete_per_owner() {
    let client = Client::new(Config::default());
    let mut servers = Vec::new();
    let mut connections = Vec::new();
    for _ in 0..3 {
        let mut server = server("2025-06-18").await;
        connections.push(
            client
                .connect(&server.url, HeaderMap::new(), "test", "1")
                .await
                .expect("connect"),
        );
        (&mut server.initialized).await.expect("initialized");
        servers.push(server);
    }
    let mut close = Box::pin(client.close());
    assert!(futures::poll!(&mut close).is_pending());
    for server in &mut servers {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            server.deletes.wait_for(|count| *count == 1),
        )
        .await
        .expect("DELETE accepted")
        .expect("count");
    }
    let deadline = client.group.close_deadline().expect("group deadline");
    for connection in &connections {
        assert_eq!(
            connection
                .owner
                .with_connection(|owner| owner.delete().deadline())
                .expect("owner lock"),
            Some(deadline)
        );
    }
    tokio::time::pause();
    let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
    assert!(!remaining.is_zero());
    tokio::time::advance(remaining).await;
    close.await;
    for connection in &connections {
        assert_eq!(
            connection
                .owner
                .with_connection(|owner| owner.phase())
                .expect("owner lock"),
            crate::http::state::Phase::Closed
        );
    }
    for server in &servers {
        assert_eq!(*server.deletes.borrow(), 1);
    }
}

#[tokio::test]
async fn individual_close_then_group_close_keeps_the_first_delete_and_earlier_deadline() {
    let mut server = server("2025-06-18").await;
    let client = Client::new(Config::default());
    let connection = client
        .connect(&server.url, HeaderMap::new(), "test", "1")
        .await
        .expect("connect");
    (&mut server.initialized).await.expect("initialized");
    let mut individual = Box::pin(connection.close());
    assert!(futures::poll!(&mut individual).is_pending());
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        server.deletes.wait_for(|count| *count == 1),
    )
    .await
    .expect("DELETE accepted")
    .expect("count");
    let earlier = connection
        .owner
        .with_connection(|owner| owner.delete().deadline())
        .expect("owner lock")
        .expect("owner deadline");
    tokio::time::pause();
    tokio::time::advance(std::time::Duration::from_millis(100)).await;
    let mut group = Box::pin(client.close());
    assert!(futures::poll!(&mut group).is_pending());
    assert_eq!(
        connection
            .owner
            .with_connection(|owner| owner.delete().deadline())
            .expect("owner lock"),
        Some(earlier)
    );
    tokio::time::advance(earlier.saturating_duration_since(tokio::time::Instant::now())).await;
    individual.await;
    group.await;
    assert_eq!(*server.deletes.borrow(), 1);
}

#[tokio::test]
async fn authentication_status_is_typed_at_connect_and_catalog_without_body_text() {
    use crate::http::{client::Connection, operation::platform_tests::fixture, owners::Group};
    use std::sync::Arc;
    for (status, expected) in [
        ("401 Unauthorized", "Unauthorized"),
        ("403 Forbidden", "Forbidden"),
    ] {
        for catalog in [false, true] {
            let (listener, context) = fixture(false).await;
            let url = format!("http://{}/mcp", listener.local_addr().expect("addr"));
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.expect("request");
                let _ = read(&mut socket).await;
                let body = "credential-detail-must-not-escape";
                socket.write_all(format!("HTTP/1.1 {status}\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len()).as_bytes()).await.expect("status");
            });
            let error = if catalog {
                let group = Arc::new(Group::default());
                let connection = Connection {
                    owner: group.connect().expect("owner"),
                    context,
                };
                connection.catalog().await.expect_err("denied")
            } else {
                let client = Client::new(Config::default());
                match client.connect(&url, HeaderMap::new(), "test", "1").await {
                    Ok(_) => panic!("unauthorized connection"),
                    Err(error) => error,
                }
            };
            assert_eq!(format!("{error:?}"), expected);
            assert!(!error.to_string().contains("credential-detail"));
            server.await.expect("server");
        }
    }
}

#[tokio::test]
async fn group_close_during_initialize_does_not_send_cancel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}/mcp", listener.local_addr().expect("address"));
    let (seen, request_seen) = oneshot::channel();
    let (closed, request_closed) = oneshot::channel();
    let (unexpected, unexpected_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("initialize");
        let (_, request) = read(&mut socket).await;
        assert_eq!(request["method"], "initialize");
        seen.send(()).expect("seen");
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.expect("EOF"), 0);
        closed.send(()).expect("closed");
        if let Ok(Ok((mut follow_up, _))) =
            tokio::time::timeout(std::time::Duration::from_millis(100), listener.accept()).await
        {
            let (_, body) = read(&mut follow_up).await;
            let _ = follow_up
                .write_all(
                    b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            let _ = unexpected.send(body);
        }
    });

    let client = Client::new(Config::default());
    let mut connect = Box::pin(client.connect(&url, HeaderMap::new(), "test", "1"));
    tokio::select! {
        result = &mut connect => panic!("unexpected connect result: {}", result.is_ok()),
        seen = request_seen => seen.expect("initialize on wire"),
    }
    client.close().await;
    assert!(matches!(
        connect.await,
        Err(Error::Protocol | Error::Closed)
    ));
    tokio::time::timeout(std::time::Duration::from_secs(5), request_closed)
        .await
        .expect("primary socket drop")
        .expect("closed");
    assert!(
        unexpected_rx.await.is_err(),
        "group close during initialize must not send notifications/cancelled"
    );
    server.await.expect("server");
}
