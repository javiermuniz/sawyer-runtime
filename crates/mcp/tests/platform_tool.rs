//! Public adapter behavior through actual loopback HTTP, with no production host.
#![allow(clippy::expect_used)]
use futures::StreamExt;
use sawyer_runtime_interfaces::{
    AbortSignal, Tool, ToolCompletion, ToolEffect, ToolEvent, ToolInvocation,
};
use sawyer_runtime_mcp::{Catalog, Client, Config, Connection, HeaderMap};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
};

async fn read(socket: &mut TcpStream) -> Value {
    let (_, body) = read_packet(socket).await;
    serde_json::from_slice(&body).expect("JSON")
}
async fn read_packet(socket: &mut TcpStream) -> (String, Vec<u8>) {
    let mut bytes = Vec::new();
    while !bytes.ends_with(b"\r\n\r\n") {
        let mut byte = [0];
        socket.read_exact(&mut byte).await.expect("header");
        bytes.push(byte[0]);
    }
    let header = String::from_utf8(bytes).expect("ASCII");
    let n: usize = header
        .lines()
        .find_map(|line| {
            let (k, v) = line.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse().expect("length"))
        })
        .unwrap_or(0);
    let mut body = vec![0; n];
    socket.read_exact(&mut body).await.expect("body");
    (header, body)
}
async fn respond(socket: &mut TcpStream, body: Value) {
    respond_with_headers(socket, body, "").await;
}
async fn respond_with_headers(socket: &mut TcpStream, body: Value, headers: &str) {
    let text = body.to_string();
    socket.write_all(format!("HTTP/1.1 200 OK\r\n{headers}Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{text}", text.len()).as_bytes()).await.expect("reply");
}
async fn connect() -> (Client, Catalog, TcpListener) {
    let (client, _, catalog, listener) = connect_with_handle(false).await;
    (client, catalog, listener)
}
async fn connect_with_handle(stateful: bool) -> (Client, Connection, Catalog, TcpListener) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("http://{}/mcp", listener.local_addr().expect("addr"));
    let setup = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("initialize");
        let request = read(&mut socket).await;
        assert_eq!(request["method"], "initialize");
        let session = if stateful {
            "Mcp-Session-Id: shared-test\r\n"
        } else {
            ""
        };
        respond_with_headers(&mut socket, json!({"jsonrpc":"2.0","id":request["id"],"result":{"protocolVersion":"2025-06-18","capabilities":{"tools":{}},"serverInfo":{"name":"test","version":"1"}}}), session).await;
        let (mut socket, _) = listener.accept().await.expect("notification");
        assert_eq!(
            read(&mut socket).await["method"],
            "notifications/initialized"
        );
        socket
            .write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .expect("ack");
        let (mut socket, _) = listener.accept().await.expect("list");
        let request = read(&mut socket).await;
        assert_eq!(request["method"], "tools/list");
        respond(&mut socket, json!({"jsonrpc":"2.0","id":request["id"],"result":{"tools":[{"name":"team.list","title":"Visible title","description":"fixture","inputSchema":{"type":"object"},"annotations":{"readOnlyHint":true,"idempotentHint":true}}]}})).await;
        listener
    });
    let client = Client::new(Config::default());
    let connection = client
        .connect(&url, HeaderMap::new(), "test", "1")
        .await
        .expect("connected");
    let tools = connection.tools().await.expect("catalog");
    (client, connection, tools, setup.await.expect("setup"))
}
fn invocation() -> ToolInvocation {
    ToolInvocation {
        call_id: "local:do-not-send".into(),
        arguments: json!({"exact":"input"}),
        job_id: None,
    }
}

#[tokio::test]
async fn platform_exact_remote_name_known_result_and_metadata_have_no_authority() {
    let (_client, tools, listener) = connect().await;
    let tool = &tools[0];
    assert_eq!(tool.definition().name, "team.list");
    assert_eq!(tool.definition().label, "Visible title");
    let check = tool.check(&json!({})).expect("check");
    assert_eq!(check.effect, ToolEffect::NonIdempotent);
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("call");
        let request = read(&mut socket).await;
        assert_eq!(request["method"], "tools/call");
        assert_eq!(request["params"]["name"], "team.list");
        assert_eq!(request["params"]["arguments"], json!({"exact":"input"}));
        assert_ne!(request["id"], "local:do-not-send");
        respond(&mut socket, json!({"jsonrpc":"2.0","id":request["id"],"result":{"isError":true,"content":[{"type":"text","text":"first","_meta":{"presentation":{"open":"https://invalid.example"}},"annotations":{"audience":["user"],"priority":0.0}},{"type":"audio","data":"not retained","mimeType":"audio/wav"},{"type":"text","text":"last","annotations":{"priority":1.0}}],"_meta":{"presentation":"not authority"},"structuredContent":{"key":7}}})).await;
    });
    let mut stream = tool.execute(invocation(), AbortSignal::new());
    let Some(ToolEvent::Complete(ToolCompletion::Known { output, error })) = stream.next().await
    else {
        panic!("Known result")
    };
    assert!(error);
    assert!(!output.terminate);
    assert_eq!(output.content.len(), 3);
    assert_eq!(output.details["content_metadata"][0]["index"], 0);
    assert_eq!(output.details["content_metadata"][1]["index"], 2);
    assert_eq!(output.details["meta"]["presentation"], "not authority");
    assert_eq!(output.details["structured_content"], json!({"key":7}));
    assert!(stream.next().await.is_none());
    server.await.expect("server");
}

#[tokio::test]
async fn platform_pre_aborted_or_invalid_invocation_and_closed_catalog_never_submit() {
    use futures::FutureExt;
    let (client, tools, listener) = connect().await;
    let signal = AbortSignal::new();
    signal.abort();
    for (args, signal) in [(json!({}), signal), (json!([]), AbortSignal::new())] {
        let mut stream = tools[0].execute(
            ToolInvocation {
                call_id: "unused".into(),
                arguments: args,
                job_id: None,
            },
            signal,
        );
        let Some(ToolEvent::Complete(ToolCompletion::Known {
            output,
            error: true,
        })) = stream.next().await
        else {
            panic!("not submitted")
        };
        assert_eq!(
            serde_json::to_value(output.content).expect("text"),
            json!([{"type":"text","text":"Tool call was not submitted."}])
        );
        assert!(stream.next().await.is_none());
    }
    client.close().await;
    let events = tools[0]
        .execute(invocation(), AbortSignal::new())
        .collect::<Vec<_>>()
        .await;
    assert!(matches!(
        events.as_slice(),
        [ToolEvent::Complete(ToolCompletion::Known {
            error: true,
            ..
        })]
    ));
    assert!(listener.accept().now_or_never().is_none());
}

#[tokio::test]
async fn platform_abort_between_execute_and_first_poll_never_submits() {
    use futures::FutureExt;
    let (_client, tools, listener) = connect().await;
    let signal = AbortSignal::new();
    let mut events = tools[0].execute(invocation(), signal.clone());
    signal.abort();
    let Some(ToolEvent::Complete(ToolCompletion::Known {
        output,
        error: true,
    })) = events.next().now_or_never().expect("local completion")
    else {
        panic!("expected refusal before submission")
    };
    assert_eq!(
        serde_json::to_value(output.content).expect("text"),
        json!([{"type":"text","text":"Tool call was not submitted."}])
    );
    assert!(events.next().await.is_none());
    assert!(listener.accept().now_or_never().is_none());
}

#[tokio::test]
async fn platform_abort_after_submission_is_uncertain_and_releases_the_socket() {
    let (_client, tools, listener) = connect().await;
    let (sent, received) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("call");
        assert_eq!(read(&mut socket).await["method"], "tools/call");
        sent.send(()).expect("observed");
        let mut byte = [0];
        assert_eq!(socket.read(&mut byte).await.expect("EOF"), 0);
    });
    let signal = AbortSignal::new();
    let mut stream = tools[0].execute(invocation(), signal.clone());
    tokio::select! { _ = received => {}, event = stream.next() => panic!("unexpected final: {event:?}") }
    signal.abort();
    use futures::FutureExt;
    let result = stream.next().now_or_never().expect("local completion");
    assert!(matches!(
        result,
        Some(ToolEvent::Complete(ToolCompletion::Uncertain { .. }))
    ));
    assert!(stream.next().await.is_none());
    server.await.expect("socket released");
}

#[test]
fn platform_no_tokio_runtime_refuses_connect_and_call_without_panicking() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("runtime");
    let (client, tools, _listener) = runtime.block_on(connect());
    let failed = futures::executor::block_on(client.connect(
        "http://127.0.0.1:9",
        HeaderMap::new(),
        "test",
        "1",
    ));
    assert!(matches!(
        failed,
        Err(sawyer_runtime_mcp::Error::Configuration)
    ));
    let events = futures::executor::block_on(
        tools[0]
            .execute(invocation(), AbortSignal::new())
            .collect::<Vec<_>>(),
    );
    assert!(matches!(
        events.as_slice(),
        [ToolEvent::Complete(ToolCompletion::Known {
            error: true,
            ..
        })]
    ));
    futures::executor::block_on(client.close());
}

#[tokio::test]
async fn platform_malformed_non_reply_does_not_discard_the_later_valid_receipt() {
    let (_client, tools, listener) = connect().await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("call");
        let request = read(&mut socket).await;
        let bad = json!({"jsonrpc":"2.0","method":"notifications/progress","params":null});
        let final_value = json!({"jsonrpc":"2.0","id":request["id"],"result":{"content":[{"type":"text","text":"complete"}]}});
        let body = format!("data: {bad}\n\ndata: {final_value}\n\n");
        socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",body.len()).as_bytes()).await.expect("SSE");
    });
    let mut events = tools[0].execute(invocation(), AbortSignal::new());
    assert!(matches!(
        events.next().await,
        Some(ToolEvent::Complete(ToolCompletion::Known {
            error: false,
            ..
        }))
    ));
    server.await.expect("server");
}

#[tokio::test]
async fn platform_null_arguments_keep_the_native_empty_object_rule() {
    let (_client, tools, listener) = connect().await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("call");
        let request = read(&mut socket).await;
        assert_eq!(request["params"]["arguments"], json!({}));
        respond(
            &mut socket,
            json!({"jsonrpc":"2.0","id":request["id"],"result":{"content":[]}}),
        )
        .await;
    });
    let mut events = tools[0].execute(
        ToolInvocation {
            call_id: "null".into(),
            arguments: Value::Null,
            job_id: None,
        },
        AbortSignal::new(),
    );
    assert!(matches!(
        events.next().await,
        Some(ToolEvent::Complete(ToolCompletion::Known {
            error: false,
            ..
        }))
    ));
    server.await.expect("server");
}

#[tokio::test]
async fn platform_tool_clones_share_connection_close_and_the_listed_definition() {
    use futures::FutureExt;
    let (_client, connection, catalog, listener) = connect_with_handle(false).await;
    let tool = catalog[0].clone();
    let cloned = tool.definition();
    let original = catalog[0].definition();
    assert_eq!(cloned.name, original.name);
    assert_eq!(cloned.label, original.label);
    assert_eq!(cloned.description, original.description);
    assert_eq!(cloned.parameters, original.parameters);
    let sibling = tool.clone();
    drop(catalog);
    connection.clone().close().await;
    for handle in [tool, sibling] {
        let events = handle
            .execute(invocation(), AbortSignal::new())
            .collect::<Vec<_>>()
            .await;
        let [ToolEvent::Complete(ToolCompletion::Known {
            output,
            error: true,
        })] = &events[..]
        else {
            panic!("expected the closed connection to refuse submission")
        };
        assert_eq!(
            serde_json::to_value(&output.content).expect("content"),
            json!([{"type":"text","text":"Tool call was not submitted."}])
        );
    }
    assert!(listener.accept().now_or_never().is_none());
}

#[tokio::test]
async fn platform_dropping_a_tool_clone_leaves_the_submitted_call_alive() {
    let (_client, catalog, listener) = connect().await;
    let tool = catalog[0].clone();
    let sibling = tool.clone();
    drop(catalog);
    let (seen_tx, seen_rx) = oneshot::channel();
    let (reply_tx, reply_rx) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener
            .accept()
            .await
            .expect("call on the existing connection");
        let request = read(&mut socket).await;
        assert_eq!(request["method"], "tools/call");
        seen_tx.send(()).expect("report submission");
        reply_rx.await.expect("release reply");
        respond(&mut socket,json!({"jsonrpc":"2.0","id":request["id"],"result":{"content":[{"type":"text","text":"saved"}]}})).await;
    });
    let mut events = tool.execute(invocation(), AbortSignal::new());
    tokio::select! {
        seen = seen_rx => seen.expect("request observed"),
        event = events.next() => panic!("result before server reply: {event:?}"),
    }
    drop(sibling);
    reply_tx.send(()).expect("deliver reply");
    assert!(matches!(
        events.next().await,
        Some(ToolEvent::Complete(ToolCompletion::Known {
            error: false,
            ..
        }))
    ));
    assert!(events.next().await.is_none());
    server.await.expect("server");
}

#[tokio::test]
async fn platform_stateful_tool_clones_share_request_ids_and_send_one_session_delete() {
    use futures::FutureExt;
    let (client, owner, catalog, listener) = connect_with_handle(true).await;
    let first = catalog[0].clone();
    let second = first.clone();
    drop(catalog);
    let server = tokio::spawn(async move {
        let mut ids = Vec::new();
        for _ in 0..2 {
            let (mut socket, _) = listener.accept().await.expect("tool call");
            let (headers, body) = read_packet(&mut socket).await;
            assert!(headers
                .to_ascii_lowercase()
                .contains("mcp-session-id: shared-test\r\n"));
            let request: Value = serde_json::from_slice(&body).expect("JSON request");
            assert_eq!(request["method"], "tools/call");
            ids.push(
                request["id"]
                    .as_str()
                    .expect("string ID")
                    .parse::<u64>()
                    .expect("numeric ID"),
            );
            respond(
                &mut socket,
                json!({"jsonrpc":"2.0","id":request["id"],"result":{"content":[]}}),
            )
            .await;
        }
        assert_eq!(ids[1], ids[0] + 1);
        let (mut socket, _) = listener.accept().await.expect("session deletion");
        let (headers, body) = read_packet(&mut socket).await;
        assert!(headers.starts_with("DELETE /mcp HTTP/1.1\r\n"));
        assert!(headers
            .to_ascii_lowercase()
            .contains("mcp-session-id: shared-test\r\n"));
        assert!(body.is_empty());
        socket
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .expect("close response");
        listener
    });
    for tool in [first, second] {
        let events = tool
            .execute(invocation(), AbortSignal::new())
            .collect::<Vec<_>>()
            .await;
        assert!(matches!(
            &events[..],
            [ToolEvent::Complete(ToolCompletion::Known {
                error: false,
                ..
            })]
        ));
    }
    owner.close().await;
    client.close().await;
    assert!(server
        .await
        .expect("fixture server")
        .accept()
        .now_or_never()
        .is_none());
}

#[tokio::test]
async fn platform_call_deadline_covers_a_stalled_response_body_and_preserves_its_owner() {
    use futures::FutureExt;
    use sawyer_runtime_mcp::CallTimeouts;
    use std::{sync::Arc, time::Duration};

    let (client, connection, catalog, listener) = connect_with_handle(true).await;
    let limits = Arc::new(CallTimeouts::new(
        Duration::from_secs(10),
        Duration::from_secs(35),
    ));
    let timed = catalog[0].clone().with_call_timeouts(limits);
    let mut events = timed.execute(invocation(), AbortSignal::new());
    let accept = listener.accept();
    let (mut socket, _) = tokio::select! {
        socket = accept => socket.expect("submitted"),
        event = events.next() => panic!("completed before receiving request: {event:?}"),
    };
    let (header, body) = read_packet(&mut socket).await;
    assert!(header
        .to_ascii_lowercase()
        .contains("mcp-session-id: shared-test\r\n"));
    let req: Value = serde_json::from_slice(&body).expect("request");
    assert_eq!(req["method"], "tools/call");
    let progress = json!({"jsonrpc":"2.0","method":"notifications/progress","params":{
        "progressToken": req["id"], "progress": 1.0,"message":"working"}});
    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nConnection: close\r\n\r\ndata: {progress}\n\n").as_bytes()).await.expect("partial stream");
    assert!(matches!(events.next().await, Some(ToolEvent::Progress(_))));
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(36)).await;
    // Bound this assertion too: a missing transport deadline must fail the test.
    let event = tokio::time::timeout(Duration::from_secs(1), events.next())
        .await
        .expect("call deadline");
    assert!(matches!(
        event,
        Some(ToolEvent::Complete(ToolCompletion::Uncertain { .. }))
    ));
    assert!(events.next().await.is_none());
    tokio::time::resume();
    let mut byte = [0];
    assert_eq!(socket.read(&mut byte).await.expect("request closed"), 0);
    assert!(listener.accept().now_or_never().is_none());

    let serve = tokio::spawn(async move {
        let (mut next, _) = listener.accept().await.expect("next call");
        let next_req = read(&mut next).await;
        assert_eq!(next_req["method"], "tools/call");
        let id = |v: &Value| {
            v["id"]
                .as_str()
                .expect("id")
                .parse::<u64>()
                .expect("number")
        };
        assert_eq!(id(&next_req), id(&req) + 1);
        respond(
            &mut next,
            json!({"jsonrpc":"2.0","id":next_req["id"],"result":{"content":[]}}),
        )
        .await;
        let (mut delete, _) = listener.accept().await.expect("owner close");
        let (header, _) = read_packet(&mut delete).await;
        assert!(header.starts_with("DELETE /mcp "));
        delete
            .write_all(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n")
            .await
            .expect("close");
        listener
    });
    let next = catalog[0]
        .execute(invocation(), AbortSignal::new())
        .collect::<Vec<_>>()
        .await;
    assert!(matches!(
        &next[..],
        [ToolEvent::Complete(ToolCompletion::Known {
            error: false,
            ..
        })]
    ));
    connection.close().await;
    client.close().await;
    assert!(serve
        .await
        .expect("server")
        .accept()
        .now_or_never()
        .is_none());
}
