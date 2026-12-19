use crate::http::{
    client::{platform_tests::read, Connection, Error},
    operation::platform_tests::{fixture, json_response},
    owners::Group,
};
use serde_json::{json, Value};
use std::sync::Arc;
use tokio::sync::oneshot;

fn connection(group: &Arc<Group>, context: Arc<crate::http::operation::ContextData>) -> Connection {
    Connection {
        owner: group.connect().expect("owner"),
        context,
    }
}
fn tool(name: &str) -> Value {
    json!({"name":name,"inputSchema":{"type":"object","properties":{}},"annotations":{"readOnlyHint":true}})
}

#[tokio::test]
async fn malformed_wire_definition_reports_its_index_and_name_without_schema_text() {
    let (listener, context) = fixture(false).await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let (_, request) = read(&mut socket).await;
        json_response(&mut socket, "200 OK", json!({"jsonrpc":"2.0","id":request["id"],"result":{"tools":[tool("first"),{"name":"broken","inputSchema":"private-schema-text"},tool("last")]}})).await;
    });
    let group = Arc::new(Group::default());
    let connection = connection(&group, context);
    let error = connection.catalog().await.expect_err("invalid definition");
    let diagnostic = format!("{error:?}");
    assert!(
        diagnostic.contains("broken"),
        "the failed entry's name is required: {diagnostic}"
    );
    assert!(diagnostic.contains("index: 1"));
    assert!(!diagnostic.contains("private-schema-text"));
    server.await.expect("server");
}

#[tokio::test]
async fn malformed_wire_names_are_optional_and_bounded_on_json_and_sse() {
    use tokio::io::AsyncWriteExt;
    let long = "🦀".repeat(100);
    for (bad, expected) in [
        (json!({"inputSchema":{"type":"object"}}), None),
        (json!({"name":17,"inputSchema":{"type":"object"}}), None),
        (
            json!({"name":long,"inputSchema":"private-schema-text"}),
            Some(format!("{}…", "🦀".repeat(63))),
        ),
    ] {
        for sse in [false, true] {
            let bad = bad.clone();
            let (listener, context) = fixture(false).await;
            let server = tokio::spawn(async move {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let (_, request) = read(&mut socket).await;
                let body = json!({"jsonrpc":"2.0","id":request["id"],"result":{"tools":[tool("first"),bad,tool("last")]}});
                if sse {
                    let data = format!("data: {body}\n\n");
                    socket.write_all(format!("HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{data}", data.len()).as_bytes()).await.expect("SSE reply");
                } else {
                    json_response(&mut socket, "200 OK", body).await;
                }
            });
            let group = Arc::new(Group::default());
            let connection = connection(&group, context);
            let error = connection.catalog().await.expect_err("invalid tool");
            match error {
                Error::CatalogEntry { index, name } => {
                    assert_eq!(index, 1);
                    assert_eq!(name, expected);
                    assert!(name.as_ref().is_none_or(|name| name.len() <= 256));
                }
                other => panic!("unexpected diagnosis: {other:?}"),
            }
            server.await.expect("server");
        }
    }
}

#[tokio::test]
async fn paginated_catalog_is_complete_and_remote_names_are_unchanged() {
    let (listener, context) = fixture(false).await;
    let server = tokio::spawn(async move {
        for page in 0..2 {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let (_, request) = read(&mut socket).await;
            assert_eq!(request["method"], "tools/list");
            let result = if page == 0 {
                assert!(request["params"].get("cursor").is_none());
                json!({"tools":[tool("team.list")],"nextCursor":"next"})
            } else {
                assert_eq!(request["params"]["cursor"], "next");
                json!({"tools":[tool("other.name")]})
            };
            json_response(
                &mut socket,
                "200 OK",
                json!({"jsonrpc":"2.0","id":request["id"],"result":result}),
            )
            .await;
        }
    });
    let group = Arc::new(Group::default());
    let connection = connection(&group, context);
    let tools = connection.catalog().await.expect("catalog");
    assert_eq!(
        tools.iter().map(|t| t.name.as_ref()).collect::<Vec<_>>(),
        ["team.list", "other.name"]
    );
    server.await.expect("server");
}

#[tokio::test]
async fn malformed_definition_and_duplicate_name_refuse_whole_catalog_with_the_name() {
    for bad in [
        json!({"name":"broken","inputSchema":{"type":"string"}}),
        json!({"name":"broken","inputSchema":{"type":"object","properties":[]}}),
        json!({"name":"broken","inputSchema":{"type":"object","required":[1]}}),
        tool("good"),
    ] {
        let expected = bad["name"].as_str().expect("name").to_owned();
        let (listener, context) = fixture(false).await;
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            let (_, request) = read(&mut socket).await;
            json_response(
                &mut socket,
                "200 OK",
                json!({"jsonrpc":"2.0","id":request["id"],"result":{"tools":[tool("good"),bad]}}),
            )
            .await;
        });
        let group = Arc::new(Group::default());
        let connection = connection(&group, context);
        assert!(
            matches!(connection.catalog().await, Err(Error::ToolDefinition(name)) if name == expected)
        );
        server.await.expect("server");
    }
}

#[tokio::test]
async fn required_task_refuses_the_entire_catalog() {
    let (listener, context) = fixture(false).await;
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let (_, request) = read(&mut socket).await;
        let mut optional = tool("optional");
        optional["execution"] = json!({"taskSupport":"optional"});
        let mut required = tool("task-only");
        required["execution"] = json!({"taskSupport":"required"});
        json_response(
            &mut socket,
            "200 OK",
            json!({"jsonrpc":"2.0","id":request["id"],"result":{"tools":[optional, required]}}),
        )
        .await;
    });
    let group = Arc::new(Group::default());
    let connection = connection(&group, context);
    assert!(
        matches!(connection.catalog().await, Err(Error::UnsupportedTask(name)) if name == "task-only")
    );
    server.await.expect("server");
}

#[tokio::test]
async fn repeated_cursor_and_failed_later_page_never_return_partial_tools() {
    for failed in [false, true] {
        let (listener, context) = fixture(false).await;
        let server = tokio::spawn(async move {
            for page in 0..2 {
                let (mut socket, _) = listener.accept().await.expect("accept");
                let (_, request) = read(&mut socket).await;
                let body = if failed && page == 1 {
                    json!({"jsonrpc":"2.0","id":request["id"],"error":{"code":-32000,"message":"refused"}})
                } else {
                    json!({"jsonrpc":"2.0","id":request["id"],"result":{"tools":[tool(&format!("tool-{page}"))],"nextCursor":"again"}})
                };
                json_response(&mut socket, "200 OK", body).await;
            }
        });
        let group = Arc::new(Group::default());
        let connection = connection(&group, context);
        let result = connection.catalog().await;
        assert!(if failed {
            matches!(result, Err(Error::Remote(_)))
        } else {
            matches!(result, Err(Error::RepeatedCursor))
        });
        server.await.expect("server");
    }
}

#[tokio::test]
async fn concurrent_refreshes_complete_in_reverse_order_without_replacing_selected_catalog() {
    let (listener, context) = fixture(false).await;
    let (first_seen, observed) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let server = tokio::spawn(async move {
        let (mut first, _) = listener.accept().await.expect("first");
        let (_, first_request) = read(&mut first).await;
        first_seen.send(()).expect("first observed");
        let (mut second, _) = listener.accept().await.expect("second");
        let (_, second_request) = read(&mut second).await;
        assert_ne!(first_request["id"], second_request["id"]);
        json_response(
            &mut second,
            "200 OK",
            json!({"jsonrpc":"2.0","id":second_request["id"],"result":{"tools":[tool("new")]}}),
        )
        .await;
        released.await.expect("release first");
        json_response(
            &mut first,
            "200 OK",
            json!({"jsonrpc":"2.0","id":first_request["id"],"result":{"tools":[tool("old")]}}),
        )
        .await;
    });
    let group = Arc::new(Group::default());
    let connection = Arc::new(connection(&group, context));
    let first = {
        let connection = connection.clone();
        tokio::spawn(async move { connection.catalog().await })
    };
    observed.await.expect("first pending");
    let selected = connection.catalog().await.expect("new result");
    assert_eq!(selected[0].name, "new");
    release.send(()).expect("release");
    let older = first.await.expect("first task").expect("old result");
    assert_eq!(older[0].name, "old");
    assert_eq!(selected[0].name, "new");
    server.await.expect("server");
}
