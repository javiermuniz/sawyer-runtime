//! The MCP transport has only the reviewed project edges, in every Cargo kind.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use serde_json::Value;
use std::collections::BTreeSet;
use std::path::Path;

const MCP: &str = "sawyer-runtime-mcp";
const PROJECT_EDGES: [(&str, &str); 2] = [
    ("sawyer-runtime-messages", "crates/messages"),
    ("sawyer-runtime-interfaces", "crates/interfaces"),
];

fn allowed_dependency(dep: &Value, root: &Path) -> bool {
    let name = dep["name"].as_str().unwrap();
    if dep.get("path").is_none() {
        const REVIEWED: &[&str] = &[
            "anyhow",
            "futures",
            "proptest",
            "quint-connect",
            "reqwest",
            "rmcp",
            "serde",
            "serde_json",
            "sse-stream",
            "thiserror",
            "tokio",
        ];
        return dep["rename"].is_null() && REVIEWED.contains(&name);
    }
    PROJECT_EDGES.iter().any(|(expected, relative)| {
        name == *expected
            && dep["kind"].is_null()
            && dep["rename"].is_null()
            && dep["path"]
                .as_str()
                .is_some_and(|path| Path::new(path) == root.join(relative))
    })
}

fn closure(metadata: &Value, start: &str) -> BTreeSet<String> {
    let mut pending = vec![start.to_owned()];
    let mut seen = BTreeSet::new();
    while let Some(id) = pending.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        let node = metadata["resolve"]["nodes"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["id"] == id)
            .unwrap();
        // Every kind and platform: test code cannot introduce the reverse edge.
        pending.extend(
            node["deps"]
                .as_array()
                .unwrap()
                .iter()
                .map(|dep| dep["pkg"].as_str().unwrap().to_owned()),
        );
    }
    seen
}

#[test]
fn platform_mcp_edges_and_neutral_reverse_closures() {
    let output = std::process::Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--format-version",
            "1",
            "--all-features",
            "--locked",
            "--offline",
        ])
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout).unwrap();
    let packages = metadata["packages"].as_array().unwrap();
    let mcp = packages
        .iter()
        .find(|p| p["name"] == MCP)
        .expect("MCP workspace member");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for dep in mcp["dependencies"].as_array().unwrap() {
        assert!(
            allowed_dependency(dep, root),
            "unreviewed MCP project edge: {dep}"
        );
    }
    for (name, _) in PROJECT_EDGES {
        assert!(mcp["dependencies"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["name"] == name));
    }
    for name in [
        "sawyer-runtime",
        "sawyer-runtime-messages",
        "sawyer-runtime-interfaces",
        "sawyer-runtime-host",
    ] {
        let source = packages.iter().find(|p| p["name"] == name).unwrap();
        assert!(
            !closure(&metadata, source["id"].as_str().unwrap())
                .contains(mcp["id"].as_str().unwrap()),
            "{name} reaches MCP"
        );
    }
    // Pins are part of the reviewed parser/protocol subset, not loose upgrades.
    for (name, requirement) in [("rmcp", "=3.16.0"), ("sse-stream", "=0.3.0")] {
        let dep = mcp["dependencies"]
            .as_array()
            .unwrap()
            .iter()
            .find(|d| d["name"] == name)
            .unwrap();
        assert_eq!(dep["req"], requirement);
        if name == "rmcp" {
            assert_eq!(dep["uses_default_features"], false);
            assert_eq!(dep["features"], serde_json::json!([]));
        }
    }
}

#[test]
fn platform_mcp_guard_refuses_alias_kind_path_and_host_name() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let good = serde_json::json!({"name":"sawyer-runtime-messages","kind":null,"rename":null,
        "path":root.join("crates/messages")});
    assert!(allowed_dependency(&good, root));
    for (field, value) in [
        ("name", serde_json::json!("example-host")),
        ("name", serde_json::json!("sawyer-runtime-host")),
        ("kind", serde_json::json!("dev")),
        ("kind", serde_json::json!("build")),
        ("rename", serde_json::json!("wire")),
        ("path", serde_json::json!(root.join("crates/host"))),
    ] {
        let mut bad = good.clone();
        bad[field] = value;
        assert!(!allowed_dependency(&bad, root));
    }
    assert!(!allowed_dependency(
        &serde_json::json!({"name":"example-host","kind":"dev"}),
        root
    ));
    assert!(allowed_dependency(
        &serde_json::json!({"name":"rmcp","kind":null}),
        root
    ));
}

#[test]
fn mcp_reverse_guard_follows_transitive_dev_and_build_edges() {
    let graph = serde_json::json!({"resolve":{"nodes":[
        {"id":"host","deps":[{"pkg":"helper","dep_kinds":[{"kind":"dev"}]}]},
        {"id":"helper","deps":[{"pkg":"mcp","dep_kinds":[{"kind":"build"}]}]},
        {"id":"mcp","deps":[]}
    ]}});
    assert!(closure(&graph, "host").contains("mcp"));
}
