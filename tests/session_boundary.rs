//! The session crate keeps only reviewed workspace edges in every Cargo kind.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use serde_json::Value;
use std::collections::BTreeSet;
use std::path::Path;

const SESSION: &str = "sawyer-runtime-session";
const NORMAL_PROJECT_EDGES: [(&str, &str); 3] = [
    ("sawyer-runtime", ""),
    ("sawyer-runtime-messages", "crates/messages"),
    ("sawyer-runtime-host", "crates/host"),
];

fn expected_path(root: &Path, relative: &str) -> std::path::PathBuf {
    if relative.is_empty() {
        root.to_path_buf()
    } else {
        root.join(relative)
    }
}

fn allowed_dependency(dep: &Value, root: &Path) -> bool {
    let name = dep["name"].as_str().unwrap();
    if dep.get("path").is_none() {
        const REVIEWED: &[&str] = &[
            "proptest",
            "serde",
            "serde_json",
            "tempfile",
            "thiserror",
            "uuid",
        ];
        return dep["rename"].is_null() && REVIEWED.contains(&name);
    }
    let is_normal_edge = NORMAL_PROJECT_EDGES.iter().any(|(expected, relative)| {
        name == *expected
            && dep["kind"].is_null()
            && dep["rename"].is_null()
            && dep["path"]
                .as_str()
                .is_some_and(|path| Path::new(path) == expected_path(root, relative))
    });
    let is_dev_test_support = name == "sawyer-runtime"
        && dep["kind"] == "dev"
        && dep["rename"].is_null()
        && dep["features"] == serde_json::json!(["test-support"])
        && dep["path"]
            .as_str()
            .is_some_and(|path| Path::new(path) == root);
    is_normal_edge || is_dev_test_support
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
        // Follow every kind and platform so test code cannot add a reverse edge.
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

fn normal_closure(metadata: &Value, start: &str) -> BTreeSet<String> {
    let mut pending = vec![start.to_owned()];
    let mut seen = BTreeSet::new();
    let nodes = metadata["resolve"]["nodes"].as_array().unwrap();
    while let Some(id) = pending.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        let node = nodes.iter().find(|n| n["id"] == id).unwrap();
        for dep in node["deps"].as_array().unwrap() {
            // Include normal edges of every platform, not dev or build edges.
            if dep["dep_kinds"]
                .as_array()
                .unwrap()
                .iter()
                .any(|kind| kind["kind"].is_null())
            {
                pending.push(dep["pkg"].as_str().unwrap().to_owned());
            }
        }
    }
    seen
}

#[test]
fn platform_session_edges_and_neutral_reverse_closures() {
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
    let session = packages
        .iter()
        .find(|p| p["name"] == SESSION)
        .expect("session workspace member");
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for dep in session["dependencies"].as_array().unwrap() {
        assert!(
            allowed_dependency(dep, root),
            "unreviewed session project edge: {dep}"
        );
    }
    for (name, _) in NORMAL_PROJECT_EDGES {
        assert!(session["dependencies"]
            .as_array()
            .unwrap()
            .iter()
            .any(|d| d["name"] == name && d["kind"].is_null()));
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
                .contains(session["id"].as_str().unwrap()),
            "{name} reaches {SESSION}"
        );
    }

    let session_normal = normal_closure(&metadata, session["id"].as_str().unwrap());
    for dep in packages
        .iter()
        .filter(|p| session_normal.contains(p["id"].as_str().unwrap()))
    {
        assert!(
            dep["name"] != "tokio" && dep["name"] != "reqwest",
            "{SESSION} reaches {} through a normal dependency",
            dep["name"]
        );
    }

    // YAML stays owned by `sawyer-runtime-skills` via `sawyer-runtime-host`.
    // Deleting that node must remove `serde_yaml_ng` from the session normal closure.
    let skills = packages
        .iter()
        .find(|p| p["name"] == "sawyer-runtime-skills")
        .unwrap();
    let mut without_skills = metadata.clone();
    for node in without_skills["resolve"]["nodes"].as_array_mut().unwrap() {
        node["deps"]
            .as_array_mut()
            .unwrap()
            .retain(|dep| dep["pkg"] != skills["id"]);
    }
    let session_without_skills = normal_closure(&without_skills, session["id"].as_str().unwrap());
    assert!(
        !packages.iter().any(|p| p["name"] == "serde_yaml_ng"
            && session_without_skills.contains(p["id"].as_str().unwrap())),
        "{SESSION} reaches serde_yaml_ng outside sawyer-runtime-skills"
    );
}

#[test]
fn platform_session_guard_refuses_alias_kind_path_and_host_name() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let good_host = serde_json::json!({
        "name": "sawyer-runtime-host",
        "kind": null,
        "rename": null,
        "path": root.join("crates/host"),
    });
    assert!(allowed_dependency(&good_host, root));
    let good_dev = serde_json::json!({
        "name": "sawyer-runtime",
        "kind": "dev",
        "rename": null,
        "features": ["test-support"],
        "path": root,
    });
    assert!(allowed_dependency(&good_dev, root));
    for (field, value) in [
        ("name", serde_json::json!("example-host")),
        ("name", serde_json::json!("sawyer-runtime-providers")),
        ("name", serde_json::json!("sawyer-runtime-mcp")),
        ("kind", serde_json::json!("dev")),
        ("kind", serde_json::json!("build")),
        ("rename", serde_json::json!("host_alias")),
        ("path", serde_json::json!(root.join("crates/mcp"))),
    ] {
        let mut bad = good_host.clone();
        bad[field] = value;
        assert!(!allowed_dependency(&bad, root));
    }
    assert!(!allowed_dependency(
        &serde_json::json!({"name": "sawyer-runtime", "kind": "dev", "rename": null, "features": ["trace-support"], "path": root}),
        root
    ));
    assert!(!allowed_dependency(
        &serde_json::json!({"name": "example-host", "kind": "dev"}),
        root
    ));
    assert!(allowed_dependency(
        &serde_json::json!({"name": "uuid", "kind": null}),
        root
    ));
}

#[test]
fn session_reverse_guard_follows_transitive_dev_and_build_edges() {
    let graph = serde_json::json!({"resolve":{"nodes":[
        {"id":"host","deps":[{"pkg":"helper","dep_kinds":[{"kind":"dev"}]}]},
        {"id":"helper","deps":[{"pkg":"session","dep_kinds":[{"kind":"build"}]}]},
        {"id":"session","deps":[]}
    ]}});
    assert!(closure(&graph, "host").contains("session"));
}

#[test]
fn session_normal_closure_follows_transitive_normal_edges_and_ignores_dev_edges() {
    let graph = serde_json::json!({"resolve":{"nodes":[
        {"id":"session","deps":[
            {"pkg":"intermediate","dep_kinds":[{"kind":null,"target":"cfg(windows)"}]},
            {"pkg":"dev-only","dep_kinds":[{"kind":"dev"}]}
        ]},
        {"id":"intermediate","deps":[{"pkg":"tokio","dep_kinds":[{"kind":null}]}]},
        {"id":"tokio","deps":[]},
        {"id":"dev-only","deps":[]}
    ]}});
    assert_eq!(
        normal_closure(&graph, "session"),
        ["session".into(), "intermediate".into(), "tokio".into()].into()
    );
}
