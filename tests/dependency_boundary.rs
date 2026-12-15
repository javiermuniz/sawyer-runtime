//! The neutral kernel must not acquire a dependency on one of its hosts.
#![allow(clippy::unwrap_used, clippy::expect_used)]

#[test]
fn platform_runtime_manifest_has_no_host_path_dependencies() {
    // Ask Cargo rather than partially parsing TOML; this also sees target,
    // build and dev dependencies. Only its own dev edge may enable the
    // private scope bridge for integration traces; no host path is permitted.
    let output = std::process::Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--no-deps",
            "--format-version",
            "1",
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
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let packages = metadata["packages"].as_array().unwrap();
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let kernel = packages
        .iter()
        .find(|package| {
            package["manifest_path"]
                .as_str()
                .is_some_and(|path| std::path::Path::new(path) == manifest)
        })
        .expect("kernel package in workspace metadata");
    for dep in kernel["dependencies"].as_array().unwrap() {
        assert!(
            allowed_dependency(dep),
            "unreviewed kernel dependency: {dep}"
        );
    }
}

fn allowed_dependency(dep: &serde_json::Value) -> bool {
    const REVIEWED: &[&str] = &[
        "anyhow",
        "async-stream",
        "futures",
        "memchr",
        "proptest",
        "quint-connect",
        "serde",
        "serde_json",
        "sha2",
        "tempfile",
        "thiserror",
        "windows-sys",
    ];
    is_self_test_support(dep)
        || (dep.get("path").is_none()
            && dep["rename"].is_null()
            && REVIEWED.contains(&dep["name"].as_str().unwrap()))
}

fn host_name(name: &str) -> bool {
    let name = name.replace('-', "_");
    name == "sawyer" || (name.starts_with("sawyer_") && name != "sawyer_runtime")
}

#[test]
fn platform_runtime_source_has_no_host_imports() {
    fn scan(directory: &std::path::Path) {
        for entry in std::fs::read_dir(directory).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                scan(&path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                let source = std::fs::read_to_string(&path).unwrap();
                // Check identifiers, including extern-crate declarations and
                // fully-qualified imports. Cargo checks renamed dependencies.
                for identifier in source.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
                    assert!(
                        !host_name(identifier),
                        "host identifier {identifier} in {}",
                        path.display()
                    );
                }
            }
        }
    }
    scan(&std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src"));
}

#[test]
fn guard_rejects_unreviewed_dependencies_aliases_and_host_identifiers() {
    assert!(!allowed_dependency(
        &serde_json::json!({"name": "example-host"})
    ));
    assert!(!allowed_dependency(
        &serde_json::json!({"name": "serde", "rename": "example_host"})
    ));
    for host in ["sawyer-runtime-host", "sawyer_runtime_host", "sawyer"] {
        assert!(host_name(host), "{host}");
    }
    for neutral in ["sawyer-runtime", "sawyer_runtime", "serde", "TestProfile"] {
        assert!(!host_name(neutral), "{neutral}");
    }
}

fn is_self_test_support(dep: &serde_json::Value) -> bool {
    dep["kind"] == "dev"
        && dep["name"] == "sawyer-runtime"
        && dep["rename"].is_null()
        && dep["path"] == env!("CARGO_MANIFEST_DIR")
        && dep["features"] == serde_json::json!(["trace-support"])
}

fn normal_closure(metadata: &serde_json::Value, start: &str) -> std::collections::BTreeSet<String> {
    let mut pending = vec![start.to_owned()];
    let mut seen = std::collections::BTreeSet::new();
    let nodes = metadata["resolve"]["nodes"].as_array().unwrap();
    while let Some(id) = pending.pop() {
        if !seen.insert(id.clone()) {
            continue;
        }
        let node = nodes.iter().find(|node| node["id"] == id).unwrap();
        for dep in node["deps"].as_array().unwrap() {
            // Include normal edges of every platform, but not dev/build edges.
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
fn platform_runtime_transport_and_yaml_dependencies_stay_with_their_owners() {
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
    let metadata: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    let packages = metadata["packages"].as_array().unwrap();
    for (name, relative) in [
        ("sawyer-runtime", "Cargo.toml"),
        ("sawyer-runtime-messages", "crates/messages/Cargo.toml"),
        ("sawyer-runtime-interfaces", "crates/interfaces/Cargo.toml"),
        ("sawyer-runtime-host", "crates/host/Cargo.toml"),
    ] {
        let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(relative);
        let package = packages
            .iter()
            .find(|p| {
                p["manifest_path"]
                    .as_str()
                    .is_some_and(|path| std::path::Path::new(path) == manifest)
            })
            .unwrap();
        let closure = normal_closure(&metadata, package["id"].as_str().unwrap());
        for dep in packages
            .iter()
            .filter(|p| closure.contains(p["id"].as_str().unwrap()))
        {
            assert!(
                dep["name"] != "tokio"
                    && dep["name"] != "reqwest"
                    && (dep["name"] != "serde_yaml_ng" || name == "sawyer-runtime-host"),
                "{name} reaches {} through a normal dependency",
                dep["name"]
            );
        }
        if name == "sawyer-runtime-host" {
            // U5.2 adds host -> skills. YAML remains owned by skills; deleting
            // that one node must remove YAML from the host's normal closure.
            let skills = packages
                .iter()
                .find(|p| p["name"] == "sawyer-runtime-skills")
                .unwrap();
            assert!(closure.contains(skills["id"].as_str().unwrap()));
            let mut without_skills = metadata.clone();
            for node in without_skills["resolve"]["nodes"].as_array_mut().unwrap() {
                node["deps"]
                    .as_array_mut()
                    .unwrap()
                    .retain(|dep| dep["pkg"] != skills["id"]);
            }
            let closure = normal_closure(&without_skills, package["id"].as_str().unwrap());
            assert!(!packages.iter().any(
                |p| p["name"] == "serde_yaml_ng" && closure.contains(p["id"].as_str().unwrap())
            ));
        }
    }
}

#[test]
fn dependency_closure_follows_transitive_normal_edges_and_ignores_dev_edges() {
    let metadata = serde_json::json!({"resolve":{"nodes":[
        {"id":"root","deps":[
            {"pkg":"intermediate","dep_kinds":[{"kind":null,"target":"cfg(windows)"}]},
            {"pkg":"dev-only","dep_kinds":[{"kind":"dev"}]}
        ]},
        {"id":"intermediate","deps":[{"pkg":"reqwest","dep_kinds":[{"kind":null}]}]},
        {"id":"reqwest","deps":[]}, {"id":"dev-only","deps":[]}
    ]}});
    assert_eq!(
        normal_closure(&metadata, "root"),
        ["root".into(), "intermediate".into(), "reqwest".into()].into()
    );
}

#[test]
fn platform_only_exact_dev_self_edge_can_enable_scope_bridge() {
    let good = serde_json::json!({"kind":"dev","name":"sawyer-runtime","rename":null,"path":env!("CARGO_MANIFEST_DIR"),"features":["trace-support"]});
    assert!(is_self_test_support(&good));
    for (field, value) in [
        ("kind", serde_json::json!(null)),
        ("kind", serde_json::json!("build")),
        ("name", serde_json::json!("sawyer-runtime-host")),
        ("name", serde_json::json!("example-host")),
        ("rename", serde_json::json!("alias")),
        ("path", serde_json::json!("../host")),
        ("features", serde_json::json!(["other"])),
    ] {
        let mut bad = good.clone();
        bad[field] = value;
        assert!(!is_self_test_support(&bad));
    }
}
