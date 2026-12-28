use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::Checkpoint, protocol::*};

/// A manual local-filesystem sample, not a portable CI timing assertion.
#[test]
#[ignore = "manual durable control benchmark; prints measured samples"]
fn platform_measure_durable_control_latency() {
    let mut accepted = Vec::new();
    let mut applied = Vec::new();
    for i in 0..100 {
        let dir = tempfile::tempdir().unwrap();
        let history: Vec<_> = (0..20)
            .map(|n| Message {
                id: Id(format!("m{n}")),
                role: Role::User,
                content: vec![Content::Text("x".repeat(1024))],
                metadata: Default::default(),
            })
            .collect();
        let initial = Checkpoint::new(
            Id(format!("lane{i}")),
            "scope".into(),
            history,
            Limits::default(),
        );
        let runtime = canonical::open(dir.path(), initial.clone()).unwrap();
        let start = std::time::Instant::now();
        let receipt = runtime
            .admit(AdmittedControl {
                id: Id("c".into()),
                lane: initial.lane,
                scope: initial.scope,
                principal: "operator".into(),
                kind: ControlKind::Steer(
                    Message {
                        id: Id("steer".into()),
                        role: Role::User,
                        content: vec![Content::Text("change".into())],
                        metadata: Default::default(),
                    }
                    .into(),
                ),
            })
            .unwrap();
        accepted.push(start.elapsed().as_nanos());
        assert_eq!(receipt.durability, Durability::RestartSafe);
        let owner = runtime.claim().unwrap();
        let start = std::time::Instant::now();
        owner.advance().unwrap();
        applied.push(start.elapsed().as_nanos());
    }
    for (name, mut values) in [("accept", accepted), ("apply", applied)] {
        values.sort_unstable();
        println!(
            "runtime_durable {name} n=100 history_bytes=20480 p50_ns={} p95_ns={}",
            values[50], values[95]
        );
    }
}
