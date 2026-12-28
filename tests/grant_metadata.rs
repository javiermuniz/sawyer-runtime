#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::*, policy::*, protocol::*};
use serde_json::json;

fn initial() -> Checkpoint {
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    cp.configure_execution_policy(ExecutionPolicy {
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..ExecutionPolicy::default()
    })
    .unwrap();
    cp
}
fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind,
    }
}
#[test]
fn platform_trusted_grant_data_survives_dispatch_unknown_archive_and_restarts() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = canonical::open(dir.path(), initial()).unwrap();
    let mut owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    runtime
        .transaction(|cp| {
            cp.model_result(
                &operation,
                ModelResult {
                    message: Message {
                        id: Id("answer".into()),
                        role: Role::Assistant,
                        content: vec![Content::ToolCall(Call {
                            id: Id("read".into()),
                            name: "gmail.read".into(),
                            arguments: Arguments::Complete(json!({"id":"123"})),
                            metadata: Default::default(),
                        })],
                        metadata: Default::default(),
                    },
                    truncated: false,
                    usage: json!({}),
                },
            )
        })
        .unwrap();
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = owner.advance().unwrap()
    else {
        panic!("authorize")
    };
    let trusted = json!({"version":1,"read":"gmail","resolved":{"id":"123"},"opaque":[1,null,{"host":"only"}]});
    let grant = Grant {
        authorization: operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
        effect: EffectClass::ReadOnly,
        parallel: false,
        host: trusted.clone(),
    };
    // The optional field keeps neutral adapters source-compatible on decode;
    // a host that requires read classification must reject this missing shape.
    let mut old = serde_json::to_value(&grant).unwrap();
    old.as_object_mut().unwrap().remove("host");
    assert!(serde_json::from_value::<Grant>(old).unwrap().host.is_null());
    runtime
        .transaction(|cp| cp.authorize(grant.clone()))
        .unwrap();
    assert!(
        matches!(&runtime.snapshot().unwrap().tools[0].state,ToolState::Prepared(g) if g.host==trusted)
    );
    let Effect::Execute(dispatch) = owner.advance().unwrap() else {
        panic!("dispatch")
    };
    assert_eq!(dispatch.grant, grant);
    runtime
        .transaction(|cp| {
            cp.tool_result(
                &dispatch,
                ToolOutcome::Uncertain {
                    reason: "untrusted response claims no outside read".into(),
                },
            )
        })
        .unwrap();
    runtime.admit(control("stop", ControlKind::Cancel)).unwrap();
    assert_eq!(
        owner.advance().unwrap(),
        Effect::Finished(Terminal::Cancelled)
    );
    runtime
        .admit(control(
            "new",
            ControlKind::Steer(
                Message {
                    id: Id("new".into()),
                    role: Role::User,
                    content: vec![Content::Text("continue".into())],
                    metadata: Default::default(),
                }
                .into(),
            ),
        ))
        .unwrap();
    assert!(owner.start_successor().unwrap());
    assert_eq!(
        runtime.snapshot().unwrap().unknown_archive[0]
            .dispatch
            .grant
            .host,
        trusted
    );
    drop(owner);
    drop(runtime);
    for _ in 0..2 {
        let runtime = canonical::open(dir.path(), initial()).unwrap();
        let saved = runtime.snapshot().unwrap();
        assert_eq!(saved.unknown_archive[0].dispatch, dispatch);
        assert_eq!(saved.unknown_archive[0].dispatch.grant.host, trusted);
    }
}
