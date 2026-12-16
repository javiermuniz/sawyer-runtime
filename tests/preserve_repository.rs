//! Native boundary tests with a neutral archive fixture, not a Sawyer codec.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::conformance::canonical;

use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    edits::*,
    protocol::*,
    store::Runtime,
};
use serde_json::{json, Value};
use std::path::Path;

fn initial() -> Checkpoint {
    Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        ImportedHistory::new(vec![], vec![]).unwrap(),
        Limits::default(),
    )
}
fn input(id: &str) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind: ControlKind::FollowUp(Message {
            id: Id(format!("message-{id}")),
            role: Role::User,
            content: vec![Content::Text(format!("body-{id}"))],
            metadata: [("replay".into(), json!({"opaque":id}))].into(),
        }),
    }
}
fn prepare(cp: &Checkpoint) -> Result<AdmittedEdit, Error> {
    let pending: Vec<_> = cp
        .controls
        .iter()
        .filter(|c| {
            !c.applied
                && !c.closed
                && matches!(c.kind, ControlKind::Steer(_) | ControlKind::FollowUp(_))
        })
        .cloned()
        .collect();
    let mut host = cp.host.clone();
    if !cp.messages.is_empty() || !pending.is_empty() || host.get_inline("active").is_some() {
        let archive =
            json!({"messages":cp.messages,"pending":pending,"settings":host.get_inline("active")});
        // Each immutable archive has its own namespace; this neutral fixture
        // uses the current edit epoch for its identity.
        *host.inline_mut(&format!("archive:{}", cp.epoch)).unwrap() = archive;
        host.as_object_mut().unwrap().remove("active");
    }
    // Derive the attestation from the actual sealed records.
    let sealed_inputs = if pending.is_empty() {
        vec![]
    } else {
        serde_json::from_value::<Vec<ControlRecord>>(
            host.inline(&format!("archive:{}", cp.epoch)).unwrap()["pending"].clone(),
        )
        .unwrap()
        .into_iter()
        .map(|c| c.id)
        .collect()
    };
    Ok(AdmittedEdit {
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "operator".into(),
        target: cp.edit_target(),
        kind: EditKind::Clear {
            disposition: HistoryDisposition::Preserve,
            branch_observations: Default::default(),
            sealed_inputs,
        },
        host,
    })
}
fn erase(cp: &Checkpoint) -> AdmittedEdit {
    AdmittedEdit {
        kind: EditKind::erase(),
        host: Default::default(),
        ..prepare(cp).unwrap()
    }
}
fn archives(cp: &Checkpoint) -> Vec<Value> {
    cp.host
        .as_object()
        .map(|o| o.records().iter())
        .into_iter()
        .flatten()
        .filter(|(key, _)| key.starts_with("archive:"))
        .map(|(_, v)| serde_json::to_value(v).unwrap())
        .collect()
}
fn bytes(root: &Path) -> Vec<u8> {
    std::fs::read(root.join(".runtime/kernel.session")).unwrap()
}

#[test]
fn platform_two_distinct_prompts_stay_archived_across_reopen_and_successor() {
    let directory = tempfile::tempdir().unwrap();
    let repo = canonical::repository(directory.path(), Path::new(""), initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    runtime.admit(input("first")).unwrap();
    repo.edit_prepared(&runtime, prepare).unwrap();
    runtime.admit(input("second")).unwrap();
    repo.edit_prepared(&runtime, prepare).unwrap();
    let kept = archives(&runtime.snapshot().unwrap());
    assert_eq!(kept.len(), 2);
    for (branch, id) in kept.iter().zip(["first", "second"]) {
        assert_eq!(branch["messages"], json!([]));
        let records: Vec<ControlRecord> =
            serde_json::from_value(branch["pending"].clone()).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].id, Id(id.into()));
        assert_eq!(records[0].kind, input(id).kind);
    }
    drop(runtime);
    drop(repo);
    let repo = canonical::repository(directory.path(), Path::new(""), initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    assert_eq!(archives(&runtime.snapshot().unwrap()), kept);
    // Redelivery must not reactivate either archived prompt.
    runtime.admit(input("first")).unwrap();
    runtime.admit(input("second")).unwrap();
    let mut owner = runtime.claim().unwrap();
    assert!(!owner.start_successor().unwrap());
    runtime.admit(input("third")).unwrap();
    assert!(owner.start_successor().unwrap());
    let Effect::Model { .. } = owner.advance().unwrap() else {
        panic!("model expected")
    };
    let ControlKind::FollowUp(third) = input("third").kind else {
        unreachable!()
    };
    assert_eq!(
        runtime
            .snapshot()
            .unwrap()
            .model_context()
            .iter()
            .cloned()
            .collect::<Vec<_>>(),
        &[third]
    );
    assert_eq!(archives(&runtime.snapshot().unwrap()), kept);
}

#[test]
fn platform_preparation_uses_current_target_once_and_refusal_writes_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let repo = canonical::repository(directory.path(), Path::new(""), initial()).unwrap();
    let runtime = repo.runtime().unwrap();
    let stale = runtime.snapshot().unwrap().edit_target();
    runtime.admit(input("newer")).unwrap();
    let before = runtime.snapshot().unwrap();
    let disk = bytes(directory.path());
    let mut calls = 0;
    let refused = repo.edit_prepared(&runtime, |cp| {
        calls += 1;
        assert_eq!(cp, &before);
        let mut request = prepare(cp)?;
        request.target = stale.clone();
        Ok(request)
    });
    assert!(matches!(refused, Err(Error::Conflict)));
    assert_eq!(calls, 1);
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(bytes(directory.path()), disk);
    let rejected = repo.edit_prepared(&runtime, |_| Err(Error::Admission));
    assert!(matches!(rejected, Err(Error::Admission)));
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(bytes(directory.path()), disk);
    repo.edit_prepared(&runtime, |cp| {
        calls += 1;
        assert_ne!(cp.edit_target(), stale);
        prepare(cp)
    })
    .unwrap();
    assert_eq!(calls, 2);
    assert_eq!(archives(&runtime.snapshot().unwrap()).len(), 1);
}

#[test]
fn platform_settings_only_preserve_changes_once_then_empty_preserve_is_noop() {
    let directory = tempfile::tempdir().unwrap();
    let mut cp = initial();
    cp.host = json!({"active":{"model":"chosen","custom":"retained"}}).into();
    let repo = canonical::repository(directory.path(), Path::new(""), cp).unwrap();
    let runtime = repo.runtime().unwrap();
    let old_target = runtime.snapshot().unwrap().edit_target();
    assert!(repo.edit_prepared(&runtime, prepare).unwrap().changed);
    let before = runtime.snapshot().unwrap();
    assert_eq!(
        archives(&before)[0]["settings"],
        json!({"model":"chosen","custom":"retained"})
    );
    let disk = bytes(directory.path());
    let repeated = repo
        .edit_prepared(&runtime, |cp| {
            let mut request = prepare(cp)?;
            request.target = old_target;
            Ok(request)
        })
        .unwrap();
    assert!(!repeated.changed);
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(bytes(directory.path()), disk);
}

#[test]
fn platform_preserve_does_not_require_cleanup_but_erase_does() {
    let directory = tempfile::tempdir().unwrap();
    let repo = canonical::repository(directory.path(), Path::new(""), initial()).unwrap();
    let runtime: Runtime = repo.runtime().unwrap();
    runtime.admit(input("secret")).unwrap();
    // A directory at the source filename makes native retirement fail on every
    // platform, without a timing race or permission-dependent root behavior.
    let source = directory.path().join("kernel.jsonl");
    std::fs::create_dir(&source).unwrap();
    assert!(repo.edit_prepared(&runtime, prepare).unwrap().changed);
    let before = runtime.snapshot().unwrap();
    let disk = bytes(directory.path());
    assert!(repo.edit_prepared(&runtime, |cp| Ok(erase(cp))).is_err());
    assert_eq!(runtime.snapshot().unwrap(), before);
    assert_eq!(bytes(directory.path()), disk);
    std::fs::remove_dir(source).unwrap();
    assert!(
        repo.edit_prepared(&runtime, |cp| Ok(erase(cp)))
            .unwrap()
            .changed
    );
    assert!(archives(&runtime.snapshot().unwrap()).is_empty());
    assert!(!String::from_utf8_lossy(&bytes(directory.path())).contains("body-secret"));
}
