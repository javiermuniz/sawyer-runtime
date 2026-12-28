use super::*;
use crate::{runtime_archive as archive, runtime_import, session::legacy::LegacyDocument};
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::*,
    edits::*,
    protocol::*,
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        file_codec,
    },
};
use sawyer_runtime_messages::{AssistantContent, AssistantMessage, Message as Typed, TextContent};
use serde_json::json;

fn profile() -> SawyerProfile {
    SawyerProfile::new("scope".into(), Limits::default())
}
fn message(id: &str, text: &str) -> Message {
    crate::runtime_codec::encode(
        Id(id.into()),
        &serde_json::from_value(json!({"role":"user","timestamp":1,"content":text})).unwrap(),
    )
    .unwrap()
}
fn assistant(id: &str, text: &str) -> Message {
    crate::runtime_codec::encode(
        Id(id.into()),
        &Typed::Assistant(AssistantMessage {
            content: vec![AssistantContent::Text(TextContent {
                text: text.into(),
                text_signature: Some("signature".into()),
            })],
            responses_replay: Some(Box::new(sawyer_runtime_messages::types::ResponsesReplay {
                version: 1,
                endpoint: "responses".into(),
                items: vec![json!({"opaque":"provider replay"})],
            })),
            ..Default::default()
        }),
    )
    .unwrap()
}
fn imported(text: &str) -> Checkpoint {
    let raw = format!(
        "{}\n{}\n",
        json!({"type":"session","version":3,"id":"source","cwd":"/original","timestamp":"2026-11-20T00:00:00Z"}),
        json!({"type":"message","id":"original-entry","parentId":null,"timestamp":"2026-11-20T00:00:01Z","message":{"role":"user","timestamp":1,"content":text}})
    );
    runtime_import::convert(
        &LegacyDocument::decode(raw.as_bytes(), "source").unwrap(),
        "scope",
        Limits::default(),
    )
    .unwrap()
}
fn admit(cp: &mut Checkpoint, id: &str, kind: ControlKind) {
    cp.admit(
        AdmittedControl {
            id: Id(id.into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "person".into(),
            kind,
        },
        Durability::Volatile,
    )
    .unwrap();
}
fn turn(cp: &mut Checkpoint, index: usize) {
    let id = format!("prompt-{index}");
    admit(
        cp,
        &id,
        ControlKind::Steer(message(&id, "active history").into()),
    );
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    let Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
        panic!("prepare context")
    };
    assert!(cp
        .context_result(&request, sawyer_runtime::context::ContextAnswer::Unchanged)
        .unwrap());
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!("model")
    };
    cp.model_result(
        &operation,
        ModelResult {
            message: assistant(&format!("answer-{index}"), "answer history"),
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Finished(_)));
    cp.release_owner(&owner).unwrap();
}
fn encoded(cp: Checkpoint, p: &SawyerProfile) -> Vec<u8> {
    Envelope {
        schema: SCHEMA,
        profile: p.format(),
        identity: cp.lane.0.clone(),
        revision: 1,
        changed_secs: 0,
        body: Body::Live(Box::new(Live {
            display: p.metadata(&cp).unwrap(),
            checkpoint: cp.into(),
        })),
    }
    .encode(p)
    .unwrap()
}

fn assert_rebound_archives(source: &Checkpoint, result: &Checkpoint) {
    let mut expected_index = archive::index(source).unwrap();
    for entry in &mut expected_index.branches {
        let old = entry.namespace.clone();
        // Independent address oracle: the epoch and every summary field stay.
        entry.namespace = format!("sawyer.archive.v1:{}:{}", result.lane.0, entry.epoch);
        let new = &entry.namespace;
        assert!(!result
            .host
            .as_object()
            .unwrap()
            .records()
            .contains_key(&old));
        assert_eq!(
            source.host.read_text(&old).unwrap(),
            result.host.read_text(new).unwrap()
        );
        assert!(sawyer_runtime::host_value::NamespaceRecord::ptr_eq(
            &source.host.as_object().unwrap().records()[&old],
            &result.host.as_object().unwrap().records()[new],
        ));
        assert_eq!(
            archive::read_branch(source, &old).unwrap(),
            archive::read_branch(result, new).unwrap()
        );
    }
    assert_eq!(archive::index(result).unwrap(), expected_index);
    assert_eq!(
        source.host.as_object().unwrap().len(),
        result.host.as_object().unwrap().len()
    );
    for (key, value) in source.host.as_object().unwrap().records() {
        if key == HEADER {
            let mut expected = serde_json::to_value(value).unwrap();
            expected["id"] = json!(result.lane.0);
            assert_eq!(*result.host.inline(key).unwrap(), expected);
        } else if key != archive::INDEX && !key.starts_with("sawyer.archive.v1:") {
            assert_eq!(
                *result.host.inline(key).unwrap(),
                serde_json::to_value(value).unwrap()
            );
        }
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_fork_keeps_legacy_and_all_archives_but_no_queued_payload(
        text in "(?s).{0,120}", kept in 0usize..4, body in "[a-zA-Z0-9]{1,100}", kind in 0u8..3,
    ) {
        let p=profile();let mut source=imported(&text);
        for i in 0..kept {
            let edit=archive::prepare(&source,"person").unwrap();source.edit(edit,Durability::Volatile).unwrap();
            turn(&mut source,i);
        }
        let marker=format!("UNSENT_FORK_ONLY_{body}");
        let queued=match kind {
            0=>ControlKind::Steer(message("queued",&marker).into()),
            1=>ControlKind::FollowUp(message("queued",&marker).into()),
            _=>ControlKind::Observation(sawyer_runtime::input::external(Id("queued".into()),"sender".into(),marker.clone()).into()),
        };admit(&mut source,"queued",queued);
        let original=serde_json::to_vec(&source).unwrap();
        let result=checkpoint(&source,"fork",Id("fork-cancel".into()),"person",&p).unwrap();
        prop_assert_eq!(serde_json::to_vec(&source).unwrap(),original);
        prop_assert_eq!(&result.messages,&source.messages);
        prop_assert_eq!(result.input_turns(),source.input_turns());
        assert_rebound_archives(&source,&result);
        for old in source.controls.iter().filter(|c|c.closed || c.applied) {
            let new=result.controls.iter().find(|c|c.id==old.id).unwrap();
            prop_assert_eq!(serde_json::to_vec(new).unwrap(),serde_json::to_vec(old).unwrap());
        }
        let bytes=encoded(result.clone(),&p);
        prop_assert!(!String::from_utf8_lossy(&bytes).contains(&marker));
        let decoded=file_codec::decode(&bytes,&p).unwrap();
        let Body::Live(live)=decoded.image.body else {panic!("live")};
        prop_assert_eq!(&*live.checkpoint,&result);
        let mut cleared=result.clone();
        let edit=archive::prepare(&cleared,"person").unwrap();
        cleared.edit(edit,Durability::Volatile).unwrap();
        p.validate_commit(Some(&result),&cleared,"fork").unwrap();
        prop_assert!(archive::index(&cleared).unwrap().branches.starts_with(&archive::index(&result).unwrap().branches));
        let mut resumed=result;let mut owner=resumed.claim_owner().unwrap();
        prop_assert!(!resumed.start_successor(&mut owner).unwrap());
    }
}

#[test]
fn fork_preserves_the_profile_refusal_for_a_retract_source() {
    let p = profile();
    let mut cp = imported("first");
    turn(&mut cp, 0);
    cp.edit(
        AdmittedEdit {
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "person".into(),
            target: cp.edit_target(),
            kind: EditKind::Retract {
                settings: json!({"queued":"RETRY_ONLY"}),
            },
            host: cp.host.clone(),
        },
        Durability::Volatile,
    )
    .unwrap();
    let before = serde_json::to_vec(&cp).unwrap();
    let expected = p.validate_commit(None, &cp, "source").unwrap_err();
    assert_eq!(
        expected,
        "Sawyer permits only history edits that keep the old branch"
    );
    assert!(
        matches!(checkpoint(&cp,"fork",Id("fork-cancel".into()),"person",&p),Err(ForkError::Source(message)) if message==expected)
    );
    assert_eq!(serde_json::to_vec(&cp).unwrap(), before);
}

#[test]
fn a_source_with_a_lossless_retract_forks() {
    let p = profile();
    let mut cp = imported("first");
    turn(&mut cp, 0);
    let edit = archive::prepare_retract(&cp, json!({"model":"m"}), "person").unwrap();
    cp.edit(edit, Durability::Volatile).unwrap();
    p.validate_commit(None, &cp, "source").unwrap();
    let fork = checkpoint(&cp, "fork", Id("fork-cancel".into()), "person", &p).unwrap();
    assert_rebound_archives(&cp, &fork);
}

#[test]
fn fork_preserves_source_scope_and_refuses_invalid_destination_before_mutation() {
    let cp = imported("first");
    let before = serde_json::to_vec(&cp).unwrap();
    let other = SawyerProfile::new("other scope".into(), Limits::default());
    let mut fork = checkpoint(&cp, "fork", Id("new".into()), "person", &other).unwrap();
    assert_eq!(fork.scope, cp.scope);
    admit(
        &mut fork,
        "new-prompt",
        ControlKind::Steer(message("new-prompt", "new input").into()),
    );
    assert!(checkpoint(&cp, "../source", Id("new".into()), "person", &profile()).is_err());
    assert_eq!(serde_json::to_vec(&cp).unwrap(), before);
}

#[test]
fn fork_one_kept_branch_regression_and_fork_of_fork_keep_sealing_lanes() {
    let p = profile();
    let mut a = imported("");
    let edit = archive::prepare(&a, "person").unwrap();
    a.edit(edit, Durability::Volatile).unwrap();
    let mut b = checkpoint(&a, "fork-b", Id("cancel-b".into()), "person", &p).unwrap();
    assert_rebound_archives(&a, &b);
    turn(&mut b, 0);
    let before = b.clone();
    let edit = archive::prepare(&b, "person").unwrap();
    b.edit(edit, Durability::Volatile).unwrap();
    p.validate_commit(Some(&before), &b, "fork-b").unwrap();
    let c = checkpoint(&b, "fork-c", Id("cancel-c".into()), "person", &p).unwrap();
    assert_rebound_archives(&b, &c);
    let lanes: Vec<_> = archive::index(&c)
        .unwrap()
        .branches
        .iter()
        .map(|entry| archive::read_branch(&c, &entry.namespace).unwrap().lane.0)
        .collect();
    assert_eq!(lanes, ["source", "fork-b"]);
    let mut c = c;
    turn(&mut c, 1);
    let before = c.clone();
    let edit = archive::prepare(&c, "person").unwrap();
    c.edit(edit, Durability::Volatile).unwrap();
    p.validate_commit(Some(&before), &c, "fork-c").unwrap();
    let lanes: Vec<_> = archive::index(&c)
        .unwrap()
        .branches
        .iter()
        .map(|entry| archive::read_branch(&c, &entry.namespace).unwrap().lane.0)
        .collect();
    assert_eq!(lanes, ["source", "fork-b", "fork-c"]);
}

#[test]
fn fork_keeps_previously_sealed_pending_input_as_view_only_history() {
    let p = profile();
    let mut source = imported("first");
    admit(
        &mut source,
        "old-queued",
        ControlKind::FollowUp(message("old-queued", "SEALED_INPUT_HISTORY").into()),
    );
    let edit = archive::prepare(&source, "person").unwrap();
    source.edit(edit, Durability::Volatile).unwrap();
    let before = serde_json::to_vec(&source).unwrap();
    let mut fork = checkpoint(&source, "fork", Id("cancel-fork".into()), "person", &p).unwrap();
    assert_rebound_archives(&source, &fork);
    let entry = &archive::index(&fork).unwrap().branches[0];
    let branch = archive::read_branch(&fork, &entry.namespace).unwrap();
    assert_eq!(branch.pending_inputs.len(), 1);
    assert!(String::from_utf8_lossy(&encoded(fork.clone(), &p)).contains("SEALED_INPUT_HISTORY"));
    assert!(fork.controls.iter().all(|c| c.closed || c.applied));
    let mut owner = fork.claim_owner().unwrap();
    assert!(!fork.start_successor(&mut owner).unwrap());
    assert_eq!(serde_json::to_vec(&source).unwrap(), before);
}

#[test]
fn platform_fork_creates_while_source_is_open_and_keeps_its_queued_body_only_there() {
    use std::{fs, path::Path, sync::Arc};
    for reset in [false, true] {
        let p = Arc::new(profile());
        let root = tempfile::tempdir().unwrap();
        let mut cp = imported("original");
        admit(
            &mut cp,
            "next",
            ControlKind::Steer(message("next", "new turn").into()),
        );
        let mut owner = cp.claim_owner().unwrap();
        assert!(cp.start_successor(&mut owner).unwrap());
        let Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
            panic!("prepare context")
        };
        assert!(cp
            .context_result(&request, sawyer_runtime::context::ContextAnswer::Unchanged)
            .unwrap());
        let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
            panic!("model")
        };
        cp.model_failure(
            &operation,
            ModelFailure {
                message: "interrupted".into(),
                transient: false,
                output_started: true,
                partial: Some(assistant("partial", "partial output")),
                reset_supported: reset,
                retry_after_ms: 0,
            },
        )
        .unwrap();
        admit(
            &mut cp,
            "queued",
            ControlKind::FollowUp(message("queued", "FILE_UNSENT_ONLY").into()),
        );
        let source =
            native::open_for_create(root.path(), Path::new("folder"), "source", p.clone()).unwrap();
        source.create(cp.clone()).unwrap();
        let source_path = root.path().join("folder/.runtime/source.session");
        let original = fs::read(&source_path).unwrap();
        assert!(String::from_utf8_lossy(&original).contains("FILE_UNSENT_ONLY"));
        let fork = checkpoint(&cp, "fork", Id("fork-cancel".into()), "person", &p).unwrap();
        assert_eq!(fork.interrupted.len(), usize::from(!reset));
        assert_eq!(fork.messages.len(), cp.messages.len() + usize::from(!reset));
        // The source lease is still held; neither conversion nor destination
        // create takes it, and the fork never rewrites/imports the source.
        let destination =
            native::open_for_create(root.path(), Path::new("folder"), "fork", p.clone()).unwrap();
        destination.create(fork.clone()).unwrap();
        drop(destination);
        let bytes = fs::read(root.path().join("folder/.runtime/fork.session")).unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("FILE_UNSENT_ONLY"));
        assert_eq!(fs::read(&source_path).unwrap(), original);
        let reopened = native::open(root.path(), Path::new("folder"), "fork", p.clone()).unwrap();
        crate::assert_same_checkpoint(&reopened.read_checkpoint().unwrap().unwrap(), &fork);
        assert_eq!(fs::read(&source_path).unwrap(), original);
        assert_eq!(&*source.read_checkpoint().unwrap().unwrap(), &cp);
    }
}

#[test]
fn fork_preserves_enabled_context_and_does_not_repair_context_off_images() {
    for enabled in [false, true] {
        let mut source = imported("history");
        if !enabled {
            // Previously written development images have this valid optional field.
            source.context = None;
        }
        profile().validate_checkpoint(&source, "source").unwrap();
        let before = source.clone();
        let fork = checkpoint(
            &source,
            "fork-context",
            Id("fork-cancel".into()),
            "operator",
            &profile(),
        )
        .unwrap();
        assert_eq!(source, before);
        assert_eq!(fork.context, source.context);
        assert_eq!(fork.context.is_some(), enabled);
    }
}
