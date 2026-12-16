//! Sawyer's storage projection must preserve the complete recovery outcome.
#[path = "support/context_fixture.rs"]
mod fixture;
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::{Checkpoint, Effect},
    context::ContextAnswer,
    protocol::*,
    repository::{
        envelope::{Body, Envelope},
        file_codec, Profile,
    },
};
fn checkpoint(image: &Envelope) -> &Checkpoint {
    let Body::Live(live) = &image.body else {
        panic!("live")
    };
    &live.checkpoint
}
fn failure() -> ModelFailure {
    ModelFailure {
        message: "fixture failure".into(),
        transient: true,
        output_started: false,
        partial: None,
        reset_supported: false,
        retry_after_ms: 0,
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_context_request_storage_preserves_recovery_and_live_request(
        text in ".{1,500}", view in 0u8..3, retry in 0u8..3, steer in any::<bool>(), pinned in any::<bool>()
    ) {
        let (mut cp,owner,request)=if pinned {fixture::prepared_with_pinned(&text,3,true)} else {fixture::prepared(&text,3)};
        let answer=match view {
            0=>ContextAnswer::Unchanged,
            1=>ContextAnswer::RequestOnly{cut:1},
            _=>ContextAnswer::Compacted{start:0,cut:1,summary:vec![fixture::user("summary","summary")]},
        };
        prop_assert!(cp.context_result(&request,answer).unwrap());
        let Effect::Model{operation,..}=cp.advance(&owner).unwrap() else {panic!("model")};
        if retry==1 {
            prop_assert!(matches!(cp.model_failure(&operation,failure()).unwrap(),Some(Effect::Model{..})), "retry reserves model");
        } else if retry==2 {
            prop_assert!(cp.model_overflow(&operation,failure()).unwrap().is_none());
            let Effect::PrepareContext(request)=cp.advance(&owner).unwrap() else {panic!("overflow prepare")};
            prop_assert!(request.overflow);
            prop_assert!(cp.context_result(&request,ContextAnswer::Compacted{start:request.start,cut:2,summary:vec![fixture::user("overflow-summary","smaller")]}).unwrap(), "overflow compaction accepted");
            prop_assert!(matches!(cp.advance(&owner).unwrap(),Effect::Model{..}), "model after overflow");
        }
        let live_request=cp.model_context().clone();
        let before=fixture::envelope(cp.clone(),1);
        if steer {cp.admit(fixture::admission(&cp,"steer","later input"),Durability::RestartSafe).unwrap();}
        else {cp.admit(AdmittedControl{id:Id("pause".into()),lane:cp.lane.clone(),scope:cp.scope.clone(),principal:"fixture".into(),kind:ControlKind::Pause},Durability::RestartSafe).unwrap();}
        let after=fixture::envelope(cp.clone(),2);
        let profile=fixture::profile();
        let base=file_codec::snapshot(&before,&profile).unwrap();
        let frame=file_codec::append(&before,&after,file_codec::Position{revision:1,snapshot_bytes:base.len(),valid_bytes:base.len()},&profile).unwrap();
        let stored=file_codec::decode(&[base,frame].concat(),&profile).unwrap().image;
        prop_assert!(checkpoint(&stored).context.as_ref().unwrap().model_request.is_empty());
        prop_assert_eq!(checkpoint(&before).model_context(),&live_request);
        prop_assert_eq!(checkpoint(&after).model_context(),&live_request);
        let mut actual=checkpoint(&stored).clone();let mut expected=cp.clone();
        actual.recover().unwrap();expected.recover().unwrap();prop_assert_eq!(&actual,&expected);
        // Fork calls recover before closing/rebinding, so the cache's omission
        // cannot change the complete forked lane, including context and controls.
        prop_assert_eq!(checkpoint(&stored).fork(Id("fork".into()),Id("cancel-fork".into()),"fixture").unwrap(),cp.fork(Id("fork".into()),Id("cancel-fork".into()),"fixture").unwrap());
        prop_assert_eq!(&profile.stored_checkpoint(&cp).host,&cp.host);
    }
}

#[test]
fn platform_model_intent_crash_rebuilds_request_then_completes_and_reopens() {
    use sawyer_runtime::repository::native;
    use std::{path::Path, sync::Arc};
    for pinned in [false, true] {
        let (mut cp, owner, request) = fixture::prepared_with_pinned("history", 3, pinned);
        assert!(cp
            .context_result(&request, ContextAnswer::Unchanged)
            .unwrap());
        assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
        let original_request = cp.model_context().clone();
        let root = tempfile::tempdir().unwrap();
        let profile = Arc::new(fixture::profile());
        let repo = native::open(
            root.path(),
            Path::new("folder"),
            "context-storage",
            profile.clone(),
        )
        .unwrap();
        repo.create(cp.clone()).unwrap();
        drop(repo);
        // The persisted model intent has no receipt, as after a process crash.
        let repo = native::open(
            root.path(),
            Path::new("folder"),
            "context-storage",
            profile.clone(),
        )
        .unwrap();
        assert!(repo
            .read_checkpoint()
            .unwrap()
            .unwrap()
            .context
            .as_ref()
            .unwrap()
            .model_request
            .is_empty());
        let runtime = repo.runtime().unwrap();
        let owner = runtime.claim().unwrap();
        let Effect::PrepareContext(request) = owner.advance().unwrap() else {
            panic!("recovered preparation")
        };
        let Effect::Model { operation, .. } = owner
            .complete_and_advance(|cp| {
                assert!(cp.context_result(&request, ContextAnswer::Unchanged)?);
                Ok(None)
            })
            .unwrap()
        else {
            panic!("recovered model")
        };
        assert_eq!(
            runtime.snapshot_shared().unwrap().model_context(),
            &original_request
        );
        let answer = sawyer_runtime_host::codec::encode(
            Id("completed".into()),
            &sawyer_runtime_messages::Message::Assistant(
                sawyer_runtime_messages::AssistantMessage {
                    timestamp: 123,
                    ..Default::default()
                },
            ),
        )
        .unwrap();
        assert!(matches!(
            owner
                .complete_and_advance(|cp| {
                    cp.model_result(
                        &operation,
                        ModelResult {
                            message: answer,
                            truncated: false,
                            usage: serde_json::json!({}),
                        },
                    )?;
                    Ok(None)
                })
                .unwrap(),
            Effect::Finished(_)
        ));
        drop(owner);
        let expected = runtime.snapshot_shared().unwrap();
        drop(runtime);
        drop(repo);
        let reopened =
            native::open(root.path(), Path::new("folder"), "context-storage", profile).unwrap();
        assert_eq!(&*reopened.read_checkpoint().unwrap().unwrap(), &*expected);
        assert!(expected.context.as_ref().unwrap().model_request.is_empty());
        assert!(expected.context.as_ref().unwrap().active.is_none());
    }
}
