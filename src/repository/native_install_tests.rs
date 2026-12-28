use super::*;
use crate::{
    checkpoint::{Checkpoint, Effect, ToolState},
    protocol::*,
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        test_profile::TestProfile,
    },
};
use proptest::prelude::*;
use serde_json::{json, Value};

fn cp() -> Checkpoint {
    Checkpoint::new_closed(
        Id("one".into()),
        "test:one".into(),
        vec![],
        Limits::default(),
    )
}
fn image(checkpoint: Checkpoint) -> Envelope {
    Envelope {
        changed_secs: 123,
        schema: SCHEMA,
        profile: TestProfile.format(),
        identity: "one".into(),
        revision: 1,
        body: Body::Live(Box::new(Live {
            display: TestProfile.metadata(&checkpoint).unwrap(),
            checkpoint: checkpoint.into(),
        })),
    }
}
fn install_with_fs<F: FsOps>(root: &Path, bytes: &[u8], fs: F) -> Result<(), CreateError> {
    let mut input = tempfile::tempfile_in(root).map_err(storage)?;
    input.write_all(bytes).map_err(storage)?;
    acquire_location(root, Path::new("target"), "one")?.install_prefix_file_with_fs(
        Arc::new(TestProfile),
        None,
        input,
        fs,
    )
}
fn install(root: &Path, bytes: &[u8]) -> Result<(), CreateError> {
    install_with_fs(root, bytes, NativeFs)
}
fn install_slice(root: &Path, bytes: &[u8]) -> Result<(), CreateError> {
    acquire_location(root, Path::new("target"), "one")?.install_prefix(
        Arc::new(TestProfile),
        None,
        bytes,
    )
}
fn target(root: &Path) -> PathBuf {
    root.join("target/.runtime/one.session")
}
fn verify(root: &Path, bytes: &[u8]) {
    let expected = file_codec::decode(bytes, &TestProfile).unwrap();
    let repo = open(root, Path::new("target"), "one", Arc::new(TestProfile)).unwrap();
    assert_eq!(repo.snapshot().unwrap().unwrap(), expected.image);
    assert_eq!(fs::read(target(root)).unwrap(), bytes);
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_install_complete_boundaries_are_exact_and_openable(values in proptest::collection::vec(any::<u64>(), 0..6)) {
        let mut before = image(cp());
        let mut bytes = file_codec::snapshot(&before, &TestProfile).unwrap();
        let snapshot_bytes = bytes.len();
        let mut prefixes = vec![bytes.clone()];
        for value in values {
            let mut after = before.clone();
            after.revision += 1;
            after.changed_secs = value;
            let position = file_codec::Position { revision: before.revision, snapshot_bytes, valid_bytes: bytes.len() };
            bytes.extend(file_codec::append(&before, &after, position, &TestProfile).unwrap());
            prefixes.push(bytes.clone());
            before = after;
        }
        for prefix in prefixes {
            let root = tempfile::tempdir().unwrap();
            install(root.path(), &prefix).unwrap();
            verify(root.path(), &prefix);
            let root = tempfile::tempdir().unwrap();
            install_slice(root.path(), &prefix).unwrap();
            verify(root.path(), &prefix);
        }
    }
}

#[test]
fn install_preserves_frames_that_add_a_message_and_host_record() {
    let first = image(cp());
    let mut bytes = file_codec::snapshot(&first, &TestProfile).unwrap();
    let snapshot_bytes = bytes.len();
    let mut message = first.clone();
    message.revision = 2;
    let Body::Live(live) = &mut message.body else {
        unreachable!()
    };
    live.checkpoint.messages.push(Message {
        id: Id("stored-message".into()),
        role: Role::Assistant,
        content: vec![Content::Text("a real delta".into())],
        metadata: Default::default(),
    });
    bytes.extend(
        file_codec::append(
            &first,
            &message,
            file_codec::Position {
                revision: 1,
                snapshot_bytes,
                valid_bytes: bytes.len(),
            },
            &TestProfile,
        )
        .unwrap(),
    );
    let mut host = message.clone();
    host.revision = 3;
    let Body::Live(live) = &mut host.body else {
        unreachable!()
    };
    *live.checkpoint.host.inline_mut("test.record").unwrap() = json!({"body":"opaque host record"});
    bytes.extend(
        file_codec::append(
            &message,
            &host,
            file_codec::Position {
                revision: 2,
                snapshot_bytes,
                valid_bytes: bytes.len(),
            },
            &TestProfile,
        )
        .unwrap(),
    );
    let root = tempfile::tempdir().unwrap();
    install(root.path(), &bytes).unwrap();
    let repo = open(
        root.path(),
        Path::new("target"),
        "one",
        Arc::new(TestProfile),
    )
    .unwrap();
    // Compare with the constructed image as well as the decoder's answer.
    assert_eq!(repo.snapshot().unwrap().unwrap(), host);
    assert_eq!(fs::read(target(root.path())).unwrap(), bytes);
}

#[test]
fn install_refuses_bad_inputs_but_keeps_footer_hint_failure() {
    let good = file_codec::snapshot(&image(cp()), &TestProfile).unwrap();
    let mut cases = vec![good[..good.len() - 1].to_vec(), b"broken".to_vec()];
    let mut torn = good.clone();
    torn.extend(b"torn tail");
    cases.push(torn);
    let mut damaged = good.clone();
    damaged[0] ^= 1;
    cases.push(damaged);
    let mut damaged = good.clone();
    let index = damaged.len() - super::super::footer::SIZE - 1;
    damaged[index] ^= 1;
    cases.push(damaged);
    let mut deleted = image(cp());
    deleted.body = Body::Deleted(Default::default());
    cases.push(file_codec::snapshot(&deleted, &TestProfile).unwrap());
    for bytes in cases {
        let root = tempfile::tempdir().unwrap();
        assert!(install(root.path(), &bytes).is_err());
        assert!(!target(root.path()).exists());
        drop(acquire_location(root.path(), Path::new("target"), "one").unwrap());
        assert!(install_slice(root.path(), &bytes).is_err());
        assert!(!target(root.path()).exists());
        // Both ordinary failures remove the private destination temporary.
        assert!(fs::read_dir(root.path().join("target/.runtime"))
            .unwrap()
            .all(|entry| entry.unwrap().path().extension().unwrap() == "lock"));
    }
    // Exact, case-sensitive identity binding is independent of filesystem case rules.
    for identity in ["two", "One"] {
        let root = tempfile::tempdir().unwrap();
        let lease = acquire_location(root.path(), Path::new("target"), identity).unwrap();
        let path = lease.image_path().to_owned();
        assert!(lease
            .install_prefix(Arc::new(TestProfile), None, &good)
            .is_err());
        assert!(!path.exists());
    }
    let root = tempfile::tempdir().unwrap();
    let mut zero_footer = good;
    let end = zero_footer.len();
    zero_footer[end - super::super::footer::SIZE..].fill(0);
    install(root.path(), &zero_footer).unwrap();
    verify(root.path(), &zero_footer);
}

#[test]
fn received_private_copy_is_owner_only_at_creation() {
    let root = tempfile::tempdir().unwrap();
    let temporary = private_temp(root.path(), "received-").unwrap();
    assert_eq!(temporary.as_file().metadata().unwrap().len(), 0);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            temporary.as_file().metadata().unwrap().permissions().mode() & 0o777,
            0o600
        );
    }
}

#[test]
fn install_refuses_all_existing_modes_without_cleanup_or_recovery() {
    let good = file_codec::snapshot(&image(cp()), &TestProfile).unwrap();
    for mode in 0..5 {
        let root = tempfile::tempdir().unwrap();
        // An earlier absence observation grants no authority over this later create.
        assert!(!target(root.path()).exists());
        let repo = open(
            root.path(),
            Path::new("target"),
            "one",
            Arc::new(TestProfile),
        )
        .unwrap();
        if mode != 4 {
            repo.create(cp()).unwrap();
        }
        if mode == 1 {
            repo.delete_dormant().unwrap();
        }
        assert!(matches!(
            install(root.path(), &good),
            Err(CreateError::Failure(Error::Busy))
        ));
        drop(repo);
        let source = root.path().join("target/one.jsonl");
        if mode == 2 {
            fs::write(target(root.path()), b"corrupt").unwrap();
        }
        if mode == 3 {
            let mut bytes = fs::read(target(root.path())).unwrap();
            bytes.extend(b"torn");
            fs::write(target(root.path()), bytes).unwrap();
        }
        if mode == 4 {
            fs::write(&source, serde_json::to_vec(&cp()).unwrap()).unwrap();
        }
        let before = fs::read(target(root.path())).ok();
        let legacy = fs::read(&source).ok();
        let tmp = root.path().join("target/.runtime/unrelated.tmp");
        fs::write(&tmp, b"unchanged").unwrap();
        assert!(matches!(
            install(root.path(), &good),
            Err(CreateError::Exists(_))
        ));
        assert_eq!(fs::read(target(root.path())).ok(), before);
        assert_eq!(fs::read(source).ok(), legacy);
        assert_eq!(fs::read(tmp).unwrap(), b"unchanged");
        drop(acquire_location(root.path(), Path::new("target"), "one").unwrap());
    }
}

#[test]
fn install_commit_errors_release_lease_and_keep_source_writer_unchanged() {
    for (fault, installed) in [
        (Fault::ImportCommitBefore, false),
        (Fault::ImportCommitAfter, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let source = open(
            root.path(),
            Path::new("source"),
            "one",
            Arc::new(TestProfile),
        )
        .unwrap();
        source.create(cp()).unwrap();
        let path = root.path().join("source/.runtime/one.session");
        let bytes = fs::read(&path).unwrap();
        assert!(matches!(
            install_with_fs(root.path(), &bytes, FaultFs::armed(fault)),
            Err(CreateError::Failure(_))
        ));
        assert_eq!(fs::read(&path).unwrap(), bytes);
        assert_eq!(target(root.path()).exists(), installed);
        if installed {
            verify(root.path(), &bytes);
        } else {
            install(root.path(), &bytes).unwrap();
        }
        assert_eq!(&*source.read_checkpoint().unwrap().unwrap(), &cp());
        assert!(root.path().join("source/.runtime/one.lock").exists());
        assert!(root.path().join("target/.runtime/one.lock").exists());
    }
}

fn admit(cp: &mut Checkpoint, id: &str) {
    cp.admit(
        AdmittedControl {
            id: Id(id.into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "foreign".into(),
            kind: ControlKind::Steer(
                Message {
                    id: Id(id.into()),
                    role: Role::User,
                    content: vec![Content::Text(id.into())],
                    metadata: Default::default(),
                }
                .into(),
            ),
        },
        Durability::Volatile,
    )
    .unwrap();
}
#[test]
fn installed_foreign_grants_need_reauthorization_after_recovery() {
    for (phase, queued) in (0..3).flat_map(|phase| [(phase, false), (phase, true)]) {
        let mut cp = Checkpoint::new(
            Id("one".into()),
            "test:one".into(),
            vec![],
            Limits {
                parallel: 2,
                ..Default::default()
            },
        );
        let owner = cp.claim_owner().unwrap();
        admit(&mut cp, "first");
        let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
            panic!("model")
        };
        cp.model_result(
            &operation,
            ModelResult {
                message: Message {
                    id: Id("answer".into()),
                    role: Role::Assistant,
                    content: (0..2)
                        .map(|i| {
                            Content::ToolCall(Call {
                                id: Id(format!("call-{i}")),
                                name: "write".into(),
                                arguments: Arguments::Complete(json!({})),
                                metadata: Default::default(),
                            })
                        })
                        .collect(),
                    metadata: Default::default(),
                },
                truncated: false,
                usage: json!({}),
            },
        )
        .unwrap();
        let Effect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = cp.advance(&owner).unwrap()
        else {
            panic!("authorize")
        };
        if phase == 1 {
            cp.wait_approval(&operation, &policy_revision).unwrap();
        } else {
            cp.authorize(Grant {
                authorization: operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
                effect: EffectClass::NonIdempotent,
                parallel: true,
                host: json!({"foreign_grant":true}),
            })
            .unwrap();
            if phase == 2 {
                assert!(matches!(cp.advance(&owner).unwrap(), Effect::Execute(_)));
            }
        }
        if queued {
            admit(&mut cp, "queued-elsewhere");
        }
        // Recovery is mandatory even when the stored owner was already released.
        cp.release_owner(&owner).unwrap();
        let bytes = file_codec::snapshot(&image(cp.clone()), &TestProfile).unwrap();
        let root = tempfile::tempdir().unwrap();
        install(root.path(), &bytes).unwrap();
        verify(root.path(), &bytes);
        let repo = open(
            root.path(),
            Path::new("target"),
            "one",
            Arc::new(TestProfile),
        )
        .unwrap();
        let mut recovered = (*repo.read_checkpoint().unwrap().unwrap()).clone();
        assert_eq!(recovered, cp);
        recovered.recover().unwrap();
        if phase == 2 {
            assert!(matches!(
                recovered.tools[0].state,
                ToolState::Uncertain { .. }
            ));
        } else {
            assert!(matches!(recovered.tools[0].state, ToolState::Pending));
            assert!(recovered.tools[0].authorization.is_none());
        }
        assert_eq!(recovered.controls, cp.controls);
        let owner = recovered.claim_owner().unwrap();
        let mut effect = recovered.advance(&owner).unwrap();
        if phase == 2 {
            assert!(matches!(effect, Effect::Wait));
            // Unknown external work waits for an explicit known outcome. This
            // fixture supplies one; recovery itself must never invent it.
            let ToolState::Uncertain { dispatch, .. } = recovered.tools[0].state.clone() else {
                panic!("uncertain")
            };
            recovered
                .reconcile(
                    &dispatch,
                    ToolOutcome::Completed {
                        value: json!("confirmed"),
                        error: false,
                        terminate: false,
                    },
                )
                .unwrap();
            effect = recovered.advance(&owner).unwrap();
        }
        if queued {
            // Steer changes epoch: stale unstarted tools are suppressed and
            // the queued input goes to a new model round before any new tool.
            let Effect::Model { operation, .. } = effect else {
                panic!("queued steer: {effect:?}")
            };
            recovered
                .model_result(
                    &operation,
                    ModelResult {
                        message: Message {
                            id: Id("new-answer".into()),
                            role: Role::Assistant,
                            content: vec![Content::ToolCall(Call {
                                id: Id("new-call".into()),
                                name: "write".into(),
                                arguments: Arguments::Complete(json!({})),
                                metadata: Default::default(),
                            })],
                            metadata: Default::default(),
                        },
                        truncated: false,
                        usage: json!({}),
                    },
                )
                .unwrap();
            effect = recovered.advance(&owner).unwrap();
        }
        assert!(
            matches!(effect, Effect::Authorize { .. }),
            "phase={phase}, queued={queued}, effect={effect:?}"
        );
        assert_eq!(fs::read(target(root.path())).unwrap(), bytes);
    }
}

struct PolicyProfile(u8);
impl Profile for PolicyProfile {
    fn source_cleanup(&self) -> SourceCleanup {
        SourceCleanup::ImportCallOnly
    }
    fn format(&self) -> Format {
        let mut f = TestProfile.format();
        if self.0 == 1 {
            f.name = "another.profile".into();
        }
        if self.0 == 2 {
            f.version += 1;
        }
        f
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, id: &str) -> Result<(), String> {
        if self.0 == 3 {
            return Err("open validation refused".into());
        }
        TestProfile.validate_checkpoint(cp, id)
    }
    fn validate_commit(
        &self,
        _before: Option<&Checkpoint>,
        _after: &Checkpoint,
        _id: &str,
    ) -> Result<(), String> {
        if self.0 == 4 {
            Err("commit validation refused".into())
        } else {
            Ok(())
        }
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<Value, String> {
        TestProfile.metadata(cp)
    }
    fn validate_metadata(&self, v: &Value, id: &str) -> Result<(), String> {
        TestProfile.validate_metadata(v, id)
    }
    fn list_metadata(&self, v: &Value) -> Result<Value, String> {
        TestProfile.list_metadata(v)
    }
    fn metadata_changed(&self, a: &Checkpoint, b: &Checkpoint) -> bool {
        TestProfile.metadata_changed(a, b)
    }
    fn decode_legacy(&self, b: &[u8], id: &str) -> Result<Value, String> {
        TestProfile.decode_legacy(b, id)
    }
    fn legacy_list_metadata(&self, b: &[u8], id: &str) -> Result<Value, String> {
        TestProfile.legacy_list_metadata(b, id)
    }
    fn checkpoint_for_import(&self, v: &Value) -> Result<Checkpoint, String> {
        TestProfile.checkpoint_for_import(v)
    }
    fn validate_import(&self, v: &Value, c: &Checkpoint) -> Result<(), String> {
        TestProfile.validate_import(v, c)
    }
    fn audit_tool(&self, g: &Grant) -> String {
        TestProfile.audit_tool(g)
    }
}

#[test]
fn install_enforces_profile_format_open_and_first_commit_validation() {
    for policy in 1..=4 {
        let root = tempfile::tempdir().unwrap();
        let profile = PolicyProfile(policy);
        let mut envelope = image(cp());
        let bytes = if policy <= 2 {
            envelope.profile = profile.format();
            // These are valid images of a different tag/version, not damaged bytes.
            file_codec::snapshot(&envelope, &profile).unwrap()
        } else {
            file_codec::snapshot(&envelope, &TestProfile).unwrap()
        };
        let receiver: Arc<dyn Profile> = if policy <= 2 {
            Arc::new(TestProfile)
        } else {
            Arc::new(profile)
        };
        let lease = acquire_location(root.path(), Path::new("target"), "one").unwrap();
        assert!(lease.install_prefix(receiver, None, &bytes).is_err());
        assert!(!target(root.path()).exists());
        drop(acquire_location(root.path(), Path::new("target"), "one").unwrap());
    }
}

#[test]
fn install_selected_legacy_collision_has_no_cleanup_authority() {
    let root = tempfile::tempdir().unwrap();
    let lease = acquire_location(root.path(), Path::new("target"), "one").unwrap();
    let source = root.path().join("target/recovered-one.jsonl");
    let bytes = serde_json::to_vec(&cp()).unwrap();
    fs::write(&source, &bytes).unwrap();
    let incoming = file_codec::snapshot(&image(cp()), &TestProfile).unwrap();
    assert!(matches!(
        lease.install_prefix(Arc::new(PolicyProfile(0)), Some(source.clone()), &incoming),
        Err(CreateError::Exists(ExistingSession::LegacySource { .. }))
    ));
    assert_eq!(fs::read(source).unwrap(), bytes);
    assert!(!target(root.path()).exists());
}
