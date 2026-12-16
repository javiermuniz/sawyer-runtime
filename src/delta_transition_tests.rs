//! Round-trip the stored delta after each real kernel step, not only a synthetic
//! field assignment. The changed-field assertion keeps scenario coverage honest.
use super::CheckpointDelta;
use crate::{checkpoint::*, edits::*, policy::*, protocol::*};
use proptest::prelude::*;
use serde_json::json;
use std::collections::BTreeSet;

struct Trace {
    cp: Checkpoint,
    changed: BTreeSet<String>,
}
impl Trace {
    fn new() -> Self {
        Self {
            cp: Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            changed: Default::default(),
        }
    }
    fn step<T>(&mut self, action: impl FnOnce(&mut Checkpoint) -> Result<T, Error>) -> T {
        let before = self.cp.clone();
        let result = action(&mut self.cp).unwrap();
        self.cp.validate().unwrap();
        if !self.cp.needs_recovery() && self.cp.retained_tool_rounds().is_none() {
            let mut recovered = self.cp.clone();
            recovered.recover().unwrap();
            let keep: BTreeSet<_> = recovered
                .tools
                .iter()
                .filter(|tool| {
                    !tool.paired
                        || !matches!(
                            tool.state,
                            ToolState::Done(ToolOutcome::Completed { .. })
                                | ToolState::Suppressed(_)
                        )
                })
                .map(|tool| tool.round)
                .collect();
            recovered.tools.retain(|tool| keep.contains(&tool.round));
            assert_eq!(
                self.cp, recovered,
                "clean-open predicate skipped a mutation"
            );
        }
        let delta = CheckpointDelta::between(&before, &self.cp).unwrap();
        let value = serde_json::to_value(&delta).unwrap();
        self.changed
            .extend(value.as_object().unwrap().keys().cloned());
        let read: CheckpointDelta = serde_json::from_value(value).unwrap();
        assert_eq!(
            read.apply(&before).unwrap(),
            self.cp,
            "a real step must restore every changed field"
        );
        storage_roundtrip(&before, &self.cp);
        result
    }
    fn admit(&mut self, kind: ControlKind) {
        self.step(|cp| {
            cp.admit(
                AdmittedControl {
                    id: Id(format!("control-{}", cp.next_control + 1)),
                    lane: cp.lane.clone(),
                    scope: cp.scope.clone(),
                    principal: "operator".into(),
                    kind,
                },
                Durability::RestartSafe,
            )
        });
    }
    fn model(&mut self, owner: &OwnerToken) -> OperationId {
        let Effect::Model { operation, .. } = self.step(|cp| cp.advance(owner)) else {
            panic!("model")
        };
        operation
    }
    fn close(&mut self, owner: &OwnerToken) {
        let effect = self.step(|cp| cp.advance(owner));
        assert!(
            matches!(effect, Effect::Finished(_)),
            "expected close, got {effect:?}; round {} limit {}",
            self.cp.rounds,
            self.cp.limits.rounds
        );
        self.step(|cp| cp.release_owner(owner));
    }
    fn edit(&mut self, kind: EditKind) {
        self.step(|cp| {
            cp.edit(
                AdmittedEdit {
                    lane: cp.lane.clone(),
                    scope: cp.scope.clone(),
                    principal: "operator".into(),
                    target: cp.edit_target(),
                    kind,
                    host: json!({"edited":true}).into(),
                },
                Durability::RestartSafe,
            )
        });
    }
}
fn storage_roundtrip(before: &Checkpoint, after: &Checkpoint) {
    use crate::repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        file_codec,
        test_profile::TestProfile,
        Profile,
    };
    let make = |cp: &Checkpoint, revision| Envelope {
        schema: SCHEMA,
        profile: TestProfile.format(),
        identity: "scope".into(),
        revision,
        changed_secs: revision,
        body: Body::Live(Box::new(Live {
            checkpoint: cp.clone().into(),
            display: TestProfile.metadata(cp).unwrap(),
        })),
    };
    let first = make(before, 1);
    let expected = make(after, 2);
    let mut bytes = file_codec::snapshot(&first, &TestProfile).unwrap();
    let position = file_codec::Position {
        revision: 1,
        snapshot_bytes: bytes.len(),
        valid_bytes: bytes.len(),
    };
    bytes.extend(file_codec::append(&first, &expected, position, &TestProfile).unwrap());
    assert_eq!(
        file_codec::decode(&bytes, &TestProfile).unwrap().image,
        expected
    );
    assert_eq!(
        file_codec::decode_reader(std::io::Cursor::new(&bytes), &TestProfile)
            .unwrap()
            .image,
        expected
    );
}
fn message(role: Role, text: &str) -> Message {
    Message {
        id: Id("message".into()),
        role,
        content: vec![Content::Text(text.into())],
        metadata: Default::default(),
    }
}
fn answer(text: &str, calls: usize) -> ModelResult {
    let mut message = message(Role::Assistant, text);
    message.content.extend((0..calls).map(|index| {
        Content::ToolCall(Call {
            id: Id(format!("call-{index}")),
            name: "write".into(),
            arguments: Arguments::Complete(json!({"text":text})),
            metadata: Default::default(),
        })
    }));
    ModelResult {
        message,
        truncated: false,
        usage: json!({"tokens":3}),
    }
}
fn exercise(text: &str, batch: usize) -> BTreeSet<String> {
    let mut all = BTreeSet::new();
    // Complete, stopped/unknown, and bounded tool rounds, including pause and
    // a policy revision while exact tool authorization is still pending.
    for mode in 0..3 {
        let mut t = Trace::new();
        t.step(|cp| {
            cp.configure_execution_policy(ExecutionPolicy {
                successor: SuccessorPolicy {
                    fresh_budget: true,
                    unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
                },
                ..Default::default()
            })
        });
        t.admit(ControlKind::Steer(message(Role::User, text)));
        let mut owner = t.step(Checkpoint::claim_owner);
        t.step(|cp| {
            cp.configure_run_limits(
                &owner,
                Limits {
                    rounds: if mode == 2 { 1 } else { 5 },
                    parallel: batch,
                    ..Default::default()
                },
            )
        });
        let model = t.model(&owner);
        t.step(|cp| cp.model_result(&model, answer(text, batch)));
        t.admit(ControlKind::Pause);
        assert!(matches!(t.step(|cp| cp.advance(&owner)), Effect::Wait));
        t.admit(ControlKind::Resume);
        t.step(|cp| cp.change_policy_revision("new-policy".into()));
        for _ in 0..batch {
            let Effect::Authorize {
                run,
                round,
                epoch,
                scope,
                call,
                operation,
                policy_revision,
            } = t.step(|cp| cp.advance(&owner))
            else {
                panic!("authorize")
            };
            t.step(|cp| {
                cp.authorize(Grant {
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    authorization: operation,
                    policy_revision,
                    effect: EffectClass::NonIdempotent,
                    parallel: false,
                    host: json!({"granted":true}),
                })
            });
            let Effect::Execute(dispatch) = t.step(|cp| cp.advance(&owner)) else {
                panic!("execute")
            };
            if mode == 1 {
                t.admit(ControlKind::Cancel);
                t.step(|cp| {
                    cp.tool_result(
                        &dispatch,
                        ToolOutcome::Uncertain {
                            reason: "stopped with an external operation still running".into(),
                        },
                    )
                });
                break;
            }
            t.step(|cp| {
                cp.tool_result(
                    &dispatch,
                    ToolOutcome::Completed {
                        value: json!(text),
                        error: false,
                        terminate: false,
                    },
                )
            });
        }
        if mode == 0 {
            let model = t.model(&owner);
            t.step(|cp| cp.model_result(&model, answer(text, 0)));
        }
        t.close(&owner);
        if mode == 1 {
            t.admit(ControlKind::FollowUp(message(
                Role::User,
                "continue after unknown",
            )));
            owner = t.step(Checkpoint::claim_owner);
            assert!(t.step(|cp| cp.start_successor(&mut owner)));
            let model = t.model(&owner);
            t.step(|cp| cp.model_result(&model, answer(text, 0)));
            t.close(&owner);
            t.edit(EditKind::erase());
        } else if mode == 0 {
            t.edit(EditKind::Retract {
                settings: json!({"model":"fixture"}),
            });
            owner = t.step(Checkpoint::claim_owner);
            assert!(t.step(|cp| cp.start_successor(&mut owner)));
            let model = t.model(&owner);
            t.step(|cp| cp.model_result(&model, answer(text, 0)));
            t.close(&owner);
            t.edit(EditKind::erase());
        }
        all.extend(t.changed);
    }
    // Preserve a partial reply and its pending projection, then Stop and clear.
    let mut t = Trace::new();
    t.admit(ControlKind::Steer(message(Role::User, text)));
    let owner = t.step(Checkpoint::claim_owner);
    let model = t.model(&owner);
    let Some(Effect::ResolveStream { operation, .. }) = t.step(|cp| {
        cp.model_failure(
            &model,
            ModelFailure {
                message: "stream lost".into(),
                transient: true,
                output_started: true,
                partial: Some(message(Role::Assistant, text)),
                reset_supported: false,
                retry_after_ms: 0,
            },
        )
    }) else {
        panic!("resolve partial")
    };
    t.step(|cp| cp.stream_resolved(&operation));
    t.admit(ControlKind::Cancel);
    t.close(&owner);
    t.edit(EditKind::erase());
    all.extend(t.changed);
    all
}
#[test]
fn real_steps_change_every_previously_uncovered_delta_field() {
    let fields = exercise("visible text", 2);
    for name in [
        "tools",
        "run",
        "input_turns",
        "interrupted",
        "pending_interruption",
        "cancel_requested",
        "paused",
        "limits",
        "execution_policy",
        "policy_revision",
        "retry_context",
        "dispatched",
        "budget_blocked",
        "budget_reason",
        "erased_unknown",
        "unknown_archive",
    ] {
        assert!(
            fields.contains(name),
            "scenario must actually change {name}"
        );
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_real_kernel_steps_restore_every_field(text in "[^\\x00]{1,60}", batch in 1usize..4) {
        exercise(&text,batch);
    }
}
