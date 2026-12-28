//! Round-trip the stored delta after each real kernel step, not only a synthetic
//! field assignment. The changed-field assertion keeps scenario coverage honest.
use super::CheckpointDelta;
use crate::repository::{
    envelope::{Body, Envelope, Live, SCHEMA},
    file_codec,
    test_profile::TestProfile,
    Profile,
};
use crate::{checkpoint::*, conformance::calls, edits::*, policy::*, protocol::*};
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
/// The live image of a checkpoint at one revision of the session file.
fn envelope(cp: &Checkpoint, revision: u64) -> Envelope {
    Envelope {
        schema: SCHEMA,
        profile: TestProfile.format(),
        identity: "scope".into(),
        revision,
        changed_secs: revision,
        body: Body::Live(Box::new(Live {
            checkpoint: cp.clone().into(),
            display: TestProfile.metadata(cp).unwrap(),
        })),
    }
}
fn storage_roundtrip(before: &Checkpoint, after: &Checkpoint) {
    let make = envelope;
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
        t.admit(ControlKind::Steer(message(Role::User, text).into()));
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
            t.admit(ControlKind::FollowUp(
                message(Role::User, "continue after unknown").into(),
            ));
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
    t.admit(ControlKind::Steer(message(Role::User, text).into()));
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

/// Each step of a nested call changes its parent record. The stored delta and
/// the file codec must restore the nested records at each step.
#[test]
fn nested_call_steps_restore_through_the_stored_delta() {
    let mut t = Trace::new();
    t.admit(ControlKind::Steer(
        message(Role::User, "run the script").into(),
    ));
    let owner = t.step(Checkpoint::claim_owner);
    t.step(|cp| {
        cp.configure_run_limits(
            &owner,
            Limits {
                parallel: 2,
                ..Default::default()
            },
        )
    });
    let model = t.model(&owner);
    t.step(|cp| cp.model_result(&model, answer("script", 1)));
    let grant =
        |t: &mut Trace| calls::grant(t.step(|cp| cp.advance(&owner)), EffectClass::ReadOnly, true);
    let execute = |t: &mut Trace| {
        let Effect::Execute(dispatch) = t.step(|cp| cp.advance(&owner)) else {
            panic!("execute")
        };
        dispatch
    };
    let offer = grant(&mut t);
    t.step(|cp| cp.authorize(offer));
    let parent = execute(&mut t);
    let nest = |t: &mut Trace| {
        let made = t.step(|cp| {
            cp.nest_call(
                &parent,
                "read".into(),
                Arguments::Complete(json!({"path":"a.txt"})),
            )
        });
        assert!(matches!(made, NestedAdmission::Recorded(_)), "{made:?}");
    };
    // One nested call runs to its receipt.
    nest(&mut t);
    let offer = grant(&mut t);
    t.step(|cp| cp.authorize(offer));
    let first = execute(&mut t);
    t.step(|cp| {
        cp.tool_result(
            &first,
            ToolOutcome::Completed {
                value: json!("a large result that the record does not keep"),
                error: false,
                terminate: false,
            },
        )
    });
    // One nested call is denied, and one waits when the run is cancelled.
    nest(&mut t);
    let offer = grant(&mut t);
    t.step(|cp| cp.deny(&offer.authorization, &offer.policy_revision, "no".into()));
    nest(&mut t);
    let offer = grant(&mut t);
    t.step(|cp| cp.wait_approval(&offer.authorization, &offer.policy_revision));
    t.admit(ControlKind::Cancel);
    assert!(matches!(t.step(|cp| cp.advance(&owner)), Effect::Wait));
    assert!(t.step(|cp| cp.close_nested(&parent)));
    t.step(|cp| {
        cp.tool_result(
            &parent,
            ToolOutcome::Completed {
                value: json!("script result"),
                error: false,
                terminate: false,
            },
        )
    });
    let states: Vec<_> =
        t.cp.nested
            .iter()
            .map(|nested| match &nested.state {
                NestedState::Completed {
                    value: NestedValue::NotKept,
                    ..
                } => "done",
                NestedState::Suppressed(SuppressionCause::PolicyDenied(_)) => "denied",
                NestedState::Suppressed(SuppressionCause::Cancel(_)) => "cancelled",
                other => panic!("unexpected nested state {other:?}"),
            })
            .collect();
    assert_eq!(states, ["done", "denied", "cancelled"]);
    t.close(&owner);
    assert!(t.changed.contains("nested"));
}

/// The session file of one script that makes `n` nested calls. Each call has
/// arguments of the same size, as a write of a file has. The answer has two
/// numbers: the bytes that the commits of the nested calls append, and the
/// bytes that the end of the script appends. The end of the script writes
/// the result message with the list of the calls.
fn appended_bytes_for_nested_calls(n: usize) -> (usize, usize) {
    let grant = |effect| calls::grant(effect, EffectClass::NonIdempotent, true);
    let script = calls::call("call-0", "write", json!({"text":"script"}));
    let (mut cp, owner, parent) = calls::script_run(
        "lane",
        "scope",
        Limits::default(),
        script,
        EffectClass::NonIdempotent,
    );

    // The file: one snapshot, then one appended frame for each commit.
    let mut revision = 1;
    let mut stored = envelope(&cp, revision);
    let mut file = file_codec::snapshot(&stored, &TestProfile).unwrap();
    let snapshot_bytes = file.len();
    let mut commit = |cp: &Checkpoint| {
        let position = file_codec::Position {
            revision,
            snapshot_bytes,
            valid_bytes: file.len(),
        };
        revision += 1;
        let next = envelope(cp, revision);
        file.extend(file_codec::append(&stored, &next, position, &TestProfile).unwrap());
        stored = next;
        file.len()
    };
    // 2 KB of content in each call, and the same path length.
    let content = "x".repeat(2048);
    let mut after_calls = snapshot_bytes;
    for index in 0..n {
        let arguments =
            json!({"path": format!("src/module/file_{index:04}.rs"), "content": content});
        let made = cp
            .nest_call(&parent, "write".into(), Arguments::Complete(arguments))
            .unwrap();
        assert!(matches!(made, NestedAdmission::Recorded(_)));
        commit(&cp);
        let offer = grant(cp.advance(&owner).unwrap());
        commit(&cp);
        cp.authorize(offer).unwrap();
        commit(&cp);
        let Effect::Execute(dispatch) = cp.advance(&owner).unwrap() else {
            panic!("execute")
        };
        commit(&cp);
        let result = ToolOutcome::Completed {
            value: json!("written ".repeat(64)),
            error: false,
            terminate: false,
        };
        assert!(cp.tool_result(&dispatch, result).unwrap());
        after_calls = commit(&cp);
    }
    // The script ends, and the round pairs. One commit writes the result
    // message of the script with the list of its calls.
    assert!(cp
        .tool_result(&parent, calls::known(json!("script result")))
        .unwrap());
    commit(&cp);
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
    let after_end = commit(&cp);
    let message = cp.messages.iter().next_back().expect("the result message");
    assert_eq!(crate::protocol::nested_calls(message).unwrap().len(), n);
    // The file holds each nested record.
    let decoded = file_codec::decode(&file, &TestProfile).unwrap();
    assert_eq!(decoded.image, stored);
    assert_eq!(cp.nested.len(), n);
    (after_calls - snapshot_bytes, after_end - after_calls)
}

/// A change of one nested call writes one record. Thus the bytes that one
/// script appends grow with the number of its calls, and not with the square.
#[test]
fn the_bytes_that_nested_calls_append_grow_linearly() {
    let bytes: Vec<_> = [10, 100, 200]
        .into_iter()
        .map(|n| (n, appended_bytes_for_nested_calls(n)))
        .collect();
    let per_call: Vec<_> = bytes.iter().map(|(n, (calls, _))| calls / n).collect();
    println!("nested append bytes: {bytes:?}, for each call: {per_call:?}");
    // The cost for each call is the same for 10, 100, and 200 calls. The
    // identity of a call and the sequence numbers get a few digits longer.
    for cost in &per_call[1..] {
        let difference = cost.abs_diff(per_call[0]);
        assert!(
            difference * 100 < per_call[0],
            "the cost for each call changed: {per_call:?}"
        );
    }
    // Five commits for each call. The grant and the dispatch hold the call,
    // so three of them write the 2 KB of arguments twice.
    assert!(per_call[0] > 5 * 2048, "{per_call:?}");
    assert!(per_call[0] < 12 * 2048, "{per_call:?}");
    // The end of the script writes the list of the calls one time, in the
    // result message. The list has the 2 KB of arguments of each call one
    // time, so this part grows with the number of the calls too. The upper
    // limit fails if the end of the script writes the arguments two times.
    let listed: Vec<_> = bytes.iter().map(|(n, (_, end))| end / n).collect();
    println!("the end of the script, for each call: {listed:?}");
    for cost in &listed {
        assert!(*cost > 2048 && *cost < 2 * 2048, "{listed:?}");
    }
}
