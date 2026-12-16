use super::*;
use crate::repository::{test_profile::TestProfile, JsonLegacySource, LegacySource, Profile};
use crate::{
    edits::{AdmittedEdit, EditKind},
    protocol::*,
};
use serde_json::Value;
use std::sync::Arc;

fn checkpoint() -> Checkpoint {
    Checkpoint::new_closed(
        Id("lane".into()),
        "test:chat".into(),
        vec![Message {
            id: Id("message".into()),
            role: Role::User,
            content: vec![Content::Text("retained history".into())],
            metadata: Default::default(),
        }],
        Limits::default(),
    )
}
fn state(mode: Mode) -> State {
    let cp = checkpoint();
    let image = match mode {
        Mode::Ready => Some(Envelope {
            changed_secs: 0,
            schema: SCHEMA,
            profile: TestProfile.format(),
            identity: "chat".into(),
            revision: 1,
            body: Body::Live(Box::new(Live {
                display: TestProfile.metadata(&cp).unwrap(),
                checkpoint: cp.clone().into(),
            })),
        }),
        Mode::Deleted => Some(Envelope {
            changed_secs: 0,
            schema: SCHEMA,
            profile: TestProfile.format(),
            identity: "chat".into(),
            revision: 1,
            body: Body::Deleted(Audit::default()),
        }),
        _ => None,
    };
    let image = if mode == Mode::InvalidImage {
        Err("corrupt".into())
    } else {
        Ok(image)
    };
    let legacy = (mode == Mode::Legacy).then(|| {
        let source: Arc<dyn LegacySource> = Arc::new(JsonLegacySource {
            value: serde_json::to_value(&cp).unwrap(),
            complete: true,
        });
        Ok(source)
    });
    let result = State::open("chat".into(), image, legacy, false, false, &TestProfile);
    assert_eq!(result.mode, mode);
    result
}
fn saved(s: &State) -> Checkpoint {
    let Body::Live(live) = &s.image.as_ref().unwrap().body else {
        panic!("live")
    };
    live.checkpoint.clone().into_inner()
}

struct RefuseCommit;
impl Profile for RefuseCommit {
    fn format(&self) -> crate::repository::Format {
        TestProfile.format()
    }
    fn validate_checkpoint(&self, c: &Checkpoint, id: &str) -> Result<(), String> {
        TestProfile.validate_checkpoint(c, id)
    }
    fn validate_commit(
        &self,
        _: Option<&Checkpoint>,
        _: &Checkpoint,
        _: &str,
    ) -> Result<(), String> {
        Err("consumer refused candidate".into())
    }
    fn metadata(&self, c: &Checkpoint) -> Result<Value, String> {
        TestProfile.metadata(c)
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
fn consumer_refusal_precedes_create_import_and_commit_staging() {
    fn image(s: &State) -> Value {
        let legacy = s.legacy.as_ref().map(|entry| match entry {
            Ok(source) => Ok(source
                .as_any()
                .downcast_ref::<JsonLegacySource>()
                .map(|json| json.value.clone())),
            Err(error) => Err(error.to_string()),
        });
        let pending = s.pending.as_ref().map(|p| {
            let kind = match p.kind {
                WriteKind::Unplanned => "unplanned",
                WriteKind::Replace => "replace",
                WriteKind::Append => "append",
            };
            serde_json::json!({
                "image": p.image,
                "count": p.count.map(|c| (c.rule, c.value)),
                "erasing": p.erasing,
                "kind": kind,
            })
        });
        serde_json::json!({
            "identity": s.identity,
            "image": s.image,
            "mode": format!("{:?}", s.mode),
            "source_clean": s.source_clean,
            "temps_clean": s.temps_clean,
            "problem": s.problem,
            "legacy": legacy,
            "pending": pending,
        })
    }
    fn plan(plan: CommitPlan) -> Value {
        match plan {
            CommitPlan::Replace(bytes) => serde_json::json!({"replace":bytes}),
            CommitPlan::Append { expected, bytes } => {
                serde_json::json!({"append":bytes,"revision":expected.revision,"valid":expected.valid_bytes,"snapshot":expected.snapshot_bytes})
            }
        }
    }
    for mode in [Mode::Absent, Mode::Legacy, Mode::Ready] {
        for already_pending in [false, true] {
            let mut s = state(mode);
            let stage = |s: &mut State, profile: &dyn Profile| match mode {
                Mode::Absent => s.stage_create(checkpoint(), profile),
                Mode::Legacy => s.stage_import(checkpoint(), profile),
                Mode::Ready => s.stage_checkpoint(checkpoint(), profile),
                _ => unreachable!(),
            };
            let position = (mode == Mode::Ready).then_some(Position {
                revision: 1,
                snapshot_bytes: 1024,
                valid_bytes: 1024,
            });
            let pending_before = if already_pending {
                stage(&mut s, &TestProfile).unwrap();
                Some(plan(s.pending_plan(position, &TestProfile, 0).unwrap()))
            } else {
                None
            };
            let before = image(&s);
            let error = stage(&mut s, &RefuseCommit).unwrap_err();
            if !already_pending {
                assert!(
                    error.to_string().contains("consumer refused candidate"),
                    "{error}"
                );
            }
            assert_eq!(image(&s), before);
            // With a preexisting pending frame, available() refuses even before
            // the consumer callback. Neither refusal may discard the old plan.
            if let Some(pending) = pending_before {
                assert_eq!(
                    plan(s.pending_plan(position, &TestProfile, 0).unwrap()),
                    pending
                );
            } else {
                assert!(s.pending_image().is_none());
            }
            assert_eq!(image(&s), before);
        }
    }
}

#[test]
fn legacy_source_cannot_be_cleaned_before_its_import_commits() {
    let mut s = state(Mode::Legacy);
    assert!(s.may_clean_source().is_err());
    let cp = TestProfile
        .checkpoint_for_legacy(s.legacy().unwrap().unwrap().as_ref())
        .unwrap();
    s.stage_import(cp, &TestProfile).unwrap();
    assert!(
        s.may_clean_source().is_err(),
        "a staged image is not durable"
    );
    s.complete(Ok(())).unwrap();
    assert!(s.may_clean_source().is_ok());
}

#[test]
fn failed_source_or_temporary_cleanup_cannot_authorize_an_erasing_commit() {
    for source in [false, true] {
        let mut s = state(Mode::Ready);
        s.source_clean = !source;
        s.temps_clean = source;
        let failure = Err("cleanup failed".into());
        if source {
            s.cleaned_source(&failure);
        } else {
            s.cleaned_temps(&failure);
        }
        assert_eq!(s.source_clean, !source);
        assert_eq!(s.temps_clean, source);
        assert!(s.stage_delete(None, &TestProfile).is_err());
        let mut cleared = saved(&s);
        let edit = AdmittedEdit {
            lane: cleared.lane.clone(),
            scope: cleared.scope.clone(),
            target: cleared.edit_target(),
            kind: EditKind::erase(),
            principal: "operator".into(),
            host: cleared.host.clone(),
        };
        cleared.edit(edit, Durability::RestartSafe).unwrap();
        assert!(s.stage_checkpoint(cleared.clone(), &TestProfile).is_err());
        assert!(s.pending.is_none());
        s.cleaned_source(&Ok(()));
        s.cleaned_temps(&Ok(()));
        s.stage_checkpoint(cleared, &TestProfile).unwrap();
    }
}

#[test]
fn checkpoint_and_delete_refuse_foreign_lane_or_scope_without_staging() {
    for lane in [false, true] {
        let mut s = state(Mode::Ready);
        let before = s.image.clone();
        let mut foreign = saved(&s);
        if lane {
            foreign.lane.0.push_str("-foreign");
        } else {
            foreign.scope.push_str("-foreign");
        }
        foreign.validate().unwrap();
        assert!(s.stage_checkpoint(foreign.clone(), &TestProfile).is_err());
        assert!(s.stage_delete(Some(&foreign), &TestProfile).is_err());
        assert!(s.pending.is_none());
        assert_eq!(s.image, before);
    }
}

#[test]
fn image_identity_must_match_the_opened_chat_even_when_its_body_is_valid() {
    let original = state(Mode::Ready);
    let image = original.image.unwrap();
    image.validate(&TestProfile).unwrap();
    let foreign = State::open(
        "another-chat".into(),
        Ok(Some(image)),
        None,
        false,
        false,
        &TestProfile,
    );
    assert_eq!(foreign.mode, Mode::InvalidImage);
    assert!(foreign.image.is_none());
    assert!(foreign.problem.unwrap().contains("identity"));
}

#[test]
fn unchanged_erase_requires_an_absent_or_deleted_chat_and_complete_cleanup() {
    for mode in [
        Mode::Absent,
        Mode::Legacy,
        Mode::Ready,
        Mode::InvalidImage,
        Mode::Deleted,
    ] {
        for delete in [false, true] {
            let mut s = state(mode);
            let permitted = mode == Mode::Absent || (delete && mode == Mode::Deleted);
            assert_eq!(s.unchanged_erase(delete).is_ok(), permitted);
            for source in [false, true] {
                s.source_clean = !source;
                s.temps_clean = source;
                assert!(s.unchanged_erase(delete).is_err());
            }
        }
    }
}

#[test]
fn absent_and_deleted_chats_cannot_stage_another_delete_image() {
    for mode in [Mode::Absent, Mode::Deleted] {
        let mut s = state(mode);
        let before = s.image.clone();
        assert!(s.stage_delete(None, &TestProfile).is_err());
        assert!(s.pending.is_none());
        assert_eq!(s.image, before);
    }
}

fn import_only_state(mode: Mode) -> State {
    use crate::repository::import_test_profile::{ImportFault, ImportProfile};
    let profile = ImportProfile(ImportFault::None);
    let original = state(mode);
    let image = if mode == Mode::InvalidImage {
        Err("corrupt".into())
    } else {
        Ok(original.image)
    };
    let legacy = (mode == Mode::Legacy)
        .then(|| profile.decode_legacy_source(&serde_json::to_vec(&checkpoint()).unwrap(), "chat"));
    let result = State::open("chat".into(), image, legacy, true, false, &profile);
    assert_eq!(result.mode, mode);
    assert!(
        result.source_clean,
        "retention has no later cleanup obligation"
    );
    result
}

#[test]
fn import_only_policy_refuses_erasing_checkpoint_before_staging() {
    use crate::repository::import_test_profile::{ImportFault, ImportProfile};
    let mut s = import_only_state(Mode::Ready);
    let before = s.image.clone();
    let mut cleared = saved(&s);
    let edit = AdmittedEdit {
        lane: cleared.lane.clone(),
        scope: cleared.scope.clone(),
        target: cleared.edit_target(),
        kind: EditKind::erase(),
        principal: "operator".into(),
        host: cleared.host.clone(),
    };
    cleared.edit(edit, Durability::RestartSafe).unwrap();
    assert!(
        s.stage_checkpoint(cleared, &ImportProfile(ImportFault::None))
            .is_err(),
        "erasing checkpoint admitted while legacy history is retained"
    );
    assert!(s.pending_image().is_none());
    assert_eq!(s.image, before);
}

#[test]
fn import_only_policy_refuses_live_legacy_and_broken_delete() {
    use crate::repository::import_test_profile::{ImportFault, ImportProfile};
    for mode in [Mode::Ready, Mode::Legacy, Mode::InvalidImage] {
        let mut s = import_only_state(mode);
        let before = s.image.clone();
        assert!(
            s.stage_delete(None, &ImportProfile(ImportFault::None))
                .is_err(),
            "delete admitted for retained history in {mode:?}"
        );
        assert!(s.pending_image().is_none());
        assert_eq!(s.image, before);
        assert_eq!(s.mode, mode);
    }
}

#[test]
fn import_only_policy_refuses_unchanged_erase_and_delete() {
    for mode in [Mode::Absent, Mode::Deleted] {
        let s = import_only_state(mode);
        for delete in [false, true] {
            assert!(
                s.unchanged_erase(delete).is_err(),
                "unchanged erase/delete admitted in {mode:?}"
            );
            assert!(s.pending_image().is_none());
        }
    }
}

#[test]
fn append_choice_uses_the_byte_threshold_and_forces_history_and_header_replacement() {
    let initial = state(Mode::Ready);
    let old = initial.image.as_ref().unwrap();
    let mut next = old.clone();
    next.revision += 1;
    let position = Position {
        revision: old.revision,
        snapshot_bytes: 100,
        valid_bytes: 200,
    };
    assert!(
        append_allowed(old, &next, position),
        "equal tail size still appends"
    );
    assert!(!append_allowed(
        old,
        &next,
        Position {
            valid_bytes: 201,
            ..position
        }
    ));
    for disposition in [
        crate::protocol::HistoryDisposition::Erase,
        crate::protocol::HistoryDisposition::Preserve,
    ] {
        let kind = EventKind::HistoryEdited {
            kind: crate::protocol::HistoryEdit::Clear(disposition),
            retained: 0,
        };
        let mut changed = next.clone();
        let Body::Live(live) = &mut changed.body else {
            unreachable!()
        };
        live.checkpoint.next_event += 1;
        let event = crate::protocol::Event {
            sequence: live.checkpoint.next_event,
            run: live.checkpoint.run,
            epoch: live.checkpoint.epoch,
            kind,
        };
        live.checkpoint.events.push(event);
        assert!(!append_allowed(old, &changed, position));
        // An ordinary commit after the edit does not repeat its snapshot.
        let mut later = changed.clone();
        later.revision += 1;
        assert!(append_allowed(
            &changed,
            &later,
            Position {
                revision: changed.revision,
                ..position
            }
        ));
    }
    let Body::Live(live) = &mut next.body else {
        unreachable!()
    };
    *live.checkpoint.host.inline_mut("header").unwrap() = serde_json::json!("explicit edit");
    assert!(!append_allowed(old, &next, position));
}

#[test]
fn compaction_cadence_only_uses_new_successful_context_results() {
    use crate::repository::import_test_profile::{ImportFault, ImportProfile};
    let profile = ImportProfile(ImportFault::None);
    let old = state(Mode::Ready).image.unwrap();
    for (kind, _) in timestamp_events() {
        let replace = match kind {
            EventKind::ContextResult {
                answer: crate::context::ContextAnswer::Compacted { .. },
                ..
            } => true,
            EventKind::ContextIntent { .. }
            | EventKind::ContextFailed { .. }
            | EventKind::ContextResult { .. }
            | EventKind::Finished(_) => false,
            _ => continue,
        };
        let mut next = old.clone();
        next.revision += 1;
        let Body::Live(live) = &mut next.body else {
            unreachable!()
        };
        live.checkpoint.event(kind.clone());
        live.checkpoint.event(EventKind::Paused);
        for valid_bytes in [100, 100_000] {
            let pos = Position {
                revision: old.revision,
                snapshot_bytes: 100,
                valid_bytes,
            };
            assert_eq!(
                super::append_allowed(&old, &next, pos, &profile),
                !replace,
                "{kind:?}"
            );
            let mut later = next.clone();
            later.revision += 1;
            assert!(super::append_allowed(
                &next,
                &later,
                Position {
                    revision: next.revision,
                    ..pos
                },
                &profile
            ));
        }
    }
}

#[test]
fn every_finished_reason_appends_below_tail_limit() {
    for terminal in [
        Terminal::Completed,
        Terminal::Cancelled,
        Terminal::Budget,
        Terminal::Failed("known model failure".into()),
    ] {
        let initial = state(Mode::Ready);
        let old = initial.image.as_ref().unwrap();
        let mut closed = old.clone();
        closed.revision += 1;
        let Body::Live(live) = &mut closed.body else {
            panic!("live")
        };
        live.checkpoint.next_event += 1;
        let event = Event {
            sequence: live.checkpoint.next_event,
            run: live.checkpoint.run,
            epoch: live.checkpoint.epoch,
            kind: EventKind::Finished(terminal.clone()),
        };
        live.checkpoint.events.push(event);
        let position = Position {
            revision: old.revision,
            snapshot_bytes: 1024,
            valid_bytes: 1024,
        };
        assert!(append_allowed(old, &closed, position), "{terminal:?}");
        let mut after_close = closed.clone();
        after_close.revision += 1;
        assert!(append_allowed(
            &closed,
            &after_close,
            Position {
                revision: closed.revision,
                ..position
            }
        ));
    }
}

#[test]
fn an_uncertified_revision_fences_instead_of_replacing_over_it() {
    let mut s = state(Mode::Ready);
    s.stage_checkpoint(saved(&s), &TestProfile).unwrap();
    assert!(s
        .pending_plan(
            Some(Position {
                revision: 99,
                snapshot_bytes: 100,
                valid_bytes: 100
            }),
            &TestProfile,
            0
        )
        .is_err());
    assert_eq!(s.mode, Mode::Fenced);
    assert!(s.available().is_err());
}

fn append_allowed(old: &Envelope, next: &Envelope, position: Position) -> bool {
    super::append_allowed(old, next, position, &TestProfile)
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(128))]
    #[test]
    fn prop_new_events_matches_sequence_filter_after_prefix_pruning(
        old_count in 0usize..500,
        new_count in 0usize..30,
        pruning in 1usize..9,
    ) {
        let mut before = checkpoint();
        before.events = (1..=old_count).map(|i| Event {
            sequence: i as u64 * 2, run: 0, epoch: 0,
            kind: EventKind::PolicyChanged { revision: "policy".into() },
        }).collect();
        before.next_event = old_count as u64 * 2;
        let mut after = before.clone();
        after.events.retain(|event| !(event.sequence as usize).is_multiple_of(pruning));
        for i in 1..=new_count {
            after.events.push(Event { sequence: before.next_event + i as u64 * 2,
                run: 0, epoch: 0, kind: EventKind::Paused });
        }
        after.next_event = before.next_event + new_count as u64 * 2;
        let expected: Vec<_> = after.events.iter()
            .filter(|event| event.sequence > before.next_event)
            .map(|event| event.sequence).collect();
        let mut actual: Vec<_> = new_events(&before, &after).map(|event| event.sequence).collect();
        actual.reverse();
        proptest::prop_assert_eq!(actual, expected);
    }
}

// Pure classifier inputs intentionally include isolated events without the
// rest of their admission audit. Native tests below exercise valid commits.
fn stage_timestamp_fixture(s: &mut State, cp: Checkpoint) {
    let mut image = s.image.clone().unwrap();
    let Body::Live(live) = &mut image.body else {
        panic!("live")
    };
    live.checkpoint = cp.into();
    s.pending = Some(PendingWrite::new(image, false));
}

// The oracle table names every event kind independently of the selector match.
fn timestamp_events() -> Vec<(EventKind, bool)> {
    use crate::context::{ContextAnswer, ContextRequest};
    let id = Id("event".into());
    let operation = OperationId {
        lane: Id("lane".into()),
        owner: 1,
        run: 1,
        sequence: 1,
    };
    let request = ContextRequest {
        operation: operation.clone(),
        length: 1,
        frontier: 1,
        overflow: false,
        finishing: false,
        start: 0,
        summary: Default::default(),
    };
    let dismissal = DismissalRecord {
        id: id.clone(),
        principal: "user".into(),
        scope: "test:chat".into(),
        reason: "dismiss".into(),
        receipt: Receipt {
            id: id.clone(),
            admission_run: 1,
            closed: true,
            run: 1,
            sequence: 1,
            applied: false,
            durability: Durability::RestartSafe,
        },
    };
    let dispatch = Dispatch {
        operation: operation.clone(),
        grant: Grant {
            authorization: operation.clone(),
            run: 1,
            round: 1,
            epoch: 1,
            scope: "test:chat".into(),
            policy_revision: "1".into(),
            call: Call {
                id: id.clone(),
                name: "tool".into(),
                arguments: Arguments::Complete(serde_json::json!({})),
                metadata: Default::default(),
            },
            effect: EffectClass::ReadOnly,
            parallel: false,
            host: Value::Null,
        },
    };
    vec![
        (
            EventKind::ContextIntent {
                request: request.clone(),
            },
            false,
        ),
        (
            EventKind::ContextResult {
                request: request.clone(),
                answer: ContextAnswer::Unchanged,
            },
            false,
        ),
        (
            EventKind::ContextResult {
                request: request.clone(),
                answer: ContextAnswer::RequestOnly { cut: 1 },
            },
            false,
        ),
        (
            EventKind::ContextResult {
                request: request.clone(),
                answer: ContextAnswer::Compacted {
                    start: 0,
                    cut: 1,
                    summary: vec![],
                },
            },
            true,
        ),
        (
            EventKind::ContextFailed {
                request,
                reason: "failed".into(),
                continue_on_failure: true,
            },
            false,
        ),
        (
            EventKind::Accepted {
                id: id.clone(),
                run: 1,
                sequence: 1,
            },
            false,
        ),
        (
            EventKind::Transferred {
                id: id.clone(),
                from: 1,
                to: 2,
            },
            false,
        ),
        (
            EventKind::Applied {
                id: id.clone(),
                sequence: 1,
            },
            false,
        ),
        (
            EventKind::ModelIntent {
                operation: operation.clone(),
                round: 1,
                attempt: 1,
            },
            false,
        ),
        (
            EventKind::ModelResult {
                operation: operation.clone(),
                round: 1,
                usage: Value::Null,
            },
            false,
        ),
        (
            EventKind::ModelOverflow {
                operation: operation.clone(),
                round: 1,
                message: "overflow".into(),
            },
            false,
        ),
        (
            EventKind::ModelRetry {
                operation: operation.clone(),
                round: 1,
                delay_ms: 0,
                reset_partial: false,
                message: "retry".into(),
            },
            false,
        ),
        (
            EventKind::ToolIntent {
                operation: operation.clone(),
                round: 1,
                call: id.clone(),
                parent: None,
            },
            false,
        ),
        (
            EventKind::ToolResult {
                operation: operation.clone(),
                round: 1,
                call: id.clone(),
                parent: None,
            },
            false,
        ),
        (
            EventKind::Suppressed {
                call: id.clone(),
                reason: crate::protocol::SuppressionCause::PolicyDenied("suppressed".into()),
                parent: None,
            },
            false,
        ),
        (
            EventKind::ApprovalWaiting {
                call: id.clone(),
                parent: Some(Id("parent".into())),
            },
            false,
        ),
        (
            EventKind::PolicyChanged {
                revision: "2".into(),
            },
            false,
        ),
        (
            EventKind::AuthorizationIntent {
                operation: operation.clone(),
                call: id.clone(),
                policy_revision: "2".into(),
                parent: None,
            },
            false,
        ),
        (
            EventKind::AuthorizationAnswered {
                operation: operation.clone(),
                policy_revision: "2".into(),
                answer: AuthorizationAnswer::Granted,
            },
            false,
        ),
        (
            EventKind::RecoveryRequired {
                call: id.clone(),
                dispatch: Box::new(dispatch),
                reason: "lost".into(),
                parent: None,
            },
            false,
        ),
        (
            EventKind::StreamResolutionIntent {
                operation: operation.clone(),
                model: operation.clone(),
                resolution: StreamResolution::Keep,
            },
            false,
        ),
        (
            EventKind::StreamResolved {
                operation: operation.clone(),
                model: operation,
                resolution: StreamResolution::Keep,
            },
            false,
        ),
        (EventKind::ControlClosed { id: id.clone() }, false),
        (EventKind::ControlDismissed(dismissal.clone()), false),
        (
            EventKind::BudgetExhausted {
                reason: BudgetReason::ModelRounds,
            },
            false,
        ),
        (
            EventKind::BudgetRenewed(BudgetRenewal {
                id: id.clone(),
                principal: "user".into(),
                reason: "continue".into(),
                limits: Limits::default(),
            }),
            false,
        ),
        (
            EventKind::ErasedBudgetRenewal {
                id,
                principal: "user".into(),
            },
            false,
        ),
        (EventKind::ErasedDismissal(dismissal), false),
        (
            EventKind::HistoryEdited {
                kind: HistoryEdit::Clear(HistoryDisposition::Erase),
                retained: 0,
            },
            true,
        ),
        (
            EventKind::HistoryEdited {
                kind: HistoryEdit::Clear(HistoryDisposition::Preserve),
                retained: 0,
            },
            true,
        ),
        (
            EventKind::HistoryEdited {
                kind: HistoryEdit::Retract,
                retained: 0,
            },
            true,
        ),
        (EventKind::Paused, false),
        (EventKind::Finished(Terminal::Completed), false),
        (EventKind::Finished(Terminal::Cancelled), false),
        (EventKind::Finished(Terminal::Budget), false),
        (
            EventKind::Finished(Terminal::Failed("failure".into())),
            false,
        ),
    ]
}
#[test]
fn timestamp_event_table_and_every_message_role() {
    for (event, expected) in timestamp_events() {
        assert_eq!(changes_conversation(&event), expected, "{event:?}");
        for role in [Role::System, Role::User, Role::Assistant, Role::Tool] {
            let mut s = state(Mode::Ready);
            s.image.as_mut().unwrap().changed_secs = 42;
            let mut cp = saved(&s);
            cp.event(event.clone());
            stage_timestamp_fixture(&mut s, cp.clone());
            assert_eq!(
                s.timestamp_choice().unwrap(),
                if expected {
                    TimestampChoice::Update
                } else {
                    TimestampChoice::Keep(42)
                }
            );
            let mut message = checkpoint().messages[0].clone();
            message.role = role;
            cp.messages.push(message);
            stage_timestamp_fixture(&mut s, cp);
            assert_eq!(s.timestamp_choice().unwrap(), TimestampChoice::Update);
        }
    }
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(128))]
    #[test]
    fn prop_timestamp_mixed_commits_ignore_old_events_and_keep_content_time(
        prior in proptest::prelude::any::<u64>(),
        indices in proptest::collection::vec(0usize..36, 0..30),
        added in 0usize..5, prune in proptest::prelude::any::<bool>()
    ) {
        let table = timestamp_events();
        let mut s = state(Mode::Ready);
        let mut before = saved(&s);
        before.event(EventKind::HistoryEdited { kind: HistoryEdit::Retract, retained: 1 });
        let mut old = s.live(before.clone().into(), &TestProfile).unwrap();
        old.changed_secs = prior;
        s.image = Some(old);
        let mut next = before.clone();
        if prune { next.events.clear(); }
        for index in &indices { next.event(table[*index].0.clone()); }
        for _ in 0..added { next.messages.push(before.messages[0].clone()); }
        let expected = added > 0 || indices.iter().any(|i| table[*i].1);
        stage_timestamp_fixture(&mut s, next);
        proptest::prop_assert_eq!(s.timestamp_choice().unwrap(), if expected {TimestampChoice::Update} else {TimestampChoice::Keep(prior)});
        proptest::prop_assert_eq!(s.image.as_ref().unwrap().changed_secs, prior);
    }
}

#[test]
fn create_import_stamp_and_tombstones_keep_or_use_zero() {
    for mode in [Mode::Absent, Mode::Legacy] {
        let mut s = state(mode);
        if mode == Mode::Absent {
            s.stage_create(checkpoint(), &TestProfile).unwrap();
        } else {
            s.stage_import(checkpoint(), &TestProfile).unwrap();
        }
        assert_eq!(s.timestamp_choice().unwrap(), TimestampChoice::Update);
    }
    for mode in [Mode::Ready, Mode::Legacy, Mode::InvalidImage] {
        let mut s = state(mode);
        if let Some(image) = s.image.as_mut() {
            image.changed_secs = 42;
        }
        s.stage_delete(None, &TestProfile).unwrap();
        assert_eq!(
            s.timestamp_choice().unwrap(),
            TimestampChoice::Keep(if mode == Mode::Ready { 42 } else { 0 })
        );
    }
}

#[test]
fn both_plan_encodings_use_the_selected_time_not_the_staged_placeholder() {
    for append in [false, true] {
        let mut s = state(Mode::Ready);
        let old = s.image.clone().unwrap();
        let base = old.encode(&TestProfile).unwrap();
        let decoded = file_codec::decode(&base, &TestProfile).unwrap();
        let mut cp = saved(&s);
        cp.messages.push(cp.messages[0].clone());
        s.stage_checkpoint(cp, &TestProfile).unwrap();
        assert_eq!(s.pending_image().unwrap().changed_secs, 0);
        let selected = 12345;
        let plan = s
            .pending_plan(append.then_some(decoded.position), &TestProfile, selected)
            .unwrap();
        let bytes = match plan {
            CommitPlan::Replace(bytes) => {
                assert!(!append);
                bytes
            }
            CommitPlan::Append { bytes, .. } => {
                assert!(append);
                [base, bytes].concat()
            }
        };
        assert_eq!(
            file_codec::decode(&bytes, &TestProfile)
                .unwrap()
                .image
                .changed_secs,
            selected
        );
        assert_eq!(s.image.as_ref().unwrap().changed_secs, 0);
        s.complete(Ok(())).unwrap();
        assert_eq!(s.image.as_ref().unwrap().changed_secs, selected);
    }
}

#[derive(Default)]
struct CountProfile {
    calls: std::sync::Mutex<Vec<Option<FooterCount>>>,
    refuse: std::sync::atomic::AtomicBool,
    bad_header: std::sync::atomic::AtomicBool,
}
impl Profile for CountProfile {
    fn format(&self) -> crate::repository::Format {
        TestProfile.format()
    }
    fn validate_checkpoint(&self, c: &Checkpoint, id: &str) -> Result<(), String> {
        TestProfile.validate_checkpoint(c, id)
    }
    fn footer_count(
        &self,
        before: Option<(&Checkpoint, FooterCount)>,
        after: &Checkpoint,
    ) -> Result<FooterCount, String> {
        if let Some((checkpoint, count)) = before {
            assert_eq!(count.rule, 41);
            assert_eq!(count.value, checkpoint.messages.len() as u64);
        }
        self.calls
            .lock()
            .unwrap()
            .push(before.map(|(_, count)| count));
        if self.refuse.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("count refused".into());
        }
        Ok(FooterCount {
            rule: 41,
            value: after.messages.len() as u64,
        })
    }
    fn metadata(&self, c: &Checkpoint) -> Result<Value, String> {
        TestProfile.metadata(c)
    }
    fn validate_metadata(&self, v: &Value, id: &str) -> Result<(), String> {
        TestProfile.validate_metadata(v, id)
    }
    fn list_metadata(&self, v: &Value) -> Result<Value, String> {
        if self.bad_header.load(std::sync::atomic::Ordering::SeqCst) {
            return Err("header refused".into());
        }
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
fn footer_count_cache_follows_only_successful_receipts_and_discards_failed_plans() {
    use std::sync::atomic::Ordering::SeqCst;
    let profile = CountProfile::default();
    let mut s = state(Mode::Ready);
    let base = s.image.as_ref().unwrap().encode(&TestProfile).unwrap();
    let position = file_codec::decode(&base, &TestProfile).unwrap().position;
    let mut next = saved(&s);
    next.messages.push(next.messages[0].clone());
    s.stage_checkpoint(next, &profile).unwrap();
    let CommitPlan::Append { bytes, .. } = s.pending_plan(Some(position), &profile, 12).unwrap()
    else {
        panic!("expected append");
    };
    let image = s.pending_image().unwrap();
    let header = image.header(&profile).unwrap();
    let hint = super::super::footer::decode(
        &bytes[bytes.len() - super::super::footer::SIZE..],
        &header,
        (base.len() + bytes.len()) as u64,
    )
    .unwrap();
    assert_eq!(hint.count, FooterCount { rule: 41, value: 2 });
    assert_eq!(s.count, None);
    assert_eq!(*profile.calls.lock().unwrap(), vec![None]);
    s.complete(Ok(())).unwrap();
    let original = s.image.clone();
    let old_count = s.count;
    assert_eq!(old_count, Some(hint.count));

    for count_failure in [true, false] {
        let mut next = saved(&s);
        next.messages.push(next.messages[0].clone());
        s.stage_checkpoint(next, &profile).unwrap();
        profile.refuse.store(count_failure, SeqCst);
        profile.bad_header.store(!count_failure, SeqCst);
        assert!(s.pending_plan(None, &profile, 13).is_err());
        assert_eq!(s.mode, Mode::Ready);
        assert_eq!(s.image, original);
        assert_eq!(s.count, old_count);
        assert!(s.pending.is_none());
    }
    profile.refuse.store(false, SeqCst);
    profile.bad_header.store(false, SeqCst);
    s.stage_checkpoint(saved(&s), &profile).unwrap();
    let CommitPlan::Replace(bytes) = s.pending_plan(None, &profile, 14).unwrap() else {
        panic!("expected snapshot");
    };
    let header = s.pending_image().unwrap().header(&profile).unwrap();
    assert_eq!(
        super::super::footer::decode(
            &bytes[bytes.len() - super::super::footer::SIZE..],
            &header,
            bytes.len() as u64
        )
        .unwrap()
        .count,
        old_count.unwrap()
    );
    assert_eq!(
        *profile.calls.lock().unwrap(),
        vec![None, old_count, old_count, old_count]
    );
    assert!(s.complete(Err("lost reply".into())).is_err());
    assert_eq!(s.mode, Mode::Fenced);
    assert!(s.count.is_none());
    assert!(s.pending.is_none());
    assert_eq!(s.image, original);

    let mut reopened = State::open("chat".into(), Ok(original), None, false, false, &profile);
    assert!(reopened.count.is_none());
    reopened
        .stage_checkpoint(saved(&reopened), &profile)
        .unwrap();
    reopened.pending_plan(None, &profile, 15).unwrap();
    assert_eq!(*profile.calls.lock().unwrap().last().unwrap(), None);
    // A staged plan cannot be replaced by another candidate.
    let pending_count = reopened.pending.as_ref().and_then(|p| p.count);
    assert!(matches!(
        reopened.stage_checkpoint(saved(&reopened), &profile),
        Err(Error::Busy)
    ));
    assert_eq!(
        reopened.pending.as_ref().and_then(|p| p.count),
        pending_count
    );
    reopened.complete(Ok(())).unwrap();
    assert!(reopened.count.is_some());
    reopened.begin_reload().unwrap();
    assert!(reopened.count.is_none());
}

#[test]
fn create_import_derive_once_and_deleted_images_have_no_profile_count() {
    for mode in [Mode::Absent, Mode::Legacy] {
        let profile = CountProfile::default();
        let mut s = state(mode);
        if mode == Mode::Absent {
            s.stage_create(checkpoint(), &profile).unwrap();
        } else {
            s.stage_import(checkpoint(), &profile).unwrap();
        }
        s.pending_plan(None, &profile, 1).unwrap();
        assert_eq!(*profile.calls.lock().unwrap(), vec![None]);
        s.complete(Ok(())).unwrap();
        assert_eq!(s.count, Some(FooterCount { rule: 41, value: 1 }));
        s.cleaned_source(&Ok(()));
        s.cleaned_temps(&Ok(()));
        s.stage_delete(None, &profile).unwrap();
        s.pending_plan(None, &profile, 1).unwrap();
        assert_eq!(*profile.calls.lock().unwrap(), vec![None]);
        s.complete(Ok(())).unwrap();
        assert_eq!(s.count, Some(FooterCount::default()));
    }
}
