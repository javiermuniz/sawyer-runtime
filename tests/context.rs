#![allow(clippy::unwrap_used, clippy::expect_used)]
use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::*, context::*, protocol::*, store::Runtime};
use serde_json::json;
mod common;
use common::{step, OwnedCheckpoint};

fn msg(role: Role, text: &str) -> Message {
    Message {
        id: Id("same-provider-id".into()),
        role,
        content: vec![Content::Text(text.into())],
        metadata: [("opaque".into(), json!({"signature":text}))].into(),
    }
}
fn initial(retries: u32, overflow: u32) -> Checkpoint {
    let mut s = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![
            msg(Role::User, "old"),
            msg(Role::Assistant, "last"),
            msg(Role::User, "unread"),
        ],
        Limits {
            model_retries: retries,
            ..Limits::default()
        },
    );
    s.configure_context(vec![msg(Role::System, "pinned")], overflow)
        .unwrap();
    s
}
fn prep(effect: Effect) -> ContextRequest {
    let Effect::PrepareContext(r) = effect else {
        panic!("expected preparation: {effect:?}")
    };
    r
}
fn model(effect: Effect) -> OperationId {
    let Effect::Model { operation, .. } = effect else {
        panic!("expected model: {effect:?}")
    };
    operation
}
fn control(id: &str) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind: ControlKind::Steer(msg(Role::User, id).into()),
    }
}
fn failure() -> ModelFailure {
    ModelFailure {
        message: "context overflow".into(),
        transient: false,
        output_started: false,
        partial: None,
        reset_supported: false,
        retry_after_ms: 0,
    }
}

#[test]
fn frozen_request_shares_records_and_later_edits_leave_its_payload_unchanged() {
    let mut cp = initial(1, 1);
    let owner = cp.claim_owner().unwrap();
    let request = prep(cp.advance(&owner).unwrap());
    cp.context_result(&request, ContextAnswer::Unchanged)
        .unwrap();
    model(cp.advance(&owner).unwrap());
    let frozen = cp.clone();
    let context = cp.context.as_ref().unwrap();
    assert!(context.pinned.records()[0].ptr_eq(&context.model_request.records()[0]));
    for (index, message) in cp.messages.records().iter().enumerate() {
        assert!(message.ptr_eq(&context.model_request.records()[index + 1]));
    }
    cp.messages[0].content = vec![Content::Text("changed candidate".into())];
    assert_eq!(
        frozen.messages[0].content,
        vec![Content::Text("old".into())]
    );
    assert_eq!(cp.model_context(), frozen.model_context());
    assert!(!cp.messages.records()[0].ptr_eq(&frozen.messages.records()[0]));
}

#[test]
fn platform_overflow_diagnostic_survives_reopen_without_driving_the_reducer() {
    let directory = tempfile::tempdir().unwrap();
    let seed = initial(2, 1);
    let runtime = canonical::open(directory.path(), seed.clone()).unwrap();
    let owner = runtime.claim().unwrap();
    let request = prep(owner.advance().unwrap());
    runtime
        .transaction(|cp| {
            cp.context_result(&request, ContextAnswer::Unchanged)
                .map(|_| ())
        })
        .unwrap();
    let operation = model(owner.advance().unwrap());
    runtime
        .transaction(|cp| cp.model_overflow(&operation, failure()).map(|_| ()))
        .unwrap();
    // An old completion cannot add another diagnostic.
    runtime
        .transaction(|cp| cp.model_overflow(&operation, failure()).map(|_| ()))
        .unwrap();
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(directory.path(), seed).unwrap();
    let mut cp = runtime.snapshot().unwrap();
    let diagnostics: Vec<_> = cp
        .events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ModelOverflow {
                operation: op,
                round,
                message,
            } => Some((op, round, message)),
            _ => None,
        })
        .collect();
    assert_eq!(
        diagnostics,
        vec![(&operation, &1, &"context overflow".into())]
    );
    let mut without = cp.clone();
    without
        .events
        .retain(|event| !matches!(event.kind, EventKind::ModelOverflow { .. }));
    let owner = cp.claim_owner().unwrap();
    let other_owner = without.claim_owner().unwrap();
    assert_eq!(
        cp.advance(&owner).unwrap(),
        without.advance(&other_owner).unwrap()
    );
}
fn result() -> ModelResult {
    ModelResult {
        message: msg(Role::Assistant, "answer"),
        truncated: false,
        usage: json!({}),
    }
}

#[test]
fn platform_preparation_crashes_spend_allowance_before_dispatch() {
    let directory = tempfile::tempdir().unwrap();
    let mut runtime = canonical::open(directory.path(), initial(1, 1)).unwrap();
    for _ in 0..3 {
        let owner = runtime.claim().unwrap();
        prep(owner.advance().unwrap());
        drop(owner);
        drop(runtime);
        runtime = canonical::open(directory.path(), initial(1, 1)).unwrap();
    }
    let mut owner = runtime.claim().unwrap();
    assert_eq!(owner.advance().unwrap(), Effect::Finished(Terminal::Budget));
    assert_eq!(
        runtime.snapshot().unwrap().budget_reason,
        Some(BudgetReason::ContextPreparations)
    );
    let c = control("continue");
    runtime.admit(c.clone()).unwrap();
    assert!(!owner.start_successor().unwrap());
    let renewal = BudgetRenewal {
        id: Id("renew".into()),
        principal: "operator".into(),
        reason: "explicit".into(),
        limits: runtime.snapshot().unwrap().limits,
    };
    runtime
        .transaction(|s| s.renew_budget(renewal.clone()))
        .unwrap();
    assert!(owner.start_successor().unwrap());
    let r = prep(owner.advance().unwrap());
    assert!(!runtime.admit(c).unwrap().applied);
    runtime
        .transaction(|s| s.context_result(&r, ContextAnswer::Unchanged))
        .unwrap();
    model(owner.advance().unwrap());
    assert_eq!(
        runtime
            .snapshot()
            .unwrap()
            .context
            .unwrap()
            .preparations_started,
        1
    );
    assert!(!runtime.transaction(|s| s.renew_budget(renewal)).unwrap());
}

#[test]
fn overflow_allowance_is_separate_from_transient_retries_and_compaction_resets_neither() {
    let mut s = OwnedCheckpoint::from(initial(0, 1));
    let r = prep(step(&mut s).unwrap());
    s.context_result(&r, ContextAnswer::Unchanged).unwrap();
    let op = model(step(&mut s).unwrap());
    s.model_overflow(&op, failure()).unwrap();
    let r = prep(step(&mut s).unwrap());
    assert!(r.overflow);
    s.context_result(
        &r,
        ContextAnswer::Compacted {
            start: 0,
            cut: 1,
            summary: vec![msg(Role::User, "summary")],
        },
    )
    .unwrap();
    let op = model(step(&mut s).unwrap());
    assert_eq!(s.model_budget.as_ref().unwrap().attempts_started, 2);
    assert_eq!(s.model_budget.as_ref().unwrap().transient_retries_used, 0);
    assert_eq!(s.context.as_ref().unwrap().overflow_used, 1);
    s.model_result(&op, result()).unwrap();
    assert_eq!(s.context.as_ref().unwrap().preparations_started, 0);
    assert_eq!(s.context.as_ref().unwrap().overflow_used, 0);
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Completed));
}

#[test]
fn request_only_trim_expires_and_cannot_hide_a_summary_gap() {
    let mut s = OwnedCheckpoint::from(initial(1, 1));
    let original = s.messages.clone();
    let r = prep(step(&mut s).unwrap());
    s.context_result(&r, ContextAnswer::RequestOnly { cut: 1 })
        .unwrap();
    let op = model(step(&mut s).unwrap());
    assert_eq!(&s.model_context()[1..], &original[1..]);
    assert_eq!(s.context.as_ref().unwrap().view.cut, 0);
    s.model_result(&op, result()).unwrap();
    s.admit(control("next"), Durability::Volatile).unwrap();
    let r = prep(step(&mut s).unwrap());
    assert_eq!(r.start, 0);
    let before = s.clone();
    assert!(!s
        .context_result(
            &r,
            ContextAnswer::Compacted {
                start: 1,
                cut: 1,
                summary: vec![msg(Role::User, "gap")]
            }
        )
        .unwrap());
    assert_eq!(s, before);
    s.context_result(&r, ContextAnswer::Unchanged).unwrap();
    model(step(&mut s).unwrap());
    assert_eq!(&s.model_context()[1..1 + original.len()], &original);
    assert_eq!(&s.messages[..original.len()], &original);
}

#[test]
fn preparation_preserves_metadata_and_cannot_consume_unread_controls() {
    let runtime =
        Runtime::open(initial(1, 1), Box::new(sawyer_runtime::store::MemoryStore)).unwrap();
    let owner = runtime.claim().unwrap();
    let r = prep(owner.advance().unwrap());
    let c = control("steer");
    let receipt = runtime.admit(c.clone()).unwrap();
    assert!(!receipt.applied);
    let before = runtime.snapshot().unwrap();
    assert!(!runtime
        .transaction(|s| s.context_result(
            &r,
            ContextAnswer::Compacted {
                start: 0,
                cut: 2,
                summary: vec![msg(Role::User, "unsafe")]
            }
        ))
        .unwrap());
    assert_eq!(runtime.snapshot().unwrap(), before);
    runtime
        .transaction(|s| {
            s.context_result(
                &r,
                ContextAnswer::Compacted {
                    start: 0,
                    cut: 1,
                    summary: vec![msg(Role::User, "summary")],
                },
            )
        })
        .unwrap();
    assert!(!runtime.admit(c.clone()).unwrap().applied);
    model(owner.advance().unwrap());
    let s = runtime.snapshot().unwrap();
    assert!(runtime.admit(c).unwrap().applied);
    assert_eq!(&s.model_context()[2..4], &before.messages[1..]);
    assert_eq!(
        s.model_context().last().unwrap().content,
        vec![Content::Text("steer".into())]
    );
}

#[test]
fn stale_preparation_answers_and_failures_change_nothing() {
    let mut s = OwnedCheckpoint::from(initial(1, 1));
    let old = prep(step(&mut s).unwrap());
    s.recover().unwrap();
    let new = prep(step(&mut s).unwrap());
    let before = s.clone();
    assert!(!s.context_result(&old, ContextAnswer::Unchanged).unwrap());
    assert!(!s
        .context_failure(&old, "old fatal error".into(), false)
        .unwrap());
    assert_eq!(s, before);
    assert!(s
        .context_failure(&new, "summary unavailable".into(), true)
        .unwrap());
    model(step(&mut s).unwrap());
    assert_eq!(&s.model_context()[1..], &s.messages);
}

#[test]
fn cuts_retain_whole_parallel_groups_and_original_multimodal_suffix() {
    let mut s = initial(1, 1);
    s.context = None;
    let calls = (0..3)
        .map(|i| {
            Content::ToolCall(Call {
                id: Id(format!("c{i}")),
                name: "read".into(),
                arguments: Arguments::Complete(json!({})),
                metadata: Default::default(),
            })
        })
        .collect();
    let mut batch = msg(Role::Assistant, "batch");
    batch.content = calls;
    let mut messages = vec![msg(Role::User, "old"), batch];
    for i in 0..3 {
        let mut m = msg(Role::Tool, "result");
        m.content = vec![Content::ToolResult {
            call: Id(format!("c{i}")),
            value: json!(i),
            error: false,
        }];
        messages.push(m);
    }
    let mut last = msg(Role::Assistant, "last");
    last.content.push(Content::Image {
        mime: "image/png".into(),
        source: json!({"reference":"opaque-ref"}),
    });
    messages.push(last);
    s.messages = messages.clone().into();
    s.configure_context(vec![], 1).unwrap();
    let mut s = OwnedCheckpoint::from(s);
    let r = prep(step(&mut s).unwrap());
    for cut in 2..5 {
        let before = s.clone();
        assert!(!s
            .context_result(&r, ContextAnswer::RequestOnly { cut })
            .unwrap());
        assert_eq!(s, before);
    }
    assert!(s
        .context_result(
            &r,
            ContextAnswer::Compacted {
                start: 0,
                cut: 5,
                summary: vec![msg(Role::User, "summary")]
            }
        )
        .unwrap());
    model(step(&mut s).unwrap());
    assert_eq!(s.model_context().last(), messages.last());
    assert_eq!(s.messages, messages);
}

#[test]
fn overflow_after_visible_output_resolves_presentation_before_preparing_again() {
    let mut s = OwnedCheckpoint::from(initial(1, 1));
    let r = prep(step(&mut s).unwrap());
    s.context_result(&r, ContextAnswer::Unchanged).unwrap();
    let op = model(step(&mut s).unwrap());
    let mut error = failure();
    error.output_started = true;
    error.reset_supported = true;
    error.partial = Some(msg(Role::Assistant, "partial"));
    let Effect::ResolveStream {
        operation: old,
        resolution: StreamResolution::Reset,
        ..
    } = s.model_overflow(&op, error).unwrap().unwrap()
    else {
        panic!("must resolve visible output")
    };
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.recover().unwrap();
    let Effect::ResolveStream {
        operation: current,
        resolution: StreamResolution::Reset,
        ..
    } = step(&mut s).unwrap()
    else {
        panic!("reissue same presentation choice")
    };
    assert!(!s.stream_resolved(&old).unwrap());
    assert!(s.stream_resolved(&current).unwrap());
    let r = prep(step(&mut s).unwrap());
    assert!(r.overflow);
    assert_eq!(s.context.as_ref().unwrap().preparations_started, 2);
    assert_eq!(s.model_budget.as_ref().unwrap().attempts_started, 1);
    s.context_result(&r, ContextAnswer::Unchanged).unwrap();
    model(step(&mut s).unwrap());
    assert_eq!(s.model_budget.as_ref().unwrap().attempts_started, 2);
    assert!(s.interrupted.is_empty());
    assert!(s.tools.is_empty());
}
