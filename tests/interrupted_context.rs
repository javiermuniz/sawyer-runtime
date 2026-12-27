#![allow(clippy::unwrap_used, clippy::expect_used)]
use proptest::prelude::*;
use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::*, context::ContextAnswer, protocol::*};
use serde_json::json;
mod common;
use common::{step, OwnedCheckpoint};

fn message(role: Role, content: Vec<Content>) -> Message {
    Message {
        id: Id("wire".into()),
        role,
        content,
        metadata: [("encrypted-replay".into(), json!({"opaque":[1,2,3]}))].into(),
    }
}
fn call() -> Content {
    Content::ToolCall(Call {
        id: Id("call".into()),
        name: "write".into(),
        arguments: Arguments::Invalid {
            raw: "{unfinished".into(),
            reason: "truncated".into(),
        },
        metadata: Default::default(),
    })
}
fn initial(after_tool: bool) -> Checkpoint {
    let mut messages = vec![message(Role::User, vec![Content::Text("request".into())])];
    if after_tool {
        messages.push(message(Role::Assistant, vec![call()]));
        messages.push(message(
            Role::Tool,
            vec![Content::ToolResult {
                call: Id("call".into()),
                value: json!("done"),
                error: false,
            }],
        ));
    }
    let mut s = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        messages,
        Limits::default(),
    );
    s.configure_context(vec![], 1).unwrap();
    s
}
fn steer() -> AdmittedControl {
    AdmittedControl {
        id: Id("steer".into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind: ControlKind::Steer(
            message(Role::User, vec![Content::Text("redirect".into())]).into(),
        ),
    }
}
fn start(s: &mut OwnedCheckpoint) -> OperationId {
    let Effect::PrepareContext(r) = step(s).unwrap() else {
        panic!("prepare")
    };
    s.context_result(&r, ContextAnswer::Unchanged).unwrap();
    let Effect::Model { operation, .. } = step(s).unwrap() else {
        panic!("model")
    };
    operation
}
fn partial_failure(partial: Message, reset: bool) -> ModelFailure {
    ModelFailure {
        message: "interrupted".into(),
        transient: true,
        output_started: true,
        partial: Some(partial),
        reset_supported: reset,
        retry_after_ms: 0,
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_interrupted_projection_keeps_visible_content_without_executable_calls(kinds in prop::collection::vec(0u8..7,0..24),after_tool in any::<bool>()) {
        let content:Vec<_>=kinds.iter().map(|k|match k {
            0=>Content::Text("visible".into()),1=>Content::Image {mime:"image/png".into(),source:json!({"opaque-image":"ref"})},
            2=>call(),3=>Content::ToolResult {call:Id("forged".into()),value:json!({}),error:false},
            4=>Content::Extension {namespace:"provider-private".into(),value:json!("encrypted")},5=>Content::Text(String::new()),_=>Content::Text(" \n\t".into()),
        }).collect();
        let partial=message(Role::Assistant,content.clone());
        let visible:Vec<_>=content.iter().filter(|c|matches!(c,Content::Image {..}) || matches!(c,Content::Text(t) if !t.trim().is_empty())).cloned().collect();
        let mut s=OwnedCheckpoint::from(initial(after_tool));let op=start(&mut s);let old=s.messages.clone();let frontier=s.context.as_ref().unwrap().frontier;
        s.admit(steer(),Durability::Volatile).unwrap();
        let Effect::ResolveStream {operation,resolution:StreamResolution::Keep,..}=s.model_failure(&op,partial_failure(partial.clone(),false)).unwrap().unwrap() else {panic!("preserve")};
        s.stream_resolved(&operation).unwrap();
        prop_assert_eq!(s.interrupted[0].message.clone(),partial.clone());
        prop_assert_eq!(s.messages.len(),old.len());
        let Effect::Model {..}=step(&mut s).unwrap() else {panic!("redirected model")};
        prop_assert_eq!(s.context.as_ref().unwrap().frontier,frontier);
        prop_assert_eq!(&s.messages[..old.len()],&old);
        prop_assert_eq!(s.messages.len(),old.len()+1+usize::from(!visible.is_empty()));
        if !visible.is_empty() {
            let projected=&s.messages[old.len()];
            prop_assert_eq!(projected.role,Role::Assistant);
            prop_assert!(!projected.content.iter().any(|c|matches!(c,Content::ToolCall(_)|Content::ToolResult {..})),"partial calls must not enter model history");
            prop_assert_eq!(&projected.content[..visible.len()],&visible);
            prop_assert_eq!(projected.content.last(),Some(&Content::Extension {namespace:"runtime.interrupted.v1".into(),value:serde_json::to_value(&partial).unwrap()}));
            prop_assert!(matches!(old.last().unwrap().role,Role::User|Role::Tool));
        }
        prop_assert_eq!(s.model_context().last().unwrap().role,Role::User);
        if !visible.is_empty() {prop_assert_eq!(s.model_context()[s.model_context().len()-2].role,Role::Assistant);}
    }
}

#[test]
fn platform_preserved_projection_is_appended_once_across_resolution_reopen() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = canonical::open(dir.path(), initial(false)).unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::PrepareContext(r) = owner.advance().unwrap() else {
        panic!("prepare")
    };
    runtime
        .transaction(|s| s.context_result(&r, ContextAnswer::Unchanged))
        .unwrap();
    let Effect::Model {
        operation: model, ..
    } = owner.advance().unwrap()
    else {
        panic!("model")
    };
    runtime.admit(steer()).unwrap();
    let Effect::ResolveStream { operation: old, .. } = runtime
        .transaction(|s| {
            s.model_failure(
                &model,
                partial_failure(
                    message(
                        Role::Assistant,
                        vec![Content::Text("visible".into()), call()],
                    ),
                    false,
                ),
            )
        })
        .unwrap()
        .unwrap()
    else {
        panic!("resolve")
    };
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(dir.path(), initial(false)).unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::ResolveStream { operation: new, .. } = owner.advance().unwrap() else {
        panic!("resolve again")
    };
    assert!(!runtime.transaction(|s| s.stream_resolved(&old)).unwrap());
    assert!(runtime.transaction(|s| s.stream_resolved(&new)).unwrap());
    assert!(!runtime.transaction(|s| s.stream_resolved(&new)).unwrap());
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(dir.path(), initial(false)).unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::PrepareContext(r) = owner.advance().unwrap() else {
        panic!("prepare on reopen")
    };
    runtime
        .transaction(|s| s.context_result(&r, ContextAnswer::Unchanged))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    let s = runtime.snapshot().unwrap();
    assert_eq!(s.interrupted.len(), 1);
    assert_eq!(s.messages.len(), 3);
    assert_eq!(s.model_context()[1].role, Role::Assistant);
    assert_eq!(s.model_context()[2].role, Role::User);
}

#[test]
fn reset_does_not_append_interrupted_history() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    let before = s.messages.clone();
    let Effect::ResolveStream {
        operation,
        resolution: StreamResolution::Reset,
        ..
    } = s
        .model_failure(
            &op,
            partial_failure(
                message(Role::Assistant, vec![Content::Text("discard".into())]),
                true,
            ),
        )
        .unwrap()
        .unwrap()
    else {
        panic!("reset")
    };
    s.stream_resolved(&operation).unwrap();
    assert_eq!(s.messages, before);
    assert!(s.interrupted.is_empty());
}

/// Minimal property witness: one visible text block disappeared from the next
/// request even though presentation preservation had been acknowledged.
#[test]
fn preserved_text_precedes_the_steering_message() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    s.admit(steer(), Durability::Volatile).unwrap();
    let Effect::ResolveStream { operation, .. } = s
        .model_failure(
            &op,
            partial_failure(
                message(Role::Assistant, vec![Content::Text("visible".into())]),
                false,
            ),
        )
        .unwrap()
        .unwrap()
    else {
        panic!("preserve")
    };
    s.stream_resolved(&operation).unwrap();
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert_eq!(
        s.model_context()[1].content[0],
        Content::Text("visible".into())
    );
    assert_eq!(
        s.model_context()[2].content[0],
        Content::Text("redirect".into())
    );
}

#[test]
fn whitespace_only_partial_stays_out_of_provider_history() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    s.admit(steer(), Durability::Volatile).unwrap();
    let partial = message(Role::Assistant, vec![Content::Text(" \n\t".into()), call()]);
    let Effect::ResolveStream { operation, .. } = s
        .model_failure(&op, partial_failure(partial.clone(), false))
        .unwrap()
        .unwrap()
    else {
        panic!("preserve")
    };
    s.stream_resolved(&operation).unwrap();
    assert_eq!(s.messages.len(), 1);
    assert_eq!(s.interrupted[0].message, partial);
}

#[test]
fn nonresettable_partial_retries_after_keep_ack_without_prefill() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    let before = s.model_context().to_vec();
    let Effect::ResolveStream { operation, .. } = s
        .model_failure(
            &op,
            partial_failure(
                message(Role::Assistant, vec![Content::Text("visible".into())]),
                false,
            ),
        )
        .unwrap()
        .unwrap()
    else {
        panic!("must close kept output before retry")
    };
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    s.stream_resolved(&operation).unwrap();
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert_eq!(s.model_context(), &before);
    assert_eq!(s.interrupted.len(), 1);
}

#[test]
fn kept_partial_survives_pause_then_late_steering() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    let Effect::ResolveStream { operation, .. } = s
        .model_failure(
            &op,
            partial_failure(
                message(Role::Assistant, vec![Content::Text("visible".into())]),
                false,
            ),
        )
        .unwrap()
        .unwrap()
    else {
        panic!("keep")
    };
    let mut pause = steer();
    pause.id = Id("pause".into());
    pause.kind = ControlKind::Pause;
    s.admit(pause, Durability::Volatile).unwrap();
    s.stream_resolved(&operation).unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Wait);
    assert_eq!(s.messages.len(), 1);
    s.admit(steer(), Durability::Volatile).unwrap();
    let mut resume = steer();
    resume.id = Id("resume".into());
    resume.kind = ControlKind::Resume;
    s.admit(resume, Durability::Volatile).unwrap();
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert_eq!(
        s.model_context()[1].content[0],
        Content::Text("visible".into())
    );
    assert_eq!(
        s.model_context()[2].content[0],
        Content::Text("redirect".into())
    );
}

#[test]
fn cancel_closes_with_the_pending_kept_partial() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    let Effect::ResolveStream { operation, .. } = s
        .model_failure(
            &op,
            partial_failure(
                message(Role::Assistant, vec![Content::Text("visible".into())]),
                false,
            ),
        )
        .unwrap()
        .unwrap()
    else {
        panic!("keep")
    };
    s.stream_resolved(&operation).unwrap();
    let mut cancel = steer();
    cancel.id = Id("cancel".into());
    cancel.kind = ControlKind::Cancel;
    s.admit(cancel, Durability::Volatile).unwrap();
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    assert!(s.pending_interruption.is_none());
    assert_eq!(s.messages.len(), 2);
    assert_eq!(s.messages[1].content[0], Content::Text("visible".into()));
    assert_eq!(step(&mut s).unwrap(), Effect::Finished(Terminal::Cancelled));
    assert_eq!(s.messages.len(), 2);
}

#[test]
fn kept_partial_survives_overflow_preparation_until_steering() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    let Effect::ResolveStream { operation, .. } = s
        .model_overflow(
            &op,
            partial_failure(
                message(Role::Assistant, vec![Content::Text("visible".into())]),
                false,
            ),
        )
        .unwrap()
        .unwrap()
    else {
        panic!("keep")
    };
    s.stream_resolved(&operation).unwrap();
    let Effect::PrepareContext(request) = step(&mut s).unwrap() else {
        panic!("overflow prepare")
    };
    assert_eq!(s.messages.len(), 1);
    s.admit(steer(), Durability::Volatile).unwrap();
    s.context_result(&request, ContextAnswer::Unchanged)
        .unwrap();
    assert!(matches!(step(&mut s).unwrap(), Effect::Model { .. }));
    assert_eq!(
        s.model_context()[1].content[0],
        Content::Text("visible".into())
    );
    assert_eq!(s.model_context()[2].role, Role::User);
}

#[test]
fn platform_acknowledged_keep_survives_pause_and_reopen_before_steering() {
    let dir = tempfile::tempdir().unwrap();
    let runtime = canonical::open(dir.path(), initial(false)).unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::PrepareContext(r) = owner.advance().unwrap() else {
        panic!("prepare")
    };
    runtime
        .transaction(|s| s.context_result(&r, ContextAnswer::Unchanged))
        .unwrap();
    let Effect::Model {
        operation: model, ..
    } = owner.advance().unwrap()
    else {
        panic!("model")
    };
    let Effect::ResolveStream { operation, .. } = runtime
        .transaction(|s| {
            s.model_failure(
                &model,
                partial_failure(
                    message(Role::Assistant, vec![Content::Text("visible".into())]),
                    false,
                ),
            )
        })
        .unwrap()
        .unwrap()
    else {
        panic!("keep")
    };
    runtime
        .transaction(|s| s.stream_resolved(&operation))
        .unwrap();
    let mut pause = steer();
    pause.id = Id("pause".into());
    pause.kind = ControlKind::Pause;
    runtime.admit(pause).unwrap();
    assert_eq!(owner.advance().unwrap(), Effect::Wait);
    drop(owner);
    drop(runtime);
    let runtime = canonical::open(dir.path(), initial(false)).unwrap();
    let owner = runtime.claim().unwrap();
    assert!(!runtime
        .transaction(|s| s.stream_resolved(&operation))
        .unwrap());
    assert_eq!(runtime.snapshot().unwrap().interrupted.len(), 1);
    runtime.admit(steer()).unwrap();
    let mut resume = steer();
    resume.id = Id("resume".into());
    resume.kind = ControlKind::Resume;
    runtime.admit(resume).unwrap();
    let Effect::PrepareContext(r) = owner.advance().unwrap() else {
        panic!("prepare after restart")
    };
    runtime
        .transaction(|s| s.context_result(&r, ContextAnswer::Unchanged))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    let s = runtime.snapshot().unwrap();
    assert_eq!(
        s.model_context()[1].content[0],
        Content::Text("visible".into())
    );
    assert_eq!(s.model_context()[2].role, Role::User);
    assert!(s.pending_interruption.is_none());
}

#[test]
fn failed_run_keeps_partial_for_serialized_followup_successor() {
    let mut s = OwnedCheckpoint::from(initial(false));
    let op = start(&mut s);
    let mut failure = partial_failure(
        message(Role::Assistant, vec![Content::Text("visible".into())]),
        false,
    );
    failure.transient = false;
    let Effect::ResolveStream { operation, .. } = s.model_failure(&op, failure).unwrap().unwrap()
    else {
        panic!("keep")
    };
    s.stream_resolved(&operation).unwrap();
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Finished(Terminal::Failed(_))
    ));
    assert_eq!(s.messages.len(), 1);
    let mut follow = steer();
    follow.id = Id("follow".into());
    follow.kind =
        ControlKind::FollowUp(message(Role::User, vec![Content::Text("continue".into())]).into());
    s.admit(follow, Durability::Volatile).unwrap();
    assert!(common::successor(&mut s).unwrap());
    let Effect::PrepareContext(r) = step(&mut s).unwrap() else {
        panic!("successor prepare")
    };
    s.context_result(&r, ContextAnswer::Unchanged).unwrap();
    assert!(matches!(
        step(&mut s).unwrap(),
        Effect::Model { run: 2, .. }
    ));
    assert_eq!(
        s.model_context()[1].content[0],
        Content::Text("visible".into())
    );
    assert_eq!(
        s.model_context()[2].content[0],
        Content::Text("continue".into())
    );
}
