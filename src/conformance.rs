//! Shared scripted adapter contract. Enabled by host test builds only.
pub mod calls;
pub mod canonical;
#[cfg(feature = "trace-support")]
pub mod corpus;
#[cfg(feature = "trace-support")]
pub mod edits;
#[cfg(feature = "trace-support")]
pub mod effects;
#[cfg(feature = "trace-support")]
pub mod lane;
#[cfg(feature = "trace-support")]
pub mod logical_tools;
#[cfg(feature = "trace-support")]
pub mod nested;
#[cfg(feature = "trace-support")]
pub mod scheduling;
#[cfg(feature = "trace-support")]
pub mod store;
pub use crate::repository::test_profile::TestProfile;

use crate::{checkpoint::*, protocol::*};
use serde_json::{json, Value};

/// All adapters consume the frozen context, not the append-only transcript.
/// The supplied assistant retains its provider envelope between two summaries.
pub fn prepared_context(assistant: Message) -> Result<Checkpoint, Error> {
    use crate::context::ContextAnswer;
    let user = |text: &str| Message {
        id: Id(text.into()),
        role: Role::User,
        content: vec![Content::Text(text.into())],
        metadata: Default::default(),
    };
    let mut s = Checkpoint::new(
        Id("context-fixture".into()),
        "scope".into(),
        vec![user("old-1"), user("old-2"), assistant, user("unread")],
        Limits::default(),
    );
    s.configure_context(vec![], 1)?;
    let owner = s.claim_owner()?;
    let Effect::PrepareContext(request) = s.advance(&owner)? else {
        return Err(Error::Operation("missing preparation".into()));
    };
    if !s.context_result(
        &request,
        ContextAnswer::Compacted {
            start: 0,
            cut: 2,
            summary: vec![user("summary")],
        },
    )? {
        return Err(Error::Operation("summary rejected".into()));
    }
    if !matches!(s.advance(&owner)?, Effect::Model { .. }) {
        return Err(Error::Operation("missing model context".into()));
    }
    Ok(s)
}

/// A redirected provider request must contain the visible prefix once, without
/// treating unfinished calls or opaque partial replay as successful output.
pub fn interrupted_context(partial: Message) -> Result<Checkpoint, Error> {
    let user = |text: &str| Message {
        id: Id(text.into()),
        role: Role::User,
        content: vec![Content::Text(text.into())],
        metadata: Default::default(),
    };
    let mut s = Checkpoint::new(
        Id("interruption-fixture".into()),
        "scope".into(),
        vec![user("request")],
        Limits::default(),
    );
    let owner = s.claim_owner()?;
    let Effect::Model { operation, .. } = s.advance(&owner)? else {
        return Err(Error::Operation("model".into()));
    };
    s.admit(
        AdmittedControl {
            id: Id("steer".into()),
            lane: s.lane.clone(),
            scope: s.scope.clone(),
            principal: "operator".into(),
            kind: ControlKind::Steer(user("redirect").into()),
        },
        Durability::Volatile,
    )?;
    let Some(Effect::ResolveStream { operation, .. }) = s.model_failure(
        &operation,
        ModelFailure {
            message: "interrupted".into(),
            transient: false,
            output_started: true,
            partial: Some(partial),
            reset_supported: false,
            retry_after_ms: 0,
        },
    )?
    else {
        return Err(Error::Operation("preservation".into()));
    };
    s.stream_resolved(&operation)?;
    if !matches!(s.advance(&owner)?, Effect::Model { .. }) {
        return Err(Error::Operation("redirected model".into()));
    }
    Ok(s)
}

/// Each host projects the same fixture through its real message adapter.
/// This is a protocol/codec check, not a production transport or store test.
pub fn steering(encode: impl Fn(&Value) -> Result<Message, Error>) -> Result<Checkpoint, Error> {
    steering_bypasses_follow_up(&encode)?;
    let fixture: Value = serde_json::from_str(include_str!("../fixtures/steering.json"))
        .map_err(|e| Error::Operation(e.to_string()))?;
    let mut state = Checkpoint::new(
        Id("fixture-lane".into()),
        "fixture-scope".into(),
        vec![],
        Limits::default(),
    );
    let owner = state.claim_owner()?;
    for (index, round) in fixture["rounds"]
        .as_array()
        .ok_or_else(|| Error::Operation("fixture rounds".into()))?
        .iter()
        .enumerate()
    {
        let effect = state.advance(&owner)?;
        let Effect::Model { operation, .. } = effect else {
            return Err(Error::Operation("expected model".into()));
        };
        if index == 1 {
            state.admit(
                AdmittedControl {
                    id: Id("control".into()),
                    lane: state.lane.clone(),
                    principal: "operator".into(),
                    scope: state.scope.clone(),
                    kind: ControlKind::Steer(
                        Message {
                            id: Id("steering".into()),
                            role: Role::User,
                            content: vec![Content::Text(
                                fixture["steering"].as_str().unwrap_or_default().into(),
                            )],
                            metadata: Default::default(),
                        }
                        .into(),
                    ),
                },
                Durability::Volatile,
            )?;
        }
        state.model_result(
            &operation,
            ModelResult {
                message: encode(round)?,
                truncated: false,
                usage: json!({}),
            },
        )?;
        if index == 0 {
            let Effect::Authorize {
                run,
                round,
                epoch,
                scope,
                call,
                operation,
                policy_revision,
            } = state.advance(&owner)?
            else {
                return Err(Error::Operation("expected authorization".into()));
            };
            let grant = Grant {
                host: Default::default(),
                run,
                round,
                epoch,
                scope,
                call,
                authorization: operation,
                policy_revision,
                effect: EffectClass::NonIdempotent,
                parallel: false,
            };
            state.authorize(grant.clone())?;
            let Effect::Execute(dispatch) = state.advance(&owner)? else {
                return Err(Error::Operation("expected dispatch".into()));
            };
            if dispatch.grant != grant {
                return Err(Error::Operation("changed dispatch grant".into()));
            }
            state.tool_result(
                &dispatch,
                ToolOutcome::Completed {
                    value: json!("completed work"),
                    error: false,
                    terminate: false,
                },
            )?;
        }
    }
    if state.advance(&owner)? != Effect::Finished(Terminal::Completed)
        || state.dispatched != 1
        || !matches!(state.tools[0].state, ToolState::Done(_))
        || !matches!(state.tools[1].state, ToolState::Suppressed(_))
        || !state.controls[0].applied
    {
        return Err(Error::Operation("steering invariant failed".into()));
    }
    Ok(state)
}

/// Steering wins even at a would-finish boundary; deferred work stays FIFO and
/// is consumed only after the redirected work would finish. Exercise a restart
/// after acceptance, before application, using the versioned checkpoint wire.
fn steering_bypasses_follow_up(
    encode: &impl Fn(&Value) -> Result<Message, Error>,
) -> Result<(), Error> {
    let mut s = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let owner = s.claim_owner()?;
    s.advance(&owner)?;
    for (id, steer) in [
        ("follow-1", false),
        ("steer-1", true),
        ("follow-2", false),
        ("steer-2", true),
    ] {
        let message = Message {
            id: Id(id.into()),
            role: Role::User,
            content: vec![Content::Text(id.into())],
            metadata: Default::default(),
        };
        let control = AdmittedControl {
            id: Id(id.into()),
            lane: s.lane.clone(),
            principal: "operator".into(),
            scope: s.scope.clone(),
            kind: if steer {
                ControlKind::Steer(message.into())
            } else {
                ControlKind::FollowUp(message.into())
            },
        };
        let first = s.admit(control.clone(), Durability::Volatile)?;
        if s.admit(control, Durability::Volatile)? != first {
            return Err(Error::Conflict);
        }
    }
    s = serde_json::from_slice(&serde_json::to_vec(&s).map_err(|e| Error::Storage(e.to_string()))?)
        .map_err(|e| Error::Storage(e.to_string()))?;
    s.recover()?;
    let owner = s.claim_owner()?;
    let Effect::Model { operation, .. } = s.advance(&owner)? else {
        return Err(Error::Operation("expected recovered model".into()));
    };
    let response = |text: &str| -> Result<ModelResult, Error> {
        Ok(ModelResult {
            message: encode(&json!({"text":text,"calls":[]}))?,
            truncated: false,
            usage: json!({}),
        })
    };
    let users = |s: &Checkpoint| {
        s.messages
            .iter()
            .filter(|m| m.role == Role::User)
            .map(|m| m.id.0.as_str())
            .collect::<Vec<_>>()
            .join(",")
    };
    if users(&s) != "steer-1,steer-2" || s.controls[0].applied || s.controls[2].applied {
        return Err(Error::Operation("follow-up overtook steering".into()));
    }
    s.model_result(&operation, response("redirected")?)?;
    let Effect::Model { operation, .. } = s.advance(&owner)? else {
        return Err(Error::Operation("follow-up lost".into()));
    };
    if users(&s) != "steer-1,steer-2,follow-1,follow-2" {
        return Err(Error::Operation("control FIFO violated".into()));
    }
    s.model_result(&operation, response("followed up")?)?;
    if s.advance(&owner)? != Effect::Finished(Terminal::Completed) {
        return Err(Error::Operation("control replayed".into()));
    }
    Ok(())
}
