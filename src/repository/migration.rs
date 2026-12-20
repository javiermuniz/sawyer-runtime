//! Read supported checkpoint versions without changing checkpoint validation.
use super::{error::CodecError, file_codec::Slot};
use crate::{
    checkpoint::Checkpoint,
    delta::CheckpointDelta,
    protocol::{SuppressionCause, SCHEMA_VERSION},
};
use serde::Deserialize;
use serde_json::Value;

pub(super) const LEGACY: u32 = 17;
/// Version 19 added nested tool calls. Each version 18 record is a valid
/// version 19 record, so only the version label changes.
pub(super) const PREVIOUS: u32 = 18;

pub(super) fn check_version(version: u32) -> Result<(), CodecError> {
    match version {
        LEGACY | PREVIOUS | SCHEMA_VERSION => Ok(()),
        _ => Err(crate::protocol::Error::Schema(version).into()),
    }
}

/// The next commit must replace a checkpoint that an older writer made.
pub(super) fn is_older(version: u32) -> bool {
    version != SCHEMA_VERSION
}

#[derive(Deserialize)]
enum V17AuthorizationAnswer {
    Granted,
    Waiting,
    Denied,
}

/// Convert only fields owned by the old schema. Never inspect message or host payloads.
pub(super) fn upgrade_row(slot: Slot, row: &mut Value) -> Result<(), CodecError> {
    if !row.is_object() {
        return Err(CodecError::format("invalid v17 record"));
    }
    let reason = match slot {
        Slot::Controls if row.get("barrier_epoch").is_some() => {
            return Err(CodecError::format(
                "unexpected barrier_epoch in v17 control",
            ));
        }
        Slot::Tools => row.pointer_mut("/state/Suppressed"),
        Slot::Events => {
            if let Some(event) = row.pointer("/kind/AuthorizationAnswered") {
                let answer = event
                    .get("answer")
                    .ok_or_else(|| CodecError::format("missing v17 authorization answer"))?;
                V17AuthorizationAnswer::deserialize(answer)?;
            }
            if let Some(event) = row.pointer_mut("/kind/Suppressed") {
                Some(
                    event
                        .get_mut("reason")
                        .ok_or_else(|| CodecError::format("missing v17 suppression reason"))?,
                )
            } else {
                None
            }
        }
        _ => None,
    };
    if let Some(reason) = reason {
        let Value::String(text) = reason.take() else {
            return Err(CodecError::format("invalid v17 suppression reason"));
        };
        *reason = serde_json::to_value(SuppressionCause::Legacy(text))?;
    }
    Ok(())
}

pub(super) fn apply(
    delta: &mut CheckpointDelta,
    checkpoint: &Checkpoint,
    source: Option<u32>,
) -> Result<Checkpoint, CodecError> {
    if Some(delta.version) != source {
        return Err(CodecError::format("session checkpoint versions disagree"));
    }
    delta.version = SCHEMA_VERSION;
    Ok(delta.apply(checkpoint)?)
}

/// A logical snapshot with the version needed to replay its contiguous deltas.
pub struct StoredCheckpoint {
    source_version: u32,
    checkpoint: Checkpoint,
}

#[derive(Deserialize)]
struct Version {
    version: u32,
}

fn upgrade_logical(bytes: &[u8], patch: bool) -> Result<Value, CodecError> {
    let mut value: Value = serde_json::from_slice(bytes)?;
    for (field, slot) in [
        ("controls", Slot::Controls),
        ("tools", Slot::Tools),
        ("events", Slot::Events),
    ] {
        let Some(collection) = value.get_mut(field) else {
            continue;
        };
        let rows = if patch {
            collection.get_mut("replacements")
        } else {
            Some(collection)
        };
        if let Some(rows) = rows.and_then(Value::as_array_mut) {
            for row in rows {
                if patch {
                    if let Some(row) = row.get_mut(1) {
                        upgrade_row(slot, row)?;
                    }
                } else {
                    upgrade_row(slot, row)?;
                }
            }
        }
    }
    Ok(value)
}

impl StoredCheckpoint {
    pub fn decode(bytes: &[u8]) -> Result<Self, CodecError> {
        let Version { version } = serde_json::from_slice(bytes)?;
        check_version(version)?;
        let mut checkpoint: Checkpoint = if version == LEGACY {
            serde_json::from_value(upgrade_logical(bytes, false)?)?
        } else {
            serde_json::from_slice(bytes)?
        };
        checkpoint.version = SCHEMA_VERSION;
        checkpoint.validate()?;
        checkpoint.share_applied_inputs();
        Ok(Self {
            source_version: version,
            checkpoint,
        })
    }

    pub fn replay(&mut self, bytes: &[u8]) -> Result<(), CodecError> {
        let Version { version } = serde_json::from_slice(bytes)?;
        if version != self.source_version {
            return Err(CodecError::format("session checkpoint versions disagree"));
        }
        let mut delta = if version == LEGACY {
            serde_json::from_value(upgrade_logical(bytes, true)?)?
        } else {
            serde_json::from_slice(bytes)?
        };
        self.checkpoint = apply(&mut delta, &self.checkpoint, Some(version))?;
        Ok(())
    }

    pub fn requires_replace(&self) -> bool {
        is_older(self.source_version)
    }
    pub fn checkpoint(&self) -> &Checkpoint {
        &self.checkpoint
    }
}
