//! Pure metadata records for a caller-owned transaction. No clock or id minting.
use crate::{
    runtime_archive::{self as archive, PlacedEntry, RecordParent},
    runtime_import::{Header, Settings, HEADER},
    runtime_profile::SawyerProfile,
    session::{legacy::contains_entry_id, ModelRef, SessionEntry},
};
use sawyer_runtime::checkpoint::Checkpoint;
use serde::Deserialize;

/// Metadata record kinds that can attach to the active session chain.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum MetadataUpdate {
    SessionInfo {
        id: String,
        timestamp: String,
        name: Option<String>,
    },
    ModelChange {
        id: String,
        timestamp: String,
        provider: String,
        model_id: String,
    },
    ThinkingLevelChange {
        id: String,
        timestamp: String,
        thinking_level: String,
    },
    ActiveToolsChange {
        id: String,
        timestamp: String,
        active_tool_names: Vec<String>,
    },
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum MetadataError {
    #[error("metadata entry needs an unused, nonempty id: {0}")]
    DuplicateId(String),
    #[error("invalid session metadata: {0}")]
    Invalid(String),
}
fn invalid(error: impl ToString) -> MetadataError {
    MetadataError::Invalid(error.to_string())
}

/// Retains the entry and its source id; effective fields are the replay cache.
/// Failure leaves the input unchanged. Id uniqueness covers active messages,
/// active records and all legacy entries, not immutable kept runtime branches.
pub fn apply(
    cp: &mut Checkpoint,
    update: MetadataUpdate,
    profile: &SawyerProfile,
) -> Result<(), MetadataError> {
    let mut header =
        Header::deserialize(cp.host.inline(HEADER).map_err(invalid)?).map_err(invalid)?;
    let mut settings = Settings::deserialize(cp.host.inline(archive::SETTINGS).map_err(invalid)?)
        .map_err(invalid)?;
    let entry = match update {
        MetadataUpdate::SessionInfo {
            id,
            timestamp,
            name,
        } => {
            let name = name.map(|value| {
                let trimmed = value.trim().to_owned();
                if !trimmed.is_empty() {
                    header.name = Some(trimmed.clone());
                }
                trimmed
            });
            SessionEntry::SessionInfo {
                id,
                parent_id: None,
                timestamp,
                name,
            }
        }
        MetadataUpdate::ModelChange {
            id,
            timestamp,
            provider,
            model_id,
        } => {
            settings.model = Some(ModelRef {
                provider: provider.clone(),
                model_id: model_id.clone(),
            });
            SessionEntry::ModelChange {
                id,
                parent_id: None,
                timestamp,
                provider,
                model_id,
            }
        }
        MetadataUpdate::ThinkingLevelChange {
            id,
            timestamp,
            thinking_level,
        } => {
            settings.thinking_level = Some(thinking_level.clone());
            SessionEntry::ThinkingLevelChange {
                id,
                parent_id: None,
                timestamp,
                thinking_level,
            }
        }
        MetadataUpdate::ActiveToolsChange {
            id,
            timestamp,
            active_tool_names,
        } => {
            settings.active_tool_names = Some(active_tool_names.clone());
            SessionEntry::ActiveToolsChange {
                id,
                parent_id: None,
                timestamp,
                active_tool_names,
            }
        }
    };
    let mut tree = archive::active_tree(cp).map_err(invalid)?;
    let id = entry.id();
    let mut duplicate = id.is_empty()
        || cp.messages.iter().any(|m| m.id.0 == id)
        || tree.records.iter().any(|r| r.entry.id() == id);
    if !duplicate {
        if let Some(record) = archive::source_record(cp) {
            duplicate = archive::scan_legacy(record, |source| {
                contains_entry_id(source, None, id).map_err(|e| e.to_string())
            })
            .map_err(invalid)?;
        }
    }
    if duplicate {
        return Err(MetadataError::DuplicateId(id.into()));
    }
    header.updated_at = archive::record_timestamp(&entry).into();
    tree.records.push(PlacedEntry {
        before_message: cp.messages.len(),
        parent: RecordParent::Chain,
        entry,
    });
    let mut next_host = cp.host.clone();
    *next_host.inline_mut(HEADER).map_err(invalid)? =
        serde_json::to_value(header).map_err(invalid)?;
    *next_host.inline_mut(archive::SETTINGS).map_err(invalid)? =
        serde_json::to_value(settings).map_err(invalid)?;
    *next_host.inline_mut(archive::TREE).map_err(invalid)? =
        serde_json::to_value(tree).map_err(invalid)?;
    let previous_host = std::mem::replace(&mut cp.host, next_host);
    if let Err(error) = profile.validate_metadata_commit(&previous_host, cp) {
        cp.host = previous_host;
        return Err(invalid(error));
    }
    Ok(())
}

#[cfg(test)]
#[path = "metadata_tests.rs"]
mod platform_tests;
