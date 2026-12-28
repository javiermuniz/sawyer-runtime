//! Advisory active-branch turn counts. This never authorizes opening a session.
use crate::{
    runtime_archive::{LegacySeed, LEGACY, TREE},
    session::{legacy::LegacyDocument, SessionEntry},
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    protocol::{Content, Message, Role},
    repository::footer::FooterCount,
};
use sawyer_runtime_messages::{InputContent, Message as TypedMessage, UserContent};
use serde::{Deserialize, Serialize};

pub const RULE: u64 = 1;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum CountError {
    #[error("unsupported legacy count rule {0}")]
    UnsupportedRule(u64),
    #[error("invalid count metadata: {0}")]
    Metadata(String),
    #[error("session turn count overflow")]
    Overflow,
}

/// The immutable contribution of genuine entries on the imported selected path.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyCount {
    pub rule: u64,
    pub value: u64,
}
impl LegacyCount {
    pub fn validate(&self) -> Result<(), CountError> {
        if self.rule != RULE {
            return Err(CountError::UnsupportedRule(self.rule));
        }
        Ok(())
    }

    pub fn from_document(doc: &LegacyDocument) -> Result<Self, CountError> {
        let mut value = 0u64;
        for &ordinal in doc.path_ordinals() {
            let SessionEntry::Message { message, .. } = &doc.entries()[ordinal] else {
                continue;
            };
            value = value
                .checked_add(u64::from(legacy_message(message)))
                .ok_or(CountError::Overflow)?;
        }
        Ok(Self { rule: RULE, value })
    }
}

pub(crate) fn legacy_message(message: &TypedMessage) -> bool {
    let TypedMessage::User(user) = message else {
        return false;
    };
    let mut eligible = Eligibility::default();
    match &user.content {
        UserContent::Text(text) => eligible.text(text),
        UserContent::Blocks(blocks) => {
            for block in blocks {
                match block {
                    InputContent::Text(text) => eligible.text(&text.text),
                    InputContent::Image(_) => eligible.non_text(),
                    _ => eligible.non_text(),
                }
            }
        }
    }
    eligible.finish()
}

/// Text blocks joined with spaces have the same first non-whitespace character.
/// Consume every block kind even after finding that character: an image makes
/// the complete message ineligible. Missing text in a raw text block is skipped.
#[derive(Default)]
pub struct Eligibility {
    first: Option<char>,
    non_text: bool,
}
impl Eligibility {
    pub fn text(&mut self, text: &str) {
        if self.first.is_none() {
            self.first = text.chars().find(|c| !c.is_whitespace());
        }
    }
    /// A streaming text visitor has already inspected the decoded scratch.
    pub(crate) fn text_prefix(&mut self, first: Option<char>) {
        self.first = self.first.or(first);
    }
    pub fn non_text(&mut self) {
        self.non_text = true;
    }
    pub fn finish(self) -> bool {
        !self.non_text && self.first.is_some_and(|c| c != '<')
    }
}

pub fn native_message(message: &Message) -> bool {
    if message.role != Role::User {
        return false;
    }
    let mut eligible = Eligibility::default();
    for block in &message.content {
        match block {
            Content::Text(text) => eligible.text(text),
            _ => eligible.non_text(),
        }
    }
    eligible.finish()
}

fn seed(cp: &Checkpoint) -> Result<Option<LegacySeed>, CountError> {
    let seed = cp
        .host
        .get_inline(TREE)
        .and_then(|tree| tree.get("legacy"))
        .map(Option::<LegacySeed>::deserialize)
        .transpose()
        .map_err(|e| CountError::Metadata(e.to_string()))?
        .flatten();
    if let Some(seed) = &seed {
        seed.count.validate()?;
        if seed.seed_len > cp.messages.len()
            || (seed.leaf_ordinal.is_none() && (seed.seed_len != 0 || seed.count.value != 0))
            || !crate::runtime_archive::source_record(cp).is_some_and(|record| match record {
                sawyer_runtime::host_value::NamespaceRecord::Json(value) => value.is_string(),
                sawyer_runtime::host_value::NamespaceRecord::Pinned(_) => true,
                _ => false,
            })
        {
            return Err(CountError::Metadata("legacy seed bounds or source".into()));
        }
    }
    Ok(seed)
}

fn same_source(a: &Checkpoint, b: &Checkpoint) -> bool {
    match (
        a.host
            .as_object()
            .and_then(|host| host.records().get(LEGACY)),
        b.host
            .as_object()
            .and_then(|host| host.records().get(LEGACY)),
    ) {
        (None, None) => true,
        (Some(a), Some(b)) => a.ptr_eq(b),
        _ => false,
    }
}

/// Reuse only a count derived from the exact prior checkpoint in this process.
/// The legacy contribution comes from its validated seed, never by copying or
/// parsing the retained source string. No kept branch contributes to this row.
pub fn checkpoint(
    before: Option<(&Checkpoint, FooterCount)>,
    after: &Checkpoint,
) -> Result<FooterCount, CountError> {
    let current_seed = seed(after)?;
    let start = current_seed.as_ref().map_or(0, |seed| seed.seed_len);
    if let Some((old, count)) = before {
        if count.rule == RULE && seed(old)? == current_seed && same_source(old, after) {
            let mut value = Some(count.value);
            for index in start..old.messages.len().max(after.messages.len()) {
                let previous = old.messages.records().get(index);
                let next = after.messages.records().get(index);
                if matches!((previous, next), (Some(a), Some(b)) if a.ptr_eq(b)) {
                    continue;
                }
                value = value
                    .and_then(|n| {
                        n.checked_sub(u64::from(previous.is_some_and(|m| native_message(m))))
                    })
                    .and_then(|n| {
                        n.checked_add(u64::from(next.is_some_and(|m| native_message(m))))
                    });
                if value.is_none() {
                    break;
                }
            }
            if let Some(value) = value {
                return Ok(FooterCount { rule: RULE, value });
            }
            // The in-process cache is advisory. A failed subtraction/addition
            // must not refuse a valid write: derive again from the content.
        }
    }
    let mut value = current_seed.as_ref().map_or(0, |seed| seed.count.value);
    for message in after.messages.iter().skip(start) {
        value = value
            .checked_add(u64::from(native_message(message)))
            .ok_or(CountError::Overflow)?;
    }
    Ok(FooterCount { rule: RULE, value })
}

#[cfg(test)]
#[path = "count_tests.rs"]
mod tests;
