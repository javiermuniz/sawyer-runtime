//! Bounded list text. This observes validated messages; it grants no authority.
use crate::runtime_archive::{LegacySeed, TREE};
use sawyer_runtime::checkpoint::Checkpoint;
use sawyer_runtime_host::codec::user_text;
use serde::{Deserialize, Serialize};

pub const LIMIT: usize = 60;

/// Required even for an empty branch. Absence is not an empty preview.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Preview {
    Empty,
    Text(crate::runtime_profile::Text),
}

pub fn eligible_line(text: &str) -> Option<&str> {
    let line = text.trim().lines().next().unwrap_or("").trim();
    (!line.is_empty()).then_some(line)
}

impl Preview {
    pub fn from_text(text: &str) -> Self {
        // Only whitespace after the limit can still affect whether the line
        // was truncated. Stop at the first later non-whitespace character,
        // without searching the rest of a potentially enormous first line.
        let mut value = String::with_capacity(LIMIT);
        let mut last_non_whitespace = 0;
        for (position, ch) in text.trim_start().chars().enumerate() {
            if ch == '\n' {
                break;
            }
            if position < LIMIT {
                value.push(ch);
            }
            if !ch.is_whitespace() {
                if position >= LIMIT {
                    return Self::Text(crate::runtime_profile::Text { value, cut: true });
                }
                last_non_whitespace = value.len();
            }
        }
        value.truncate(last_non_whitespace);
        if value.is_empty() {
            Self::Empty
        } else {
            Self::Text(crate::runtime_profile::Text { value, cut: false })
        }
    }

    pub fn label(&self) -> String {
        match self {
            Self::Empty => "(no messages)".into(),
            Self::Text(text) if text.cut => format!("{}…", text.value),
            Self::Text(text) => text.value.clone(),
        }
    }

    pub(crate) fn valid(&self) -> bool {
        match self {
            Self::Empty => true,
            Self::Text(text) => {
                text.valid(LIMIT)
                    && !text.value.is_empty()
                    && !text.value.contains('\n')
                    && text.value.trim_start() == text.value
                    && (text.cut || text.value.trim_end() == text.value)
            }
        }
    }

    pub fn project(cp: &Checkpoint) -> Result<Self, String> {
        let seed = cp
            .host
            .get_inline(TREE)
            .and_then(|tree| tree.get("legacy"))
            .map(Option::<LegacySeed>::deserialize)
            .transpose()
            .map_err(|error| error.to_string())?
            .flatten();
        let start = match seed {
            Some(LegacySeed {
                seed_len,
                preview_message: Some(ordinal),
                ..
            }) => {
                if ordinal >= seed_len {
                    return Err("legacy preview ordinal is outside seed".into());
                }
                let text = cp
                    .messages
                    .get(ordinal)
                    .and_then(|m| user_text(m))
                    .ok_or("legacy preview ordinal is not a text user")?;
                let preview = Self::from_text(text);
                if matches!(preview, Self::Empty) {
                    return Err("legacy preview ordinal is empty".into());
                }
                return Ok(preview);
            }
            Some(seed) => seed.seed_len,
            None => 0,
        };
        for message in cp.messages.iter().skip(start) {
            if let Some(text) = user_text(message) {
                let preview = Self::from_text(text);
                if preview != Self::Empty {
                    return Ok(preview);
                }
            }
        }
        Ok(Self::Empty)
    }
}

#[cfg(test)]
#[path = "preview_tests.rs"]
mod tests;
