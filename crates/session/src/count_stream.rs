//! Shallow, read-only active-count projection. Checks framing and count inputs,
//! never execution authority. Kept payloads and legacy text are skipped.
use crate::{
    count::Eligibility,
    runtime_archive::{LegacySeed, LEGACY, TREE},
    runtime_import::HEADER,
    runtime_profile::{ListHeader, SawyerProfile},
};
use sawyer_runtime::{
    protocol::{Role, SCHEMA_VERSION},
    repository::{
        envelope::Header,
        file_codec::{
            self, DeltaMeta, NamespaceValueKind, Position, Projection, RecordVisitor, Slot,
            SnapshotMeta, VisitAction,
        },
        CodecError, Profile, ProjectionError,
    },
};
use serde::{
    de::{self, IgnoredAny, SeqAccess, Visitor},
    Deserialize, Deserializer,
};
use std::{fmt, io::Read};

pub struct CountProjection {
    pub header: Header,
    pub position: Position,
    pub count: u64,
    pub torn: bool,
}

/// Hash each payload while reading it. This is a count observation, not a
/// substitute for Profile validation.
pub fn read(
    reader: impl Read,
    identity: &str,
    profile: &SawyerProfile,
) -> Result<CountProjection, CodecError> {
    let projected = file_codec::project(
        reader,
        &profile.format(),
        CountFold {
            identity,
            profile,
            state: None,
        },
    )?;
    Ok(CountProjection {
        header: projected.header,
        position: projected.position,
        count: projected.output,
        torn: projected.torn,
    })
}

struct CountFold<'a> {
    identity: &'a str,
    profile: &'a SawyerProfile,
    state: Option<State>,
}

struct SnapshotStage {
    version: u32,
    lane: String,
    scope: String,
    messages: Bits,
    saw_messages: bool,
    host: Host,
}

impl RecordVisitor for SnapshotStage {
    fn section_action(&mut self, slot: Slot, _rows: usize) -> Result<VisitAction, ProjectionError> {
        if slot == Slot::Messages {
            self.saw_messages = true;
            Ok(VisitAction::Read)
        } else {
            Ok(VisitAction::Skip)
        }
    }

    fn on_section_row(&mut self, slot: Slot, raw_json: &[u8]) -> Result<(), ProjectionError> {
        if slot == Slot::Messages {
            let message: Message = serde_json::from_slice(raw_json)?;
            self.messages.set(self.messages.len, message.eligible());
        }
        Ok(())
    }

    fn finish_sections(&mut self) -> Result<(), ProjectionError> {
        if !self.saw_messages {
            return Err(ProjectionError::Invalid(
                "missing summary messages section".into(),
            ));
        }
        Ok(())
    }

    fn on_host_other(&mut self, _kind: NamespaceValueKind) -> Result<VisitAction, ProjectionError> {
        Err(ProjectionError::Invalid(
            "summary host must be an object".into(),
        ))
    }

    fn namespace_action(
        &mut self,
        key: &str,
        kind: NamespaceValueKind,
    ) -> Result<VisitAction, ProjectionError> {
        match key {
            TREE | HEADER => {
                if kind != NamespaceValueKind::Json {
                    return Err(ProjectionError::Invalid(
                        "summary metadata requires Json".into(),
                    ));
                }
                Ok(VisitAction::Read)
            }
            _ => Ok(VisitAction::Skip),
        }
    }

    fn on_namespace_json(&mut self, key: &str, raw_json: &[u8]) -> Result<(), ProjectionError> {
        match key {
            TREE => self.host.tree = Some(serde_json::from_slice(raw_json)?),
            HEADER => {
                let header: HeaderId = serde_json::from_slice(raw_json)?;
                self.host.header_id = Some(header.id);
            }
            _ => {}
        }
        Ok(())
    }

    fn on_namespace_skipped(
        &mut self,
        key: &str,
        _kind: NamespaceValueKind,
    ) -> Result<(), ProjectionError> {
        if key == LEGACY {
            self.host.legacy = true;
        }
        Ok(())
    }
}

struct DeltaStage {
    delta: Delta,
    saw_messages: bool,
}

impl DeltaStage {
    fn push_change(&mut self, change: Change) {
        if matches!(change, Change::Skip) {
            return;
        }
        match &mut self.delta.host {
            Some(HostPatch::Namespaces(changes)) => changes.0.push(change),
            None => self.delta.host = Some(HostPatch::Namespaces(Changes(vec![change]))),
            Some(HostPatch::Replace(host)) => match change {
                Change::Tree(tree) => host.tree = tree,
                Change::Legacy(present) => host.legacy = present,
                Change::Header(header) => host.header_id = header.map(|h| h.id),
                Change::Skip => {}
            },
        }
    }
}

impl RecordVisitor for DeltaStage {
    fn section_action(&mut self, slot: Slot, _rows: usize) -> Result<VisitAction, ProjectionError> {
        if slot == Slot::Messages {
            if self.delta.messages.is_none() {
                return Err(ProjectionError::Invalid(
                    "unexpected messages section".into(),
                ));
            }
            self.saw_messages = true;
            Ok(VisitAction::Read)
        } else {
            Ok(VisitAction::Skip)
        }
    }

    fn on_compact_row(&mut self, slot: Slot, raw_json: &[u8]) -> Result<(), ProjectionError> {
        // Block ignores both tool variants. Only text and images affect eligibility.
        self.on_section_row(slot, raw_json)
    }

    fn on_section_row(&mut self, slot: Slot, raw_json: &[u8]) -> Result<(), ProjectionError> {
        if slot == Slot::Messages {
            let patch =
                self.delta.messages.as_mut().ok_or_else(|| {
                    ProjectionError::Invalid("unexpected messages section".into())
                })?;
            patch.replacements.push(serde_json::from_slice(raw_json)?);
        }
        Ok(())
    }

    fn finish_sections(&mut self) -> Result<(), ProjectionError> {
        if self.delta.messages.is_some() && !self.saw_messages {
            return Err(ProjectionError::Invalid(
                "missing summary messages section".into(),
            ));
        }
        Ok(())
    }

    fn on_host_replace(&mut self) -> Result<(), ProjectionError> {
        self.delta.host = Some(HostPatch::Replace(Host::default()));
        Ok(())
    }

    fn on_host_other(&mut self, _kind: NamespaceValueKind) -> Result<VisitAction, ProjectionError> {
        Err(ProjectionError::Invalid(
            "summary host must be an object".into(),
        ))
    }

    fn on_namespace_removed(&mut self, key: &str) -> Result<(), ProjectionError> {
        let change = match key {
            TREE => Change::Tree(None),
            HEADER => Change::Header(None),
            LEGACY => Change::Legacy(false),
            _ => Change::Skip,
        };
        self.push_change(change);
        Ok(())
    }

    fn namespace_action(
        &mut self,
        key: &str,
        kind: NamespaceValueKind,
    ) -> Result<VisitAction, ProjectionError> {
        match key {
            TREE | HEADER => {
                if kind != NamespaceValueKind::Json {
                    return Err(ProjectionError::Invalid(
                        "summary metadata requires Json".into(),
                    ));
                }
                Ok(VisitAction::Read)
            }
            _ => Ok(VisitAction::Skip),
        }
    }

    fn on_namespace_json(&mut self, key: &str, raw_json: &[u8]) -> Result<(), ProjectionError> {
        match key {
            TREE => self.push_change(Change::Tree(Some(serde_json::from_slice(raw_json)?))),
            HEADER => self.push_change(Change::Header(Some(serde_json::from_slice(raw_json)?))),
            _ => {}
        }
        Ok(())
    }

    fn on_namespace_skipped(
        &mut self,
        key: &str,
        _kind: NamespaceValueKind,
    ) -> Result<(), ProjectionError> {
        if key == LEGACY {
            self.push_change(Change::Legacy(true));
        }
        Ok(())
    }
}

impl Projection for CountFold<'_> {
    const EXPAND_TOOL_BODIES: bool = false;
    type Snapshot = SnapshotStage;
    type Delta = DeltaStage;
    type Output = u64;

    fn begin_snapshot(
        &mut self,
        meta: &SnapshotMeta<'_>,
    ) -> Result<Self::Snapshot, ProjectionError> {
        if meta.header.identity != self.identity {
            return Err(ProjectionError::Invalid(
                "summary identity differs from selected session".into(),
            ));
        }
        let display = meta
            .header
            .display
            .as_ref()
            .ok_or_else(|| ProjectionError::Invalid("deleted session has no summary".into()))?;
        self.profile
            .validate_metadata(display, self.identity)
            .map_err(ProjectionError::Invalid)?;
        let Some(live) = &meta.live else {
            return Err(ProjectionError::Invalid(
                "summary header and snapshot disagree".into(),
            ));
        };
        let live_display = ListHeader::deserialize(live.display)?;
        if meta.schema != meta.header.schema
            || meta.profile != &meta.header.profile
            || meta.identity != self.identity
            || meta.revision != meta.header.revision
            || serde_json::to_value(&live_display)? != *display
        {
            return Err(ProjectionError::Invalid(
                "summary header and snapshot disagree".into(),
            ));
        }
        Ok(SnapshotStage {
            version: live.version,
            lane: live.lane.to_owned(),
            scope: live.scope.to_owned(),
            messages: Bits::default(),
            saw_messages: false,
            host: Host::default(),
        })
    }

    fn apply_snapshot(&mut self, snapshot: Self::Snapshot) -> Result<(), ProjectionError> {
        let state = State {
            version: snapshot.version,
            lane: snapshot.lane,
            scope: snapshot.scope,
            messages: snapshot.messages,
            host: snapshot.host,
        };
        state.validate(self.identity)?;
        self.state = Some(state);
        Ok(())
    }

    fn begin_delta(&mut self, meta: &DeltaMeta<'_>) -> Result<Self::Delta, ProjectionError> {
        Ok(DeltaStage {
            delta: Delta {
                schema: meta.schema,
                version: meta.version,
                lane: meta.lane.to_owned(),
                scope: meta.scope.to_owned(),
                messages: meta.messages_length.map(|length| Patch {
                    length,
                    replacements: Vec::new(),
                }),
                host: None,
            },
            saw_messages: false,
        })
    }

    fn apply_delta(&mut self, delta: Self::Delta, _revision: u64) -> Result<(), ProjectionError> {
        let state = self
            .state
            .as_mut()
            .ok_or_else(|| ProjectionError::Invalid("missing summary snapshot".into()))?;
        state.apply(delta.delta, self.identity)
    }

    fn finish(self) -> Result<Self::Output, ProjectionError> {
        self.state
            .ok_or_else(|| ProjectionError::Invalid("missing summary snapshot".into()))?
            .count()
    }
}

struct State {
    version: u32,
    lane: String,
    scope: String,
    messages: Bits,
    host: Host,
}

const LEGACY_SCHEMA_VERSION: u32 = 17;
/// The version before nested tool calls. Its summary fields are the same.
const PREVIOUS_SCHEMA_VERSION: u32 = 18;

impl State {
    fn validate(&self, identity: &str) -> Result<(), ProjectionError> {
        if !matches!(
            self.version,
            LEGACY_SCHEMA_VERSION | PREVIOUS_SCHEMA_VERSION | SCHEMA_VERSION
        ) || self.lane != identity
            || self.scope.is_empty()
            || self.host.header_id.as_deref() != Some(identity)
        {
            return Err(ProjectionError::Invalid(
                "invalid summary checkpoint identity/version/scope".into(),
            ));
        }
        self.host.validate(self.messages.len)?;
        self.count()?;
        Ok(())
    }

    fn count(&self) -> Result<u64, ProjectionError> {
        let seed = self.host.tree.as_ref().and_then(|t| t.legacy.as_ref());
        let start = seed.map_or(0, |s| s.seed_len);
        let value = seed.map_or(0, |s| s.count.value);
        value
            .checked_add(self.messages.count_from(start))
            .ok_or_else(|| ProjectionError::Invalid("session turn count overflow".into()))
    }

    fn apply(&mut self, delta: Delta, identity: &str) -> Result<(), ProjectionError> {
        if delta.schema != 1
            || delta.version != self.version
            || delta.lane != self.lane
            || delta.scope != self.scope
        {
            return Err(ProjectionError::Invalid(
                "invalid summary checkpoint delta".into(),
            ));
        }
        if let Some(patch) = delta.messages {
            patch.apply(&mut self.messages)?;
        }
        if let Some(patch) = delta.host {
            patch.apply(&mut self.host)?;
        }
        self.validate(identity)
    }
}

struct Delta {
    schema: u32,
    version: u32,
    lane: String,
    scope: String,
    messages: Option<Patch>,
    host: Option<HostPatch>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Patch {
    length: usize,
    replacements: Vec<(usize, Message)>,
}

impl Patch {
    fn apply(self, bits: &mut Bits) -> Result<(), ProjectionError> {
        // Do not reserve length. A malformed large length with holes must fail
        // before allocation. Only consecutive replacements can extend bits.
        let mut end = bits.len.min(self.length);
        let mut previous = None;
        for (index, _) in &self.replacements {
            if *index >= self.length || previous.is_some_and(|old| old >= *index) || *index > end {
                return Err(ProjectionError::Invalid(
                    "invalid summary positional patch".into(),
                ));
            }
            if *index == end {
                end += 1;
            }
            previous = Some(*index);
        }
        if end != self.length {
            return Err(ProjectionError::Invalid(
                "incomplete summary positional patch".into(),
            ));
        }
        bits.truncate(self.length);
        for (index, message) in self.replacements {
            bits.set(index, message.eligible());
        }
        Ok(())
    }
}

#[derive(Default)]
struct Bits {
    words: Vec<u64>,
    len: usize,
}

impl Bits {
    fn set(&mut self, index: usize, value: bool) {
        if index == self.len {
            self.len += 1;
            if index / 64 == self.words.len() {
                self.words.push(0);
            }
        }
        let mask = 1u64 << (index % 64);
        if value {
            self.words[index / 64] |= mask;
        } else {
            self.words[index / 64] &= !mask;
        }
    }

    fn truncate(&mut self, len: usize) {
        self.len = self.len.min(len);
        self.words.truncate(self.len.div_ceil(64));
        if !self.len.is_multiple_of(64) {
            if let Some(last) = self.words.last_mut() {
                *last &= (1u64 << (self.len % 64)) - 1;
            }
        }
    }

    fn count_from(&self, start: usize) -> u64 {
        self.words
            .iter()
            .enumerate()
            .filter(|(index, _)| *index >= start / 64)
            .map(|(index, word)| {
                let word = if index == start / 64 {
                    word & (u64::MAX << (start % 64))
                } else {
                    *word
                };
                u64::from(word.count_ones())
            })
            .sum()
    }
}

#[derive(Deserialize)]
struct Message {
    role: Role,
    content: Content,
}

impl Message {
    fn eligible(self) -> bool {
        self.role == Role::User && self.content.0.finish()
    }
}

struct Content(Eligibility);

#[derive(Deserialize)]
enum Block {
    Text(TextStart),
    Image(IgnoredAny),
    ToolCall(IgnoredAny),
    ToolResult(IgnoredAny),
    Extension(IgnoredAny),
}

// deserialize_str borrows serde_json's scratch for escaped or reader strings.
// Returning one character avoids an owned String beside that scratch.
struct TextStart(Option<char>);

impl<'de> Deserialize<'de> for TextStart {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = TextStart;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("text string")
            }
            fn visit_str<E: de::Error>(self, value: &str) -> Result<TextStart, E> {
                Ok(TextStart(value.chars().find(|c| !c.is_whitespace())))
            }
            fn visit_string<E: de::Error>(self, value: String) -> Result<TextStart, E> {
                self.visit_str(&value)
            }
        }
        de.deserialize_str(V)
    }
}

impl<'de> Deserialize<'de> for Content {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct V;
        impl<'de> Visitor<'de> for V {
            type Value = Content;
            fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
                f.write_str("content block sequence")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Content, A::Error> {
                let mut eligible = Eligibility::default();
                while let Some(block) = seq.next_element::<Block>()? {
                    match block {
                        Block::Text(text) => eligible.text_prefix(text.0),
                        _ => eligible.non_text(),
                    }
                }
                Ok(Content(eligible))
            }
        }
        de.deserialize_seq(V)
    }
}

#[derive(Default)]
struct Host {
    tree: Option<Tree>,
    legacy: bool,
    header_id: Option<String>,
}

#[derive(Deserialize)]
struct Tree {
    legacy: Option<LegacySeed>,
}

#[derive(Deserialize)]
struct HeaderId {
    id: String,
}

impl Host {
    fn validate(&self, length: usize) -> Result<(), ProjectionError> {
        if let Some(seed) = self.tree.as_ref().and_then(|t| t.legacy.as_ref()) {
            seed.count
                .validate()
                .map_err(|e| ProjectionError::Invalid(e.to_string()))?;
            if !self.legacy
                || seed.seed_len > length
                || seed.preview_message.is_some_and(|i| i >= seed.seed_len)
                || (seed.leaf_ordinal.is_none() && (seed.seed_len != 0 || seed.count.value != 0))
            {
                return Err(ProjectionError::Invalid(
                    "invalid summary seed bounds or source presence".into(),
                ));
            }
        }
        Ok(())
    }
}

enum HostPatch {
    Replace(Host),
    Namespaces(Changes),
}

enum Change {
    Tree(Option<Tree>),
    Legacy(bool),
    Header(Option<HeaderId>),
    Skip,
}

#[derive(Default)]
struct Changes(Vec<Change>);

impl HostPatch {
    fn apply(self, host: &mut Host) -> Result<(), ProjectionError> {
        match self {
            Self::Replace(next) => *host = next,
            Self::Namespaces(changes) => {
                for change in changes.0 {
                    match change {
                        Change::Tree(next) => {
                            if next.is_none() && host.tree.is_none() {
                                return Err(ProjectionError::Invalid(
                                    "removing absent summary tree".into(),
                                ));
                            }
                            host.tree = next;
                        }
                        Change::Legacy(next) => {
                            if !next && !host.legacy {
                                return Err(ProjectionError::Invalid(
                                    "removing absent summary source".into(),
                                ));
                            }
                            host.legacy = next;
                        }
                        Change::Header(next) => {
                            if next.is_none() && host.header_id.is_none() {
                                return Err(ProjectionError::Invalid(
                                    "removing absent summary header".into(),
                                ));
                            }
                            host.header_id = next.map(|h| h.id);
                        }
                        Change::Skip => {}
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "count_stream_tests.rs"]
mod tests;
