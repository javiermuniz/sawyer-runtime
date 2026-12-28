//! Sawyer policies over the shared single-image repository. No CLI cutover yet.
use crate::{
    runtime_archive as archive,
    runtime_import::{self as import, Header, Settings, HEADER},
    session::legacy::{header_metadata, LegacyDocument},
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    edits::AdmittedEdit,
    protocol::{Error, EventKind, Grant, HistoryDisposition, HistoryEdit, Limits},
    repository::{
        profile::{LegacySource, SourceCleanup},
        Format, Profile, RepositoryError,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{any::Any, borrow::Cow, sync::Arc};

#[derive(Clone)]
pub struct SawyerProfile {
    creation_scope: CreationScope,
    limits: Limits,
}

#[derive(Clone)]
enum CreationScope {
    Explicit(String),
    SessionIdentity,
}
impl SawyerProfile {
    pub fn new(scope: String, limits: Limits) -> Self {
        Self {
            creation_scope: CreationScope::Explicit(scope),
            limits,
        }
    }

    pub(crate) fn native(limits: Limits) -> Self {
        Self {
            creation_scope: CreationScope::SessionIdentity,
            limits,
        }
    }

    // A new version is required to change this stored creation default.
    // Opening or forking an existing image preserves its own scope.
    pub(crate) fn scope_for(&self, id: &str) -> std::borrow::Cow<'_, str> {
        match &self.creation_scope {
            CreationScope::Explicit(scope) => scope.as_str().into(),
            CreationScope::SessionIdentity => format!("sawyer-session-v1:{id}").into(),
        }
    }
}
fn error(value: impl ToString) -> String {
    value.to_string()
}
fn same_record(a: &Checkpoint, b: &Checkpoint, key: &str) -> bool {
    same_host_record(&a.host, &b.host, key)
}
fn same_host_record(
    a: &sawyer_runtime::host_value::HostValue,
    b: &sawyer_runtime::host_value::HostValue,
    key: &str,
) -> bool {
    match (
        a.as_object().and_then(|o| o.records().get(key)),
        b.as_object().and_then(|o| o.records().get(key)),
    ) {
        (Some(a), Some(b)) => a.ptr_eq(b),
        _ => false,
    }
}
fn identity(cp: &Checkpoint, expected: &str) -> Result<(), String> {
    if expected.is_empty()
        || cp.lane.0 != expected
        || cp
            .host
            .get_inline(HEADER)
            .and_then(|v| v.get("id"))
            .and_then(Value::as_str)
            != Some(expected)
    {
        return Err("Sawyer header identity differs from envelope or lane".into());
    }
    Ok(())
}
struct SawyerLegacySource {
    plan: import::ImportPlan,
    complete: bool,
}

impl LegacySource for SawyerLegacySource {
    fn is_complete(&self) -> bool {
        self.complete
    }
    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn downcast_legacy(legacy: &dyn LegacySource) -> Result<&import::ImportPlan, RepositoryError> {
    legacy
        .as_any()
        .downcast_ref::<SawyerLegacySource>()
        .map(|source| &source.plan)
        .ok_or_else(|| {
            RepositoryError::Profile("legacy source was not decoded by SawyerProfile".into())
        })
}

impl SawyerProfile {
    /// Validate a host-only metadata commit without cloning the full checkpoint.
    pub(crate) fn validate_metadata_commit(
        &self,
        before_host: &sawyer_runtime::host_value::HostValue,
        after: &Checkpoint,
    ) -> Result<(), String> {
        identity(after, &after.lane.0)?;
        if !same_host_record(before_host, &after.host, HEADER) {
            import::validate_header_commit_hosts(Some(before_host), &after.host, &after.lane.0)?;
        }
        if !same_host_record(before_host, &after.host, archive::SETTINGS) {
            Settings::deserialize(after.host.inline(archive::SETTINGS)?).map_err(error)?;
        }
        archive::validate_commit_hosts(Some((before_host, after.messages.len())), after)
            .map_err(error)
    }
}
impl Profile for SawyerProfile {
    fn pin_text_namespace(&self, key: &str) -> bool {
        key == archive::LEGACY || key.starts_with(archive::PREFIX)
    }
    fn append_preserving_clear(&self) -> bool {
        true
    }
    fn snapshot_on_compaction(&self) -> bool {
        true
    }
    fn footer_count(
        &self,
        before: Option<(&Checkpoint, sawyer_runtime::repository::footer::FooterCount)>,
        after: &Checkpoint,
    ) -> Result<sawyer_runtime::repository::footer::FooterCount, String> {
        crate::count::checkpoint(before, after).map_err(error)
    }
    fn source_cleanup(&self) -> SourceCleanup {
        SourceCleanup::ImportCallOnly
    }
    fn format(&self) -> Format {
        Format {
            name: "sawyer.session".into(),
            version: 2,
        }
    }
    fn validate_checkpoint(&self, cp: &Checkpoint, id: &str) -> Result<(), String> {
        cp.validate().map_err(error)?;
        crate::runtime_codec::validate_checkpoint(None, cp)?;
        identity(cp, id)?;
        Header::deserialize(cp.host.inline(HEADER)?).map_err(error)?;
        Settings::deserialize(cp.host.inline(archive::SETTINGS)?).map_err(error)?;
        archive::validate_active(cp).map_err(error)
    }
    fn validate_commit(
        &self,
        before: Option<&Checkpoint>,
        after: &Checkpoint,
        id: &str,
    ) -> Result<(), String> {
        crate::runtime_codec::validate_checkpoint(before, after)?;
        identity(after, id)?;
        if !before.is_some_and(|old| same_record(old, after, HEADER)) {
            import::validate_header_commit(before, after)?;
        }
        if !before.is_some_and(|old| same_record(old, after, archive::SETTINGS)) {
            Settings::deserialize(after.host.inline(archive::SETTINGS)?).map_err(error)?;
        }
        let prior_event = before.map_or(0, |old| old.next_event);
        for event in after.events.iter().filter(|e| e.sequence > prior_event) {
            match event.kind {
                EventKind::HistoryEdited {
                    kind: HistoryEdit::Clear(HistoryDisposition::Erase),
                    ..
                } => return Err(LOSSLESS.into()),
                // A retract drops answers. It is valid only when the same
                // commit keeps the branch that held them.
                EventKind::HistoryEdited {
                    kind: HistoryEdit::Retract,
                    ..
                } => {
                    let kept = match before {
                        Some(before) => archive::kept_branch_of(before, after),
                        // A whole image, for example a fork source: the edit
                        // was checked at its commit, and its kept branch is
                        // still in the index. An edit increments the epoch.
                        None => archive::kept_branch_at(after, event.epoch.checked_sub(1)),
                    };
                    if !kept.map_err(error)? {
                        return Err(LOSSLESS.into());
                    }
                }
                _ => {}
            }
        }
        archive::validate_commit(before, after).map_err(error)
    }
    fn metadata(&self, cp: &Checkpoint) -> Result<Value, String> {
        serde_json::to_value(ListHeader::project(cp)?).map_err(error)
    }
    fn stored_checkpoint<'a>(&self, cp: &'a Checkpoint) -> Cow<'a, Checkpoint> {
        // This request is an in-flight cache of shared history records. Recovery
        // always discards it before execution. Serializing it at model intent
        // would write the retained transcript again on every ordinary append.
        // Keep the live request intact. Storage tests compare whole recovered
        // checkpoints through both snapshot and delta decoding.
        if cp
            .context
            .as_ref()
            .is_none_or(|context| context.model_request.is_empty())
        {
            return Cow::Borrowed(cp);
        }
        let mut stored = cp.clone();
        if let Some(context) = &mut stored.context {
            context.model_request.clear();
        }
        Cow::Owned(stored)
    }
    fn validate_metadata(&self, metadata: &Value, id: &str) -> Result<(), String> {
        let header = ListHeader::deserialize(metadata).map_err(error)?;
        header.validate()?;
        if header.id != Text::project(id, ID_LIMIT) {
            return Err("projected identity differs from envelope".into());
        }
        Ok(())
    }
    fn list_metadata(&self, metadata: &Value) -> Result<Value, String> {
        ListHeader::deserialize(metadata)
            .map_err(error)?
            .validate()?;
        Ok(metadata.clone())
    }
    fn metadata_changed(&self, before: &Checkpoint, after: &Checkpoint) -> bool {
        if same_record(before, after, HEADER) && same_record(before, after, archive::SETTINGS) {
            return match (
                crate::preview::Preview::project(before),
                crate::preview::Preview::project(after),
            ) {
                (Ok(a), Ok(b)) => a != b,
                _ => true,
            };
        }
        match (self.metadata(before), self.metadata(after)) {
            (Ok(a), Ok(b)) => a != b,
            _ => true,
        }
    }
    fn decode_legacy_source(
        &self,
        bytes: &[u8],
        id: &str,
    ) -> Result<Arc<dyn LegacySource>, RepositoryError> {
        self.decode_owned_legacy_source(bytes.to_vec(), id)
    }
    fn decode_owned_legacy_source(
        &self,
        bytes: Vec<u8>,
        id: &str,
    ) -> Result<Arc<dyn LegacySource>, RepositoryError> {
        let document = LegacyDocument::decode_owned(bytes, id)
            .map_err(|e| RepositoryError::Profile(e.to_string()))?;
        Ok(Arc::new(SawyerLegacySource {
            complete: document.complete(),
            plan: import::ImportPlan::new(&document).map_err(RepositoryError::Profile)?,
        }))
    }
    fn checkpoint_for_legacy(
        &self,
        legacy: &dyn LegacySource,
    ) -> Result<Checkpoint, RepositoryError> {
        let plan = downcast_legacy(legacy)?;
        plan.convert(&self.scope_for(&plan.header.id), self.limits.clone())
            .map_err(RepositoryError::Profile)
    }
    fn validate_legacy_import(
        &self,
        legacy: &dyn LegacySource,
        cp: &Checkpoint,
    ) -> Result<(), RepositoryError> {
        let plan = downcast_legacy(legacy)?;
        plan.validate(cp, &self.scope_for(&plan.header.id), &self.limits)
            .map_err(RepositoryError::Profile)
    }
    fn legacy_list_metadata(&self, bytes: &[u8], id: &str) -> Result<Value, String> {
        // Header-only discovery is not a context preview. The legacy reader
        // supplies that preview and canonical precedence without importing.
        let header = header_metadata(bytes).ok_or("missing legacy source header")?;
        if header.id != id {
            return Err("legacy header identity differs from selected identity".into());
        }
        serde_json::to_value(ListHeader {
            id: Text::project(&header.id, ID_LIMIT),
            created_at: Text::project(&header.created_at, TIME_LIMIT),
            cwd: Text::project(&header.cwd, CWD_LIMIT),
            parent_id: None,
            name: None,
            model: None,
            preview: crate::preview::Preview::Empty,
        })
        .map_err(error)
    }
    fn audit_tool(&self, grant: &Grant) -> String {
        grant.call.name.clone()
    }
}

const LOSSLESS: &str = "Sawyer permits only history edits that keep the old branch";

/// Caller authentication belongs to the controller. This policy only chooses
/// which history mutation Sawyer can admit after that authentication.
/// Both admitted edits keep the old branch: a clear keeps all of it, and a
/// retract keeps the branch whose answers it drops. `settings` describe a
/// retract's retry; a clear ignores them.
pub fn prepare_edit(
    cp: &Checkpoint,
    kind: HistoryEdit,
    settings: serde_json::Value,
    principal: &str,
) -> Result<AdmittedEdit, Error> {
    match kind {
        HistoryEdit::Clear(HistoryDisposition::Preserve) => {
            archive::prepare(cp, principal).map_err(Into::into)
        }
        HistoryEdit::Retract => {
            archive::prepare_retract(cp, settings, principal).map_err(Into::into)
        }
        HistoryEdit::Clear(HistoryDisposition::Erase) => Err(Error::Operation(LOSSLESS.into())),
        _ => Err(Error::Operation("unsupported history edit".into())),
    }
}

const ID_LIMIT: usize = 256;
const TIME_LIMIT: usize = 64;
const CWD_LIMIT: usize = 2048;
const NAME_LIMIT: usize = 256;
const PROVIDER_LIMIT: usize = 128;
const MODEL_LIMIT: usize = 256;

/// A display prefix, never a canonical identity or a stored-field replacement.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Text {
    pub value: String,
    pub cut: bool,
}
impl Text {
    pub(crate) fn project(value: &str, limit: usize) -> Self {
        match value.char_indices().nth(limit) {
            Some((end, _)) => Self {
                value: value[..end].into(),
                cut: true,
            },
            None => Self {
                value: value.into(),
                cut: false,
            },
        }
    }
    pub(crate) fn valid(&self, limit: usize) -> bool {
        let count = self.value.chars().count();
        count <= limit && (!self.cut || count == limit)
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListModel {
    pub provider: Text,
    pub id: Text,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ListHeader {
    pub id: Text,
    pub created_at: Text,
    pub cwd: Text,
    pub parent_id: Option<Text>,
    pub name: Option<Text>,
    pub model: Option<ListModel>,
    pub preview: crate::preview::Preview,
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HeaderRef<'a> {
    #[serde(borrow)]
    id: &'a str,
    #[serde(borrow)]
    created_at: &'a str,
    #[serde(borrow, rename = "updated_at")]
    _updated_at: &'a str,
    #[serde(borrow)]
    cwd: &'a str,
    #[serde(borrow)]
    name: Option<&'a str>,
    #[serde(borrow)]
    parent_id: Option<&'a str>,
    #[serde(borrow, rename = "parent_session_path")]
    _parent_session_path: Option<&'a str>,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ModelRef<'a> {
    #[serde(borrow)]
    provider: &'a str,
    #[serde(borrow)]
    model_id: &'a str,
}
impl ListHeader {
    pub fn project(cp: &Checkpoint) -> Result<Self, String> {
        let header = HeaderRef::deserialize(cp.host.inline(HEADER)?).map_err(error)?;
        let model = cp
            .host
            .inline(archive::SETTINGS)?
            .get("model")
            .ok_or("missing settings model")?;
        let model = if model.is_null() {
            None
        } else {
            let model = ModelRef::deserialize(model).map_err(error)?;
            Some(model)
        };
        Ok(Self::from_parts(
            header,
            model,
            crate::preview::Preview::project(cp)?,
        ))
    }
    fn from_parts(
        header: HeaderRef<'_>,
        model: Option<ModelRef<'_>>,
        preview: crate::preview::Preview,
    ) -> Self {
        Self {
            id: Text::project(header.id, ID_LIMIT),
            created_at: Text::project(header.created_at, TIME_LIMIT),
            cwd: Text::project(header.cwd, CWD_LIMIT),
            parent_id: header.parent_id.map(|v| Text::project(v, ID_LIMIT)),
            name: header.name.map(|v| Text::project(v, NAME_LIMIT)),
            model: model.map(|m| ListModel {
                provider: Text::project(m.provider, PROVIDER_LIMIT),
                id: Text::project(m.model_id, MODEL_LIMIT),
            }),
            preview,
        }
    }
    pub(crate) fn legacy(doc: &LegacyDocument) -> Self {
        use sawyer_runtime_messages::{Message, UserContent, UserMessage};
        let header = import::header(doc);
        let context = doc.context();
        let preview = context
            .messages
            .iter()
            .find_map(|message| match message {
                Message::User(UserMessage {
                    content: UserContent::Text(text),
                    ..
                }) => {
                    let preview = crate::preview::Preview::from_text(text);
                    (preview != crate::preview::Preview::Empty).then_some(preview)
                }
                _ => None,
            })
            .unwrap_or(crate::preview::Preview::Empty);
        Self::from_parts(
            HeaderRef {
                id: &header.id,
                created_at: &header.created_at,
                _updated_at: &header.updated_at,
                cwd: &header.cwd,
                name: header.name.as_deref(),
                parent_id: header.parent_id.as_deref(),
                _parent_session_path: header.parent_session_path.as_deref(),
            },
            context.model.as_ref().map(|model| ModelRef {
                provider: &model.provider,
                model_id: &model.model_id,
            }),
            preview,
        )
    }
    fn validate(&self) -> Result<(), String> {
        if !self.preview.valid()
            || !self.id.valid(ID_LIMIT)
            || !self.created_at.valid(TIME_LIMIT)
            || !self.cwd.valid(CWD_LIMIT)
            || self.parent_id.as_ref().is_some_and(|v| !v.valid(ID_LIMIT))
            || self.name.as_ref().is_some_and(|v| !v.valid(NAME_LIMIT))
            || self
                .model
                .as_ref()
                .is_some_and(|m| !m.provider.valid(PROVIDER_LIMIT) || !m.id.valid(MODEL_LIMIT))
        {
            return Err("invalid bounded Sawyer list projection".into());
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "runtime_profile_tests.rs"]
pub(crate) mod platform_tests;
