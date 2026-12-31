//! Pure decisions of the single-image store. Native I/O and the trace fake
//! backend call this same reducer; no receipt is inferred from a visible file.
use super::{
    envelope::{Audit, Body, Envelope, Live, SCHEMA},
    error::RepositoryError,
    file_codec::{self, Position},
    footer::FooterCount,
    profile::{LegacySource, Profile, SourceCleanup},
};
use crate::{
    checkpoint::Checkpoint,
    protocol::{Error, Event, EventKind, HistoryDisposition, HistoryEdit},
};
use std::sync::Arc;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Mode {
    Absent,
    Legacy,
    Ready,
    InvalidImage,
    Deleted,
    Fenced,
}

/// Why an identity could not be reserved for Create. This observation carries
/// no lease or authority; another caller may change it after refusal returns.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExistingSession {
    LiveImage,
    DeletedImage,
    InvalidImage { problem: String },
    LegacySource { problem: Option<String> },
}

pub enum CommitPlan<T = Vec<u8>> {
    Replace(T),
    Append { expected: Position, bytes: Vec<u8> },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TimestampChoice {
    Update,
    Keep(u64),
}

// Exhaustive: adding an event or context-answer kind requires a time decision.
fn changes_conversation(kind: &EventKind) -> bool {
    use crate::context::ContextAnswer;
    match kind {
        EventKind::HistoryEdited { .. } => true,
        EventKind::ContextResult { answer, .. } => match answer {
            ContextAnswer::Compacted { .. } => true,
            ContextAnswer::Unchanged | ContextAnswer::RequestOnly { .. } => false,
        },
        EventKind::ContextIntent { .. }
        | EventKind::ContextFailed { .. }
        | EventKind::Accepted { .. }
        | EventKind::Transferred { .. }
        | EventKind::Applied { .. }
        | EventKind::ModelIntent { .. }
        | EventKind::ModelResult { .. }
        | EventKind::ModelOverflow { .. }
        | EventKind::ModelRetry { .. }
        | EventKind::ToolIntent { .. }
        | EventKind::ToolResult { .. }
        | EventKind::Suppressed { .. }
        | EventKind::ApprovalWaiting { .. }
        | EventKind::NestedCall { .. }
        | EventKind::PolicyChanged { .. }
        | EventKind::AuthorizationIntent { .. }
        | EventKind::AuthorizationAnswered { .. }
        | EventKind::RecoveryRequired { .. }
        | EventKind::StreamResolutionIntent { .. }
        | EventKind::StreamResolved { .. }
        | EventKind::ControlClosed { .. }
        | EventKind::ControlDismissed(_)
        | EventKind::BudgetExhausted { .. }
        | EventKind::BudgetRenewed(_)
        | EventKind::ErasedBudgetRenewal { .. }
        | EventKind::ErasedDismissal(_)
        | EventKind::JobStarted { .. }
        | EventKind::JobCompleted { .. }
        | EventKind::Paused
        | EventKind::Finished(_) => false,
    }
}

// Checkpoint::validate requires strictly increasing event sequences. Edits can
// prune the older prefix, so use the sequence boundary rather than an index.
fn new_events<'a>(before: &Checkpoint, after: &'a Checkpoint) -> impl Iterator<Item = &'a Event> {
    let boundary = before.next_event;
    after
        .events
        .iter()
        .rev()
        .take_while(move |event| event.sequence > boundary)
}

// Idle manual compaction installs a summary without a context operation or result event.
// Its cut always advances. A request-only view never changes the durable cut.
fn successful_compaction(before: &Checkpoint, after: &Checkpoint) -> bool {
    use crate::context::{ContextAnswer, ViewKind};
    let old_cut = before
        .context
        .as_ref()
        .map_or(0, |context| context.durable.cut);
    after.context.as_ref().is_some_and(|context| {
        context.durable.kind == ViewKind::Compacted && context.durable.cut > old_cut
    }) || new_events(before, after).any(|event| {
        matches!(
            event.kind,
            EventKind::ContextResult {
                answer: ContextAnswer::Compacted { .. },
                ..
            }
        )
    })
}

/// Pure commit selection, shared with the trace. The profile selects the snapshot cadence.
pub fn append_allowed(
    old: &Envelope,
    next: &Envelope,
    position: Position,
    profile: &dyn Profile,
) -> bool {
    let (Body::Live(old_live), Body::Live(next_live)) = (&old.body, &next.body) else {
        return false;
    };
    let replace_due = if profile.snapshot_on_compaction() {
        successful_compaction(&old_live.checkpoint, &next_live.checkpoint)
    } else {
        position.replace_due()
    };
    position.revision == old.revision
        && !replace_due
        && new_events(&old_live.checkpoint, &next_live.checkpoint).all(|event| match event.kind {
            EventKind::HistoryEdited {
                kind: HistoryEdit::Clear(HistoryDisposition::Preserve),
                ..
            } => profile.append_preserving_clear(),
            EventKind::HistoryEdited { .. } => false,
            _ => true,
        })
        && !profile.metadata_changed(&old_live.checkpoint, &next_live.checkpoint)
        && matches!(
            (profile.list_metadata(&old_live.display), profile.list_metadata(&next_live.display)),
            (Ok(before), Ok(after)) if before == after
        )
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriteKind {
    Unplanned,
    Replace,
    Append,
}

struct PendingWrite {
    image: Envelope,
    count: Option<FooterCount>,
    erasing: bool,
    kind: WriteKind,
}

impl PendingWrite {
    fn new(image: Envelope, erasing: bool) -> Self {
        Self {
            image,
            count: None,
            erasing,
            kind: WriteKind::Unplanned,
        }
    }
}

pub struct State {
    pub identity: String,
    pub image: Option<Envelope>,
    pub mode: Mode,
    pub source_clean: bool,
    pub temps_clean: bool,
    pub problem: Option<String>,
    source_cleanup: SourceCleanup,
    legacy: Option<Result<Arc<dyn LegacySource>, RepositoryError>>,
    pending: Option<PendingWrite>,
    count: Option<FooterCount>,
}
impl State {
    pub(crate) fn existing_session(&self) -> Result<Option<ExistingSession>, Error> {
        Ok(match self.mode {
            Mode::Absent => None,
            Mode::Ready => Some(ExistingSession::LiveImage),
            Mode::Deleted => Some(ExistingSession::DeletedImage),
            Mode::InvalidImage => Some(ExistingSession::InvalidImage {
                problem: self
                    .problem
                    .clone()
                    .unwrap_or_else(|| "invalid session image".into()),
            }),
            Mode::Legacy => Some(ExistingSession::LegacySource {
                problem: self
                    .legacy
                    .as_ref()
                    .and_then(|source| source.as_ref().err())
                    .map(ToString::to_string),
            }),
            Mode::Fenced => return Err(Error::Storage("session open fenced".into())),
        })
    }
    /// J118: content owns conversation time; maintenance carries it forward.
    /// Only the new event suffix is visited, never the historical prefix.
    pub fn timestamp_choice(&self) -> Result<TimestampChoice, Error> {
        let pending = self
            .pending
            .as_ref()
            .ok_or_else(|| operation("no staged session write"))?;
        let previous = self.image.as_ref();
        let prior_time = previous.map_or(0, |image| image.changed_secs);
        let Body::Live(next) = &pending.image.body else {
            return Ok(TimestampChoice::Keep(prior_time));
        };
        let Some(Envelope {
            body: Body::Live(old),
            ..
        }) = previous
        else {
            return Ok(TimestampChoice::Update); // create or import
        };
        Ok(
            if next.checkpoint.messages.len() > old.checkpoint.messages.len()
                || new_events(&old.checkpoint, &next.checkpoint)
                    .any(|event| changes_conversation(&event.kind))
            {
                TimestampChoice::Update
            } else {
                TimestampChoice::Keep(prior_time)
            },
        )
    }
    pub fn pending_image(&self) -> Option<&Envelope> {
        self.pending.as_ref().map(|pending| &pending.image)
    }

    /// Permanently fence this state after an ambiguous or contradictory storage failure.
    pub fn fence(&mut self, error: impl Into<RepositoryError>) -> Error {
        let text = error.into().to_string();
        self.mode = Mode::Fenced;
        self.count = None;
        self.pending = None;
        self.problem = Some(text.clone());
        Error::Storage(text)
    }

    pub fn open(
        identity: String,
        image: Result<Option<Envelope>, RepositoryError>,
        legacy: Option<Result<Arc<dyn LegacySource>, RepositoryError>>,
        source_exists: bool,
        temps_exist: bool,
        profile: &dyn Profile,
    ) -> Self {
        let checked = image.and_then(|image| {
            if let Some(image) = &image {
                image.validate(profile)?;
                if image.identity != identity {
                    return Err(RepositoryError::Storage(
                        "session image identity differs from its filename".into(),
                    ));
                }
                if let Body::Live(live) = &image.body {
                    profile
                        .validate_checkpoint(&live.checkpoint, &identity)
                        .map_err(RepositoryError::Profile)?;
                    // The saved display is bounded list metadata from the
                    // writer's profile. Derived titles/times may change in a
                    // later build without making canonical history corrupt.
                    // Envelope decoding still checks its header against its
                    // body. The next normal commit refreshes this display.
                }
            }
            Ok(image)
        });
        let (image, mode, problem) = match checked {
            Err(error) => (None, Mode::InvalidImage, Some(error.to_string())),
            Ok(Some(image)) => {
                let mode = if matches!(image.body, Body::Deleted(_)) {
                    Mode::Deleted
                } else {
                    Mode::Ready
                };
                (Some(image), mode, None)
            }
            Ok(None) => (
                None,
                if legacy.is_some() {
                    Mode::Legacy
                } else {
                    Mode::Absent
                },
                None,
            ),
        };
        Self {
            identity,
            image,
            mode,
            // Import-only cleanup has no cross-call obligation. Its one
            // permitted attempt lives in the private import scope; a leftover
            // must not make every later open report an erasure obligation.
            source_clean: profile.source_cleanup() == SourceCleanup::ImportCallOnly
                || !source_exists,
            temps_clean: !temps_exist,
            problem,
            source_cleanup: profile.source_cleanup(),
            legacy,
            pending: None,
            count: None,
        }
    }
    /// Reload can itself write an exact-byte replacement. Fence first, and
    /// remember possible temporary payload even when that write fails.
    pub fn begin_reload(&mut self) -> Result<(), Error> {
        if self.pending.is_some() {
            return Err(Error::Busy);
        }
        self.mode = Mode::Fenced;
        self.count = None;
        self.temps_clean = false;
        Ok(())
    }
    pub fn available(&self) -> Result<(), Error> {
        if self.mode == Mode::Fenced {
            return Err(Error::Storage("session store is fenced; reopen it".into()));
        }
        if self.pending.is_some() {
            return Err(Error::Busy);
        }
        Ok(())
    }
    pub fn legacy(&self) -> Result<Option<Arc<dyn LegacySource>>, Error> {
        self.available()?;
        match &self.legacy {
            None => Ok(None),
            Some(Ok(session)) => Ok(Some(Arc::clone(session))),
            Some(Err(error)) => Err(operation(error)),
        }
    }
    fn next_revision(&self) -> Result<u64, Error> {
        self.image
            .as_ref()
            .map_or(0, |e| e.revision)
            .checked_add(1)
            .ok_or_else(|| operation("session revision exhausted"))
    }
    fn live(
        &self,
        checkpoint: crate::records::Record<Checkpoint>,
        profile: &dyn Profile,
    ) -> Result<Envelope, Error> {
        checkpoint.validate()?;
        let before = self.image.as_ref().and_then(|image| match &image.body {
            Body::Live(live) => Some(&*live.checkpoint),
            Body::Deleted(_) => None,
        });
        profile
            .validate_commit(before, &checkpoint, &self.identity)
            .map_err(operation)?;
        let display = profile.metadata(&checkpoint).map_err(operation)?;
        profile
            .validate_metadata(&display, &self.identity)
            .map_err(operation)?;
        let image = Envelope {
            changed_secs: 0,
            schema: SCHEMA,
            profile: profile.format(),
            identity: self.identity.clone(),
            revision: self.next_revision()?,
            body: Body::Live(Box::new(Live {
                checkpoint,
                display,
            })),
        };
        image.validate(profile).map_err(operation)?;
        Ok(image)
    }
    pub fn stage_import(
        &mut self,
        checkpoint: Checkpoint,
        profile: &dyn Profile,
    ) -> Result<(), Error> {
        self.available()?;
        if self.mode != Mode::Legacy {
            return Err(operation("session has no importable legacy source"));
        }
        let expected = self
            .legacy()?
            .ok_or_else(|| operation("legacy source missing"))?;
        profile
            .validate_legacy_import(expected.as_ref(), &checkpoint)
            .map_err(operation)?;
        self.pending = Some(PendingWrite::new(
            self.live(checkpoint.into(), profile)?,
            false,
        ));
        Ok(())
    }
    pub fn stage_create(
        &mut self,
        checkpoint: Checkpoint,
        profile: &dyn Profile,
    ) -> Result<(), Error> {
        self.available()?;
        if self.mode != Mode::Absent {
            return Err(operation(
                "first write cannot replace an existing session or legacy source",
            ));
        }
        self.pending = Some(PendingWrite::new(
            self.live(checkpoint.into(), profile)?,
            false,
        ));
        Ok(())
    }
    pub fn stage_checkpoint(
        &mut self,
        checkpoint: impl Into<crate::records::Record<Checkpoint>>,
        profile: &dyn Profile,
    ) -> Result<(), Error> {
        let checkpoint = checkpoint.into();
        self.available()?;
        if self.mode != Mode::Ready {
            return Err(operation("session is not live"));
        }
        let Some(Envelope {
            body: Body::Live(old),
            ..
        }) = &self.image
        else {
            return Err(operation("missing live image"));
        };
        if old.checkpoint.lane != checkpoint.lane || old.checkpoint.scope != checkpoint.scope {
            return Err(operation("session checkpoint changed lane or scope"));
        }
        let erasing = new_events(&old.checkpoint, &checkpoint).any(|event| {
            matches!(
                event.kind,
                EventKind::HistoryEdited {
                    kind: HistoryEdit::Clear(HistoryDisposition::Erase),
                    ..
                }
            )
        });
        if erasing {
            self.require_erasure_policy()?;
            self.require_clean()?;
        }
        self.pending = Some(PendingWrite::new(self.live(checkpoint, profile)?, erasing));
        Ok(())
    }
    pub fn stage_delete(
        &mut self,
        checkpoint: Option<&Checkpoint>,
        profile: &dyn Profile,
    ) -> Result<(), Error> {
        self.available()?;
        self.require_erasure_policy()?;
        let audit = match self.mode {
            Mode::Ready => {
                self.require_clean()?;
                let Some(Envelope {
                    body: Body::Live(old),
                    ..
                }) = &self.image
                else {
                    return Err(operation("missing live image"));
                };
                let current = checkpoint.unwrap_or(&old.checkpoint);
                if current.lane != old.checkpoint.lane || current.scope != old.checkpoint.scope {
                    return Err(operation("delete changed lane or scope"));
                }
                Audit::from_checkpoint(current, profile)
            }
            Mode::Legacy => Audit::default(),
            Mode::InvalidImage => Audit {
                unavailable: true,
                ..Default::default()
            },
            _ => return Err(operation("this delete must not write another image")),
        };
        self.pending = Some(PendingWrite::new(
            Envelope {
                changed_secs: 0,
                schema: SCHEMA,
                profile: profile.format(),
                identity: self.identity.clone(),
                revision: self.next_revision()?,
                body: Body::Deleted(audit),
            },
            true,
        ));
        Ok(())
    }
    pub fn unchanged_erase(&self, delete: bool) -> Result<(), Error> {
        self.available()?;
        self.require_erasure_policy()?;
        if self.mode != Mode::Absent && !(delete && self.mode == Mode::Deleted) {
            return Err(operation("erase needs a live checkpoint transition"));
        }
        self.require_clean()
    }
    fn require_erasure_policy(&self) -> Result<(), Error> {
        if self.source_cleanup == SourceCleanup::ImportCallOnly {
            Err(operation(
                "session retention policy forbids erasure and deletion",
            ))
        } else {
            Ok(())
        }
    }
    pub fn require_clean(&self) -> Result<(), Error> {
        if self.source_clean && self.temps_clean {
            Ok(())
        } else {
            Err(operation(
                "session payload cleanup must finish before erasure",
            ))
        }
    }
    pub fn may_clean_source(&self) -> Result<(), Error> {
        self.available()?;
        // An absent empty source contains no imported history. The native
        // backend still syncs an existing empty name before an erase succeeds.
        if matches!(self.mode, Mode::Ready | Mode::Deleted | Mode::Absent) {
            Ok(())
        } else {
            Err(operation("legacy retirement requires a committed image"))
        }
    }
    pub fn cleaned_source(&mut self, result: &Result<(), RepositoryError>) {
        if result.is_ok() {
            self.source_clean = true;
        }
    }
    pub fn cleaned_temps(&mut self, result: &Result<(), RepositoryError>) {
        if result.is_ok() {
            self.temps_clean = true;
        }
    }
    pub fn pending_plan(
        &mut self,
        position: Option<Position>,
        profile: &dyn Profile,
        changed_secs: u64,
    ) -> Result<CommitPlan, Error> {
        match self.plan_write(position, profile, changed_secs)? {
            CommitPlan::Replace(count) => {
                let image = self
                    .pending_image()
                    .ok_or_else(|| operation("no staged session write"))?;
                match file_codec::snapshot_with_count(image, profile, count) {
                    Ok(bytes) => Ok(CommitPlan::Replace(bytes)),
                    Err(error) => {
                        self.discard_pending();
                        Err(operation(error))
                    }
                }
            }
            CommitPlan::Append { expected, bytes } => Ok(CommitPlan::Append { expected, bytes }),
        }
    }
    pub(super) fn plan_write(
        &mut self,
        position: Option<Position>,
        profile: &dyn Profile,
        changed_secs: u64,
    ) -> Result<CommitPlan<FooterCount>, Error> {
        let Some(pending) = &mut self.pending else {
            return Err(operation("no staged session write"));
        };
        pending.image.changed_secs = changed_secs;
        let previous = self.image.as_ref().and_then(|image| match &image.body {
            Body::Live(live) => self.count.map(|count| (&*live.checkpoint, count)),
            Body::Deleted(_) => None,
        });
        let count = match file_codec::count(&pending.image, previous, profile) {
            Ok(count) => count,
            Err(error) => {
                self.discard_pending();
                return Err(operation(error));
            }
        };
        pending.count = Some(count);
        if let (Some(old), Some(expected)) = (&self.image, position) {
            if expected.revision != old.revision {
                if !pending.erasing {
                    self.temps_clean = false;
                }
                return Err(self.fence(RepositoryError::Storage(
                    "session file and checkpoint revisions disagree".into(),
                )));
            }
            if append_allowed(old, &pending.image, expected, profile) {
                let bytes = match file_codec::append_with_count(
                    old,
                    &pending.image,
                    expected,
                    profile,
                    count,
                ) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        self.discard_pending();
                        return Err(operation(error));
                    }
                };
                pending.kind = WriteKind::Append;
                return Ok(CommitPlan::Append { expected, bytes });
            }
        }
        pending.kind = WriteKind::Replace;
        Ok(CommitPlan::Replace(count))
    }
    pub(super) fn discard_pending(&mut self) {
        self.pending = None;
    }
    pub fn temporary_written(&mut self) {
        if !self.pending.as_ref().is_some_and(|pending| pending.erasing) {
            self.temps_clean = false;
        }
    }
    pub fn complete(&mut self, result: Result<(), RepositoryError>) -> Result<(), Error> {
        let pending = self
            .pending
            .take()
            .ok_or_else(|| operation("no staged session write"))?;
        if pending.kind != WriteKind::Append && !pending.erasing {
            self.temps_clean = false;
        }
        match result {
            Ok(()) => {
                self.mode = if matches!(pending.image.body, Body::Deleted(_)) {
                    Mode::Deleted
                } else {
                    Mode::Ready
                };
                self.image = Some(pending.image);
                self.count = pending.count;
                self.legacy = None;
                self.problem = None;
                Ok(())
            }
            Err(error) => Err(self.fence(error)),
        }
    }
}
pub fn operation(error: impl std::fmt::Display) -> Error {
    Error::Operation(error.to_string())
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod tests;
