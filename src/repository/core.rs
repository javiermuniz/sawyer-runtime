//! One durable image is the commit boundary; cleanup never converts an accepted
//! input into a refusal. The host serializes requests with its per-session gate.
use super::profile::Profile;
#[path = "import_scope.rs"]
mod import_scope;
pub use super::state::Mode;
use super::{
    envelope::{Body, Envelope},
    error::RepositoryError,
    state::{operation, CommitPlan, State},
};
use crate::{
    checkpoint::Checkpoint,
    edits::{AdmittedEdit, EditKind, Edited},
    protocol::{AdmittedControl, ControlKind, Durability, Error, HistoryDisposition, Id, Receipt},
    store::{Runtime, Store},
};
use import_scope::ImportScope;
#[cfg(any(test, feature = "test-support"))]
pub use import_scope::{
    import_cleanup_permitted, last_import_observer, ImportHarness, ImportObservation,
    ImportObserver, ImportStepper,
};
use std::sync::{Arc, Mutex, MutexGuard};

/// Owns the exclusive identity lease. Replace and append return only after sync.
/// Errors can be ambiguous. Cleanup errors retain the old obligation, but do not
/// fence an otherwise usable image. Error text includes the remaining path.
pub trait Backend: Send {
    /// Read under the existing lease, certifying any visible image before it
    /// can authorize cleanup. Failure must leave the repository fenced.
    fn reload(&mut self, identity: &str, profile: &dyn Profile) -> Result<State, RepositoryError>;
    fn commit(&mut self, bytes: &[u8]) -> Result<(), RepositoryError>;
    fn commit_snapshot(
        &mut self,
        image: &Envelope,
        profile: &dyn Profile,
        count: super::footer::FooterCount,
    ) -> Result<(), super::file_codec::SnapshotError> {
        use super::file_codec::{snapshot_with_count, SnapshotError};
        let bytes = snapshot_with_count(image, profile, count).map_err(SnapshotError::Encode)?;
        self.commit(&bytes).map_err(SnapshotError::Storage)
    }
    /// Optional file-backed namespace records for the import that just committed.
    /// Failure must leave the validated inline records usable.
    fn imported_host(&self, _profile: &dyn Profile) -> Option<crate::host_value::HostValue> {
        None
    }
    fn position(&self) -> Option<super::file_codec::Position> {
        None
    }
    fn append(&mut self, _: super::file_codec::Position, _: &[u8]) -> Result<(), RepositoryError> {
        Err(RepositoryError::Storage("backend cannot append".into()))
    }
    /// Native path policy may retain an external or undecidable source. This
    /// does not spend the import permission and is not a cleanup failure.
    fn source_removal_allowed(&self) -> bool {
        true
    }
    fn clean_source(&mut self) -> Result<(), RepositoryError>;
    fn clean_temps(&mut self) -> Result<(), RepositoryError>;
}
/// Volatile capabilities within one native lease. Shared with the store trace
/// driver: old handles cannot regain access or release a later handle's slot.
#[derive(Default)]
pub struct Slots {
    pub current: Option<u64>,
    pub next: u64,
}
impl Slots {
    pub fn acquire(&mut self) -> Result<u64, Error> {
        if self.current.is_some() {
            return Err(Error::Busy);
        }
        self.next = self
            .next
            .checked_add(1)
            .ok_or_else(|| operation("session runtime slot exhausted"))?;
        self.current = Some(self.next);
        Ok(self.next)
    }
    pub fn contains(&self, slot: u64) -> bool {
        self.current == Some(slot)
    }
    pub fn release(&mut self, slot: u64) {
        if self.contains(slot) {
            self.current = None;
        }
    }
    pub fn invalidate(&mut self) {
        self.current = None;
    }
}
struct Inner {
    state: State,
    backend: Box<dyn Backend>,
    profile: Arc<dyn Profile>,
    slots: Slots,
    diagnostic: Option<String>,
    clock: Arc<dyn super::Clock>,
}
#[derive(Clone)]
pub struct Repository(Arc<Mutex<Inner>>);
impl Repository {
    /// Reads happen under the backend lease. Invalid sources/images are retained
    /// as errors so explicit Delete can still erase them without a lossy parser.
    pub fn open(state: State, backend: Box<dyn Backend>, profile: Arc<dyn Profile>) -> Self {
        Self(Arc::new(Mutex::new(Inner {
            state,
            backend,
            profile,
            slots: Slots::default(),
            diagnostic: None,
            clock: Arc::new(super::clock::SystemClock),
        })))
    }
    /// Test-only clock injection, including before native import. The repository
    /// guard rejects callers outside tests even when features unify in a binary.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_test_clock(&self, clock: Arc<dyn super::Clock>) -> Result<(), Error> {
        self.lock()?.clock = clock;
        Ok(())
    }
    fn lock(&self) -> Result<MutexGuard<'_, Inner>, Error> {
        self.0
            .lock()
            .map_err(|_| Error::Storage("poisoned session repository".into()))
    }
    /// The host has stopped the failed owner. Revoke old bound stores before
    /// reading the authoritative image, under the same exclusive native lease.
    pub fn reload(&self) -> Result<(), Error> {
        let mut guard = self.lock()?;
        let inner = &mut *guard;
        inner.state.begin_reload()?;
        let state = inner
            .backend
            .reload(&inner.state.identity, inner.profile.as_ref())
            .map_err(Error::from)?;
        inner.slots.invalidate();
        inner.state = state;
        if matches!(inner.state.mode, Mode::Ready | Mode::Deleted) {
            inner.best_effort_cleanup();
        }
        Ok(())
    }
    pub fn mode(&self) -> Result<Mode, Error> {
        Ok(self.lock()?.state.mode)
    }
    pub fn ready_lane(&self) -> Result<crate::protocol::Id, Error> {
        Ok(self.lock()?.checkpoint()?.lane.clone())
    }
    pub fn identity(&self) -> Result<String, Error> {
        Ok(self.lock()?.state.identity.clone())
    }
    pub fn snapshot(&self) -> Result<Option<Envelope>, Error> {
        let inner = self.lock()?;
        inner.state.available()?;
        if let Some(error) = &inner.state.problem {
            return Err(operation(error));
        }
        Ok(inner.state.image.clone())
    }
    /// A consistent read for consumers displaying a session. Legacy and invalid
    /// images must not look like an absent session before import succeeds.
    pub fn read_checkpoint(&self) -> Result<Option<crate::records::Record<Checkpoint>>, Error> {
        let inner = self.lock()?;
        inner.state.available()?;
        match inner.state.mode {
            Mode::Absent => Ok(None),
            Mode::Ready => match &inner.state.image {
                Some(Envelope {
                    body: Body::Live(live),
                    ..
                }) => Ok(Some(live.checkpoint.clone())),
                _ => Err(operation("session has no live checkpoint")),
            },
            _ => Err(operation(
                inner
                    .state
                    .problem
                    .as_deref()
                    .unwrap_or("session is not open"),
            )),
        }
    }
    /// Coalesces repeated cleanup failures until the consumer drains them.
    pub fn take_diagnostics(&self) -> Result<Vec<String>, Error> {
        Ok(self.lock()?.diagnostic.take().into_iter().collect())
    }
    /// First-open migration: validate every source byte and equality before the
    /// first write. Cleanup after success is best effort, independent of receipt.
    pub fn import(&self) -> Result<(), Error> {
        let mut inner = self.lock()?;
        let mut scope = inner.begin_import()?;
        inner.stage_import(&mut scope)?;
        inner.commit_import(&mut scope)?;
        inner.cleanup_import(&mut scope)?;
        inner.end_import(scope);
        Ok(())
    }
    pub fn create(&self, checkpoint: Checkpoint) -> Result<(), Error> {
        let mut guard = self.lock()?;
        let inner = &mut *guard;
        inner
            .state
            .stage_create(checkpoint, inner.profile.as_ref())?;
        inner.commit()
    }
    /// No runtime is opened for read-only transcript/list access.
    pub fn runtime(&self) -> Result<Runtime, Error> {
        let (checkpoint, store) = {
            let mut inner = self.lock()?;
            inner.state.available()?;
            if inner.slots.current.is_some() {
                return Err(Error::Busy);
            }
            let checkpoint = Arc::clone(inner.checkpoint()?.as_arc());
            let slot = inner.slots.acquire()?;
            (
                checkpoint,
                BoundStore {
                    repository: self.clone(),
                    slot,
                },
            )
        };
        Runtime::open_checkpoint(checkpoint, Box::new(store), false)
    }
    /// Validate the entire edit before cleanup, while excluding every runtime
    /// commit through its checkpoint lock. Cleanup failure is a closure error,
    /// not an ambiguous store commit, and leaves the runtime usable.
    pub fn edit(&self, runtime: &Runtime, request: AdmittedEdit) -> Result<Edited, Error> {
        self.edit_prepared(runtime, |_| Ok(request))
    }
    /// Prepare once from the checkpoint held by the Runtime transaction, then
    /// validate before cleanup or persistence. `prepare` must be pure: no I/O,
    /// await, lock acquisition, or reentry into the Runtime/repository.
    pub fn edit_prepared(
        &self,
        runtime: &Runtime,
        prepare: impl FnOnce(&Checkpoint) -> Result<AdmittedEdit, Error>,
    ) -> Result<Edited, Error> {
        runtime.transaction(|cp| {
            let request = prepare(cp)?;
            let erasing = matches!(
                request.kind,
                EditKind::Clear {
                    disposition: HistoryDisposition::Erase,
                    ..
                }
            );
            let mut candidate = cp.clone();
            let edited = candidate.edit(request, Durability::RestartSafe)?;
            let mut inner = self.lock()?;
            if inner.checkpoint()?.lane != cp.lane {
                return Err(Error::Admission);
            }
            if erasing && edited.changed {
                inner.cleanup()?;
            }
            *cp = candidate;
            Ok(edited)
        })
    }
    /// First-open cleanup failures are diagnostics, never failed imports.
    pub fn cleanup_on_open(&self) -> Result<(), Error> {
        self.lock()?.best_effort_cleanup();
        Ok(())
    }
    pub fn clear_absent(&self) -> Result<(), Error> {
        let mut inner = self.lock()?;
        if inner.state.mode != Mode::Absent {
            return Err(operation("session is not absent"));
        }
        inner.cleanup()?;
        inner.state.unchanged_erase(false)
    }
    /// Authentication and complete request validation precede this call. No
    /// executing Runtime may be hidden from deletion's audit.
    pub fn delete_dormant(&self) -> Result<(), Error> {
        let mut guard = self.lock()?;
        let inner = &mut *guard;
        inner.state.available()?;
        if inner.slots.current.is_some() {
            return Err(Error::Busy);
        }
        match inner.state.mode {
            Mode::Absent | Mode::Deleted => {
                inner.cleanup()?;
                inner.state.unchanged_erase(true)
            }
            Mode::Ready => {
                inner.cleanup()?;
                inner.state.stage_delete(None, inner.profile.as_ref())?;
                inner.commit()
            }
            Mode::Legacy | Mode::InvalidImage => {
                inner.state.stage_delete(None, inner.profile.as_ref())?;
                inner.commit()?;
                inner.cleanup()?;
                inner.state.unchanged_erase(true)
            }
            Mode::Fenced => Err(Error::Storage("session store is fenced".into())),
        }
    }
    pub fn delete_running(
        &self,
        runtime: &Runtime,
        control: AdmittedControl,
    ) -> Result<Receipt, Error> {
        runtime.transaction_delete(|cp, durability| {
            // The checkpoint lock covers validation, cleanup and the eventual
            // commit. The owner may otherwise commit while Delete holds only
            // the host input gate. No cleanup happens for an invalid request.
            let inner = self.lock()?;
            if inner.checkpoint()?.lane != cp.lane {
                return Err(Error::Admission);
            }
            drop(inner);
            if !matches!(control.kind, ControlKind::Cancel) {
                return Err(Error::Admission);
            }
            let receipt = cp.admit(control, durability)?;
            cp.validate()?;
            self.lock()?.cleanup()?;
            let cancel_id = receipt.id.clone();
            Ok((receipt, cancel_id))
        })
    }
}
impl Inner {
    fn checkpoint(&self) -> Result<&crate::records::Record<Checkpoint>, Error> {
        self.state.available()?;
        match self.state.image.as_ref().map(|image| &image.body) {
            Some(Body::Live(live)) if self.state.mode == Mode::Ready => Ok(&live.checkpoint),
            _ => Err(operation("session has no live checkpoint")),
        }
    }
    fn commit(&mut self) -> Result<(), Error> {
        let changed_secs = match self.state.timestamp_choice()? {
            super::state::TimestampChoice::Update => self.clock.seconds(),
            super::state::TimestampChoice::Keep(seconds) => seconds,
        };
        let plan =
            self.state
                .plan_write(self.backend.position(), self.profile.as_ref(), changed_secs)?;
        let result = match plan {
            CommitPlan::Replace(count) => {
                use super::file_codec::SnapshotError;
                let image = self
                    .state
                    .pending_image()
                    .ok_or_else(|| operation("no staged session write"))?;
                match self
                    .backend
                    .commit_snapshot(image, self.profile.as_ref(), count)
                {
                    Ok(()) => Ok(()),
                    Err(SnapshotError::Storage(error)) => Err(error),
                    Err(SnapshotError::Encode(error)) => {
                        self.state.discard_pending();
                        return Err(operation(error));
                    }
                }
            }
            CommitPlan::Append { expected, bytes } => self.backend.append(expected, &bytes),
        };
        self.state.complete(result)
    }
    fn cleanup(&mut self) -> Result<(), Error> {
        self.cleanup_scoped(None)
    }
    fn cleanup_scoped(&mut self, scope: Option<&mut ImportScope>) -> Result<(), Error> {
        self.state.may_clean_source()?;
        // Always inspect the paths under the lease. Volatile flags alone cannot
        // certify a name following an ambiguous prior cleanup.
        let permitted = import_scope::cleanup_permitted(
            self.profile.source_cleanup(),
            self.backend.source_removal_allowed(),
            scope,
        );
        if permitted {
            let result = self.backend.clean_source();
            self.state.cleaned_source(&result);
            result.map_err(operation)?;
        }
        let result = self.backend.clean_temps();
        self.state.cleaned_temps(&result);
        result.map_err(operation)?;
        self.state.require_clean()
    }
    fn best_effort_cleanup(&mut self) {
        if let Err(error) = self.cleanup() {
            self.diagnostic = Some(error.to_string());
        }
    }
}
struct BoundStore {
    repository: Repository,
    slot: u64,
}
impl BoundStore {
    fn check_access(&self, inner: &Inner) -> Result<(), Error> {
        inner.state.available()?;
        if inner.state.mode != Mode::Ready || !inner.slots.contains(self.slot) {
            return Err(Error::Storage(
                "session runtime is unavailable; reopen required".into(),
            ));
        }
        Ok(())
    }
}
impl Store for BoundStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn validate_access(&self) -> Result<(), Error> {
        self.check_access(&*self.repository.lock()?)
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        self.commit_shared(&Arc::new(cp.clone()))
    }
    fn commit_shared(&mut self, cp: &Arc<Checkpoint>) -> Result<(), Error> {
        let mut guard = self.repository.lock()?;
        let inner = &mut *guard;
        self.check_access(inner)?;
        inner.state.stage_checkpoint(
            crate::records::Record::from_arc(cp.clone()),
            inner.profile.as_ref(),
        )?;
        inner.commit()
    }
    fn commit_delete(&mut self, cp: &Arc<Checkpoint>, cancel_id: &Id) -> Result<(), Error> {
        let mut guard = self.repository.lock()?;
        let inner = &mut *guard;
        self.check_access(inner)?;
        if !cp
            .controls
            .iter()
            .any(|c| c.id == *cancel_id && matches!(c.kind, ControlKind::Cancel))
        {
            return Err(operation("deletion has no Cancel disposition"));
        }
        inner.state.stage_delete(Some(cp), inner.profile.as_ref())?;
        inner.commit()
    }
}
impl Drop for BoundStore {
    fn drop(&mut self) {
        if let Ok(mut inner) = self.repository.lock() {
            inner.slots.release(self.slot);
        }
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Repository {
    /// Attempt a raw store commit without retiring the active runtime's slot.
    /// Used to test callers trying to bypass the admitted edit/delete path.
    pub fn test_commit_current(&self, checkpoint: &Checkpoint) -> Result<(), Error> {
        let slot = self.lock()?.slots.current.ok_or(Error::Admission)?;
        let mut store = BoundStore {
            repository: self.clone(),
            slot,
        };
        let result = store.commit(checkpoint);
        store.slot = 0;
        result
    }
    pub fn test_stage_checkpoint(&self, checkpoint: Checkpoint) -> Result<(), Error> {
        let mut guard = self.lock()?;
        let inner = &mut *guard;
        inner
            .state
            .stage_checkpoint(checkpoint, inner.profile.as_ref())
    }
}

#[cfg(any(test, feature = "test-support"))]
impl Repository {
    pub fn test_cleanup(&self) -> Result<(), Error> {
        self.lock()?.cleanup()
    }
    /// Simulate an unreadable/fenced open for the admission trace corpus.
    pub fn test_set_mode(&self, mode: Mode) -> Result<(), Error> {
        self.lock()?.state.mode = mode;
        Ok(())
    }
}
