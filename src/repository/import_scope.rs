//! One private import lifecycle. The stepped trace harness below invokes these
//! same operations; it never implements permission decisions of its own.
use super::{operation, Error, Inner, Mode, Profile};
use crate::repository::{
    profile::{LegacySource, SourceCleanup},
    state::State,
};
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Arc,
};

const BEGUN: u8 = 0;
const STAGED: u8 = 1;
const COMMITTED: u8 = 2;
const CONSUMED: u8 = 3;
const ENDED: u8 = 4;

pub(super) struct ImportScope {
    legacy: Arc<dyn LegacySource>,
    complete: bool,
    phase: Arc<AtomicU8>,
}
impl ImportScope {
    fn begin(state: &State, _profile: &dyn Profile) -> Result<Self, Error> {
        if state.mode != Mode::Legacy {
            return Err(operation("session has no legacy source"));
        }
        let legacy = state
            .legacy()?
            .ok_or_else(|| operation("missing legacy source"))?;
        let scope = Self {
            complete: legacy.is_complete(),
            legacy,
            phase: Arc::new(AtomicU8::new(BEGUN)),
        };
        #[cfg(any(test, feature = "test-support"))]
        support::record_scope(&scope);
        Ok(scope)
    }
    fn stage(&mut self, state: &mut State, profile: &dyn Profile) -> Result<(), Error> {
        self.require(BEGUN)?;
        let checkpoint = profile
            .checkpoint_for_legacy(self.legacy.as_ref())
            .map_err(operation)?;
        state.stage_import(checkpoint, profile)?;
        self.phase.store(STAGED, Ordering::Relaxed);
        Ok(())
    }
    fn commit(&mut self, commit: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
        self.require(STAGED)?;
        commit()?;
        self.phase.store(COMMITTED, Ordering::Relaxed);
        Ok(())
    }
    fn require(&self, expected: u8) -> Result<(), Error> {
        if self.phase.load(Ordering::Relaxed) == expected {
            Ok(())
        } else {
            Err(operation("import scope is not at this step"))
        }
    }
    pub(super) fn take_cleanup(&mut self) -> bool {
        if self.complete && self.phase.load(Ordering::Relaxed) == COMMITTED {
            self.phase.store(CONSUMED, Ordering::Relaxed);
            true
        } else {
            false
        }
    }
}
impl Drop for ImportScope {
    fn drop(&mut self) {
        // No lock and no I/O on every return, error and panic-unwind path.
        self.phase.store(ENDED, Ordering::Relaxed);
    }
}

/// One permission decision for both native I/O and the stepped physical-fault
/// driver. Path policy is evaluated by the backend while the lease is held.
/// A kept source must not consume a complete import's permit.
pub(super) fn cleanup_permitted(
    policy: SourceCleanup,
    path_allowed: bool,
    scope: Option<&mut ImportScope>,
) -> bool {
    policy == SourceCleanup::RetryAtOpen
        || (path_allowed && scope.is_some_and(ImportScope::take_cleanup))
}

impl Inner {
    pub(super) fn begin_import(&mut self) -> Result<ImportScope, Error> {
        ImportScope::begin(&self.state, self.profile.as_ref())
    }
    pub(super) fn stage_import(&mut self, scope: &mut ImportScope) -> Result<(), Error> {
        scope.stage(&mut self.state, self.profile.as_ref())
    }
    pub(super) fn commit_import(&mut self, scope: &mut ImportScope) -> Result<(), Error> {
        scope.commit(|| self.commit())?;
        self.pin_import();
        Ok(())
    }

    // The replacement is durable. Keep the validated inline record on any
    // read error or mismatch. Pinning must not change the import receipt.
    fn pin_import(&mut self) {
        use crate::host_value::NamespaceRecord;
        let Some(image) = &mut self.state.image else {
            return;
        };
        let super::Body::Live(live) = &mut image.body else {
            return;
        };
        let Some(host) = live.checkpoint.host.as_object_mut() else {
            return;
        };
        if !host
            .records()
            .keys()
            .any(|key| self.profile.pin_text_namespace(key))
        {
            return;
        }
        let Some(stored) = self.backend.imported_host(self.profile.as_ref()) else {
            return;
        };
        let Some(records) = stored.as_object() else {
            return;
        };
        for (key, record) in records.records() {
            if !matches!(record, NamespaceRecord::Pinned(_))
                || !self.profile.pin_text_namespace(key)
            {
                continue;
            }
            let Some(inline) = host.records().get(key) else {
                continue;
            };
            // Pinning is optional. A read error leaves the validated inline value intact.
            if let Ok(true) = inline.same_content(record) {
                host.insert_shared(key.clone(), record.clone());
            }
        }
    }
    pub(super) fn cleanup_import(&mut self, scope: &mut ImportScope) -> Result<(), Error> {
        scope.require(COMMITTED)?;
        if let Err(error) = self.cleanup_scoped(Some(scope)) {
            self.diagnostic = Some(error.to_string());
        }
        Ok(())
    }
    pub(super) fn end_import(&mut self, scope: ImportScope) {
        drop(scope);
    }
}

#[cfg(any(test, feature = "test-support"))]
mod support {
    use super::*;
    use crate::repository::Repository;
    use std::sync::Weak;

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    pub struct ImportObservation {
        pub open: bool,
        pub eligible: bool,
        pub complete: bool,
    }
    /// Read-only weak observation. It neither owns nor extends permission.
    #[derive(Clone)]
    pub struct ImportObserver {
        phase: Weak<AtomicU8>,
        complete: bool,
    }
    impl ImportObserver {
        pub fn observe(&self) -> ImportObservation {
            let phase = self
                .phase
                .upgrade()
                .map_or(ENDED, |phase| phase.load(Ordering::Relaxed));
            ImportObservation {
                open: phase != ENDED,
                eligible: phase == COMMITTED && self.complete,
                complete: self.complete,
            }
        }
    }
    thread_local! {
        static LAST_SCOPE: std::cell::RefCell<Option<ImportObserver>> = const { std::cell::RefCell::new(None) };
    }
    pub(super) fn record_scope(scope: &ImportScope) {
        LAST_SCOPE.with(|last| {
            *last.borrow_mut() = Some(ImportObserver {
                phase: Arc::downgrade(&scope.phase),
                complete: scope.complete,
            });
        });
    }
    /// Observation only; cannot keep the scope alive or grant permission.
    pub fn last_import_observer() -> Option<ImportObserver> {
        LAST_SCOPE.with(|last| last.borrow().clone())
    }
    /// Owns the real scope while a trace splits physical commit into write,
    /// flush and acknowledgement. It contains no shadow permission phase.
    pub struct ImportStepper {
        scope: Option<ImportScope>,
    }
    impl ImportStepper {
        pub fn begin(state: &State, profile: &dyn Profile) -> Result<Self, Error> {
            Ok(Self {
                scope: Some(ImportScope::begin(state, profile)?),
            })
        }
        pub fn observer(&self) -> Result<ImportObserver, Error> {
            let scope = self.scope.as_ref().ok_or(Error::Admission)?;
            Ok(ImportObserver {
                phase: Arc::downgrade(&scope.phase),
                complete: scope.complete,
            })
        }
        fn step<T>(
            &mut self,
            operation: impl FnOnce(&mut ImportScope) -> Result<T, Error>,
        ) -> Result<T, Error> {
            // Exactly the import call's ? and panic-unwind lifetime: a failed
            // step drops the taken owner before an error can reach the driver.
            let mut scope = self.scope.take().ok_or(Error::Admission)?;
            let value = operation(&mut scope)?;
            self.scope = Some(scope);
            Ok(value)
        }
        pub fn stage(&mut self, state: &mut State, profile: &dyn Profile) -> Result<(), Error> {
            self.step(|scope| scope.stage(state, profile))
        }
        pub fn commit(&mut self, commit: impl FnOnce() -> Result<(), Error>) -> Result<(), Error> {
            self.step(|scope| scope.commit(commit))
        }
        pub fn end(&mut self) {
            self.scope.take();
        }
    }
    /// The same policy decision as Inner::cleanup_scoped. No scope means no
    /// import-only authority; the path check is supplied by the actual backend.
    pub fn import_cleanup_permitted(
        policy: SourceCleanup,
        path_allowed: bool,
        stepper: Option<&mut ImportStepper>,
    ) -> bool {
        cleanup_permitted(policy, path_allowed, stepper.and_then(|s| s.scope.as_mut()))
    }
    /// Repository-level equivalence wrapper around the same stepped owner.
    pub struct ImportHarness {
        repository: Repository,
        stepper: ImportStepper,
    }
    impl ImportHarness {
        pub fn begin(repository: Repository) -> Result<Self, Error> {
            let stepper = {
                let inner = repository.lock()?;
                ImportStepper::begin(&inner.state, inner.profile.as_ref())?
            };
            Ok(Self {
                repository,
                stepper,
            })
        }
        pub fn observer(&self) -> Result<ImportObserver, Error> {
            self.stepper.observer()
        }
        pub fn stage(&mut self) -> Result<(), Error> {
            self.stepper
                .step(|scope| self.repository.lock()?.stage_import(scope))
        }
        pub fn commit(&mut self) -> Result<(), Error> {
            self.stepper
                .step(|scope| self.repository.lock()?.commit_import(scope))
        }
        pub fn cleanup(&mut self) -> Result<(), Error> {
            self.stepper
                .step(|scope| self.repository.lock()?.cleanup_import(scope))
        }
        pub fn end(&mut self) -> Result<(), Error> {
            self.stepper.end();
            Ok(())
        }
    }
}
#[cfg(any(test, feature = "test-support"))]
pub use support::{
    import_cleanup_permitted, last_import_observer, ImportHarness, ImportObservation,
    ImportObserver, ImportStepper,
};

#[cfg(test)]
#[path = "import_scope_tests.rs"]
mod tests;
