use super::*;
use crate::{
    checkpoint::Checkpoint,
    protocol::{Id, Limits},
    repository::{file_codec, state::State, Backend, Profile, Repository, RepositoryError},
};
use std::sync::Mutex;

use crate::repository::import_test_profile::{ImportFault as Fault, ImportProfile};
#[derive(Clone, Debug, PartialEq, Eq)]
struct Disk {
    source: Vec<u8>,
    image: Option<Vec<u8>>,
    calls: Vec<&'static str>,
}
struct Memory {
    disk: Arc<Mutex<Disk>>,
    fault: Fault,
    removable: bool,
}
impl Backend for Memory {
    fn reload(&mut self, id: &str, profile: &dyn Profile) -> Result<State, RepositoryError> {
        let mut d = self.disk.lock().unwrap();
        d.calls.push("reload");
        let image = d
            .image
            .as_ref()
            .map(|bytes| {
                file_codec::decode(bytes, profile)
                    .map(|d| d.image)
                    .map_err(RepositoryError::from)
            })
            .transpose();
        let legacy = if d.image.is_none() {
            Some(profile.decode_legacy_source(&d.source, id))
        } else {
            None
        };
        Ok(State::open(
            id.into(),
            image,
            legacy,
            !d.source.is_empty(),
            false,
            profile,
        ))
    }
    fn commit(&mut self, bytes: &[u8]) -> Result<(), RepositoryError> {
        if self.fault == Fault::PanicCommit {
            panic!("injected commit panic");
        }
        let mut d = self.disk.lock().unwrap();
        d.calls.push("commit");
        if self.fault == Fault::CommitBefore {
            return Err("injected commit before install".into());
        }
        d.image = Some(bytes.to_vec());
        if self.fault == Fault::CommitAfter {
            return Err("injected commit after install".into());
        }
        Ok(())
    }
    fn source_removal_allowed(&self) -> bool {
        self.removable
    }
    fn clean_source(&mut self) -> Result<(), RepositoryError> {
        let mut d = self.disk.lock().unwrap();
        d.calls.push("source");
        if self.fault == Fault::Cleanup {
            return Err("injected source cleanup".into());
        }
        d.source.clear();
        if self.fault == Fault::CleanupAfter {
            return Err("injected cleanup after unlink".into());
        }
        Ok(())
    }
    fn clean_temps(&mut self) -> Result<(), RepositoryError> {
        self.disk.lock().unwrap().calls.push("temps");
        if self.fault == Fault::Temps {
            return Err("injected temporary cleanup".into());
        }
        Ok(())
    }
}
fn fixture(fault: Fault, prefix: bool, removable: bool) -> (Repository, Arc<Mutex<Disk>>) {
    let cp = Checkpoint::new(
        Id("lane".into()),
        "test:chat".into(),
        vec![],
        Limits::default(),
    );
    let mut source = serde_json::to_vec(&cp).unwrap();
    if prefix {
        source.extend(b"\nTORN");
    }
    let profile: Arc<dyn Profile> = Arc::new(ImportProfile(fault));
    let state = State::open(
        "chat".into(),
        Ok(None),
        Some(profile.decode_legacy_source(&source, "chat")),
        true,
        false,
        profile.as_ref(),
    );
    let disk = Arc::new(Mutex::new(Disk {
        source,
        image: None,
        calls: vec![],
    }));
    let backend = Memory {
        disk: disk.clone(),
        fault,
        removable,
    };
    // The real and stepped calls compare complete images, including write time.
    // Give both the same clock input even if they cross a wall-clock second.
    struct FixtureClock;
    impl crate::repository::Clock for FixtureClock {
        fn seconds(&self) -> u64 {
            100
        }
    }
    let repository = Repository::open(state, Box::new(backend), profile);
    repository.set_test_clock(Arc::new(FixtureClock)).unwrap();
    (repository, disk)
}
fn stepped(repo: Repository) -> Result<(), Error> {
    let mut h = ImportHarness::begin(repo)?;
    h.stage()?;
    h.commit()?;
    h.cleanup()?;
    h.end()
}
#[test]
fn stepped_import_matches_real_call_for_inputs_and_faults() {
    for prefix in [false, true] {
        for removable in [false, true] {
            for fault in [
                Fault::None,
                Fault::Convert,
                Fault::Validate,
                Fault::CommitBefore,
                Fault::CommitAfter,
                Fault::Cleanup,
                Fault::CleanupAfter,
                Fault::Temps,
            ] {
                let (real, real_disk) = fixture(fault, prefix, removable);
                let (trace, trace_disk) = fixture(fault, prefix, removable);
                let result = real.import().map_err(|e| e.to_string());
                let real_scope = last_import_observer().unwrap().observe();
                let other = stepped(trace.clone()).map_err(|e| e.to_string());
                assert_eq!(
                    result, other,
                    "{fault:?}, prefix={prefix}, removable={removable}"
                );
                assert_eq!(real.mode().unwrap(), trace.mode().unwrap());
                assert_eq!(*real_disk.lock().unwrap(), *trace_disk.lock().unwrap());
                assert_eq!(
                    real.take_diagnostics().unwrap(),
                    trace.take_diagnostics().unwrap()
                );
                assert_eq!(real_scope, last_import_observer().unwrap().observe());
                assert!(!real_scope.open && !real_scope.eligible);
            }
        }
    }
}
#[test]
fn failed_cleanup_reports_once_and_later_opens_only_clean_temps() {
    let (repo, disk) = fixture(Fault::Cleanup, false, true);
    let original = disk.lock().unwrap().source.clone();
    repo.import().unwrap();
    assert_eq!(repo.take_diagnostics().unwrap().len(), 1);
    for _ in 0..3 {
        repo.reload().unwrap();
        repo.cleanup_on_open().unwrap();
        assert!(repo.take_diagnostics().unwrap().is_empty());
    }
    let d = disk.lock().unwrap();
    assert_eq!(d.source, original);
    assert_eq!(d.calls.iter().filter(|&&call| call == "source").count(), 1);
}
#[test]
fn permission_is_consumed_once_and_observer_cannot_extend_it() {
    let (repo, disk) = fixture(Fault::Cleanup, false, true);
    let mut h = ImportHarness::begin(repo).unwrap();
    let observer = h.observer().unwrap();
    assert!(!observer.observe().eligible);
    h.stage().unwrap();
    assert!(!observer.observe().eligible);
    h.commit().unwrap();
    assert!(observer.observe().eligible);
    h.cleanup().unwrap();
    assert!(observer.observe().open);
    assert!(!observer.observe().eligible);
    assert!(h.cleanup().is_err());
    assert!(!observer.observe().open);
    assert_eq!(
        disk.lock()
            .unwrap()
            .calls
            .iter()
            .filter(|&&call| call == "source")
            .count(),
        1
    );
}
#[test]
fn real_call_and_harness_revoke_scope_on_panic() {
    for fault in [Fault::PanicConvert, Fault::PanicCommit] {
        for use_harness in [false, true] {
            let (repo, disk) = fixture(fault, false, true);
            let original = disk.lock().unwrap().source.clone();
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                if use_harness {
                    stepped(repo.clone())
                } else {
                    repo.import()
                }
            }));
            assert!(result.is_err());
            let observed = last_import_observer().unwrap().observe();
            assert!(!observed.open && !observed.eligible);
            assert_eq!(disk.lock().unwrap().source, original);
        }
    }
}

#[test]
fn path_policy_keeps_the_scope_unconsumed_until_return() {
    let (repo, disk) = fixture(Fault::None, false, false);
    let mut harness = ImportHarness::begin(repo).unwrap();
    let observer = harness.observer().unwrap();
    harness.stage().unwrap();
    harness.commit().unwrap();
    assert!(observer.observe().eligible);
    harness.cleanup().unwrap();
    assert!(observer.observe().eligible);
    assert!(!disk.lock().unwrap().calls.contains(&"source"));
    harness.end().unwrap();
    assert!(!observer.observe().eligible && !observer.observe().open);
}

#[test]
fn stepped_lock_failure_revokes_an_existing_scope() {
    let (repo, _) = fixture(Fault::None, false, true);
    let mut harness = ImportHarness::begin(repo.clone()).unwrap();
    let observer = harness.observer().unwrap();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _lock = repo.lock().unwrap();
        panic!("injected lock poison");
    }));
    assert!(harness.stage().is_err());
    assert!(!observer.observe().open);
}
