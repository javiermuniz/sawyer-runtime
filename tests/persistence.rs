use sawyer_runtime::conformance::canonical;
use sawyer_runtime::{checkpoint::*, protocol::*};

#[cfg(unix)]
#[test]
fn platform_lease_release_does_not_wait_for_an_inherited_descriptor() {
    use sawyer_runtime::store::Lease;
    let file = tempfile::NamedTempFile::new().unwrap();
    let descriptor = std::fs::File::options()
        .read(true)
        .write(true)
        .open(file.path())
        .unwrap();
    // dup and fork share the same lock description; holding a duplicate makes
    // this regression deterministic without subprocess timing or sleeps.
    let inherited = descriptor.try_clone().unwrap();
    let lease = Lease::acquire(descriptor).unwrap();
    assert!(matches!(
        Lease::acquire(std::fs::File::open(file.path()).unwrap()),
        Err(Error::Busy)
    ));
    drop(lease);
    let next = Lease::acquire(
        std::fs::File::options()
            .read(true)
            .write(true)
            .open(file.path())
            .unwrap(),
    )
    .unwrap();
    drop(inherited);
    assert!(matches!(
        Lease::acquire(std::fs::File::open(file.path()).unwrap()),
        Err(Error::Busy)
    ));
    drop(next);
}

#[test]
fn platform_restart_after_acknowledgment_applies_instruction_once() {
    let dir = tempfile::tempdir().unwrap();
    let initial = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let m = Message {
        id: Id("instruction".into()),
        role: Role::User,
        content: vec![Content::Text("retain completed work".into())],
        metadata: Default::default(),
    };
    let c = AdmittedControl {
        id: Id("control".into()),
        lane: initial.lane.clone(),
        principal: "operator".into(),
        scope: initial.scope.clone(),
        kind: ControlKind::Steer(m.clone().into()),
    };
    let r = canonical::open(dir.path(), initial.clone()).unwrap();
    let receipt = r.admit(c.clone()).unwrap();
    assert_eq!(receipt.durability, Durability::RestartSafe);
    assert!(!receipt.applied);
    assert!(matches!(
        canonical::open(dir.path(), initial.clone()),
        Err(Error::Busy)
    ));
    drop(r);
    let r = canonical::open(dir.path(), initial.clone()).unwrap();
    assert_eq!(r.admit(c.clone()).unwrap(), receipt);
    let owner = r.claim().unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    assert!(r.admit(c.clone()).unwrap().applied);
    drop(owner);
    drop(r);
    let r = canonical::open(dir.path(), initial).unwrap();
    let owner = r.claim().unwrap();
    owner.advance().unwrap();
    assert!(r.admit(c).unwrap().applied);
    assert_eq!(
        r.snapshot()
            .unwrap()
            .messages
            .iter()
            .filter(|v| **v == m)
            .count(),
        1
    );
}
