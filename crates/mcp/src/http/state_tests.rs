use crate::http::{
    catalog::{Candidate, CatalogError},
    lifecycle_trace::PendingRequest,
    state::{Connection, Key, Outcome, Request, Selected, SendPhase, SendTarget, Shutdown},
};
use std::{
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::time::Instant;

type Call = Request<String, String, Pin<Box<PendingRequest>>>;
fn started(owner: &mut Connection) -> (Call, Arc<AtomicUsize>) {
    let mut call = owner
        .register::<String, String, Pin<Box<PendingRequest>>>()
        .unwrap();
    assert!(call.permit(owner));
    let live = Arc::new(AtomicUsize::new(1));
    assert!(call.start(|| Box::pin(PendingRequest(live.clone()))));
    (call, live)
}
#[test]
fn selected_result_releases_future_and_survives_abort_with_pending_reply() {
    let mut owner = Connection::new(4);
    let now = Instant::now();
    let (mut call, live) = started(&mut owner);
    assert!(call.register_reply(false, now + Duration::from_secs(1)));
    call.response(call.key(), "owned result".into());
    assert_eq!(live.load(Ordering::SeqCst), 0);
    assert!(call.abort(&owner, now).is_none());
    assert_eq!(
        call.take_terminal(),
        Some(Outcome::Known("owned result".into()))
    );
    assert!(call.take_terminal().is_none());
    assert_eq!(call.reply().phase(), SendPhase::Registered);
}
#[test]
fn abort_releases_future_before_cleanup_is_attempted_and_never_resends() {
    let mut owner = Connection::new(0);
    let now = Instant::now();
    let (mut call, live) = started(&mut owner);
    let send = call.abort(&owner, now + Duration::from_secs(1)).unwrap();
    assert_eq!(live.load(Ordering::SeqCst), 0);
    assert_eq!(send.phase(), SendPhase::Registered);
    assert_eq!(call.take_terminal(), Some(Outcome::Uncertain));
    assert!(call.abort(&owner, now).is_none());
    assert!(!call.start(|| panic!("a second request must not be constructed")));
    drop(call);
    assert!(send.attempt()); // Only the small send record remains owned.
    send.finish();
}
#[test]
fn permitted_but_unstarted_abort_has_no_notification() {
    let mut owner = Connection::new(0);
    let mut call: Call = owner.register().unwrap();
    assert!(call.permit(&owner));
    assert!(call.abort(&owner, Instant::now()).is_none());
    assert_eq!(call.take_terminal(), Some(Outcome::Uncertain));
}
#[test]
fn retired_connection_changes_no_call_and_accepts_no_fresh_permission() {
    let mut owner = Connection::new(0);
    let (mut a, live) = started(&mut owner);
    let mut b: Call = owner.register().unwrap();
    assert!(owner.retire());
    assert!(!b.permit(&owner));
    assert_eq!(live.load(Ordering::SeqCst), 1);
    a.response(a.key(), "known after retirement".into());
    assert_eq!(a.selected(), Some(Selected::Known));
    assert_eq!(live.load(Ordering::SeqCst), 0);
    let mut c: Call = owner.register().unwrap();
    assert_eq!(c.take_terminal(), Some(Outcome::NotSubmitted));
}
#[test]
fn foreign_response_and_progress_cannot_become_this_calls_data() {
    let mut owner = Connection::new(1);
    let (mut call, live) = started(&mut owner);
    call.publish_progress(call.key(), "old".into());
    let foreign = Key {
        owner: 0,
        id: call.key().id,
    };
    call.publish_progress(foreign, "foreign".into());
    assert_eq!(call.take_progress().as_deref(), Some("old"));
    call.response(foreign, "foreign".into());
    assert_eq!(call.take_terminal(), Some(Outcome::Uncertain));
    assert_eq!(live.load(Ordering::SeqCst), 0);
}
#[test]
fn close_preserves_prior_deadlines_and_does_not_register_delete_twice() {
    let now = Instant::now();
    let early = now + Duration::from_secs(1);
    let mut owner = Connection::new(0);
    let (mut call, live) = started(&mut owner);
    let mut sends = Vec::new();
    owner.begin_close(early, &mut [&mut call], |t, s| sends.push((t, s)));
    assert_eq!(live.load(Ordering::SeqCst), 0);
    assert_eq!(
        sends
            .iter()
            .filter(|(t, _)| matches!(t, SendTarget::Delete(_)))
            .count(),
        1
    );
    assert!(owner.delete().attempt());
    owner.delete().finish();
    let mut owners = [owner];
    let mut shutdown = Shutdown::default();
    assert!(shutdown.begin(
        early + Duration::from_secs(1),
        &mut owners,
        &mut [&mut call],
        |t, s| sends.push((t, s))
    ));
    assert_eq!(
        sends
            .iter()
            .filter(|(t, _)| matches!(t, SendTarget::Delete(_)))
            .count(),
        1
    );
    assert_eq!(call.cancel().deadline(), Some(early));
    assert!(!owners[0].retire());
    assert!(shutdown.expire(&mut owners, &mut [&mut call]));
    assert!(sends.iter().all(|(_, s)| !s.active()));
}
#[test]
fn catalog_refuses_partial_duplicates_and_repeated_cursor() {
    let mut a = Candidate::default();
    a.page(vec!["one".to_owned()], Some("next".into()), String::as_str)
        .unwrap();
    assert!(matches!(a.finish(), Err(CatalogError::Incomplete)));
    let mut a = Candidate::default();
    a.page(vec!["one".to_owned()], Some("next".into()), String::as_str)
        .unwrap();
    assert_eq!(
        a.page(vec!["two".to_owned()], Some("next".into()), String::as_str),
        Err(CatalogError::Cursor)
    );
    assert!(!a.loading());
    assert!(a.items().is_empty());
    let mut a = Candidate::default();
    assert_eq!(
        a.page(
            vec!["same".to_owned(), "same".to_owned()],
            None,
            String::as_str
        ),
        Err(CatalogError::Tool("same".into()))
    );
    assert!(a.items().is_empty());
}

#[test]
fn dropped_surface_releases_selected_result_and_latest_progress() {
    struct Value(Arc<AtomicUsize>);
    impl Drop for Value {
        fn drop(&mut self) {
            self.0.fetch_sub(1, Ordering::SeqCst);
        }
    }
    let mut owner = Connection::new(0);
    let mut call = owner.register::<Value, Value, ()>().unwrap();
    assert!(call.permit(&owner));
    assert!(call.start(|| ()));
    let count = Arc::new(AtomicUsize::new(2));
    call.publish_progress(call.key(), Value(count.clone()));
    call.response(call.key(), Value(count.clone()));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(call.drop_surface(&owner, Instant::now()).is_none());
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(!call.terminal_enabled());
    assert!(!call.has_final());
}

#[test]
fn one_group_expiry_releases_all_owners_sends_and_requests() {
    let mut owners = [Connection::new(0), Connection::new(1)];
    let (mut a, live_a) = started(&mut owners[0]);
    let (mut b, live_b) = started(&mut owners[1]);
    let mut shutdown = Shutdown::default();
    let mut sends = Vec::new();
    let deadline = Instant::now() + Duration::from_secs(1);
    assert!(
        shutdown.begin(deadline, &mut owners, &mut [&mut a, &mut b], |_, send| {
            sends.push(send)
        })
    );
    assert_eq!(
        live_a.load(Ordering::SeqCst) + live_b.load(Ordering::SeqCst),
        0
    );
    assert_eq!(sends.len(), 4);
    assert!(sends.iter().all(|s| s.deadline() == Some(deadline)));
    assert!(shutdown.expire(&mut owners, &mut [&mut a, &mut b]));
    assert!(sends.iter().all(|s| !s.active()));
}
