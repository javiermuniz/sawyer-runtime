#![allow(clippy::unwrap_used)]
use super::*;
use proptest::prelude::*;
use sawyer_runtime::{
    protocol::{Id, Limits},
    store::{MemoryStore, Runtime},
};
use sawyer_runtime_interfaces::{
    AbortSignal, Tool, ToolDefinition, ToolEventStream, ToolExecutionMode, ToolInvocation,
};
use serde_json::json;

struct Named(&'static str);
impl Tool for Named {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.0.into(),
            label: self.0.into(),
            description: "fixture".into(),
            parameters: json!({"type":"object"}),
        }
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("the tests of the lists start no tool")
    }
}
fn tools(names: &[&'static str]) -> Vec<(Arc<dyn Tool>, ToolExecutionMode)> {
    names
        .iter()
        .map(|name| {
            (
                Arc::new(Named(name)) as Arc<dyn Tool>,
                ToolExecutionMode::Parallel,
            )
        })
        .collect()
}
fn labeled(label: &str, names: &[&'static str]) -> ToolList {
    ToolList::labeled(label, tools(names))
}
fn checkpoint(revision: &str) -> Checkpoint {
    let mut checkpoint = Checkpoint::new(
        Id("lists".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    if checkpoint.policy_revision != revision {
        checkpoint.change_policy_revision(revision.into()).unwrap();
    }
    checkpoint
}
fn runtime(revision: &str) -> Runtime {
    Runtime::open(checkpoint(revision), Box::new(MemoryStore)).unwrap()
}
fn stored(runtime: &Runtime) -> String {
    runtime.snapshot_shared().unwrap().policy_revision.clone()
}
fn names(lists: &ToolLists, revision: &str) -> Option<Vec<String>> {
    lists.of(revision).map(|entry| {
        entry
            .catalog
            .entries()
            .iter()
            .map(|tool| tool.definition.name.clone())
            .collect()
    })
}

proptest! {
    /// The parser gives back each policy text, each valid label, and each
    /// serial that the writer got.
    #[test]
    fn the_parser_reads_what_the_writer_wrote(
        policy in any::<String>(),
        label in "[a-z0-9_-]{1,32}",
        serial in any::<u64>(),
    ) {
        let revision = write(&policy, &label, serial);
        prop_assert_eq!(
            parse(&revision),
            Some(Labeled { policy: &policy, label: &label, serial })
        );
    }

    /// The writer gives one text only for one policy, label, and serial.
    #[test]
    fn the_writer_gives_the_text_that_the_parser_read(revision in any::<String>()) {
        if let Some(Labeled { policy, label, serial }) = parse(&revision) {
            prop_assert_eq!(write(policy, label, serial), revision.clone());
        }
    }

    /// A policy text that has the mark, a label, and a serial stays whole.
    #[test]
    fn a_policy_text_with_the_form_of_the_writer_stays_whole(
        inner in "[a-z0-9_-]{1,32}",
        first in any::<u64>(),
        label in "[a-z0-9_-]{1,32}",
        serial in any::<u64>(),
    ) {
        let policy = write("policy", &inner, first);
        let revision = write(&policy, &label, serial);
        prop_assert_eq!(
            parse(&revision),
            Some(Labeled { policy: &policy, label: &label, serial })
        );
    }

    /// A label with a different character, or with more than 32 bytes, is
    /// not a label.
    #[test]
    fn other_text_is_no_label(label in any::<String>()) {
        let valid = (1..=MAX_LABEL_BYTES).contains(&label.len())
            && label.chars().all(|c| matches!(c, 'a'..='z' | '0'..='9' | '_' | '-'));
        prop_assert_eq!(valid_label(&label), valid);
        let result = ToolLists::new("policy", ToolList::labeled(label.clone(), Vec::<ToolRegistration>::new()));
        prop_assert_eq!(result.is_ok(), valid);
        if !valid {
            prop_assert!(matches!(result, Err(ToolListError::Label(text)) if text == label));
        }
    }
}

#[test]
fn the_mark_in_the_policy_text_is_not_the_mark_of_the_writer() {
    assert_eq!(
        parse("a#tools:b:1#tools:plan:7"),
        Some(Labeled {
            policy: "a#tools:b:1",
            label: "plan",
            serial: 7
        })
    );
    assert_eq!(
        parse("#tools:#tools:plan:0"),
        Some(Labeled {
            policy: "#tools:",
            label: "plan",
            serial: 0
        })
    );
    // The policy text can be empty in the stored form. No session has such a
    // revision: `ToolLists` refuses an empty policy text.
    assert_eq!(
        parse("#tools:plan:0"),
        Some(Labeled {
            policy: "",
            label: "plan",
            serial: 0
        })
    );
}

#[test]
fn a_plain_revision_names_no_list() {
    for plain in [
        "initial",
        "",
        "policy:7",
        "policy#tools:plan",
        "policy#tools:plan:",
        "policy#tools:plan:x",
        "policy#tools:plan:+1",
        "policy#tools:plan:01",
        "policy#tools:plan:18446744073709551616",
        "policy#tools::1",
        "policy#tools:Plan:1",
        "policy#tools:pl an:1",
        "policy#tools:a:b:1",
        "policy#tools:012345678901234567890123456789012:1",
        "policy#tool:plan:1",
    ] {
        assert_eq!(parse(plain), None, "{plain}");
        assert_eq!(tool_list_label(&checkpoint_or_initial(plain)), None);
    }
    assert_eq!(
        tool_list_label(&checkpoint("policy#tools:plan:1")),
        Some("plan")
    );
    assert_eq!(
        tool_list_label(&checkpoint(
            "policy#tools:01234567890123456789012345678901:18446744073709551615"
        )),
        Some("01234567890123456789012345678901")
    );
}
/// A checkpoint has no empty revision: the empty text keeps the first one.
fn checkpoint_or_initial(revision: &str) -> Checkpoint {
    checkpoint(if revision.is_empty() {
        "initial"
    } else {
        revision
    })
}

#[test]
fn the_first_list_with_no_label_has_the_policy_text() {
    let lists = ToolLists::new("initial", ToolList::unlabeled(tools(&["read"]))).unwrap();
    assert_eq!(&*lists.revision(), "initial");
    assert_eq!(names(&lists, "initial"), Some(vec!["read".to_owned()]));
    assert_eq!(names(&lists, "initial#tools:build:0"), None);
    let lists = ToolLists::new("initial", labeled("build", &["read", "write"])).unwrap();
    assert_eq!(&*lists.revision(), "initial#tools:build:0");
    assert_eq!(names(&lists, "initial"), None);
}

#[test]
fn a_list_that_the_session_cannot_store_is_refused() {
    assert!(matches!(
        ToolLists::new("", ToolList::unlabeled(Vec::<ToolRegistration>::new())),
        Err(ToolListError::EmptyPolicy)
    ));
    assert!(matches!(
        ToolLists::new("p#tools:plan:3", ToolList::unlabeled(Vec::<ToolRegistration>::new())),
        Err(ToolListError::LabeledPolicy(policy)) if policy == "p#tools:plan:3"
    ));
    // With a label, the same policy text is not ambiguous.
    let lists = ToolLists::new("p#tools:plan:3", labeled("build", &[])).unwrap();
    assert_eq!(&*lists.revision(), "p#tools:plan:3#tools:build:0");
    assert!(matches!(
        ToolLists::new("p", labeled("build", &["read", "read"])),
        Err(ToolListError::Catalog(CatalogError::DuplicateName(name))) if name == "read"
    ));
    let mut both = labeled("plan", &["read", "write"]);
    both.withheld = vec![Withheld {
        name: "write".into(),
        reason: "plan mode".into(),
    }];
    assert!(matches!(
        ToolLists::new("p", both),
        Err(ToolListError::Withheld(name)) if name == "write"
    ));
}

#[test]
fn a_restart_keeps_the_revision_of_the_same_list() {
    let stored = checkpoint("p#tools:plan:4");
    let same = ToolLists::resume("p", labeled("plan", &["read"]), &stored).unwrap();
    assert_eq!(&*same.revision(), "p#tools:plan:4");
    // A different label and a different policy each give a revision that
    // the session does not have.
    let label = ToolLists::resume("p", labeled("build", &["read"]), &stored).unwrap();
    assert_eq!(&*label.revision(), "p#tools:build:5");
    let policy = ToolLists::resume("q", labeled("plan", &["read"]), &stored).unwrap();
    assert_eq!(&*policy.revision(), "q#tools:plan:5");
    // A list with no label has no serial: a later list with a label would
    // get the revision `p#tools:plan:0`, which the session had before. The
    // error names the stored label.
    for policy in ["p", "q"] {
        let plain = ToolLists::resume(policy, ToolList::unlabeled(tools(&["read"])), &stored);
        let Err(error) = plain else {
            panic!("a list with no label replaced the list `plan`")
        };
        assert!(matches!(&error, ToolListError::StoredLabel(label) if label == "plan"));
        assert!(error.to_string().contains("\"plan\""), "{error}");
    }
    // A session of a release before v0.3.0 has a plain revision.
    let old = checkpoint("initial");
    let kept = ToolLists::resume("initial", ToolList::unlabeled(tools(&["read"])), &old).unwrap();
    assert_eq!(&*kept.revision(), "initial");
    let first = ToolLists::resume("initial", labeled("plan", &["read"]), &old).unwrap();
    assert_eq!(&*first.revision(), "initial#tools:plan:0");
    // The serial stops at its maximum.
    let last = checkpoint("p#tools:plan:18446744073709551615");
    let end = ToolLists::resume("p", labeled("build", &[]), &last).unwrap();
    assert_eq!(&*end.revision(), "p#tools:build:18446744073709551615");
}

#[test]
fn a_change_is_one_commit_of_a_new_revision() {
    let runtime = runtime("initial");
    let lists = ToolLists::new("initial", ToolList::unlabeled(tools(&["read", "write"]))).unwrap();
    let copy = lists.clone();
    let mut plan = labeled("plan", &["read"]);
    plan.system = Some("plan text".into());
    plan.withheld = vec![Withheld {
        name: "write".into(),
        reason: "plan mode is active".into(),
    }];
    lists.change(&runtime, plan).unwrap();
    assert_eq!(stored(&runtime), "initial#tools:plan:1");
    assert_eq!(&*lists.revision(), "initial#tools:plan:1");
    // Each copy has the same lists.
    assert_eq!(&*copy.revision(), "initial#tools:plan:1");
    let entry = copy.of("initial#tools:plan:1").unwrap();
    assert_eq!(entry.system.as_deref(), Some("plan text"));
    assert_eq!(entry.withheld("write"), Some("plan mode is active"));
    assert_eq!(entry.withheld("read"), None);
    assert_eq!(
        tool_list_label(&runtime.snapshot_shared().unwrap()),
        Some("plan")
    );
    // The same label again is a new list with a new revision.
    lists.change(&runtime, labeled("plan", &["read"])).unwrap();
    assert_eq!(stored(&runtime), "initial#tools:plan:2");
    lists
        .change(&runtime, labeled("build", &["read", "write"]))
        .unwrap();
    assert_eq!(stored(&runtime), "initial#tools:build:3");
}

#[test]
fn a_refused_change_keeps_the_list_of_the_session() {
    let runtime = runtime("initial");
    let lists = ToolLists::new("initial", ToolList::unlabeled(tools(&["read"]))).unwrap();
    assert!(matches!(
        lists.change(&runtime, ToolList::unlabeled(tools(&["read"]))),
        Err(ToolListError::Unlabeled)
    ));
    assert!(matches!(
        lists.change(&runtime, labeled("Plan", &["read"])),
        Err(ToolListError::Label(label)) if label == "Plan"
    ));
    assert!(matches!(
        lists.change(&runtime, labeled("plan", &["read", "read"])),
        Err(ToolListError::Catalog(_))
    ));
    // The session has the revision of the new list from a different writer.
    runtime
        .transaction(|checkpoint| checkpoint.change_policy_revision("initial#tools:plan:1".into()))
        .unwrap();
    assert!(matches!(
        lists.change(&runtime, labeled("plan", &["read"])),
        Err(ToolListError::Runtime(_))
    ));
    assert_eq!(&*lists.revision(), "initial");
    assert_eq!(names(&lists, "initial"), Some(vec!["read".to_owned()]));
    assert_eq!(names(&lists, "initial#tools:plan:1"), None);
    // The refused change did not use its serial.
    runtime
        .transaction(|checkpoint| checkpoint.change_policy_revision("initial".into()))
        .unwrap();
    lists.change(&runtime, labeled("plan", &["read"])).unwrap();
    assert_eq!(stored(&runtime), "initial#tools:plan:1");
}

#[test]
fn the_lists_of_a_live_run_stay_until_a_change_with_no_run() {
    let runtime = runtime("initial");
    let lists = ToolLists::new("initial", ToolList::unlabeled(tools(&["read", "write"]))).unwrap();
    let owner = runtime.claim().unwrap();
    lists.change(&runtime, labeled("plan", &["read"])).unwrap();
    lists
        .change(&runtime, labeled("build", &["read", "write"]))
        .unwrap();
    // An effect of the live run can have each of these revisions.
    assert_eq!(
        names(&lists, "initial"),
        Some(vec!["read".to_owned(), "write".to_owned()])
    );
    assert_eq!(
        names(&lists, "initial#tools:plan:1"),
        Some(vec!["read".to_owned()])
    );
    assert_eq!(
        names(&lists, "initial#tools:build:2"),
        Some(vec!["read".to_owned(), "write".to_owned()])
    );
    drop(owner);
    assert!(!runtime.snapshot_shared().unwrap().owner_active);
    // No run is live at this change: no effect has an earlier revision.
    lists.change(&runtime, labeled("plan", &["read"])).unwrap();
    assert_eq!(names(&lists, "initial"), None);
    assert_eq!(names(&lists, "initial#tools:plan:1"), None);
    assert_eq!(names(&lists, "initial#tools:build:2"), None);
    assert_eq!(
        names(&lists, "initial#tools:plan:3"),
        Some(vec!["read".to_owned()])
    );
}

#[test]
fn a_controller_adds_its_skill_tool_to_each_list() {
    let runtime = runtime("initial");
    let session = ToolLists::new("initial", ToolList::unlabeled(tools(&["read"]))).unwrap();
    let lists = Lists::new(
        session.clone(),
        vec!["open_skill"],
        vec![ToolRegistration::from((
            Arc::new(Named("open_skill")) as Arc<dyn Tool>,
            ToolExecutionMode::Parallel,
        ))],
    );
    let first = lists.current().unwrap();
    assert!(first.catalog.get("open_skill").is_some());
    assert!(first.catalog.get("read").is_some());
    // One copy for one revision.
    assert!(Arc::ptr_eq(&first, &lists.resolve("initial").unwrap()));
    let mut plan = labeled("plan", &[]);
    plan.system = Some("plan text".into());
    plan.withheld = vec![Withheld {
        name: "read".into(),
        reason: "withheld".into(),
    }];
    session.change(&runtime, plan).unwrap();
    let next = lists.current().unwrap();
    assert_eq!(&*next.revision, "initial#tools:plan:1");
    assert!(next.catalog.get("open_skill").is_some());
    assert!(next.catalog.get("read").is_none());
    assert_eq!(next.system.as_deref(), Some("plan text"));
    assert_eq!(next.withheld("read"), Some("withheld"));
    // No run was live at the change: the first list is not a list now.
    assert!(lists.resolve("initial").is_none());
    assert!(lists.resolve("other").is_none());
    // A list of the host with the name of the skill tool is not a list of
    // this controller.
    session
        .change(&runtime, labeled("clash", &["open_skill"]))
        .unwrap();
    assert!(lists.current().is_none());
    assert!(session.of("initial#tools:clash:2").is_some());
    // The name is reserved also for a controller whose skills give no tool.
    let no_tool = Lists::new(session.clone(), vec!["open_skill"], vec![]);
    assert!(no_tool.current().is_none());
    let no_skills = Lists::new(session, vec![], vec![]);
    assert!(no_skills.current().is_some());
}

/// The old order was two reads: the revision of the host now, and then the
/// list of that revision. A change with no live run between the two removed
/// the list of the first read, and the controller then had no list.
#[test]
fn the_list_of_the_host_now_is_one_read() {
    let runtime = runtime("initial");
    let session = ToolLists::new("initial", ToolList::unlabeled(tools(&["read"]))).unwrap();
    let lists = Lists::new(
        session.clone(),
        vec!["open_skill"],
        vec![ToolRegistration::from((
            Arc::new(Named("open_skill")) as Arc<dyn Tool>,
            ToolExecutionMode::Parallel,
        ))],
    );
    // The one read, then the change, then the use of the list.
    let read = session.current();
    session.change(&runtime, labeled("plan", &[])).unwrap();
    // The second read of the old order finds no list.
    assert!(lists.resolve(&read.revision).is_none());
    let list = lists.merge(&session, read).unwrap();
    assert_eq!(&*list.revision, "initial");
    assert!(list.catalog.get("read").is_some());
    assert!(list.catalog.get("open_skill").is_some());
    // The next read gives the new list.
    let next = lists.current().unwrap();
    assert_eq!(&*next.revision, "initial#tools:plan:1");
    assert!(next.catalog.get("open_skill").is_some());
}

#[test]
fn a_list_with_a_reserved_name_is_refused_before_the_commit() {
    let has = || labeled("clash", &["read", "open_skill"]);
    let withholds = || {
        let mut list = labeled("plan", &["read"]);
        list.withheld = vec![Withheld {
            name: "open_skill".into(),
            reason: "no effect".into(),
        }];
        list
    };
    let reserved = |result: Result<(), ToolListError>| matches!(result, Err(ToolListError::Reserved(name)) if name == "open_skill");
    // The first list of a new session, and of a stored session: the same
    // check, at the moment when the controller reserves the name.
    for first in [has(), withholds()] {
        let session = ToolLists::new("initial", first).unwrap();
        assert!(reserved(session.reserve("open_skill")));
        // No controller reserves the name, so the session can have the list.
        assert_eq!(session.held(), 1);
    }
    let kept = checkpoint("initial#tools:clash:4");
    let session = ToolLists::resume("initial", has(), &kept).unwrap();
    assert!(reserved(session.reserve("open_skill")));
    // A later list, with a live run.
    let runtime = runtime("initial");
    let session = ToolLists::new("initial", ToolList::unlabeled(tools(&["read"]))).unwrap();
    session.reserve("open_skill").unwrap();
    session.reserve("open_skill").unwrap();
    let _owner = runtime.claim().unwrap();
    let before = serde_json::to_string(&*runtime.snapshot_shared().unwrap()).unwrap();
    for refused in [has(), withholds()] {
        assert!(reserved(session.change(&runtime, refused)));
    }
    // No commit: the stored session and the list of the host did not change.
    let after = serde_json::to_string(&*runtime.snapshot_shared().unwrap()).unwrap();
    assert_eq!(after, before);
    assert_eq!(&*session.revision(), "initial");
    assert_eq!(session.held(), 1);
    // The refused changes did not use a serial.
    session
        .change(&runtime, labeled("plan", &["read"]))
        .unwrap();
    assert_eq!(stored(&runtime), "initial#tools:plan:1");
}

/// A session with changes in each of its runs holds the lists of one run
/// only: the list of the host now, and the lists that a change replaced in
/// the live run.
#[test]
fn a_session_holds_the_lists_of_one_run_only() {
    let runtime = runtime("initial");
    let session = ToolLists::new("initial", ToolList::unlabeled(tools(&["read"]))).unwrap();
    let lists = Lists::new(
        session.clone(),
        vec!["open_skill"],
        vec![ToolRegistration::from((
            Arc::new(Named("open_skill")) as Arc<dyn Tool>,
            ToolExecutionMode::Parallel,
        ))],
    );
    for run in 0..100 {
        // Each run has a new owner. Two changes come while the run is live.
        let owner = runtime.claim().unwrap();
        session
            .change(&runtime, labeled("plan", &["read"]))
            .unwrap();
        assert!(lists.current().is_some());
        session
            .change(&runtime, labeled("build", &["read", "write"]))
            .unwrap();
        assert!(lists.current().is_some());
        // The two lists that this run replaced, and the list of the host.
        assert_eq!(session.held(), 3, "run {run}");
        // The controller has one copy for each list that the session holds.
        assert!(lock(&lists.merged).len() <= 3, "run {run}");
        drop(owner);
    }
    assert_eq!(stored(&runtime), "initial#tools:build:200");
}
