//! The trace test of nested.qnt. The driver and its projection are in
//! `sawyer_runtime::conformance::nested`.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::Result;
use sawyer_runtime::conformance::{
    corpus::{self, Corpus},
    nested::NestedDriver,
};

/// Each one has a minimum of 10 in the fixed corpus: each kernel transition,
/// and each refusal of the kernel.
const MINIMA: [&str; 25] = [
    "NestMade",
    "NestRefusedBudget",
    "NestRefusedParentEnded",
    "NestRefusedNestedUnknown",
    "AuthorizeMade",
    "AuthorizeRefused",
    "Answer0Accepted",
    "Answer0Refused",
    "Answer1Accepted",
    "Answer2Accepted",
    "Answer2Refused",
    "ReserveMade",
    "ReserveRefused",
    "CompleteKnown",
    "CompleteUnknown",
    "ParentEndKnown",
    "ParentEndUnknown",
    "ParentEndRefused",
    "ReconcileMade",
    "ReconcileRefused",
    "ReconcileNestedMade",
    "ScheduleAuthorize",
    "ScheduleExecute",
    "ScheduleWait",
    "Restart",
];
/// Each one has a minimum of 3 in the fixed corpus. They count traces, not
/// steps: two parents with a nested call that runs in each, and an effect of
/// the scheduler for a nested call beside a model call with an unknown result.
const RARE: [&str; 2] = ["traces_two_parents", "traces_unknown_sibling"];
/// Each one has a minimum of 10 in the corpus for the exclusive rule. The
/// first two count traces: an exclusive nested call that starts beside a
/// parent that waits, and an exclusive nested call that waits for a model
/// call that works. The last one counts steps: the kernel refuses the
/// dispatch of a model call while an exclusive nested call runs.
const EXCLUSIVE: [&str; 3] = [
    "traces_exclusive_beside_parent",
    "traces_exclusive_waits",
    "ModelReserveRefused",
];
/// The fixed corpus has this number of parts, with 256 runs in each one:
/// see [`Corpus::fixed_parts`].
///
/// The cause of the second part: about 2 of 100 runs have two parents with
/// a nested call that runs in each. The part of seed 1 had 5 of these runs
/// before the close answer came into the trace model, and 2 after it. The
/// minimum is 3. The part of seed 2 has 4 of them, so the two parts have 6.
const PARTS: usize = 2;
const RUNS: usize = 256 * PARTS;
const FIXED: [&str; 39] = [
    "twoParents",
    "deny",
    "cancel",
    "steer",
    "parentEnd",
    "detached",
    "nestedUnknown",
    "sibling",
    "schedule",
    "exclusive",
    "exclusiveParent",
    "parallelBelowExclusive",
    "writers",
    "waitEnds",
    "waitEndsCancel",
    "approval",
    "approvalDenied",
    "beside",
    "besideClosed",
    "modelStart",
    "capacity",
    "restart",
    "policy",
    "reconcile",
    "list",
    "listCancel",
    "closeList",
    "closeListUnknown",
    "closeListPrepared",
    "closeListWaiting",
    "closeListWriters",
    "seal",
    "sealRestart",
    "unknownExclusiveModel",
    "unknownExclusiveWriter",
    "unknownExclusiveCancel",
    "notRunNested",
    "notRunParent",
    "notRunAfterClose",
];
const ACTIONS: [&str; 31] = [
    "Response",
    "ModelAuthorize",
    "ModelAnswer",
    "ModelReserve",
    "Nest",
    "Authorize",
    "Answer",
    "Reserve",
    "Complete",
    "NotRunNested",
    "Close",
    "CloseAnswer",
    "Seal",
    "ParentEnd",
    "NotRunParent",
    "Reconcile",
    "ReconcileNested",
    "ToolEnds",
    "PolicyChange",
    "Suppress",
    "Schedule",
    "Restart",
    "Steer",
    "FollowUp",
    "Pause",
    "Resume",
    "Cancel",
    "Pair",
    "NextModel",
    "Idle",
    "init",
];

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_nested() -> Result {
    let corpus = |step| Corpus {
        name: "nested",
        spec: corpus::spec("specs/kernel/nested_trace.qnt"),
        main: "nested_trace",
        init: "traceInit",
        step,
        max_steps: 60,
    };
    let exclusive = corpus("exclusiveStep");
    let corpus = corpus("traceStep");
    let counts = NestedDriver::default().round.counts;
    let driver = || {
        let mut driver = NestedDriver::default();
        driver.round.counts = counts.clone();
        driver
    };
    // The fixed runs come first: a failure there names one rule.
    corpus.tests(&FIXED, driver)?;
    counts.lock().unwrap().clear();
    corpus.fixed_parts("coverage", driver, RUNS, PARTS)?;
    let coverage = corpus::fixed_counts_of("nested", &counts, "init", RUNS as u64, PARTS);
    // Each kernel transition is taken, and each refusal of the kernel too.
    corpus::at_least("nested", &coverage, &MINIMA, 10);
    corpus::at_least("nested", &coverage, &RARE, 3);
    corpus::at_least("nested", &coverage, &ACTIONS, 1);
    // The corpus for the exclusive rule: its step takes two parents to an
    // exclusive nested call more often. The minima above do not read it.
    counts.lock().unwrap().clear();
    exclusive.fixed("exclusive", driver(), 256)?;
    let coverage = corpus::fixed_counts("nested", &counts, "init", 256);
    corpus::at_least("nested", &coverage, &EXCLUSIVE, 10);
    corpus.explore(NestedDriver::default, 256)
}
