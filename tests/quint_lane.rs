//! The trace test of lane.qnt. The driver and its projection are in
//! `sawyer_runtime::conformance::lane`.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::Result;
use sawyer_runtime::conformance::{
    corpus::{self, Corpus, Counts},
    lane::LaneDriver,
};

/// Each action that `traceStep` of `lane_fixed` can take. `traceStep` has
/// no other action. Each one has a minimum of 10 steps in the sum of the
/// fixed corpora.
const ACTIONS: [&str; 20] = [
    "Admit",
    "DeliverChild",
    "Claim",
    "Release",
    "ModelChoice",
    "ModelEnd",
    "Close",
    "CloseFailure",
    "Renew",
    "Successor",
    "SuccessorWithReleased",
    "TrySuccessor",
    "ObserveReceipt",
    "PublishEffect",
    "Crash",
    "Reopen",
    "WorkerRead",
    "WorkerSleep",
    "WorkerWake",
    "Idle",
];
/// An action with a store call can have no effect: the caller is not the
/// owner, or the store refuses the write. `<action>Saved` counts the steps
/// that wrote a new image. Each one has a minimum of 10 in the sum of the
/// fixed corpora. `TrySuccessor` and the last eight actions of [`ACTIONS`]
/// write no image. The one exception is the recovery write of `Reopen`.
const SAVED: [&str; 12] = [
    "AdmitSaved",
    "DeliverChildSaved",
    "ClaimSaved",
    "ReleaseSaved",
    "ModelChoiceSaved",
    "ModelEndSaved",
    "CloseSaved",
    "CloseFailureSaved",
    "RenewSaved",
    "SuccessorSaved",
    "SuccessorWithReleasedSaved",
    "ReopenSaved",
];
/// The seed states of lane.qnt. A prefix test of the model shows that real
/// actions reach each one. Random steps from `init` take four actions of
/// [`ACTIONS`] 0 times in 256 runs, and three more in 1 or 2 steps. Each
/// seed is one step before such an action, so a corpus from the seed takes
/// it in many runs:
/// - `initModelIntent`: `PublishEffect`.
/// - `initPublished`: `ModelEnd` and `CloseFailure`.
/// - `initLateFollowUp`: `SuccessorWithReleased`.
/// - `initBudgetPending`: `Renew`, then `Successor`.
/// - `initClosedReceipt`: `TrySuccessor`.
///
/// Each seed has a minimum of 10 for these counts in its own corpus. The
/// smallest count was 23 when the minima were set.
const SEEDS: [(&str, &[&str]); 5] = [
    ("initModelIntent", &["PublishEffect"]),
    ("initPublished", &["ModelEndSaved", "CloseFailureSaved"]),
    ("initLateFollowUp", &["SuccessorWithReleasedSaved"]),
    ("initBudgetPending", &["RenewSaved", "SuccessorSaved"]),
    ("initClosedReceipt", &["TrySuccessor"]),
];
/// The number of runs of the corpus from `init`, and of each other corpus.
const RUNS: usize = 256;
const SEED_RUNS: usize = 128;

fn corpus<'a>(init: &'a str, step: &'a str) -> Corpus<'a> {
    Corpus {
        name: "lane",
        spec: corpus::spec("specs/kernel/lane.qnt"),
        main: "lane_fixed",
        init,
        step,
        max_steps: 40,
    }
}

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_lane() -> Result {
    let counts: Counts = Default::default();
    let driver = || {
        let mut driver = LaneDriver::default();
        driver.counts = counts.clone();
        driver
    };
    let mut total = std::collections::BTreeMap::<String, u64>::new();
    let mut add = |part: &std::collections::BTreeMap<String, u64>| {
        for (action, count) in part {
            *total.entry(action.clone()).or_default() += count;
        }
    };
    // Random steps from `init`. This corpus has no minimum of its own. It
    // is the broad sample, and the corpora below have its rare actions.
    let random = corpus("init", "traceStep");
    random.fixed("coverage", driver(), RUNS)?;
    add(&corpus::fixed_counts("lane", &counts, "init", RUNS as u64));
    // The weighted step `ownerStep` from each seed. Each step of
    // `ownerStep` is also a step of `traceStep`.
    for (init, actions) in SEEDS {
        counts.lock().unwrap().clear();
        corpus(init, "ownerStep").fixed(init, driver(), SEED_RUNS)?;
        let name = format!("lane {init}");
        let seed = corpus::fixed_counts(&name, &counts, init, SEED_RUNS as u64);
        corpus::at_least(&name, &seed, actions, 10);
        add(&seed);
    }
    corpus::at_least("lane", &total, &ACTIONS, 10);
    corpus::at_least("lane", &total, &SAVED, 10);
    random.explore(LaneDriver::default, RUNS)
}
