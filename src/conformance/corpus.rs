//! The corpora of a trace test. A trace test replays runs of a Quint model
//! on the real code: a fixed random corpus with coverage minima, one run of
//! each named test of the model, and an exploratory corpus with a new seed.
//! Each trace test of this crate, of a workspace crate, or of a consumer
//! uses these functions, and does not write the runner configuration again.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{
    runner::{gen_random_seed, run_test, Config, RunConfig, TestConfig},
    Driver, Result,
};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
};

/// The number of steps of each action. The driver adds to it, and the test
/// reads it.
pub type Counts = Arc<Mutex<BTreeMap<String, u64>>>;

/// The path of a model of this crate, from the root of the crate.
pub fn spec(path: &str) -> String {
    format!("{}/{path}", env!("CARGO_MANIFEST_DIR"))
}

/// One model, with the entry points of its trace.
pub struct Corpus<'a> {
    /// The name of the corpus. Each test name and each message starts with it.
    pub name: &'a str,
    pub spec: String,
    pub main: &'a str,
    pub init: &'a str,
    pub step: &'a str,
    pub max_steps: usize,
}
impl Corpus<'_> {
    /// A random corpus of `samples` runs with the seed `seed`.
    pub fn random(&self, label: &str, driver: impl Driver, samples: usize, seed: &str) -> Result {
        run_test(
            driver,
            Config {
                test_name: format!("{}/{label}", self.name),
                gen_config: RunConfig {
                    spec: self.spec.clone(),
                    main: Some(self.main.into()),
                    init: Some(self.init.into()),
                    step: Some(self.step.into()),
                    max_samples: Some(samples),
                    max_steps: Some(self.max_steps),
                    seed: seed.into(),
                },
            },
        )
    }
    /// The fixed corpus: `samples` runs with the seed 1. Coverage minima
    /// belong to the fixed corpus, and never to a corpus with a seed that
    /// the test does not name. A change of the model or of its weights must
    /// measure this corpus again.
    ///
    /// A fixed corpus can have more parts: see [`Corpus::fixed_parts`].
    pub fn fixed(&self, label: &str, driver: impl Driver, samples: usize) -> Result {
        self.random(label, driver, samples, "1")
    }
    /// The fixed corpus in `parts` commands, for a model with a large state.
    /// The Quint tool holds each trace of one command in memory, so one
    /// command with each run needs too much memory. Part `n` has the seed
    /// `n`, and each part has the same number of runs.
    ///
    /// The minima are counted on the sum of the parts: each driver of a
    /// part adds to the same counts, and [`fixed_counts_of`] reads them with
    /// the sum of the runs and the number of the parts.
    ///
    /// A corpus can also get one more part when a rare state has too few
    /// runs after a change of the model. `samples` is the sum of the runs
    /// of the parts. To add a part, give this function one more part and
    /// the new sum, and give [`fixed_counts_of`] the same two numbers. A
    /// part makes the replay longer.
    ///
    /// A better way for a rare state is a fixed seed state: a corpus that
    /// starts in that state reaches it in each run, with no random rate. The
    /// corpora of `tests/quint_lane.rs` and `tests/quint_unknown_successor.rs`
    /// start in seed states.
    pub fn fixed_parts<D: Driver>(
        &self,
        label: &str,
        driver: impl Fn() -> D,
        samples: usize,
        parts: usize,
    ) -> Result {
        for part in 1..=parts {
            let seed = part.to_string();
            self.random(&format!("{label}-{part}"), driver(), samples / parts, &seed)?;
        }
        Ok(())
    }
    /// One run of each test `refine_<name>Test` of the model.
    pub fn tests<D: Driver>(&self, names: &[&str], driver: impl Fn() -> D) -> Result {
        for test in names {
            run_test(
                driver(),
                Config {
                    test_name: format!("{}/{test}", self.name),
                    gen_config: TestConfig {
                        spec: self.spec.clone(),
                        main: Some(self.main.into()),
                        test: format!("refine_{test}Test"),
                        max_samples: Some(1),
                        seed: "1".into(),
                    },
                },
            )?;
        }
        Ok(())
    }
    /// One more random corpus, if `QUINT_SEED` does not give the seed 1. With
    /// no `QUINT_SEED`, the seed is random. This corpus has no minima.
    pub fn explore<D: Driver>(&self, driver: impl FnOnce() -> D, samples: usize) -> Result {
        let seed = std::env::var("QUINT_SEED").unwrap_or_else(|_| gen_random_seed());
        if seed == "1" {
            return Ok(());
        }
        println!(
            "{} exploratory seed={seed}; no statistical minima",
            self.name
        );
        self.random("explore", driver(), samples, &seed)
    }
}

/// Each of these actions has `minimum` steps or more in `counts`.
pub fn at_least(corpus: &str, counts: &BTreeMap<String, u64>, actions: &[&str], minimum: u64) {
    for action in actions {
        let count = counts.get(*action).copied().unwrap_or(0);
        assert!(
            count >= minimum,
            "insufficient {corpus} coverage of {action}: {count} of {minimum}"
        );
    }
}

/// The counts of a fixed corpus of `samples` runs with the seed 1. `init` is
/// the name of the first action of each run, so its count is the number of
/// exported runs.
pub fn fixed_counts(
    corpus: &str,
    counts: &Counts,
    init: &str,
    samples: u64,
) -> BTreeMap<String, u64> {
    fixed_counts_of(corpus, counts, init, samples, 1)
}

/// The counts of a fixed corpus in `parts` parts: see
/// [`Corpus::fixed_parts`]. `samples` is the sum of the runs of the parts.
pub fn fixed_counts_of(
    corpus: &str,
    counts: &Counts,
    init: &str,
    samples: u64,
    parts: usize,
) -> BTreeMap<String, u64> {
    let counts = counts.lock().unwrap().clone();
    let seeds = if parts == 1 {
        "seed=1".to_owned()
    } else {
        format!("seeds=1..{parts}")
    };
    println!(
        "{corpus} fixed {seeds} counts={}",
        serde_json::to_string(&counts).unwrap()
    );
    assert_eq!(
        counts.get(init),
        Some(&samples),
        "actual exported trace count"
    );
    counts
}
