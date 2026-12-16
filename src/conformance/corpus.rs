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
    /// belong to this corpus, and never to a corpus with a different seed. A
    /// change of the model or of its weights must measure this corpus again.
    pub fn fixed(&self, label: &str, driver: impl Driver, samples: usize) -> Result {
        self.random(label, driver, samples, "1")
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

/// The counts of a fixed corpus of `samples` runs. `init` is the name of the
/// first action of each run, so its count is the number of exported runs.
pub fn fixed_counts(
    corpus: &str,
    counts: &Counts,
    init: &str,
    samples: u64,
) -> BTreeMap<String, u64> {
    let counts = counts.lock().unwrap().clone();
    println!(
        "{corpus} fixed seed=1 counts={}",
        serde_json::to_string(&counts).unwrap()
    );
    assert_eq!(
        counts.get(init),
        Some(&samples),
        "actual exported trace count"
    );
    counts
}
