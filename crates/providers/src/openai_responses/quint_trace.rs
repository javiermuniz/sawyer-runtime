//! The link from `shared/agent-runtime/specs/responses-ws/continuation.qnt` (module
//! `fixed`) to the Rust code.
//!
//! The driver replays the spec's traces against the real [`Continuation`].
//! It builds each request body from the history and the settings of the
//! trace, as `request::build` does from the agent's context. After each step
//! it compares the baseline length, the request in flight, the retry flag,
//! and the plan of the last frame.
//!
//! Run: `cargo test -p sawyer-runtime-providers --locked quint_ -- --ignored`
//! (needs the `quint` CLI).

use super::continuation::{Continuation, Plan};
use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SpecState {
    #[serde(rename = "fixed::continuation::baselineLen")]
    baseline_len: i64,
    #[serde(rename = "fixed::continuation::pending")]
    pending: bool,
    #[serde(rename = "fixed::continuation::retried")]
    retried: bool,
    #[serde(rename = "fixed::continuation::planFrom")]
    plan_from: i64,
}

#[derive(Default)]
struct ContinuationDriver {
    client: Continuation,
    history: Vec<i64>,
    settings: i64,
    /// The output of the last server answer.
    output: Vec<i64>,
    plan_from: i64,
}

impl ContinuationDriver {
    fn body(&self) -> Value {
        json!({"model": format!("m{}", self.settings), "store": false, "stream": true,
            "input": self.history.iter().map(|n| json!({"n": n})).collect::<Vec<_>>()})
    }

    fn plan(&mut self, plan: &Plan) {
        self.plan_from = match plan {
            Plan::Full => -1,
            Plan::Delta { from, .. } => *from as i64,
        };
    }
}

impl State<ContinuationDriver> for SpecState {
    fn from_driver(d: &ContinuationDriver) -> Result<Self> {
        Ok(Self {
            baseline_len: d.client.baseline_len().map_or(-1, |n| n as i64),
            pending: d.client.in_flight(),
            retried: d.client.retried(),
            plan_from: d.plan_from,
        })
    }
}

impl Driver for ContinuationDriver {
    type State = SpecState;

    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => {
                *self = Self::default();
                self.plan_from = -1;
            },
            Append(value: i64) => self.history.push(value),
            Rewrite(value: i64) => self.history = vec![value],
            Setting(s: i64) => self.settings = s,
            Begin => {
                let plan = self.client.begin(&self.body());
                self.plan(&plan);
            },
            ServerAnswer(produced: i64, dup: bool, limit: bool) => {
                let _ = (dup, limit);
                self.output = if produced == 1 { vec![9] } else { Vec::new() };
            },
            Complete => {
                let output: Vec<Value> = self.output.iter().map(|n| json!({"n": n})).collect();
                self.client.completed("resp", &output);
                self.history.extend(self.output.clone());
            },
            Skip => {},
            Refuse => match self.client.refused() {
                Some(plan) => self.plan(&plan),
                // `ws.rs` resets the session when the request fails.
                None => {
                    self.client.reset();
                    self.plan_from = -1;
                }
            },
            Fail => {
                self.client.reset();
                self.plan_from = -1;
            },
            Evict => {},
            Restart => {
                self.client = Continuation::default();
                self.plan_from = -1;
            },
        })
    }
}

#[quint_run(
    spec = "../../specs/responses-ws/continuation.qnt",
    main = "fixed",
    max_samples = 300,
    max_steps = 30
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_responses_ws_continuation() -> impl Driver {
    ContinuationDriver {
        plan_from: -1,
        ..Default::default()
    }
}
