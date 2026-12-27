use super::trace_corpus::{self as corpus, Corpus, Counts};
use crate::http::{
    catalog::Candidate,
    state::{Connection, Control, Phase},
};
use quint_connect::{switch, Driver, Result, State, Step};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

struct Item {
    generation: u64,
    page: u64,
    name: String,
}
#[derive(Default)]
struct Job {
    candidate: Option<Candidate<Item>>,
    result: Option<Arc<[Item]>>,
    started: bool,
}
struct CatalogDriver {
    owner: Connection,
    jobs: [Job; 2],
    handles: [Option<Arc<[Item]>>; 2],
    calls: BTreeSet<u64>,
    originals: [i64; 2],
    /// The number of steps of each action, for each driver of one test.
    counts: Counts,
}
impl Default for CatalogDriver {
    fn default() -> Self {
        Self {
            owner: Connection::new(0),
            jobs: std::array::from_fn(|_| Job::default()),
            handles: [None, None],
            calls: BTreeSet::new(),
            originals: [-1; 2],
            counts: Counts::default(),
        }
    }
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct CandidateView {
    started: bool,
    loading: bool,
    pages: BTreeSet<u64>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct HandleView {
    selected: bool,
    generation: i64,
    original: i64,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct View {
    open: bool,
    candidates: BTreeMap<u64, CandidateView>,
    complete: BTreeSet<u64>,
    valid_complete: BTreeSet<u64>,
    handles: BTreeMap<u64, HandleView>,
    calls: BTreeSet<u64>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Spec {
    #[serde(rename = "mcp_catalog_fixed::mcp_catalog_protocol::k")]
    k: View,
}
impl State<CatalogDriver> for Spec {
    fn from_driver(d: &CatalogDriver) -> Result<Self> {
        let candidates = d
            .jobs
            .iter()
            .enumerate()
            .map(|(id, j)| {
                (
                    id as u64,
                    CandidateView {
                        started: j.started,
                        loading: j.candidate.as_ref().is_some_and(Candidate::loading),
                        pages: j.candidate.as_ref().map_or_else(BTreeSet::new, |c| {
                            c.items().iter().map(|item| item.page).collect()
                        }),
                    },
                )
            })
            .collect();
        let complete: BTreeSet<u64> = d
            .jobs
            .iter()
            .enumerate()
            .filter(|(_, j)| j.result.is_some())
            .map(|(i, _)| i as u64)
            .collect();
        let valid_complete = d
            .jobs
            .iter()
            .enumerate()
            .filter(|(_, j)| {
                j.result.as_ref().is_some_and(|items| {
                    items.iter().map(|i| i.page).collect::<BTreeSet<_>>() == BTreeSet::from([0, 1])
                })
            })
            .map(|(i, _)| i as u64)
            .collect();
        let handles = d
            .handles
            .iter()
            .enumerate()
            .map(|(i, h)| {
                let generation = h.as_ref().map_or(-1, |items| items[0].generation as i64);
                (
                    i as u64,
                    HandleView {
                        selected: h.is_some(),
                        generation,
                        original: d.originals[i],
                    },
                )
            })
            .collect();
        Ok(Self {
            k: View {
                open: d.owner.phase() == Phase::Open,
                candidates,
                complete,
                valid_complete,
                handles,
                calls: d.calls.clone(),
            },
        })
    }
}
impl CatalogDriver {
    fn start(&mut self, job: usize) {
        self.jobs[job] = Job {
            started: true,
            candidate: Some(Candidate::default()),
            result: None,
        };
    }
    fn page(&mut self, job: usize, page: u64) {
        let candidate = self.jobs[job].candidate.as_mut().unwrap();
        // This fixture server has exactly two pages. Arrival order is the
        // model input; cursor presence comes from this fixture's sent pages,
        // never from the expected model state.
        let cursor = if candidate.items().is_empty() {
            Some("next".into())
        } else {
            None
        };
        candidate
            .page(
                vec![Item {
                    generation: job as u64,
                    page,
                    name: format!("tool{page}"),
                }],
                cursor,
                |i| &i.name,
            )
            .unwrap();
    }
    /// A new driver with the counts of this one.
    fn reset(&mut self) {
        *self = Self::counting(&self.counts);
    }
    fn counting(counts: &Counts) -> Self {
        Self {
            counts: counts.clone(),
            ..Self::default()
        }
    }
    fn complete(&mut self, job: usize) {
        let candidate = self.jobs[job].candidate.take().unwrap();
        self.jobs[job].result = Some(candidate.finish().unwrap());
    }
}
impl Driver for CatalogDriver {
    type State = Spec;
    fn step(&mut self, step: &Step) -> Result {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(step.action_taken.clone())
            .or_default() += 1;
        switch!(step {
            init => self.reset(),
            initPublished => { self.reset(); self.start(0); self.page(0, 0); self.page(0, 1); self.complete(0); self.handles[0] = self.jobs[0].result.clone(); self.originals[0] = 0; },
            StartRefresh(job: usize) => self.start(job),
            ReceivePage(job: usize, page: u64) => self.page(job, page),
            RefuseCandidate(job: usize) => self.jobs[job].candidate.as_mut().unwrap().refuse(),
            Complete(job: usize) => self.complete(job),
            Select(handle: usize, job: usize) => { self.handles[handle] = self.jobs[job].result.clone(); self.originals[handle] = self.handles[handle].as_ref().unwrap()[0].generation as i64; },
            Call(handle: usize) => {
                assert!(self.handles[handle].is_some());
                let mut call = self.owner.register::<(), (), ()>().unwrap();
                assert!(call.permit(&self.owner));
                self.calls.insert(handle as u64);
            },
            Close => {
                self.owner.drop_owner(tokio::time::Instant::now(), &mut [] as &mut [&mut dyn Control]);
                for job in &mut self.jobs { if let Some(candidate) = &mut job.candidate { candidate.refuse(); } }
            },
        })
    }
}
/// The initial states of the replay. A seed test of the model shows that
/// real actions reach `initPublished`.
const INITS: [&str; 2] = ["init", "initPublished"];
/// `step` is the step of the gate. `traceStep` takes `Close` less often, so
/// its runs complete and select catalogs.
const STEPS: [&str; 2] = ["step", "traceStep"];
/// Each fixed corpus has this number of runs.
const RUNS: usize = 300;
/// Each action of the fixed model. Each one has a minimum of 100 steps in
/// the sum of the fixed corpora. The corpora of `step` have these counts:
/// 0 of `Complete` and of `Select` from `init`, and 2 of `Complete` from
/// `initPublished`. The corpora of `traceStep` give the other steps.
const ACTIONS: [&str; 7] = [
    "StartRefresh",
    "ReceivePage",
    "RefuseCandidate",
    "Complete",
    "Select",
    "Call",
    "Close",
];

fn corpus<'a>(init: &'a str, step: &'a str) -> Corpus<'a> {
    Corpus {
        name: "mcp_catalog",
        spec: corpus::spec("../../specs/mcp/catalog.qnt"),
        main: "mcp_catalog_fixed",
        init,
        step,
        max_steps: 40,
    }
}

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_mcp_catalog() -> Result {
    let counts = Counts::default();
    for init in INITS {
        for step in STEPS {
            let driver = CatalogDriver::counting(&counts);
            corpus(init, step).fixed(&format!("{init}-{step}"), driver, RUNS)?;
        }
    }
    let runs = (RUNS * STEPS.len()) as u64;
    let coverage = corpus::fixed_counts("mcp_catalog", &counts, INITS[0], runs);
    assert_eq!(
        coverage.get(INITS[1]),
        Some(&runs),
        "actual exported trace count"
    );
    corpus::at_least("mcp_catalog", &coverage, &ACTIONS, 100);
    for init in INITS {
        for step in STEPS {
            corpus(init, step).explore(CatalogDriver::default, RUNS)?;
        }
    }
    Ok(())
}
