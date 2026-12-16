//! API-boundary traces over the public signal and real independently polled
//! futures. No extra observer handle or inspection poll is permitted. Wakes
//! are a lower bound; readiness and handle membership are exact observations.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use futures::task::{waker, ArcWake};
use quint_connect::{quint_run, quint_test, switch, Config, Driver, Result, State, Step};
use sawyer_runtime_interfaces::{AbortSignal, AbortWait};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};

#[derive(Default)]
struct Counter(AtomicUsize);
impl ArcWake for Counter {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.fetch_add(1, Ordering::SeqCst);
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct WaitObservation {
    phase: String,
    signal: usize,
    waker: usize,
}
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Kernel {
    handles: BTreeSet<usize>,
    clone_made: bool,
    flags: BTreeMap<usize, bool>,
    waits: BTreeMap<usize, WaitObservation>,
    last: i64,
    woke: BTreeSet<usize>,
}
#[derive(Debug, Default, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ghost {
    explicit_abort: bool,
    bad_late_poll: bool,
}
#[derive(Debug, Clone, Deserialize)]
struct Projection {
    #[serde(
        rename = "cancellation_fixed::cancellation_protocol::k",
        alias = "cancellation_trace::cancellation_protocol::k"
    )]
    k: Kernel,
    #[serde(
        rename = "cancellation_fixed::cancellation_protocol::g",
        alias = "cancellation_trace::cancellation_protocol::g"
    )]
    g: Ghost,
    #[serde(skip)]
    observed: bool,
}
impl PartialEq for Projection {
    fn eq(&self, other: &Self) -> bool {
        // quint-connect compares model == actual. Keep comparison symmetric
        // while expressing refinement: the real scheduler may wake extra tasks.
        let (expected, actual) = if self.observed && !other.observed {
            (other, self)
        } else {
            (self, other)
        };
        expected.k.handles == actual.k.handles
            && expected.k.clone_made == actual.k.clone_made
            && expected
                .k
                .handles
                .iter()
                .all(|h| expected.k.flags.get(h) == actual.k.flags.get(h))
            && expected.k.waits == actual.k.waits
            && expected.k.last == actual.k.last
            && expected.k.woke.is_subset(&actual.k.woke)
            && expected.g == actual.g
    }
}
struct CancellationDriver {
    handles: [Option<AbortSignal>; 2],
    waits: [Option<Pin<Box<AbortWait>>>; 2],
    observation: [WaitObservation; 2],
    counters: [Arc<Counter>; 4],
    baseline: [usize; 4],
    clone_made: bool,
    last: i64,
    ghost: Ghost,
}
impl Default for CancellationDriver {
    fn default() -> Self {
        Self {
            handles: [Some(AbortSignal::new()), None],
            waits: [None, None],
            observation: std::array::from_fn(|_| WaitObservation {
                phase: "absent".into(),
                signal: 0,
                waker: 0,
            }),
            counters: std::array::from_fn(|_| Arc::new(Counter::default())),
            baseline: [0; 4],
            clone_made: false,
            last: -1,
            ghost: Ghost::default(),
        }
    }
}
impl State<CancellationDriver> for Projection {
    fn from_driver(d: &CancellationDriver) -> Result<Self> {
        Ok(Self {
            k: Kernel {
                handles: (0..2).filter(|&h| d.handles[h].is_some()).collect(),
                clone_made: d.clone_made,
                flags: (0..2)
                    .filter_map(|h| d.handles[h].as_ref().map(|s| (h, s.aborted())))
                    .collect(),
                waits: d.observation.iter().cloned().enumerate().collect(),
                last: d.last,
                woke: (0..4)
                    .filter(|&w| d.counters[w].0.load(Ordering::SeqCst) > d.baseline[w])
                    .collect(),
            },
            g: d.ghost.clone(),
            observed: true,
        })
    }
}
impl Driver for CancellationDriver {
    type State = Projection;
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => { *self = Self::default(); },
            CloneSignal => {
                self.handles[1] = Some(self.handles[0].as_ref().unwrap().clone());
                self.clone_made = true;
            },
            NewWait(slot: usize, signal: usize) => {
                self.waits[slot] = Some(Box::pin(self.handles[signal].as_ref().unwrap().wait()));
                self.observation[slot] = WaitObservation { phase: "unpolled".into(), signal, waker: 2 * slot };
            },
            PollWait(slot: usize, registration: usize) => {
                let key = 2 * slot + registration;
                let task = waker(self.counters[key].clone());
                let result = self.waits[slot].as_mut().unwrap().as_mut().poll(&mut Context::from_waker(&task));
                if result == Poll::Pending {
                    for w in [self.observation[slot].waker, key] {
                        self.baseline[w] = self.counters[w].0.load(Ordering::SeqCst);
                    }
                    self.last = slot as i64;
                }
                self.observation[slot].phase = if result.is_ready() { "ready" } else { "pending" }.into();
                self.observation[slot].waker = key;
                self.ghost.bad_late_poll |= self.ghost.explicit_abort && result.is_pending();
            },
            Abort(signal: usize) => {
                self.handles[signal].as_ref().unwrap().abort();
                self.ghost.explicit_abort = true;
            },
            DropWait(slot: usize) => {
                self.waits[slot] = None;
                self.observation[slot].phase = "dropped".into();
            },
            DropSignal(signal: usize) => { self.handles[signal] = None; }
        })
    }
}
#[quint_run(
    spec = "../../specs/cancellation.qnt",
    main = "cancellation_fixed",
    max_samples = 256,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation() -> impl Driver {
    CancellationDriver::default()
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_twoWaitersTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_two_waiters() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_lateWaitTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_late_wait() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_lateCloneTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_late_clone() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_unpolledWaitTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_unpolled_wait() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_replacementWakerTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_replacement_waker() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_dropWaitTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_drop_wait() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_dropLastSignalTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_drop_last_signal() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_waitOutlivesOwnHandleTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_outlive_handle() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

#[quint_test(
    spec = "tests/support/cancellation_trace.qnt",
    main = "cancellation_trace",
    test = "refine_repeatAbortTest",
    max_samples = 1
)]
#[ignore = "needs the quint CLI; run locally through specs/connect.sh"]
fn quint_cancellation_repeat_abort() -> impl Driver {
    FixedDriver(CancellationDriver::default())
}

struct FixedDriver(CancellationDriver);
impl State<FixedDriver> for Projection {
    fn from_driver(driver: &FixedDriver) -> Result<Self> {
        <Projection as State<CancellationDriver>>::from_driver(&driver.0)
    }
}
impl Driver for FixedDriver {
    type State = Projection;
    fn config() -> Config {
        Config {
            state: &[],
            nondet: &["taken"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        self.0.step(step)
    }
}

#[test]
fn projection_requires_owed_wakes_and_exact_readiness() {
    let mut actual =
        <Projection as State<CancellationDriver>>::from_driver(&CancellationDriver::default())
            .unwrap();
    actual.k.woke = BTreeSet::from([0, 2]);
    let mut expected = actual.clone();
    expected.observed = false;
    expected.k.woke = BTreeSet::from([0]);
    assert_eq!(expected, actual);
    assert_eq!(actual, expected);
    actual.k.woke = BTreeSet::from([2]);
    assert_ne!(expected, actual);
    assert_ne!(actual, expected);
    actual.k.woke.insert(0);
    actual.k.waits.get_mut(&0).unwrap().phase = "ready".into();
    assert_ne!(expected, actual);
}
