//! Replays decisions on the production types, with actual pending futures.
//! It does not pretend that pure traces prove HTTP correlation or deadlines.
use super::trace_corpus::{self as corpus, Corpus, Counts};
use crate::http::state::{
    Connection, Control, Key, Phase, Request, Selected, SendPhase, SendSlot, SendTarget, Shutdown,
};
use quint_connect::{switch, Driver, Result, State, Step};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, BTreeSet},
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    task::{Context, Poll},
    time::Duration,
};
use tokio::time::Instant;

pub(crate) struct PendingRequest(pub(crate) Arc<AtomicUsize>);
impl Future for PendingRequest {
    type Output = ();
    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        Poll::Pending
    }
}
impl Drop for PendingRequest {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
type Call = Request<(), (), Pin<Box<PendingRequest>>>;

fn selected(value: Option<Selected>) -> String {
    match value {
        None => "none",
        Some(Selected::Known) => "known",
        Some(Selected::NotSubmitted) => "not_submitted",
        Some(Selected::Uncertain) => "uncertain",
    }
    .into()
}
fn send(value: SendPhase) -> String {
    match value {
        SendPhase::None => "none",
        SendPhase::Registered => "registered",
        SendPhase::Attempted => "attempted",
    }
    .into()
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct CallView {
    owner: u64,
    id: u64,
    used: bool,
    permitted: bool,
    posts: u32,
    network: bool,
    selected: String,
    first: String,
    delivered: u32,
    live: bool,
    #[serde(rename = "final")]
    final_value: bool,
    progress: u32,
    aborted: bool,
    cancel: String,
    reply: String,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct View {
    owners: BTreeMap<u64, String>,
    next_ids: BTreeMap<u64, u64>,
    calls: BTreeMap<u64, CallView>,
    deletes: BTreeMap<u64, String>,
    delete_registrations: BTreeMap<u64, u32>,
    closing: bool,
    expired: bool,
    bad: BTreeSet<String>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Spec {
    #[serde(
        rename = "mcp_lifecycle_fixed::mcp_lifecycle_protocol::k",
        alias = "mcp_lifecycle_three::mcp_lifecycle_protocol::k"
    )]
    k: View,
}

struct LifecycleDriver {
    owners: Vec<Connection>,
    calls: Vec<Option<Call>>,
    live: Vec<Arc<AtomicUsize>>,
    first: Vec<Option<Selected>>,
    aborted: Vec<bool>,
    deletes: [u32; 2],
    // These are the connection-owned cleanup records returned by production
    // transitions, not copies of tool outcomes. Finish/drop closes their slots.
    sends: Vec<(SendTarget, SendSlot)>,
    shutdown: Shutdown,
    now: Instant,
    /// The number of steps of each action, for each driver of one test.
    counts: Counts,
}
impl LifecycleDriver {
    fn new(slots: usize, counts: &Counts) -> Self {
        Self {
            counts: counts.clone(),
            owners: Vec::new(),
            calls: (0..slots).map(|_| None).collect(),
            live: (0..slots).map(|_| Arc::new(AtomicUsize::new(0))).collect(),
            first: vec![None; slots],
            aborted: vec![false; slots],
            deletes: [0; 2],
            sends: Vec::new(),
            shutdown: Shutdown::default(),
            now: Instant::now(),
        }
    }
    fn owner(&self, id: u64) -> &Connection {
        self.owners.iter().find(|c| c.id() == id).unwrap()
    }
    fn owner_mut(&mut self, id: u64) -> &mut Connection {
        self.owners.iter_mut().find(|c| c.id() == id).unwrap()
    }
    fn register(&mut self, slot: usize, owner: u64) {
        self.calls[slot] = self.owner_mut(owner).register();
    }
    fn permit(&mut self, slot: usize) {
        let call = self.calls[slot].as_mut().unwrap();
        let owner = self
            .owners
            .iter()
            .find(|o| o.id() == call.key().owner)
            .unwrap();
        assert!(call.permit(owner));
    }
    fn start(&mut self, slot: usize) {
        let count = self.live[slot].clone();
        assert!(self.calls[slot].as_mut().unwrap().start(|| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(PendingRequest(count))
        }));
        let call = self.calls[slot].as_mut().unwrap();
        let mut cx = Context::from_waker(futures::task::noop_waker_ref());
        assert!(call.network().unwrap().as_mut().poll(&mut cx).is_pending());
    }
    fn seed(&mut self, kind: u8) {
        *self = Self::new(self.calls.len(), &self.counts);
        self.owners.push(Connection::new(0));
        self.register(0, 0);
        self.permit(0);
        self.start(0);
        self.register(1, 0);
        if kind != 2 {
            self.permit(1);
            self.start(1);
        }
        if kind == 1 {
            self.calls[0]
                .as_mut()
                .unwrap()
                .response(Key { owner: 0, id: 0 }, ());
        }
    }
    fn controls(calls: &mut [Option<Call>]) -> Vec<&mut dyn Control> {
        calls
            .iter_mut()
            .filter_map(Option::as_mut)
            .map(|c| c as &mut dyn Control)
            .collect()
    }
    fn observe(&mut self) {
        for (slot, call) in self.calls.iter().enumerate() {
            if let Some(call) = call {
                if self.first[slot].is_none() {
                    self.first[slot] = call.selected();
                }
                assert_eq!(
                    call.owns_request(),
                    self.live[slot].load(Ordering::SeqCst) == 1
                );
                assert_eq!(
                    call.terminal_enabled(),
                    call.live() && !call.delivered() && call.selected().is_some()
                );
            }
        }
        // Connection cleanup drops finished records instead of retaining them
        // until another tool invocation. No result value is in this collection.
        self.sends.retain(|(_, slot)| slot.active());
    }
}
impl State<LifecycleDriver> for Spec {
    fn from_driver(d: &LifecycleDriver) -> Result<Self> {
        let mut owners = BTreeMap::new();
        let mut next_ids = BTreeMap::new();
        let mut deletes = BTreeMap::new();
        for id in 0..2 {
            let owner = d.owners.iter().find(|c| c.id() == id);
            owners.insert(
                id,
                owner
                    .map_or("absent", |o| match o.phase() {
                        Phase::Open => "open",
                        Phase::Retired => "retired",
                        Phase::Closing => "closing",
                        Phase::Closed => "closed",
                    })
                    .into(),
            );
            next_ids.insert(id, owner.map_or(0, Connection::next_id));
            deletes.insert(
                id,
                owner.map_or("none".into(), |o| send(o.delete().phase())),
            );
        }
        let calls = d
            .calls
            .iter()
            .enumerate()
            .map(|(slot, call)| {
                let view = if let Some(c) = call {
                    CallView {
                        owner: c.key().owner,
                        id: c.key().id,
                        used: true,
                        permitted: c.permitted(),
                        posts: c.started().into(),
                        network: d.live[slot].load(Ordering::SeqCst) != 0,
                        selected: selected(c.selected()),
                        first: selected(d.first[slot]),
                        delivered: c.delivered().into(),
                        live: c.live(),
                        final_value: c.has_final(),
                        progress: c.has_progress().into(),
                        aborted: d.aborted[slot],
                        cancel: send(c.cancel().phase()),
                        reply: send(c.reply().phase()),
                    }
                } else {
                    CallView {
                        owner: 0,
                        id: 0,
                        used: false,
                        permitted: false,
                        posts: 0,
                        network: false,
                        selected: "none".into(),
                        first: "none".into(),
                        delivered: 0,
                        live: true,
                        final_value: false,
                        progress: 0,
                        aborted: false,
                        cancel: "none".into(),
                        reply: "none".into(),
                    }
                };
                (slot as u64, view)
            })
            .collect();
        Ok(Self {
            k: View {
                owners,
                next_ids,
                calls,
                deletes,
                delete_registrations: BTreeMap::from([(0, d.deletes[0]), (1, d.deletes[1])]),
                closing: d.shutdown.closing(),
                expired: d.shutdown.expired(),
                bad: BTreeSet::new(),
            },
        })
    }
}
impl LifecycleDriver {
    // Quint's recorded nondeterministic name is wireId.
    #[allow(non_snake_case)]
    fn act(&mut self, step: &Step) -> Result {
        self.now += Duration::from_millis(1);
        let deadline = self.now + Duration::from_secs(1);
        switch!(step {
            init => *self = Self::new(self.calls.len(), &self.counts),
            initSubmitted => self.seed(0),
            initSelected => self.seed(1),
            initMixed => self.seed(2),
            Connect(owner: u64) => { assert!(!self.shutdown.closing()); self.owners.push(Connection::new(owner)); },
            Register(slot: usize, owner: u64) => self.register(slot, owner),
            PermitSend(slot: usize) => self.permit(slot),
            StartRequest(slot: usize) => self.start(slot),
            MatchingResponse(slot: usize, owner: u64, wireId: u64) => self.calls[slot].as_mut().unwrap().response(Key { owner, id: wireId }, ()),
            ResponseFailure(slot: usize) => self.calls[slot].as_mut().unwrap().failure(),
            Abort(slot: usize) => {
                let call = self.calls[slot].as_mut().unwrap();
                let owner = self.owners.iter().find(|o| o.id() == call.key().owner).unwrap();
                if let Some(send) = call.abort(owner, deadline) { self.sends.push((SendTarget::Cancel(call.key()), send)); }
                self.aborted[slot] = true;
            },
            DropSurface(slot: usize) => {
                let call = self.calls[slot].as_mut().unwrap();
                let owner = self.owners.iter().find(|o| o.id() == call.key().owner).unwrap();
                if let Some(send) = call.drop_surface(owner, deadline) { self.sends.push((SendTarget::Cancel(call.key()), send)); }
            },
            PublishProgress(slot: usize, owner: u64, wireId: u64) => self.calls[slot].as_mut().unwrap().publish_progress(Key { owner, id: wireId }, ()),
            TakeProgress(slot: usize) => { assert!(self.calls[slot].as_mut().unwrap().take_progress().is_some()); },
            EmitTerminal(slot: usize) => { assert!(self.calls[slot].as_mut().unwrap().take_terminal().is_some()); },
            Retire(owner: u64) => { assert!(self.owner_mut(owner).retire()); },
            RefusedRetire(owner: u64) => { assert!(!self.owner_mut(owner).retire()); },
            RegisterReply(slot: usize) => { assert!(self.calls[slot].as_mut().unwrap().register_reply(self.shutdown.closing(), deadline)); },
            AttemptSend(slot: usize, kind: String) => {
                let call = self.calls[slot].as_ref().unwrap();
                assert!(if kind == "cancel" { call.cancel() } else { call.reply() }.attempt());
            },
            FinishSend(slot: usize, kind: String) => {
                let call = self.calls[slot].as_ref().unwrap();
                if kind == "cancel" { call.cancel() } else { call.reply() }.finish();
            },
            BeginOwnerClose(owner: u64) => {
                let mut calls = Self::controls(&mut self.calls);
                let conn = self.owners.iter_mut().find(|c| c.id() == owner).unwrap();
                conn.begin_close(deadline, &mut calls, |target, send| {
                    if let SendTarget::Delete(id) = target { self.deletes[id as usize] += 1; }
                    self.sends.push((target, send));
                });
            },
            ExpireOwnerClose(owner: u64) => {
                let mut calls = Self::controls(&mut self.calls);
                self.owners.iter_mut().find(|c| c.id() == owner).unwrap().expire_close(&mut calls);
            },
            BeginClose => {
                let mut calls = Self::controls(&mut self.calls);
                assert!(self.shutdown.begin(deadline, &mut self.owners, &mut calls, |target, send| {
                    if let SendTarget::Delete(id) = target { self.deletes[id as usize] += 1; }
                    self.sends.push((target, send));
                }));
            },
            ExpireClose => { let mut calls = Self::controls(&mut self.calls); assert!(self.shutdown.expire(&mut self.owners, &mut calls)); },
            DropOwner(owner: u64) => {
                let mut calls = Self::controls(&mut self.calls);
                self.owners.iter_mut().find(|c| c.id() == owner).unwrap().drop_owner(self.now, &mut calls);
            },
            AttemptDelete(owner: u64) => { assert!(self.owner(owner).delete().attempt()); },
            FinishDelete(owner: u64) => self.owner(owner).delete().finish(),
        })
    }
}
impl Driver for LifecycleDriver {
    type State = Spec;
    fn step(&mut self, step: &Step) -> Result {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(step.action_taken.clone())
            .or_default() += 1;
        self.act(step)?;
        self.observe();
        Ok(())
    }
}

/// The initial states of the replay with two slots. A seed test of the
/// model shows that real actions reach each seed.
const INITS: [&str; 4] = ["init", "initSubmitted", "initSelected", "initMixed"];
/// `step` is the step of the gate. `traceStep` stops a call, an owner, or
/// the client less often, so its runs from `init` start requests.
const STEPS: [&str; 2] = ["step", "traceStep"];
/// Each fixed corpus has this number of runs.
const RUNS: usize = 300;
/// Each action of the fixed model: `FaultResend` needs a fault. The corpora
/// of `step` from `init` have 0 steps of the first four.
const ACTIONS: [&str; 23] = [
    "StartRequest",
    "MatchingResponse",
    "AttemptSend",
    "TakeProgress",
    "Connect",
    "Register",
    "PermitSend",
    "ResponseFailure",
    "Abort",
    "DropSurface",
    "PublishProgress",
    "EmitTerminal",
    "Retire",
    "RefusedRetire",
    "RegisterReply",
    "FinishSend",
    "BeginOwnerClose",
    "ExpireOwnerClose",
    "BeginClose",
    "ExpireClose",
    "DropOwner",
    "AttemptDelete",
    "FinishDelete",
];

fn corpus<'a>(name: &'a str, main: &'a str, init: &'a str, step: &'a str) -> Corpus<'a> {
    Corpus {
        name,
        spec: corpus::spec("../../specs/mcp/lifecycle.qnt"),
        main,
        init,
        step,
        max_steps: 40,
    }
}

/// The corpora of one module: each initial state with each step. Each
/// action has `minimum` steps or more in the sum of the fixed corpora.
fn replay(name: &str, main: &str, slots: usize, inits: &[&str], minimum: u64) -> Result {
    let counts = Counts::default();
    for init in inits {
        for step in STEPS {
            let driver = LifecycleDriver::new(slots, &counts);
            corpus(name, main, init, step).fixed(&format!("{init}-{step}"), driver, RUNS)?;
        }
    }
    let runs = (RUNS * STEPS.len()) as u64;
    let coverage = corpus::fixed_counts(name, &counts, inits[0], runs);
    for init in inits {
        assert_eq!(
            coverage.get(*init),
            Some(&runs),
            "actual exported trace count"
        );
    }
    corpus::at_least(name, &coverage, &ACTIONS, minimum);
    for init in inits {
        for step in STEPS {
            let driver = || LifecycleDriver::new(slots, &Counts::default());
            corpus(name, main, init, step).explore(driver, RUNS)?;
        }
    }
    Ok(())
}

/// Two slots: the sum of 8 fixed corpora.
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_mcp_lifecycle() -> Result {
    replay("mcp_lifecycle", "mcp_lifecycle_fixed", 2, &INITS, 100)
}

/// Three slots: the sum of 2 fixed corpora from `init`.
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_mcp_lifecycle_three() -> Result {
    replay(
        "mcp_lifecycle_three",
        "mcp_lifecycle_three",
        3,
        &INITS[..1],
        30,
    )
}
