//! Lane persistence/wake link. Store faults affect real Runtime commits; saved
//! bytes and actual return values supply the observations. Uncertain/reconcile
//! are imported summaries traced by effects and the combined scenario.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::corpus::Counts;
use crate::{
    checkpoint::*,
    protocol::*,
    store::{ChildContinuations, FollowUpPacing, Owner, Runtime, Store},
};
use quint_connect::{switch, Driver, Result, State, Step};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    num::NonZeroUsize,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    task::{Context, Poll, Wake, Waker},
};
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticket {
    owner: u64,
    run_id: u64,
    operation: u64,
}
impl From<&OperationId> for Ticket {
    fn from(v: &OperationId) -> Self {
        Self {
            owner: v.owner,
            run_id: v.run,
            operation: v.sequence,
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Control {
    id: u64,
    kind: u64,
    payload: u64,
    sequence: u64,
    admission: u64,
    target: u64,
    disposition: String,
}
fn no_control() -> Control {
    Control {
        id: 0,
        kind: 0,
        payload: 0,
        sequence: 0,
        admission: 0,
        target: 0,
        disposition: "none".into(),
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Durable {
    run_id: u64,
    owner: u64,
    owner_active: bool,
    operation: u64,
    rounds: u64,
    limit: u64,
    phase: String,
    budget_blocked: bool,
    unresolved: bool,
    archived_unknown: bool,
    controls: BTreeMap<u64, Control>,
    active: Ticket,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Volatile {
    released: BTreeSet<u64>,
    child_receipts: BTreeSet<u64>,
    alive: bool,
    fenced: bool,
    failure: bool,
    held: u64,
    cookies: BTreeSet<u64>,
    replies: Vec<Control>,
    returned: Vec<Ticket>,
    worker: String,
    revision: u64,
    seen_revision: u64,
    saw_work: bool,
    notified: bool,
    reopened: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OwnerWrite {
    supplied_owner: u64,
    owner: u64,
    owner_active: bool,
    supplied_run: u64,
    run_id: u64,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ghost {
    observation_epochs: Vec<bool>,
    receipts: Vec<Control>,
    accepted: BTreeMap<u64, Control>,
    intents: Vec<Ticket>,
    publications: Vec<Ticket>,
    owners: Vec<OwnerWrite>,
    applications: BTreeMap<u64, u64>,
    contexts: BTreeMap<u64, Ticket>,
    renewals: BTreeSet<u64>,
    budget_closes: BTreeSet<u64>,
    successor_unknown: Vec<bool>,
    successor_late: Vec<bool>,
    successor_messages: Vec<bool>,
    budget_successors: Vec<bool>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
pub struct Projection {
    #[serde(
        rename = "lane_fixed::lane_protocol::disk",
        alias = "lane_policy::lane_protocol::disk"
    )]
    disk: Durable,
    #[serde(
        rename = "lane_fixed::lane_protocol::memory",
        alias = "lane_policy::lane_protocol::memory"
    )]
    memory: Durable,
    #[serde(
        rename = "lane_fixed::lane_protocol::v",
        alias = "lane_policy::lane_protocol::v"
    )]
    v: Volatile,
    #[serde(
        rename = "lane_fixed::lane_protocol::g",
        alias = "lane_policy::lane_protocol::g"
    )]
    g: Ghost,
}
#[derive(Clone, Default)]
struct Invocation {
    child_receipts: BTreeSet<u64>,
    kind: &'static str,
    owner: u64,
    run: u64,
}
struct Saved {
    before: Checkpoint,
    after: Checkpoint,
    invocation: Invocation,
}
struct Journal {
    image: Vec<u8>,
    saved: Vec<Saved>,
    outcome: u64,
    dead: bool,
    invocation: Invocation,
}
struct FaultStore(Arc<Mutex<Journal>>);
impl Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, s: &Checkpoint) -> std::result::Result<(), Error> {
        let mut j = self.0.lock().unwrap();
        if j.dead || j.outcome == 0 {
            return Err(Error::Storage("failed before write".into()));
        }
        let before = serde_json::from_slice(&j.image).unwrap();
        let invocation = j.invocation.clone();
        j.image = serde_json::to_vec(s).unwrap();
        j.saved.push(Saved {
            before,
            after: s.clone(),
            invocation,
        });
        if j.outcome == 2 {
            Err(Error::Storage("committed but error".into()))
        } else {
            Ok(())
        }
    }
}
#[derive(Default)]
struct Signal(AtomicBool);
impl Wake for Signal {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::SeqCst);
    }
}
pub struct LaneDriver {
    /// The number of steps of each action. `<action>Saved` is the number of
    /// those steps that wrote a new image to the store. A new start state
    /// does not clear the counts.
    pub counts: Counts,
    released: BTreeSet<u64>,
    children: Option<ChildContinuations>,
    delivered: BTreeSet<u64>,
    follow_up_batch: Option<NonZeroUsize>,
    chat: bool,
    operation_offset: u64,
    round_offset: u64,
    revision_offset: u64,
    runtime: Option<Runtime>,
    owner: Option<Owner>,
    tokens: BTreeMap<(u64, u64), OwnerToken>,
    journal: Arc<Mutex<Journal>>,
    memory: Checkpoint,
    failure: bool,
    reopened: bool,
    replies: VecDeque<Control>,
    returned: VecDeque<Ticket>,
    receipts: Vec<Control>,
    publications: Vec<Ticket>,
    worker: &'static str,
    seen_revision: u64,
    saw_work: bool,
    signal: Arc<Signal>,
    waiting: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
}
fn initial(limit: u64, chat: bool) -> Checkpoint {
    let mut s = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            rounds: limit,
            ..Limits::default()
        },
    );
    s.configure_execution_policy(crate::policy::ExecutionPolicy {
        observation_continuation: chat,
        successor: successor_policy(chat),
        ..Default::default()
    })
    .unwrap();
    s
}
fn successor_policy(chat: bool) -> crate::policy::SuccessorPolicy {
    use crate::policy::*;
    SuccessorPolicy {
        fresh_budget: chat,
        unknown_outcome: if chat {
            UnknownOutcomePolicy::RequireNewMessage
        } else {
            UnknownOutcomePolicy::WaitForResolution
        },
    }
}
fn ids(_chat: bool) -> std::ops::RangeInclusive<u64> {
    1..=3
}
fn ticket(operation: &OperationId, offset: u64) -> Ticket {
    let mut t = Ticket::from(operation);
    t.operation = t.operation.saturating_sub(offset);
    t
}
fn meaning(kind: &ControlKind) -> (u64, u64) {
    match kind {
        ControlKind::Retry(_) | ControlKind::Erased(_) => {
            unreachable!("lane fixture does not perform history edits")
        }
        ControlKind::Steer(m) => (1, m.id.0.parse().unwrap()),
        ControlKind::FollowUp(m) => (2, m.id.0.parse().unwrap()),
        ControlKind::Pause => (3, 0),
        ControlKind::Resume => (4, 0),
        ControlKind::Cancel => (5, 0),
        ControlKind::Observation(o) => {
            let Content::Text(value) = &o.content[0] else {
                unreachable!()
            };
            (6, value.parse().unwrap())
        }
    }
}
fn projected_control(c: &ControlRecord) -> Control {
    let (kind, payload) = meaning(&c.kind);
    Control {
        id: c.id.0.parse().unwrap(),
        kind,
        payload,
        sequence: c.sequence,
        admission: c.admission_run,
        target: c.run,
        disposition: if c.closed {
            "closed"
        } else if c.applied {
            "applied"
        } else {
            "pending"
        }
        .into(),
    }
}
fn durable(s: &Checkpoint, operation_offset: u64, round_offset: u64) -> Durable {
    let phase = match s.phase {
        Phase::Ready | Phase::Tools => "ready",
        Phase::Finishing => "finishing",
        Phase::Model { .. } => "model",
        Phase::Terminal(_) => "closed",
        Phase::ModelFailed { .. } => panic!("no partial failure in lane projection"),
    };
    let active = match &s.phase {
        Phase::Model { operation, .. } => ticket(operation, operation_offset),
        _ => Ticket::default(),
    };
    let mut controls: BTreeMap<_, _> = ids(s.execution_policy().successor.fresh_budget)
        .map(|id| (id, no_control()))
        .collect();
    for c in &s.controls {
        controls.insert(c.id.0.parse().unwrap(), projected_control(c));
    }
    Durable {
        run_id: s.run,
        owner: s.owner_generation,
        owner_active: s.owner_active,
        operation: s.next_operation.saturating_sub(operation_offset),
        rounds: s
            .rounds
            .saturating_sub(if s.run == 1 { round_offset } else { 0 }),
        limit: s.limits.rounds,
        phase: phase.into(),
        budget_blocked: s.budget_blocked,
        unresolved: s
            .tools
            .iter()
            .any(|t| matches!(t.state, ToolState::Uncertain { .. })),
        archived_unknown: !s.unknown_archive.is_empty(),
        controls,
        active,
    }
}
impl LaneDriver {
    fn new(limit: u64) -> Self {
        Self::new_with_policy(limit, None, false)
    }
    pub fn new_with_policy(limit: u64, follow_up_batch: Option<NonZeroUsize>, chat: bool) -> Self {
        let mut memory = initial(limit, chat);
        memory
            .configure_execution_policy(crate::policy::ExecutionPolicy {
                follow_up_batch,
                observation_continuation: chat,
                successor: successor_policy(chat),
                ..Default::default()
            })
            .unwrap();
        let journal = Arc::new(Mutex::new(Journal {
            image: serde_json::to_vec(&memory).unwrap(),
            saved: vec![],
            outcome: 1,
            dead: false,
            invocation: Invocation::default(),
        }));
        let runtime = Runtime::open(memory.clone(), Box::new(FaultStore(journal.clone()))).unwrap();
        Self {
            counts: Default::default(),
            released: BTreeSet::new(),
            children: Some(runtime.child_continuations()),
            delivered: BTreeSet::new(),
            follow_up_batch,
            chat,
            operation_offset: 0,
            round_offset: 0,
            revision_offset: 0,
            runtime: Some(runtime),
            owner: None,
            tokens: BTreeMap::new(),
            journal,
            memory,
            failure: false,
            reopened: false,
            replies: VecDeque::new(),
            returned: VecDeque::new(),
            receipts: vec![],
            publications: vec![],
            worker: "awake",
            seen_revision: 0,
            saw_work: false,
            signal: Arc::new(Signal::default()),
            waiting: None,
        }
    }
    /// The seed `initModelIntent` of lane.qnt: the owner has a model request
    /// in the store, and the caller does not have its effect.
    fn model_intent(batch: Option<NonZeroUsize>, chat: bool) -> Self {
        let mut d = Self::new_with_policy(1, batch, chat);
        d.claim(1).unwrap();
        d.model(1, 1, 1).unwrap();
        d
    }
    /// The seed `initPublished` of lane.qnt: the caller also has the effect.
    fn published(batch: Option<NonZeroUsize>, chat: bool) -> Self {
        let mut d = Self::model_intent(batch, chat);
        d.publications.push(d.returned.pop_front().unwrap());
        d
    }
    /// The seed `initLateFollowUp` of lane.qnt: the run is closed, and a
    /// follow-up waits for the next run. The caller did not read its receipt.
    fn late_follow_up(batch: Option<NonZeroUsize>, chat: bool) -> Self {
        let mut d = Self::published(batch, chat);
        d.model_end(1, 1, false, 1).unwrap();
        d.close(1, 1, false, 1).unwrap();
        d.admit(1, 2, 0, 1).unwrap();
        d
    }
    /// The seed `initBudgetPending` of lane.qnt: the run is closed because
    /// of its budget, and a steer waits for the next run. The store lost the
    /// answer to the caller, so there is no receipt.
    fn budget_pending(batch: Option<NonZeroUsize>, chat: bool) -> Self {
        let mut d = Self::new_with_policy(0, batch, chat);
        d.claim(1).unwrap();
        d.close(1, 1, true, 1).unwrap();
        d.admit(1, 1, 0, 3).unwrap();
        d
    }
    /// The seed `initClosedReceipt` of lane.qnt: the model request failed,
    /// and the caller has the receipt of a cancel that came too late.
    fn closed_receipt(batch: Option<NonZeroUsize>, chat: bool) -> Self {
        let mut d = Self::published(batch, chat);
        d.fail(1, 1, 1).unwrap();
        d.admit(1, 5, 0, 1).unwrap();
        d.receipts.push(d.replies.pop_front().unwrap());
        d
    }
    pub fn budget_transferred() -> Self {
        let mut d = Self::new_with_policy(0, None, true);
        d.claim(1).unwrap();
        d.close(1, 1, true, 1).unwrap();
        d.admit(1, 1, 0, 3).unwrap();
        d.successor(1, 1, 1).unwrap();
        d.close(1, 2, true, 1).unwrap();
        d
    }
    pub fn unknown_closed() -> Self {
        let mut d = Self::new_with_policy(1, None, true);
        d.claim(1).unwrap();
        // The model's Uncertain summary imports this real operation prefix.
        // Its three identities and one round are hidden only in lane's counters;
        // effects and the unknown-successor composition trace retain their detail.
        d.configure(1, "prefix", 1, 1);
        let Effect::Model { operation, .. } = d.owner.as_ref().unwrap().advance().unwrap() else {
            panic!("model")
        };
        d.runtime()
            .transaction(|s| {
                s.model_result(
                    &operation,
                    ModelResult {
                        message: Message {
                            id: Id("prefix".into()),
                            role: Role::Assistant,
                            content: vec![Content::ToolCall(Call {
                                id: Id("unknown".into()),
                                name: "write".into(),
                                arguments: Arguments::Complete(json!({})),
                                metadata: Default::default(),
                            })],
                            metadata: Default::default(),
                        },
                        truncated: false,
                        usage: json!({}),
                    },
                )
            })
            .unwrap();
        let Effect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = d.owner.as_ref().unwrap().advance().unwrap()
        else {
            panic!("authorize")
        };
        d.runtime()
            .transaction(|s| {
                s.authorize(Grant {
                    host: Default::default(),
                    authorization: operation,
                    policy_revision,
                    run,
                    round,
                    epoch,
                    scope,
                    call,
                    effect: EffectClass::NonIdempotent,
                    parallel: false,
                })
            })
            .unwrap();
        let Effect::Execute(dispatch) = d.owner.as_ref().unwrap().advance().unwrap() else {
            panic!("execute")
        };
        let snapshot = d.runtime().snapshot().unwrap();
        d.operation_offset = snapshot.next_operation;
        d.round_offset = snapshot.rounds;
        // Five persisted prefix operations; the claim belongs to lane itself.
        d.revision_offset = d.runtime().revision() - 1;
        assert_eq!(
            (d.operation_offset, d.round_offset, d.revision_offset),
            (3, 1, 5)
        );
        d.admit(1, 1, 0, 1).unwrap();
        d.configure(1, "uncertain", 1, 1);
        let result = d.runtime().transaction(|s| {
            s.tool_result(
                &dispatch,
                ToolOutcome::Uncertain {
                    reason: "lost response".into(),
                },
            )
        });
        assert_eq!(d.observe(result), Some(true));
        d.admit(2, 5, 0, 1).unwrap();
        d.close(1, 1, false, 1).unwrap();
        d
    }
    fn runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap()
    }
    fn configure(&mut self, outcome: u64, kind: &'static str, owner: u64, run: u64) {
        let mut j = self.journal.lock().unwrap();
        j.outcome = outcome;
        j.dead = false;
        j.invocation = Invocation {
            kind,
            owner,
            run,
            child_receipts: self.delivered.clone(),
        };
    }
    fn observe<T>(&mut self, result: std::result::Result<T, Error>) -> Option<T> {
        if let Some(r) = &self.runtime {
            match r.snapshot() {
                Ok(s) => self.memory = s,
                Err(_) => {
                    self.failure = true;
                    self.released.clear();
                }
            }
        }
        match result {
            Ok(v) => Some(v),
            Err(Error::Storage(_)) => {
                self.failure = true;
                None
            }
            Err(Error::Conflict | Error::StaleOwner | Error::Busy) => None,
            Err(e) => panic!("unexpected error {e}"),
        }
    }
    fn admit(&mut self, id: u64, kind: u64, payload: u64, outcome: u64) -> Result {
        self.admit_from(id, kind, payload, outcome, false)
    }
    fn admit_from(
        &mut self,
        id: u64,
        kind: u64,
        payload: u64,
        outcome: u64,
        child: bool,
    ) -> Result {
        let m = Message {
            id: Id(payload.to_string()),
            role: Role::User,
            content: vec![Content::Text(payload.to_string())],
            metadata: Default::default(),
        };
        let kind = match kind {
            1 => ControlKind::Steer(m.into()),
            2 => ControlKind::FollowUp(m.into()),
            3 => ControlKind::Pause,
            4 => ControlKind::Resume,
            5 => ControlKind::Cancel,
            6 => ControlKind::Observation(
                crate::input::external(
                    Id(format!("observation-{id}-{payload}")),
                    "agent".into(),
                    payload.to_string(),
                )
                .into(),
            ),
            _ => anyhow::bail!("unknown control kind {kind}"),
        };
        let control = AdmittedControl {
            id: Id(id.to_string()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind,
        };
        let before = self.runtime().snapshot()?;
        let result = if child {
            self.configure(outcome, "child", 0, 0);
            self.children
                .as_ref()
                .unwrap()
                .deliver(|_| Ok(Some(control)))
        } else {
            self.configure(outcome, "admit", 0, 0);
            self.runtime().admit(control).map(Some)
        };
        if let Some(Some(receipt)) = self.observe(result) {
            if child {
                self.delivered.insert(receipt.id.0.parse()?);
            }
            // Lost answer applies only when a write occurred; a duplicate is
            // returned without calling the store, even with an injected fault.
            let changed = before != self.memory;
            if !changed || outcome != 3 {
                let mut record = projected_control(
                    self.memory
                        .controls
                        .iter()
                        .find(|c| c.id == receipt.id)
                        .unwrap(),
                );
                record.target = receipt.run;
                record.admission = receipt.admission_run;
                record.sequence = receipt.sequence;
                record.disposition = if receipt.closed {
                    "closed"
                } else if receipt.applied {
                    "applied"
                } else {
                    "pending"
                }
                .into();
                self.replies.push_back(record);
            }
        }
        Ok(())
    }
    fn claim(&mut self, outcome: u64) -> Result {
        self.configure(outcome, "claim", 0, 0);
        let result = self.runtime().claim();
        if let Some(mut owner) = self.observe(result) {
            owner.use_child_continuations(self.children.as_ref().unwrap())?;
            self.tokens.insert(
                (owner.token().generation(), owner.token().run()),
                owner.token().clone(),
            );
            self.owner = Some(owner);
        }
        Ok(())
    }
    fn release(&mut self, cookie: u64, run: u64, outcome: u64) -> Result {
        self.configure(outcome, "release", cookie, run);
        drop(self.owner.take());
        self.released.clear();
        let snapshot = self.runtime().snapshot();
        self.observe(snapshot);
        Ok(())
    }
    fn advance(&self, token: &OwnerToken) -> std::result::Result<Effect, Error> {
        match &self.owner {
            Some(owner) if owner.token() == token => owner.advance(),
            _ => self.runtime().transaction(|cp| cp.advance(token)),
        }
    }
    fn model(&mut self, cookie: u64, run: u64, outcome: u64) -> Result {
        self.configure(outcome, "model", cookie, run);
        // Non-issued opaque tokens cannot be supplied to the Rust API. Old
        // issued tokens remain in this map and are passed to the real fence.
        let Some(token) = self.tokens.get(&(cookie, run)).cloned() else {
            return Ok(());
        };
        let result = self.advance(&token);
        if let Some(effect) = self.observe(result) {
            let Effect::Model { operation, .. } = effect else {
                anyhow::bail!("expected model intent, got {effect:?}")
            };
            self.returned
                .push_back(ticket(&operation, self.operation_offset));
        }
        Ok(())
    }
    fn model_end(&mut self, cookie: u64, run: u64, with_tools: bool, outcome: u64) -> Result {
        let Phase::Model { mut operation, .. } = self.runtime().snapshot()?.phase else {
            anyhow::bail!("model absent")
        };
        operation.owner = cookie;
        operation.run = run;
        self.configure(outcome, "model-end", cookie, run);
        let content = if with_tools {
            vec![Content::ToolCall(Call {
                id: Id("suppressed".into()),
                name: "write".into(),
                arguments: Arguments::Invalid {
                    raw: "{".into(),
                    reason: "truncated".into(),
                },
                metadata: Default::default(),
            })]
        } else {
            vec![]
        };
        let result = self.runtime().transaction(|s| {
            s.model_result(
                &operation,
                ModelResult {
                    message: Message {
                        id: Id("answer".into()),
                        role: Role::Assistant,
                        content,
                        metadata: Default::default(),
                    },
                    truncated: with_tools,
                    usage: json!({}),
                },
            )
        });
        self.observe(result);
        Ok(())
    }
    fn close(&mut self, cookie: u64, run: u64, budget: bool, outcome: u64) -> Result {
        self.configure(outcome, "close", cookie, run);
        let Some(token) = self.tokens.get(&(cookie, run)).cloned() else {
            return Ok(());
        };
        let result = self.advance(&token);
        if let Some(effect) = self.observe(result) {
            anyhow::ensure!(
                matches!(effect, Effect::Finished(_)),
                "expected closure {effect:?}"
            );
            anyhow::ensure!(
                (effect == Effect::Finished(Terminal::Budget)) == budget,
                "closure cause differs"
            );
        }
        Ok(())
    }
    fn fail(&mut self, cookie: u64, run: u64, outcome: u64) -> Result {
        let Phase::Model { mut operation, .. } = self.runtime().snapshot()?.phase else {
            anyhow::bail!("model absent")
        };
        operation.owner = cookie;
        operation.run = run;
        self.configure(outcome, "close", cookie, run);
        let result = self.runtime().transaction(|s| {
            s.model_failure(
                &operation,
                ModelFailure {
                    message: "permanent".into(),
                    transient: false,
                    output_started: false,
                    partial: None,
                    reset_supported: false,
                    retry_after_ms: 0,
                },
            )
        });
        self.observe(result);
        Ok(())
    }
    fn renew(&mut self, outcome: u64) -> Result {
        let s = self.runtime().snapshot()?;
        self.configure(outcome, "renew", 0, 0);
        let result = self.runtime().transaction(|s| {
            s.renew_budget(BudgetRenewal {
                id: Id(format!("renew{}", s.run)),
                principal: "policy".into(),
                reason: "continue".into(),
                limits: Limits {
                    rounds: 1,
                    ..s.limits.clone()
                },
            })
        });
        let _ = s;
        self.observe(result);
        Ok(())
    }
    fn successor(&mut self, cookie: u64, run: u64, outcome: u64) -> Result {
        self.successor_with_released(cookie, run, outcome, BTreeSet::new())
    }
    fn successor_with_released(
        &mut self,
        cookie: u64,
        run: u64,
        outcome: u64,
        released: BTreeSet<u64>,
    ) -> Result {
        self.configure(outcome, "successor", cookie, run);
        let Some(mut token) = self.tokens.get(&(cookie, run)).cloned() else {
            return Ok(());
        };
        // Owner::start_successor carries forward its token only after commit.
        let is_held = self.owner.as_ref().is_some_and(|o| o.token() == &token);
        let result = if is_held {
            if released.is_empty() {
                self.owner.as_mut().unwrap().start_successor()
            } else {
                let limits = self.runtime().snapshot_shared()?.limits.clone();
                let selected = released.iter().map(|id| Id(id.to_string())).collect();
                self.owner
                    .as_mut()
                    .unwrap()
                    .start_successor_from_held(limits, selected)
            }
        } else {
            self.runtime()
                .transaction(|s| s.start_successor(&mut token))
        };
        if self.observe(result) == Some(true) {
            self.released = released;
            let token = self.owner.as_ref().unwrap().token().clone();
            self.tokens.insert((token.generation(), token.run()), token);
        }
        Ok(())
    }
    fn crash(&mut self) {
        self.journal.lock().unwrap().dead = true;
        self.waiting = None;
        drop(self.owner.take());
        self.runtime = None;
        self.memory = initial(1, self.chat);
        self.reset_volatile();
    }
    fn reset_volatile(&mut self) {
        self.released.clear();
        self.children = None;
        self.delivered.clear();
        self.failure = false;
        self.replies.clear();
        self.returned.clear();
        self.worker = "awake";
        self.seen_revision = 0;
        self.saw_work = false;
        self.signal = Arc::new(Signal::default());
        self.waiting = None;
    }
    fn reopen(&mut self, outcome: u64) -> Result {
        self.journal.lock().unwrap().dead = true;
        drop(self.owner.take());
        self.runtime = None;
        self.reset_volatile();
        self.memory = initial(1, self.chat);
        self.reopened = true;
        self.revision_offset = 0;
        let image = self.journal.lock().unwrap().image.clone();
        self.configure(outcome, "open", 0, 0);
        match Runtime::reopen_for_test(
            serde_json::from_slice(&image)?,
            Box::new(FaultStore(self.journal.clone())),
        ) {
            Ok(r) => {
                self.memory = r.snapshot()?;
                self.children = Some(r.child_continuations());
                self.runtime = Some(r);
            }
            Err(Error::Storage(_)) => {}
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }
    fn worker_read(&mut self) -> Result {
        self.seen_revision = self
            .runtime()
            .revision()
            .saturating_sub(self.revision_offset);
        let s = self.runtime().snapshot()?;
        self.saw_work = s.has_runnable_continuation();
        self.worker = "observed";
        Ok(())
    }
    fn worker_sleep(&mut self) -> Result {
        self.signal.0.store(false, Ordering::SeqCst);
        let r = self.runtime().clone();
        let revision = self.seen_revision + self.revision_offset;
        let mut waiting = Box::pin(async move {
            r.changed(revision).await;
        });
        let waker = Waker::from(self.signal.clone());
        anyhow::ensure!(
            waiting.as_mut().poll(&mut Context::from_waker(&waker)) == Poll::Pending,
            "revision recheck avoided sleep"
        );
        self.waiting = Some(waiting);
        self.worker = "sleeping";
        Ok(())
    }
    fn worker_wake(&mut self) -> Result {
        let waker = Waker::from(self.signal.clone());
        anyhow::ensure!(
            self.waiting
                .as_mut()
                .unwrap()
                .as_mut()
                .poll(&mut Context::from_waker(&waker))
                == Poll::Ready(()),
            "wake not ready"
        );
        self.waiting = None;
        self.signal.0.store(false, Ordering::SeqCst);
        self.worker = "awake";
        Ok(())
    }
}
impl Default for LaneDriver {
    fn default() -> Self {
        Self::new(1)
    }
}
impl State<LaneDriver> for Projection {
    fn from_driver(d: &LaneDriver) -> Result<Self> {
        let j = d.journal.lock().unwrap();
        let disk: Checkpoint = serde_json::from_slice(&j.image)?;
        let healthy = d.runtime.as_ref().and_then(|r| r.snapshot().ok());
        let fenced = d.runtime.is_some() && healthy.is_none();
        let memory = healthy.as_ref().unwrap_or(&d.memory);
        let mut observation_epochs = vec![];
        let mut accepted: BTreeMap<_, _> = ids(d.chat).map(|id| (id, no_control())).collect();
        let mut intents = vec![];
        let mut owners = vec![];
        let mut applications: BTreeMap<_, _> = ids(d.chat).map(|id| (id, 0)).collect();
        let mut contexts: BTreeMap<_, _> = ids(d.chat).map(|id| (id, Ticket::default())).collect();
        let mut renewals = BTreeSet::new();
        let mut budget_closes = BTreeSet::new();
        let mut successor_unknown = vec![];
        let mut successor_late = vec![];
        let mut successor_messages = vec![];
        let mut budget_successors = vec![];
        for saved in &j.saved {
            let before = &saved.before;
            let after = &saved.after;
            if matches!(saved.invocation.kind, "admit" | "child")
                && after.controls.iter().any(|c| {
                    matches!(c.kind, ControlKind::Observation(_))
                        && !before.controls.iter().any(|old| old.id == c.id)
                })
            {
                observation_epochs.push(before.epoch == after.epoch);
            }
            for c in &after.controls {
                let id = c.id.0.parse::<u64>().unwrap();
                if accepted[&id].id == 0 {
                    accepted.insert(id, projected_control(c));
                }
                if c.applied
                    && matches!(
                        c.kind,
                        ControlKind::Steer(_)
                            | ControlKind::FollowUp(_)
                            | ControlKind::Observation(_)
                    )
                    && !before.controls.iter().any(|b| b.id == c.id && b.applied)
                {
                    *applications.get_mut(&id).unwrap() += 1;
                    contexts.insert(
                        id,
                        durable(after, d.operation_offset, d.round_offset).active,
                    );
                }
            }
            if [
                "model",
                "model-end",
                "close",
                "successor",
                "uncertain",
                "release",
            ]
            .contains(&saved.invocation.kind)
            {
                owners.push(OwnerWrite {
                    supplied_owner: saved.invocation.owner,
                    owner: before.owner_generation,
                    owner_active: before.owner_active,
                    supplied_run: saved.invocation.run,
                    run_id: before.run,
                });
            }
            for event in after.events.iter().skip(before.events.len()) {
                match &event.kind {
                    EventKind::ModelIntent { operation, .. }
                        if operation.sequence > d.operation_offset =>
                    {
                        intents.push(ticket(operation, d.operation_offset))
                    }
                    EventKind::BudgetRenewed(_) => {
                        renewals.insert(after.run + 1);
                    }
                    EventKind::Finished(Terminal::Budget) => {
                        budget_closes.insert(after.run);
                    }
                    _ => {}
                }
            }
            if before.run != after.run {
                let pending_user = |c: &&ControlRecord| {
                    !c.applied
                        && !c.closed
                        && (matches!(c.kind, ControlKind::Steer(_) | ControlKind::FollowUp(_))
                            || (d.chat && matches!(c.kind, ControlKind::Observation(_))))
                };
                let child_right = |c: &ControlRecord| {
                    matches!(c.kind, ControlKind::Observation(_))
                        && saved
                            .invocation
                            .child_receipts
                            .contains(&c.id.0.parse::<u64>().unwrap())
                };
                successor_messages.push(
                    before
                        .controls
                        .iter()
                        .any(|c| pending_user(&c) || (!c.applied && !c.closed && child_right(c))),
                );
                let unknown = j
                    .saved
                    .iter()
                    .rev()
                    .find(|saved| {
                        saved.after.run == before.run
                            && matches!(saved.after.phase, Phase::Terminal(_))
                            && !matches!(saved.before.phase, Phase::Terminal(_))
                    })
                    .is_some_and(|closed| {
                        closed
                            .after
                            .tools
                            .iter()
                            .any(|t| matches!(t.state, ToolState::Uncertain { .. }))
                    });
                let close = before
                    .events
                    .iter()
                    .rposition(|e| e.run == before.run && matches!(e.kind, EventKind::Finished(_)));
                successor_late.push(before.controls.iter().filter(pending_user).any(|c| {
                    c.run == before.run + 1
                        && (!unknown
                            || close.is_some_and(|closed| {
                                before.events.iter().skip(closed + 1).any(
                                    |e| matches!(&e.kind,EventKind::Accepted{id,..} if id==&c.id),
                                )
                            }))
                }));
                if before.budget_blocked && before.execution_policy().successor.fresh_budget {
                    budget_successors.push(before.controls.iter().any(|c| {
                        c.admission_run == before.run
                            && c.run == before.run + 1
                            && !c.applied
                            && !c.closed
                            && (matches!(c.kind, ControlKind::Steer(_) | ControlKind::FollowUp(_))
                                || (d.chat && matches!(c.kind, ControlKind::Observation(_)))
                                || child_right(c))
                    }));
                }
                successor_unknown.push(
                    before
                        .tools
                        .iter()
                        .any(|t| matches!(t.state, ToolState::Uncertain { .. })),
                );
            }
        }
        Ok(Self {
            disk: durable(&disk, d.operation_offset, d.round_offset),
            memory: durable(memory, d.operation_offset, d.round_offset),
            v: Volatile {
                released: d.released.clone(),
                child_receipts: d.delivered.clone(),
                alive: d.runtime.is_some(),
                fenced,
                failure: d.failure,
                held: if healthy.is_some() {
                    d.owner.as_ref().map_or(0, |o| o.token().generation())
                } else {
                    0
                },
                cookies: d.tokens.keys().map(|(o, _)| *o).collect(),
                replies: d.replies.iter().cloned().collect(),
                returned: d.returned.iter().cloned().collect(),
                worker: d.worker.into(),
                revision: d
                    .runtime
                    .as_ref()
                    .map_or(0, |r| r.revision().saturating_sub(d.revision_offset)),
                seen_revision: d.seen_revision,
                saw_work: d.saw_work,
                notified: d.worker == "sleeping" && d.signal.0.load(Ordering::SeqCst),
                reopened: d.reopened,
            },
            g: Ghost {
                observation_epochs,
                receipts: d.receipts.clone(),
                accepted,
                intents,
                publications: d.publications.clone(),
                owners,
                applications,
                contexts,
                renewals,
                budget_closes,
                successor_unknown,
                successor_late,
                successor_messages,
                budget_successors,
            },
        })
    }
}
impl Driver for LaneDriver {
    type State = Projection;
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> Result {
        // A start state makes a new driver. The counts stay.
        let counts = self.counts.clone();
        let saved = self.journal.lock().unwrap().saved.len();
        let start = step.action_taken.starts_with("init");
        self.apply(step)?;
        self.counts = counts;
        let mut counts = self.counts.lock().unwrap();
        *counts.entry(step.action_taken.clone()).or_default() += 1;
        if !start && self.journal.lock().unwrap().saved.len() > saved {
            *counts
                .entry(format!("{}Saved", step.action_taken))
                .or_default() += 1;
        }
        Ok(())
    }
}
impl LaneDriver {
    #[allow(non_snake_case)]
    fn apply(&mut self, step: &Step) -> Result {
        let (batch, chat) = (self.follow_up_batch, self.chat);
        switch!(step {
            init(limit:u64)=>*self=Self::new_with_policy(limit,batch,chat),
            initBudgetTransferred=>*self=Self::budget_transferred(),
            initUnknownClosed=>*self=Self::unknown_closed(),
            initModelIntent=>*self=Self::model_intent(batch,chat),
            initPublished=>*self=Self::published(batch,chat),
            initLateFollowUp=>*self=Self::late_follow_up(batch,chat),
            initBudgetPending=>*self=Self::budget_pending(batch,chat),
            initClosedReceipt=>*self=Self::closed_receipt(batch,chat),
            TrySuccessor(cookie:u64,runId:u64)=>{
                self.configure(1,"refused-successor",cookie,runId);
                let before=self.runtime().snapshot()?;
                assert!(!self.owner.as_mut().unwrap().start_successor()?);
                assert_eq!(self.runtime().snapshot()?,before);
            },
            Admit(id:u64,kind:u64,payload:u64,outcome:u64)=>self.admit(id,kind,payload,outcome)?,
            DeliverChild(id:u64,outcome:u64)=>self.admit_from(id,6,1,outcome,true)?,
            Claim(outcome:u64)=>self.claim(outcome)?,
            Release(cookie:u64,runId:u64,outcome:u64)=>self.release(cookie,runId,outcome)?,
            Model(cookie:u64,runId:u64,outcome:u64)=>self.model(cookie,runId,outcome)?,
            ModelChoice(cookie:u64,runId:u64,outcome:u64,oneAtATime:bool)=>{
                if let Some(owner)=self.owner.as_mut().filter(|o|o.token().generation()==cookie && o.token().run()==runId) {
                    owner.set_follow_up_pacing(FollowUpPacing::new(oneAtATime));
                }
                self.model(cookie,runId,outcome)?;
            },
            ModelEnd(cookie:u64,runId:u64,withTools:bool,outcome:u64)=>self.model_end(cookie,runId,withTools,outcome)?,
            Close(cookie:u64,runId:u64,budget:bool,outcome:u64)=>self.close(cookie,runId,budget,outcome)?,
            CloseFailure(cookie:u64,runId:u64,outcome:u64)=>self.fail(cookie,runId,outcome)?,
            Renew(outcome:u64)=>self.renew(outcome)?,
            SuccessorWithReleased(cookie:u64,runId:u64,outcome:u64,id:u64)=>self.successor_with_released(cookie,runId,outcome,BTreeSet::from([id]))?,
            Successor(cookie:u64,runId:u64,outcome:u64)=>self.successor(cookie,runId,outcome)?,
            ObserveReceipt=>{self.receipts.push(self.replies.pop_front().unwrap());},
            PublishEffect=>{self.publications.push(self.returned.pop_front().unwrap());},
            Crash=>self.crash(),
            Reopen(outcome:u64)=>self.reopen(outcome)?,
            WorkerRead=>self.worker_read()?,
            WorkerSleep=>self.worker_sleep()?,
            WorkerWake=>self.worker_wake()?,
            Idle=>{}
        })
    }
}

#[test]
fn successor_applies_only_its_released_follow_ups_alongside_the_normal_batch() -> Result {
    for (steer, crash) in [(false, false), (true, false), (true, true)] {
        let mut driver = LaneDriver::new_with_policy(3, NonZeroUsize::new(1), false);
        driver.claim(1)?;
        driver.model(1, 1, 1)?;
        driver.model_end(1, 1, false, 1)?;
        driver.close(1, 1, false, 1)?;
        driver.admit(1, 2, 0, 1)?;
        driver.admit(2, 2, 1, 1)?;
        if steer {
            driver.admit(3, 1, 0, 1)?;
        }
        let released = if steer { 2 } else { 1 };
        driver.successor_with_released(1, 1, 1, BTreeSet::from([released]))?;
        let owner = if crash {
            driver.crash();
            driver.reopen(1)?;
            driver.claim(1)?;
            2
        } else {
            1
        };
        driver.model(owner, 2, 1)?;
        let cp = driver.runtime().snapshot_shared()?;
        let applied: Vec<_> = cp
            .controls
            .iter()
            .filter(|c| c.applied)
            .map(|c| c.id.0.as_str())
            .collect();
        let expected = if crash {
            vec!["3"]
        } else if steer {
            vec!["2", "3"]
        } else {
            vec!["1", "2"]
        };
        assert_eq!(applied, expected);
    }
    Ok(())
}

#[test]
fn only_a_supervised_child_can_wake_the_owner_for_waiting_mail() -> Result {
    for reopen in [false, true] {
        let mut driver = LaneDriver::new(3);
        driver.claim(1)?;
        driver.model(1, 1, 1)?;
        driver.model_end(1, 1, false, 1)?;
        driver.close(1, 1, false, 1)?;
        driver.admit(1, 6, 1, 1)?;
        assert!(driver
            .children
            .as_ref()
            .unwrap()
            .successor_blocker()?
            .is_some());
        driver.admit_from(2, 6, 1, 1, true)?;
        assert!(driver
            .children
            .as_ref()
            .unwrap()
            .successor_blocker()?
            .is_none());
        if reopen {
            driver.crash();
            driver.reopen(1)?;
            driver.claim(1)?;
            assert!(!driver.owner.as_mut().unwrap().start_successor()?);
            assert_eq!(
                driver
                    .runtime()
                    .snapshot_shared()?
                    .controls
                    .iter()
                    .filter(|c| !c.applied && !c.closed)
                    .count(),
                2
            );
        } else {
            driver.successor(1, 1, 1)?;
            driver.model(1, 2, 1)?;
            assert!(driver
                .runtime()
                .snapshot_shared()?
                .controls
                .iter()
                .all(|c| c.applied));
        }
    }
    Ok(())
}

#[test]
fn failed_commit_wakes_fenced_waiter_for_each_host_policy() -> Result {
    for (batch, chat) in [(None, false), (NonZeroUsize::new(1), false), (None, true)] {
        for outcome in [0, 2] {
            // The same prefix as lane.qnt's closedPrefixTest, using real
            // Runtime commits. No mock notification or projected wake flag.
            let mut driver = LaneDriver::closed_receipt(batch, chat);
            driver.worker_read()?;
            driver.worker_sleep()?;
            driver.admit(2, 1, 0, outcome)?;
            let observed = Projection::from_driver(&driver)?;
            assert!(observed.v.fenced && observed.v.notified);
            assert!(observed.v.replies.is_empty());
            assert_eq!(observed.disk.controls[&2].id == 2, outcome == 2);
            driver.worker_wake()?;
            let after = Projection::from_driver(&driver)?;
            assert_eq!(after.v.worker, "awake");
            assert!(after.v.fenced);
            assert!(driver.runtime().snapshot().is_err());
        }
    }
    Ok(())
}
