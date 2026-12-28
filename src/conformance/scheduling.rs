//! The driver of the round for the scheduling model: two calls of the model
//! on a real `Runtime`, and the projection of scheduling.qnt from the
//! committed checkpoints. Histories are observations of actual committed
//! checkpoints, not a second reducer. `tests/quint_scheduling.rs` replays
//! scheduling.qnt with it. The driver of nested.qnt, in `nested.rs`, holds
//! this driver for the round, with the same projection. The driver of
//! tool_list.qnt, in the host crate, holds the driver of nested.qnt.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::{calls, logical_tools};
use crate::{
    checkpoint::*,
    protocol::*,
    store::{Owner, Runtime, Store},
};
use quint_connect::{switch, Config, Driver, Result, State, Step};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Ticket {
    pub owner: u64,
    pub run_id: u64,
    pub operation: u64,
}
impl From<&OperationId> for Ticket {
    fn from(o: &OperationId) -> Self {
        Self {
            owner: o.owner,
            run_id: o.run,
            operation: o.sequence,
        }
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
pub struct Offer {
    pub call: usize,
    pub payload: usize,
    pub scope: usize,
    pub policy: u64,
    pub epoch: u64,
    pub ticket: Ticket,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
pub struct Tool {
    pub status: String,
    pub epoch: u64,
    pub auth: Ticket,
    pub execution: Ticket,
    pub exclusive: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
pub struct Reservation {
    pub call: usize,
    pub grant: Offer,
    pub epoch: u64,
    pub policy: u64,
    pub owner: u64,
    pub expected: Ticket,
    pub before: Vec<String>,
    pub exclusive: bool,
    pub paused: bool,
    pub cancelled: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AnswerRecord {
    pub supplied: Ticket,
    pub expected: Ticket,
    pub policy: u64,
    pub expected_policy: u64,
    pub kind: usize,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Context {
    pub steering_pending: bool,
    pub steering_used: bool,
    pub follow_used: bool,
    pub paired: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Projection {
    pub epoch: u64,
    pub policy: u64,
    pub owner: u64,
    pub operation: u64,
    pub phase: String,
    pub model_epoch: u64,
    pub tools: BTreeMap<usize, Tool>,
    pub offers: BTreeSet<Offer>,
    pub approvals: BTreeMap<usize, Offer>,
    pub paused: bool,
    pub pause_accepted: bool,
    pub cancelled: bool,
    pub pause_used: bool,
    pub steer_accepted: bool,
    pub follow_accepted: bool,
    pub steer_applied: bool,
    pub follow_applied: bool,
    pub completed: BTreeSet<usize>,
    pub paired: BTreeSet<usize>,
    pub reservations: Vec<Reservation>,
    pub contexts: Vec<Context>,
    pub auth_accepted: Vec<AnswerRecord>,
    pub pause_epochs: Vec<(u64, u64)>,
    pub held_grant: Ticket,
    pub resumed: bool,
}
#[derive(Default)]
pub struct Journal {
    pub image: Vec<u8>,
    pub commits: Vec<Checkpoint>,
    pub crashed: bool,
}
pub struct AtomicStore(pub Arc<Mutex<Journal>>);
impl Store for AtomicStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, s: &Checkpoint) -> std::result::Result<(), Error> {
        let mut j = self.0.lock().unwrap();
        if j.crashed {
            return Err(Error::Storage("crash: no destructor writes".into()));
        }
        j.image = serde_json::to_vec(s).unwrap();
        j.commits.push(s.clone());
        Ok(())
    }
}
pub use super::corpus::Counts;
pub struct SchedulingDriver {
    pub counts: Counts,
    pub seen: BTreeSet<&'static str>,
    pub owner: Option<Owner>,
    pub runtime: Runtime,
    pub journal: Arc<Mutex<Journal>>,
    pub exclusive: [bool; 2],
    pub offers: BTreeMap<Ticket, Grant>,
    /// Each authorization effect, with the checkpoint of its commit. A
    /// driver with a real host gives them to that host.
    pub asked: BTreeMap<Ticket, (Effect, Checkpoint)>,
    /// The host of the trace can refuse a call before the policy. Such a
    /// refusal is the answer 2 of the models, as a denial is.
    pub refusals: bool,
}
/// The number of an answer in the models: 0 for a grant, 1 for a wait, and 2
/// for a denial. `refusals`: see [`SchedulingDriver::refusals`].
pub fn answer_kind(answer: &AuthorizationAnswer, refusals: bool) -> Result<usize> {
    Ok(match answer {
        AuthorizationAnswer::Granted => 0,
        AuthorizationAnswer::Waiting => 1,
        AuthorizationAnswer::Denied => 2,
        AuthorizationAnswer::Refused if refusals => 2,
        AuthorizationAnswer::Refused => {
            anyhow::bail!("unexpected preflight refusal in policy trace")
        }
    })
}
/// The number of a policy revision in the models. A revision of this
/// driver is the number. A revision with the label of a tool list has the
/// number after its last `:`.
pub fn policy(p: &str) -> u64 {
    p.rsplit(':').next().unwrap().parse().unwrap()
}
pub fn call_index(c: &Id) -> usize {
    c.0.parse().unwrap()
}
pub fn project_grant(g: &Grant) -> Offer {
    Offer {
        call: call_index(&g.call.id),
        payload: g.call.arguments.clone().complete_index(),
        scope: usize::from(g.scope != "scope"),
        policy: policy(&g.policy_revision),
        epoch: g.epoch,
        ticket: (&g.authorization).into(),
    }
}
pub trait FixtureArguments {
    fn complete_index(self) -> usize;
}
impl FixtureArguments for Arguments {
    fn complete_index(self) -> usize {
        let Arguments::Complete(v) = self else {
            panic!("complete fixture argument")
        };
        v["index"].as_u64().unwrap() as usize
    }
}
pub fn message(id: &str, role: Role, content: Vec<Content>) -> Message {
    Message {
        id: Id(id.into()),
        role,
        content,
        metadata: Default::default(),
    }
}
pub fn pending(s: &Checkpoint, id: &str) -> bool {
    s.controls
        .iter()
        .any(|c| c.id.0 == id && !c.applied && !c.closed)
}
impl SchedulingDriver {
    pub fn new(exclusive: [bool; 2]) -> Self {
        Self::with_revision(exclusive, "0")
    }
    /// A driver whose session starts with the policy revision `revision`.
    pub fn with_revision(exclusive: [bool; 2], revision: &str) -> Self {
        let journal = Arc::new(Mutex::new(Journal::default()));
        let mut initial = Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                model_retries: 12,
                // The limit `NEST_LIMIT` of nested.qnt.
                nested: 2,
                ..Limits::default()
            },
        );
        initial.policy_revision = revision.into();
        let runtime = Runtime::open(initial, Box::new(AtomicStore(journal.clone()))).unwrap();
        let owner = runtime.claim().unwrap();
        assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
        Self {
            counts: Default::default(),
            seen: Default::default(),
            owner: Some(owner),
            runtime,
            journal,
            exclusive,
            offers: BTreeMap::new(),
            asked: BTreeMap::new(),
            refusals: false,
        }
    }
    pub fn token(&self) -> &OwnerToken {
        self.owner.as_ref().unwrap().token()
    }
    /// One more step of the action or of the trace fact `name`.
    pub fn count(&self, name: &str) {
        *self.counts.lock().unwrap().entry(name.into()).or_default() += 1;
    }
    pub fn admit(&self, id: &str, kind: ControlKind) -> Result {
        self.runtime.admit(calls::control(id, kind))?;
        Ok(())
    }
    /// The steps of the round that scheduling.qnt and nested.qnt share.
    pub fn round_step(&mut self, step: &Step) -> Result {
        switch!(step {
            Steer=>self.admit("steer",ControlKind::Steer(message("steer",Role::User,vec![]).into()))?,
            FollowUp=>self.admit("follow",ControlKind::FollowUp(message("follow",Role::User,vec![]).into()))?,
            Pause=>self.admit("pause",ControlKind::Pause)?,
            Resume=>self.admit("resume",ControlKind::Resume)?,
            Cancel=>self.admit("cancel",ControlKind::Cancel)?,
            PolicyChange=> {self.runtime.transaction(|s|s.change_policy_revision("1".into()))?;},
            Suppress=>{self.runtime.transaction(|s| {s.suppress_stale();Ok(())})?;},
            Restart=>self.restart()?,
            Pair=>{anyhow::ensure!(self.runtime.transaction(|s|s.pair_tools(self.token()))?,"pair missing");},
            NextModel=>{anyhow::ensure!(matches!(self.runtime.transaction(|s|s.request_model(self.token()))?,Effect::Model {..}),"model missing");},
            Idle=>{},
            _ => anyhow::bail!("no step for the action {}", step.action_taken)
        })
    }
    pub fn response(&self, tools: bool) -> Result {
        self.response_named(tools, ["write", "write"])
    }
    /// The answer of the model. `names` are the tools of its two calls.
    pub fn response_named(&self, tools: bool, names: [&str; 2]) -> Result {
        self.response_with(tools, names, |_, _, calls| {
            Ok(calls::answer("answer", calls))
        })
    }
    /// As [`Self::response_named`], with the stored message of a host.
    /// `encode` gets the checkpoint of the model request, the round of that
    /// request, and the calls.
    pub fn response_with(
        &self,
        tools: bool,
        names: [&str; 2],
        encode: impl FnOnce(&Checkpoint, u64, Vec<Call>) -> Result<Message>,
    ) -> Result {
        let s = self.runtime.snapshot()?;
        let Phase::Model {
            operation, round, ..
        } = &s.phase
        else {
            anyhow::bail!("no active model")
        };
        let logical = {
            let j = self.journal.lock().unwrap();
            logical_tools::observe(&s, j.commits.iter(), &["0", "1"])?
        };
        let made = if tools && logical.is_empty() {
            (0..2)
                .map(|i| calls::call(&i.to_string(), names[i], json!({"index":i})))
                .collect()
        } else {
            vec![]
        };
        let message = encode(&s, *round, made)?;
        let owner = self.owner.as_ref().expect("an owner");
        calls::model_message(&mut (&self.runtime, owner), operation, message);
        Ok(())
    }
    pub fn authorize(&mut self, i: usize) -> Result {
        let Some(effect) = self
            .runtime
            .transaction(|s| s.authorize_call(self.token(), i))?
        else {
            anyhow::bail!("authorization did not commit")
        };
        self.keep(effect, !self.exclusive[i]);
        Ok(())
    }
    /// Keep the grant that the host makes from an authorization effect. An
    /// answer step gives it to the kernel.
    pub fn keep(&mut self, effect: Effect, parallel: bool) {
        let grant = calls::grant(effect.clone(), EffectClass::NonIdempotent, parallel);
        let ticket = Ticket::from(&grant.authorization);
        let committed = self.runtime.snapshot().unwrap();
        self.asked.insert(ticket.clone(), (effect, committed));
        self.offers.insert(ticket, grant);
    }
    fn kept(&self, ticket: &Ticket) -> Result<&Grant> {
        self.offers
            .get(ticket)
            .ok_or_else(|| anyhow::anyhow!("unobserved offer"))
    }
    /// The answer `kind` for the kept grant with this ticket: see
    /// [`answer_kind`]. The result is the answer of the kernel.
    pub fn give(&self, ticket: &Ticket, kind: usize) -> Result<bool> {
        let g = self.kept(ticket)?.clone();
        Ok(self.runtime.transaction(|s| match kind {
            0 => s.authorize(g.clone()),
            1 => s.wait_approval(&g.authorization, &g.policy_revision),
            _ => s.deny(&g.authorization, &g.policy_revision, "denied".into()),
        })?)
    }
    pub fn answer(&self, offer: Offer, kind: usize) -> Result {
        anyhow::ensure!(
            project_grant(self.kept(&offer.ticket)?) == offer,
            "fixture offer changed"
        );
        if self.give(&offer.ticket, kind)? {
            self.count(&format!("CurrentAnswer{kind}"));
        }
        Ok(())
    }
    pub fn reserve(&self, i: usize) -> Result {
        anyhow::ensure!(
            matches!(
                self.runtime
                    .transaction(|s| s.reserve_call(self.token(), i))?,
                Some(Effect::Execute(_))
            ),
            "reservation missing"
        );
        Ok(())
    }
    pub fn complete(&self, i: usize, reconcile: bool) -> Result {
        let s = self.runtime.snapshot()?;
        let dispatch = match &s.tools[i].state {
            ToolState::Running(d) => d,
            ToolState::Uncertain { dispatch, .. } => dispatch,
            _ => anyhow::bail!("no external operation"),
        }
        .clone();
        let outcome = calls::known(json!(i));
        self.runtime.transaction(|s| {
            if reconcile {
                s.reconcile(&dispatch, outcome)
            } else {
                s.tool_result(&dispatch, outcome).map(|_| ())
            }
        })?;
        Ok(())
    }
    /// A tool result with no known outcome.
    pub fn lose(&self, i: usize) -> Result {
        let s = self.runtime.snapshot()?;
        let ToolState::Running(dispatch) = s.tools[i].state.clone() else {
            anyhow::bail!("no dispatch")
        };
        let outcome = ToolOutcome::Uncertain {
            reason: "lost".into(),
        };
        anyhow::ensure!(
            self.runtime
                .transaction(|s| s.tool_result(&dispatch, outcome))?,
            "the unknown result commits"
        );
        Ok(())
    }
    pub fn restart(&mut self) -> Result {
        // The persisted crash image is captured before any destructor can
        // recover it; faulted drops cannot alter that image. Reopen runs the
        // production recovery and claims a new durable generation.
        self.journal.lock().unwrap().crashed = true;
        drop(self.owner.take());
        let image = self.journal.lock().unwrap().image.clone();
        self.journal.lock().unwrap().crashed = false;
        self.runtime = Runtime::open(
            serde_json::from_slice(&image)?,
            Box::new(AtomicStore(self.journal.clone())),
        )?;
        self.owner = Some(self.runtime.claim()?);
        Ok(())
    }
}
impl Default for SchedulingDriver {
    fn default() -> Self {
        Self::new([false, false])
    }
}
impl Projection {
    /// The state of the round, from the committed checkpoints only.
    pub fn observe(d: &SchedulingDriver) -> Result<Self> {
        let s = d.runtime.snapshot()?;
        let j = d.journal.lock().unwrap();
        let mut offers = BTreeSet::new();
        let mut approvals = BTreeMap::from([(0, Offer::default()), (1, Offer::default())]);
        let mut reservations = vec![];
        let mut contexts = vec![];
        let mut auth_accepted = vec![];
        let mut pause_epochs = vec![];
        let mut held_grant = Ticket::default();
        let mut completed = BTreeSet::new();
        let mut paired = BTreeSet::new();
        let mut model_epoch = 0;
        for pair in j.commits.windows(2) {
            let before = &pair[0];
            let after = &pair[1];
            for (i, t) in after.tools.iter().enumerate() {
                if matches!(t.state, ToolState::Done(ToolOutcome::Completed { .. })) {
                    completed.insert(i);
                }
                if t.paired {
                    paired.insert(i);
                }
            }
            for event in after.events.iter().skip(before.events.len()) {
                match &event.kind {
                    // A nested call is not a call of the round. nested.qnt
                    // and its driver own the events of a nested call.
                    EventKind::AuthorizationIntent {
                        parent: Some(_), ..
                    }
                    | EventKind::ToolIntent {
                        parent: Some(_), ..
                    } => {}
                    EventKind::AuthorizationIntent {
                        operation,
                        call,
                        policy_revision,
                        ..
                    } => {
                        offers.insert(Offer {
                            call: call_index(call),
                            payload: call_index(call),
                            scope: 0,
                            policy: policy(policy_revision),
                            epoch: event.epoch,
                            ticket: operation.into(),
                        });
                    }
                    EventKind::AuthorizationAnswered {
                        operation,
                        policy_revision,
                        answer,
                    } => {
                        let Some(i) = after
                            .tools
                            .iter()
                            .position(|t| t.authorization.as_ref() == Some(operation))
                        else {
                            anyhow::ensure!(
                                before
                                    .nested
                                    .iter()
                                    .any(|n| n.authorization.as_ref() == Some(operation)),
                                "an answer for no call"
                            );
                            continue;
                        };
                        auth_accepted.push(AnswerRecord {
                            supplied: operation.into(),
                            expected: before.tools[i]
                                .authorization
                                .as_ref()
                                .map(Into::into)
                                .unwrap_or_default(),
                            policy: policy(policy_revision),
                            expected_policy: policy(&before.policy_revision),
                            kind: answer_kind(answer, d.refusals)?,
                        });
                        if *answer == AuthorizationAnswer::Granted {
                            let ToolState::Prepared(g) = &after.tools[i].state else {
                                anyhow::bail!("grant without prepared state")
                            };
                            approvals.insert(i, project_grant(g));
                        }
                    }
                    EventKind::ToolIntent { operation, .. } => {
                        let i = after
                            .tools
                            .iter()
                            .position(|t| t.execution.as_ref() == Some(operation))
                            .unwrap();
                        let ToolState::Running(dispatch) = &after.tools[i].state else {
                            anyhow::bail!("intent without running tool")
                        };
                        reservations.push(Reservation {
                            call: i,
                            grant: project_grant(&dispatch.grant),
                            epoch: before.epoch,
                            policy: policy(&before.policy_revision),
                            owner: before.owner_generation,
                            expected: before.tools[i]
                                .authorization
                                .as_ref()
                                .map(Into::into)
                                .unwrap_or_default(),
                            before: before.tools.iter().map(|t| t.state.name().into()).collect(),
                            exclusive: !dispatch.grant.parallel,
                            paused: before.paused,
                            cancelled: before.cancel_requested,
                        });
                    }
                    EventKind::ModelIntent { operation, .. } => {
                        model_epoch = event.epoch;
                        if operation.sequence > 1 {
                            contexts.push(Context {
                                steering_pending: pending(before, "steer"),
                                steering_used: pending(before, "steer") && !pending(after, "steer"),
                                follow_used: pending(before, "follow") && !pending(after, "follow"),
                                paired: before.tools.iter().all(|t| t.paired),
                            });
                        }
                    }
                    EventKind::Accepted { id, .. } if id.0 == "pause" => {
                        pause_epochs.push((before.epoch, after.epoch));
                        held_grant = before
                            .tools
                            .first()
                            .filter(|t| matches!(t.state, ToolState::Prepared(_)))
                            .and_then(|t| t.authorization.as_ref())
                            .map(Into::into)
                            .unwrap_or_default();
                    }
                    _ => {}
                }
            }
        }
        let logical = logical_tools::observe(&s, j.commits.iter(), &["0", "1"])?;
        let tools = (0..2)
            .map(|i| {
                (
                    i,
                    if let Some(t) = logical.get(i) {
                        Tool {
                            status: t.state.name().into(),
                            epoch: t.epoch,
                            auth: t.authorization.as_ref().map(Into::into).unwrap_or_default(),
                            execution: t.execution.as_ref().map(Into::into).unwrap_or_default(),
                            exclusive: d.exclusive[i],
                        }
                    } else {
                        Tool {
                            status: "absent".into(),
                            epoch: 0,
                            auth: Ticket::default(),
                            execution: Ticket::default(),
                            exclusive: d.exclusive[i],
                        }
                    },
                )
            })
            .collect();
        let accepted = |id: &str| s.controls.iter().any(|c| c.id.0 == id);
        let applied = |id: &str| s.controls.iter().any(|c| c.id.0 == id && c.applied);
        let phase = match s.phase {
            Phase::Model { .. } => "model",
            Phase::Tools => "tools",
            Phase::Ready => "ready",
            Phase::Finishing => "finishing",
            _ => anyhow::bail!("unexpected phase {:?}", s.phase),
        };
        Ok(Self {
            epoch: s.epoch,
            policy: policy(&s.policy_revision),
            owner: s.owner_generation,
            operation: s.next_operation,
            phase: phase.into(),
            model_epoch,
            tools,
            offers,
            approvals,
            paused: s.paused,
            pause_accepted: s.paused,
            cancelled: s.cancel_requested,
            pause_used: accepted("pause"),
            steer_accepted: accepted("steer"),
            follow_accepted: accepted("follow"),
            steer_applied: applied("steer"),
            follow_applied: applied("follow"),
            completed,
            paired,
            reservations,
            contexts,
            auth_accepted,
            pause_epochs,
            held_grant,
            resumed: accepted("resume"),
        })
    }
}
impl State<SchedulingDriver> for Projection {
    fn from_driver(d: &SchedulingDriver) -> Result<Self> {
        Projection::observe(d)
    }
}
impl SchedulingDriver {
    pub fn apply_step(&mut self, step: &Step) -> Result {
        switch!(step {
            init(exclusive0:bool,exclusive1:bool)=> {let counts=self.counts.clone(); *self=Self::new([exclusive0,exclusive1]); self.counts=counts;},
            Response(tools:bool)=>{self.response(tools)?;if !tools {self.count("ResponseFalse");}},
            Authorize(i:usize)=>self.authorize(i)?,
            Answer(offer:Offer,answer_kind:usize)=>self.answer(offer,answer_kind)?,
            Reserve(i:usize)=>self.reserve(i)?,
            Complete(i:usize)=>self.complete(i,false)?,
            Lose(i:usize)=>self.lose(i)?,
            RetryModel=>{
                let s=self.runtime.snapshot()?;
                let Phase::Model {operation,..}=s.phase else {anyhow::bail!("no active model")};
                self.runtime.transaction(|s|s.model_failure(&operation,ModelFailure {message:"transient".into(),transient:true,output_started:false,partial:None,reset_supported:false,retry_after_ms:0}))?;
            },
            Reconcile(i:usize)=>self.complete(i,true)?,
            _ => self.round_step(step)?
        })
    }
}
impl Driver for SchedulingDriver {
    type State = Projection;
    fn config() -> Config {
        Config {
            state: &["scheduling_trace::scheduling_protocol::s"],
            nondet: &["taken"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        self.count(&step.action_taken);
        self.apply_step(step)?;
        let state = self.runtime.snapshot()?;
        for (name, reached) in [
            ("traces_cancelled", state.cancel_requested),
            (
                "traces_parallel",
                state
                    .tools
                    .iter()
                    .filter(|t| matches!(t.state, ToolState::Running(_)))
                    .count()
                    == 2,
            ),
            (
                "traces_uncertain",
                state
                    .tools
                    .iter()
                    .any(|t| matches!(t.state, ToolState::Uncertain { .. })),
            ),
            (
                "traces_waiting",
                state
                    .tools
                    .iter()
                    .any(|t| matches!(t.state, ToolState::WaitingApproval)),
            ),
        ] {
            if reached && self.seen.insert(name) {
                self.count(name);
            }
        }
        Ok(())
    }
}
