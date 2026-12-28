//! Effects link: actual Runtime commits, a scripted outside world, and history
//! observed at the API boundary. Authorization steps are a scheduling summary;
//! their identities are excluded from this model's effect-ticket numbering.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use super::logical_tools;
use crate::{
    checkpoint::*,
    protocol::*,
    store::{Owner, Runtime, Store},
};
use quint_connect::{switch, Driver, Result, State, Step};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticket {
    owner: u64,
    run_id: u64,
    operation: u64,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Kernel {
    run_id: u64,
    owner: u64,
    operation: u64,
    phase: String,
    active: Ticket,
    source: Ticket,
    resolved: bool,
    mode: String,
    paused: bool,
    slot: Ticket,
    transient: bool,
    retries: u32,
    attempts: u64,
    budget_blocked: bool,
    tool: String,
    execution: Ticket,
    tool_origin: Ticket,
    cancelled: bool,
    closed: bool,
    steer_accepted: bool,
    steer_applied: bool,
    transferred: bool,
    interrupted: bool,
    observation_accepted: bool,
    observation_applied: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct World {
    supports_reset: bool,
    wire: BTreeSet<Ticket>,
    visible: BTreeSet<Ticket>,
    visible_tokens: BTreeSet<Ticket>,
    resolved: BTreeSet<Ticket>,
    preserved: BTreeSet<Ticket>,
    dispatches: Vec<Ticket>,
    started: BTreeSet<Ticket>,
    done: BTreeSet<Ticket>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Intent {
    kind: String,
    ticket: Ticket,
    source: Ticket,
    mode: String,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Accepted {
    supplied: Ticket,
    expected: Ticket,
}
#[derive(Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ghost {
    required_keep: BTreeSet<Ticket>,
    observation_uses: Vec<bool>,
    intents: Vec<Intent>,
    accepted: Vec<Accepted>,
    failed: BTreeSet<Ticket>,
    retry_visible: Vec<bool>,
    request_interrupted: Vec<bool>,
    recorded: BTreeSet<Ticket>,
    pending: Ticket,
    required: BTreeSet<Ticket>,
    attempt_counts: Vec<u64>,
    since_answer: u64,
    preserved: BTreeSet<Ticket>,
    known: bool,
    wrote: bool,
    reconciled: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Projection {
    #[serde(
        rename = "effects_trace_protocol::effects_protocol::k",
        alias = "effects_trace_projected::effects_trace_protocol::effects_protocol::k"
    )]
    k: Kernel,
    #[serde(
        rename = "effects_trace_protocol::effects_protocol::w",
        alias = "effects_trace_projected::effects_trace_protocol::effects_protocol::w"
    )]
    w: World,
    #[serde(
        rename = "effects_trace_protocol::effects_protocol::g",
        alias = "effects_trace_projected::effects_trace_protocol::effects_protocol::g"
    )]
    g: Ghost,
}
#[derive(Clone, Default)]
struct Invocation {
    kind: &'static str,
    ticket: Ticket,
    world: World,
}
struct Saved {
    before: Checkpoint,
    after: Checkpoint,
    invocation: Invocation,
}
#[derive(Default)]
struct Journal {
    image: Vec<u8>,
    saved: Vec<Saved>,
    invocation: Invocation,
    dead: bool,
}
struct AtomicStore(Arc<Mutex<Journal>>);
impl Store for AtomicStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, s: &Checkpoint) -> std::result::Result<(), Error> {
        let mut j = self.0.lock().unwrap();
        if j.dead {
            return Err(Error::Storage("crash: no destructor writes".into()));
        }
        if !j.image.is_empty() {
            let before = serde_json::from_slice(&j.image).unwrap();
            let invocation = j.invocation.clone();
            j.saved.push(Saved {
                before,
                after: s.clone(),
                invocation,
            });
        }
        j.image = serde_json::to_vec(s).unwrap();
        Ok(())
    }
}
type Counts = Arc<Mutex<BTreeMap<String, u64>>>;
struct EffectsDriver<const PROJECT_OBSERVATIONS: bool> {
    chat: bool,
    counts: Counts,
    runtime: Runtime,
    owner: Option<Owner>,
    journal: Arc<Mutex<Journal>>,
    world: World,
}
fn message(id: &str, content: Vec<Content>) -> Message {
    Message {
        id: Id(id.into()),
        role: Role::Assistant,
        content,
        metadata: Default::default(),
    }
}
fn resolution(r: &StreamResolution) -> &'static str {
    match r {
        StreamResolution::Reset => "reset",
        StreamResolution::Keep => "keep",
    }
}
fn intent_operation(e: &EventKind) -> Option<&OperationId> {
    match e {
        EventKind::ModelIntent { operation, .. }
        | EventKind::ModelRetry { operation, .. }
        | EventKind::ToolIntent { operation, .. }
        | EventKind::StreamResolutionIntent { operation, .. } => Some(operation),
        _ => None,
    }
}
// Stable order-preserving renaming. Real authorization operations remain in
// storage and are tested by scheduling; they are not effects in this projection.
fn tickets(s: &Checkpoint) -> BTreeMap<OperationId, Ticket> {
    s.events
        .iter()
        .filter_map(|e| intent_operation(&e.kind))
        .enumerate()
        .map(|(i, o)| {
            (
                o.clone(),
                Ticket {
                    owner: o.owner,
                    run_id: o.run,
                    operation: i as u64 + 1,
                },
            )
        })
        .collect()
}
fn active(s: &Checkpoint) -> Option<&OperationId> {
    match &s.phase {
        Phase::Model { operation, .. } => Some(operation),
        Phase::ModelFailed {
            resolving: Some((operation, _)),
            ..
        } => Some(operation),
        _ => None,
    }
}
impl<const PROJECT_OBSERVATIONS: bool> EffectsDriver<PROJECT_OBSERVATIONS> {
    fn new(reset: bool, chat: bool) -> Self {
        let journal = Arc::new(Mutex::new(Journal::default()));
        let mut s = Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            vec![],
            Limits {
                model_retries: 1,
                ..Limits::default()
            },
        );
        s.configure_execution_policy(crate::policy::ExecutionPolicy {
            observation_continuation: chat,
            ..Default::default()
        })
        .unwrap();
        let runtime = Runtime::open(s, Box::new(AtomicStore(journal.clone()))).unwrap();
        let owner = Some(runtime.claim().unwrap());
        Self {
            chat,
            counts: Default::default(),
            runtime,
            owner,
            journal,
            world: World {
                supports_reset: reset,
                ..World::default()
            },
        }
    }
    fn observe(&self, kind: &'static str, ticket: Ticket) {
        self.journal.lock().unwrap().invocation = Invocation {
            kind,
            ticket,
            world: self.world.clone(),
        };
    }
    fn operation(&self, ticket: &Ticket) -> Result<OperationId> {
        tickets(&self.runtime.snapshot()?)
            .into_iter()
            .find(|(_, t)| t == ticket)
            .map(|(o, _)| o)
            .ok_or_else(|| anyhow::anyhow!("unpublished effect ticket {ticket:?}"))
    }
    fn current(&self) -> Result<Ticket> {
        let s = self.runtime.snapshot()?;
        Ok(tickets(&s)[active(&s).ok_or_else(|| anyhow::anyhow!("no active effect"))?].clone())
    }
    fn dispatch(&self) -> Result<Dispatch> {
        let s = self.runtime.snapshot()?;
        match &s.tools[0].state {
            ToolState::Running(d) | ToolState::Uncertain { dispatch: d, .. } => Ok(d.clone()),
            _ => anyhow::bail!("no running/uncertain execution"),
        }
    }
    fn admit(&self, id: &str, kind: ControlKind) -> Result {
        self.observe("admit", Ticket::default());
        self.runtime.admit(AdmittedControl {
            id: Id(id.into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind,
        })?;
        Ok(())
    }
    fn advance(&self) -> Result {
        self.observe("advance", Ticket::default());
        self.owner.as_ref().unwrap().advance()?;
        Ok(())
    }
    fn logical_tools(&self, cp: &Checkpoint) -> Result<Vec<ToolRecord>> {
        let journal = self.journal.lock().unwrap();
        logical_tools::observe(cp, journal.saved.iter().map(|s| &s.after), &["call"])
    }
    fn answer(&mut self, ticket: Ticket) -> Result {
        let op = self.operation(&ticket)?;
        let before = self.runtime.snapshot()?;
        let content = if self.logical_tools(&before)?.is_empty() {
            vec![Content::ToolCall(Call {
                id: Id("call".into()),
                name: "write".into(),
                arguments: Arguments::Complete(json!({})),
                metadata: Default::default(),
            })]
        } else {
            vec![]
        };
        self.observe("answer", ticket.clone());
        self.runtime.transaction(|s| {
            s.model_result(
                &op,
                ModelResult {
                    message: message("answer", content),
                    truncated: false,
                    usage: json!({}),
                },
            )
        })?;
        if before != self.runtime.snapshot()? {
            self.world.visible.remove(&ticket);
        }
        Ok(())
    }
    fn fail(&self, ticket: Ticket, transient: bool) -> Result {
        let op = self.operation(&ticket)?;
        let started = self.world.visible.contains(&ticket);
        let before = self.runtime.snapshot()?;
        let steering = before.controls.iter().any(|c| {
            c.run == before.run
                && !c.applied
                && !c.closed
                && matches!(c.kind, ControlKind::Steer(_))
        });
        self.observe("failure", ticket);
        self.runtime.transaction(|s| {
            s.model_failure(
                &op,
                ModelFailure {
                    message: "provider failed".into(),
                    transient,
                    output_started: started,
                    partial: started
                        .then(|| message("partial", vec![Content::Text("visible".into())])),
                    reset_supported: self.world.supports_reset,
                    retry_after_ms: 0,
                },
            )
        })?;
        if started
            && self.world.supports_reset
            && steering
            && !before.cancel_requested
            && matches!(&before.phase, Phase::Model { operation, .. } if operation == &op)
            && matches!(
                self.runtime.snapshot()?.phase,
                Phase::ModelFailed {
                    chosen_resolution: Some(StreamResolution::Keep),
                    ..
                }
            )
        {
            *self
                .counts
                .lock()
                .unwrap()
                .entry("KeepForSteer".into())
                .or_default() += 1;
        }
        Ok(())
    }
    fn reserve(&self) -> Result {
        // Explicit composition summary of the proved scheduling contract.
        // Every transition commits separately; no manufactured Grant identity.
        self.observe("authorize", Ticket::default());
        let Effect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        } = self.owner.as_ref().unwrap().advance()?
        else {
            anyhow::bail!("no authorization")
        };
        let grant = Grant {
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
        };
        anyhow::ensure!(
            self.runtime.transaction(|s| s.authorize(grant))?,
            "authorization rejected"
        );
        self.observe("reserve", Ticket::default());
        anyhow::ensure!(
            matches!(self.owner.as_ref().unwrap().advance()?, Effect::Execute(_)),
            "no reservation"
        );
        Ok(())
    }
    fn host_resolve(&mut self, ticket: Ticket) -> Result {
        let p = Projection::from_driver(self)?;
        let i =
            p.g.intents
                .iter()
                .find(|i| i.kind == "resolution" && i.ticket == ticket)
                .ok_or_else(|| anyhow::anyhow!("no resolution intent"))?;
        self.world.visible.remove(&i.source);
        self.world.resolved.insert(ticket);
        if i.mode == "reset" {
            self.world.visible_tokens.remove(&i.source);
        } else {
            self.world.preserved.insert(i.source.clone());
        }
        Ok(())
    }
    fn stream_resolved(&self, ticket: Ticket) -> Result {
        let op = self.operation(&ticket)?;
        self.observe("resolved", ticket);
        self.runtime.transaction(|s| s.stream_resolved(&op))?;
        Ok(())
    }
    fn tool_answer(&self, ticket: Ticket, reconcile: bool) -> Result {
        let op = self.operation(&ticket)?;
        let dispatch = self
            .journal
            .lock()
            .unwrap()
            .saved
            .iter()
            .find_map(|saved| {
                saved.after.tools.iter().find_map(|t| match &t.state {
                    ToolState::Running(d) if d.operation == op => Some(d.clone()),
                    _ => None,
                })
            })
            .unwrap();
        let wrote = self.world.done.contains(&ticket);
        let outcome = ToolOutcome::Completed {
            value: json!({"wrote":wrote}),
            error: false,
            terminate: false,
        };
        self.observe(
            if reconcile {
                "reconcile"
            } else {
                "tool_answer"
            },
            ticket,
        );
        self.runtime.transaction(|s| {
            if reconcile {
                s.reconcile(&dispatch, outcome)
            } else {
                s.tool_result(&dispatch, outcome).map(|_| ())
            }
        })?;
        Ok(())
    }
    fn restart(&mut self) -> Result {
        self.observe("restart", Ticket::default());
        self.journal.lock().unwrap().dead = true;
        drop(self.owner.take());
        let image = self.journal.lock().unwrap().image.clone();
        self.journal.lock().unwrap().dead = false;
        self.runtime = Runtime::open(
            serde_json::from_slice(&image)?,
            Box::new(AtomicStore(self.journal.clone())),
        )?;
        self.owner = Some(self.runtime.claim()?);
        self.world.visible.clear();
        Ok(())
    }
}
impl<const PROJECT_OBSERVATIONS: bool> Default for EffectsDriver<PROJECT_OBSERVATIONS> {
    fn default() -> Self {
        Self::new(true, false)
    }
}
impl<const PROJECT_OBSERVATIONS: bool> State<EffectsDriver<PROJECT_OBSERVATIONS>> for Projection {
    fn from_driver(d: &EffectsDriver<PROJECT_OBSERVATIONS>) -> Result<Self> {
        let s = d.runtime.snapshot()?;
        let rename = tickets(&s);
        let ticket = |o: &OperationId| rename[o].clone();
        let mut g = Ghost::default();
        let mut tool_origin = Ticket::default();
        let mut interrupted = false;
        for saved in &d.journal.lock().unwrap().saved {
            let Saved {
                before,
                after,
                invocation,
            } = saved;
            if before != after && matches!(invocation.kind, "failure" | "answer" | "resolved") {
                let expected = active(before).map(ticket).unwrap_or_default();
                g.accepted.push(Accepted {
                    supplied: invocation.ticket.clone(),
                    expected,
                });
                if invocation.kind == "failure" {
                    g.failed.insert(invocation.ticket.clone());
                    if invocation.world.visible.contains(&invocation.ticket)
                        && (before.cancel_requested
                            || before.controls.iter().any(|c| {
                                c.run == before.run
                                    && !c.applied
                                    && !c.closed
                                    && matches!(c.kind, ControlKind::Steer(_))
                            }))
                    {
                        g.required_keep.insert(invocation.ticket.clone());
                    }
                }
            }
            if after.run != before.run {
                g.since_answer = 0;
            }
            if invocation.kind == "reconcile" && before.tools != after.tools {
                g.reconciled = true;
            }
            for record in after.interrupted.iter().skip(before.interrupted.len()) {
                g.pending = ticket(&record.operation);
                g.recorded.insert(g.pending.clone());
            }
            for e in after.events.iter().skip(before.events.len()) {
                match &e.kind {
                    EventKind::ModelIntent { operation, .. }
                    | EventKind::ModelRetry { operation, .. } => {
                        g.request_interrupted.push(
                            after
                                .model_context()
                                .last()
                                .is_some_and(crate::interrupted::is_interrupted),
                        );
                        let applied_steer = after
                            .controls
                            .iter()
                            .any(|c| c.id.0 == "steer" && c.applied)
                            && !before
                                .controls
                                .iter()
                                .any(|c| c.id.0 == "steer" && c.applied);
                        let applied_observation =
                            after.controls.iter().any(|c| c.id.0 == "mail" && c.applied)
                                && !before
                                    .controls
                                    .iter()
                                    .any(|c| c.id.0 == "mail" && c.applied);
                        if applied_observation {
                            g.observation_uses
                                .push(g.pending == Ticket::default() || applied_steer || d.chat);
                        }
                        if applied_steer || (d.chat && applied_observation) {
                            if g.pending != Ticket::default() {
                                g.required.insert(g.pending.clone());
                            }
                            g.pending = Ticket::default();
                        }
                        g.since_answer += 1;
                        g.attempt_counts.push(g.since_answer);
                        g.intents.push(Intent {
                            kind: "model".into(),
                            ticket: ticket(operation),
                            source: Ticket::default(),
                            mode: "none".into(),
                        });
                        if !g.failed.is_empty() {
                            g.retry_visible.push(
                                invocation
                                    .world
                                    .visible
                                    .iter()
                                    .any(|t| g.failed.contains(t)),
                            );
                        }
                    }
                    EventKind::ToolIntent { operation, .. } => g.intents.push(Intent {
                        kind: "tool".into(),
                        ticket: ticket(operation),
                        source: Ticket::default(),
                        mode: "none".into(),
                    }),
                    EventKind::StreamResolutionIntent {
                        operation,
                        model,
                        resolution: r,
                    } => g.intents.push(Intent {
                        kind: "resolution".into(),
                        ticket: ticket(operation),
                        source: ticket(model),
                        mode: resolution(r).into(),
                    }),
                    EventKind::ModelResult { operation, .. } => {
                        g.pending = Ticket::default();
                        g.since_answer = 0;
                        if before.tools.is_empty() && !after.tools.is_empty() {
                            tool_origin = ticket(operation);
                        }
                    }
                    EventKind::RecoveryRequired { .. } => interrupted = true,
                    _ => {}
                }
            }
            if after.phase == Phase::Terminal(Terminal::Cancelled) {
                g.pending = Ticket::default();
            }
        }
        g.preserved = s
            .messages
            .iter()
            .filter_map(|m| m.metadata.get(crate::interrupted::NAMESPACE))
            .map(|v| serde_json::from_value::<OperationId>(v.clone()).map(|o| ticket(&o)))
            .collect::<std::result::Result<_, _>>()?;
        let logical = d.logical_tools(&s)?;
        let tool = logical.first();
        if let Some(ToolRecord {
            state: ToolState::Done(ToolOutcome::Completed { value, .. }),
            ..
        }) = tool
        {
            g.known = true;
            g.wrote = value["wrote"].as_bool().unwrap();
        }
        let tool_status = match tool.map(|t| &t.state) {
            None => "absent",
            Some(
                ToolState::Pending
                | ToolState::Authorizing
                | ToolState::WaitingApproval
                | ToolState::Prepared(_),
            ) => "prepared",
            Some(ToolState::Running(_)) => "reserved",
            Some(ToolState::Done(_)) => "done",
            Some(ToolState::Suppressed(_)) => "suppressed",
            Some(ToolState::Uncertain { .. }) => "uncertain",
        };
        let (phase, source, resolved, mode, transient, _phase_attempt) = match &s.phase {
            Phase::Ready => ("ready", Ticket::default(), false, "none", false, 0),
            Phase::Model { attempt, .. } => {
                ("model", Ticket::default(), false, "none", false, *attempt)
            }
            Phase::ModelFailed {
                model,
                resolved,
                resolving,
                failure,
                chosen_resolution,
                attempt,
                ..
            } => (
                if resolving.is_some() {
                    "resolving"
                } else {
                    "failed"
                },
                ticket(model),
                *resolved,
                resolution(
                    chosen_resolution
                        .as_ref()
                        .expect("durable resolution choice"),
                ),
                failure.transient,
                *attempt,
            ),
            Phase::Tools => (
                if matches!(tool_status, "done" | "uncertain" | "suppressed") {
                    "ready"
                } else {
                    "tools"
                },
                Ticket::default(),
                false,
                "none",
                false,
                0,
            ),
            Phase::Finishing => ("finishing", Ticket::default(), false, "none", false, 0),
            Phase::Terminal(_) => ("closed", Ticket::default(), false, "none", false, 0),
        };
        if s.budget_blocked {
            anyhow::ensure!(
                s.budget_reason == Some(BudgetReason::ModelAttempts),
                "wrong budget cause"
            );
        }
        Ok(Self {
            k: Kernel {
                run_id: s.run,
                owner: s.owner_generation,
                operation: rename.len() as u64,
                phase: phase.into(),
                active: active(&s).map(ticket).unwrap_or_default(),
                source,
                resolved,
                mode: mode.into(),
                paused: s.paused,
                slot: s
                    .pending_interruption
                    .as_ref()
                    .map(|p| ticket(&p.operation))
                    .unwrap_or_default(),
                transient,
                retries: s
                    .model_budget
                    .as_ref()
                    .map_or(0, |b| b.transient_retries_used),
                attempts: s.model_budget.as_ref().map_or(0, |b| b.attempts_started),
                budget_blocked: s.budget_blocked,
                tool: tool_status.into(),
                execution: tool
                    .and_then(|t| t.execution.as_ref())
                    .map(ticket)
                    .unwrap_or_default(),
                tool_origin,
                cancelled: s.cancel_requested,
                closed: matches!(s.phase, Phase::Terminal(_)),
                steer_accepted: s.controls.iter().any(|c| c.id.0 == "steer"),
                steer_applied: s.controls.iter().any(|c| c.id.0 == "steer" && c.applied),
                transferred: s
                    .controls
                    .iter()
                    .any(|c| c.id.0 == "steer" && c.run > s.run),
                interrupted,
                observation_accepted: s.controls.iter().any(|c| c.id.0 == "mail"),
                observation_applied: s.controls.iter().any(|c| c.id.0 == "mail" && c.applied),
            },
            w: d.world.clone(),
            g,
        })
    }
}
impl<const PROJECT_OBSERVATIONS: bool> Driver for EffectsDriver<PROJECT_OBSERVATIONS> {
    type State = Projection;
    fn config() -> quint_connect::Config {
        quint_connect::Config {
            state: &[],
            nondet: if PROJECT_OBSERVATIONS {
                &["effects_trace_projected::effects_trace_protocol::taken"]
            } else {
                &["effects_trace::effects_trace_protocol::taken"]
            },
        }
    }
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> Result {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(step.action_taken.clone())
            .or_default() += 1;
        switch!(step {
            init(reset:bool)=>{let counts=self.counts.clone();*self=Self::new(reset,self.chat);self.counts=counts;},
            Pause=>self.admit(&format!("pause:{}",self.runtime.snapshot()?.controls.len()),ControlKind::Pause)?,
            Resume=>self.admit(&format!("resume:{}",self.runtime.snapshot()?.controls.len()),ControlKind::Resume)?,
            Steer=>self.admit("steer",ControlKind::Steer(Message {role:Role::User,..message("steer",vec![])}.into()))?,
            Observation=>self.admit("mail",ControlKind::Observation(crate::input::external(Id("mail".into()), "agent".into(), "untrusted mail".into()).into()))?,
            Cancel=>self.admit(&format!("cancel:{}",self.runtime.snapshot()?.run),ControlKind::Cancel)?,
            ModelIntent=>self.advance()?,
            ModelDispatch=>{self.world.wire.insert(self.current()?);},
            Partial=>{let t=self.current()?;self.world.visible.insert(t.clone());self.world.visible_tokens.insert(t);},
            ModelAnswer(modelTicket:Ticket)=>self.answer(modelTicket)?,
            ModelFailure(modelTicket:Ticket,transient:bool)=>self.fail(modelTicket,transient)?,
            HostResolve(resolutionTicket:Ticket)=>self.host_resolve(resolutionTicket)?,
            StreamResolved(resolutionTicket:Ticket)=>self.stream_resolved(resolutionTicket)?,
            Settle=>self.advance()?,
            Reserve=>self.reserve()?,
            Execute=>{let dispatch=self.dispatch()?;let t=tickets(&self.runtime.snapshot()?)[&dispatch.operation].clone();self.world.dispatches.push(t.clone());self.world.started.insert(t);},
            ExternalComplete=>{let s=self.runtime.snapshot()?;let t=tickets(&s)[s.tools[0].execution.as_ref().unwrap()].clone();self.world.done.insert(t);},
            ToolUnknown=>{
                let dispatch=self.dispatch()?;
                let ticket=tickets(&self.runtime.snapshot()?)[&dispatch.operation].clone();
                self.observe("tool_unknown",ticket);
                anyhow::ensure!(self.runtime.transaction(|cp| cp.tool_result(&dispatch,
                    ToolOutcome::Uncertain {reason:"live result unavailable".into()}))?, "live unknown result refused");
            },
            ToolAnswer=>self.tool_answer(Projection::from_driver(self)?.k.execution,false)?,
            Reconcile=>self.tool_answer(Projection::from_driver(self)?.k.execution,true)?,
            Crash=>self.restart()?,
            CloseCancelled=>self.advance()?,
            MailSuccessor=>{self.observe("successor",Ticket::default());anyhow::ensure!(self.owner.as_mut().unwrap().start_successor()?,"mail successor refused");},
            Finish=>self.advance()?,
            Idle=>{}
        })
    }
}
/// Replay the fixed and exploratory corpora against the selected effects policy.
pub fn run_effects<const PROJECT_OBSERVATIONS: bool>(spec: &str) -> Result {
    use quint_connect::runner::{run_test, Config, RunConfig, TestConfig};
    let chat = PROJECT_OBSERVATIONS;
    let main = if chat {
        "effects_trace_projected"
    } else {
        "effects_trace"
    };
    let spec = spec.to_owned();
    let seed =
        std::env::var("QUINT_SEED").unwrap_or_else(|_| quint_connect::runner::gen_random_seed());
    // Statistical minima use a fixed corpus. Remeasure after spec/weight changes;
    // the additional exploratory corpus checks refinement without frequency gates.
    let counts: Counts = Default::default();
    let driver = EffectsDriver::<PROJECT_OBSERVATIONS> {
        counts: counts.clone(),
        ..EffectsDriver::<PROJECT_OBSERVATIONS>::new(true, chat)
    };
    run_test(
        driver,
        Config {
            test_name: "effects/random".into(),
            gen_config: RunConfig {
                spec: spec.clone(),
                main: Some(main.into()),
                init: Some("traceInit".into()),
                step: Some("traceStep".into()),
                max_samples: Some(512),
                max_steps: Some(40),
                seed: "1".into(),
            },
        },
    )?;
    let random = counts.lock().unwrap().clone();
    println!(
        "effects fixed seed=1 counts={}",
        serde_json::to_string(&random)?
    );
    assert_eq!(
        random.get("init"),
        Some(&512),
        "actual exported trace count"
    );
    for test in [
        "mailReady",
        "mailFinishing",
        "mailRetryFrozen",
        "observationDeferred",
        "observationSteer",
        "observationAfterAnswer",
        "observationCancel",
        "uncertainReconcile",
        "cancelUnknown",
        "liveUnknownLateAnswer",
        "unknownBeforeDispatch",
        "staleAnswer",
        "resetRetry",
        "steerResetCapable",
        "steerKeepCrash",
        "lateSteerResetChoice",
        "observationKeepsReset",
    ] {
        let driver = EffectsDriver::<PROJECT_OBSERVATIONS> {
            counts: counts.clone(),
            ..EffectsDriver::<PROJECT_OBSERVATIONS>::new(true, chat)
        };
        run_test(
            driver,
            Config {
                test_name: format!("effects/{test}"),
                gen_config: TestConfig {
                    spec: spec.clone(),
                    main: Some(main.into()),
                    test: format!("refine_{test}Test"),
                    max_samples: Some(1),
                    seed: "1".into(),
                },
            },
        )?;
    }
    let total = counts.lock().unwrap().clone();
    assert_eq!(total.get("init"), Some(&529));
    println!(
        "effects combined fixed seed=1 counts={}",
        serde_json::to_string(&total)?
    );
    for action in [
        "Pause",
        "Resume",
        "Steer",
        "Observation",
        "ModelIntent",
        "ModelDispatch",
        "Partial",
        "ModelFailure",
        "HostResolve",
        "StreamResolved",
        "Settle",
        "ModelAnswer",
        "Reserve",
        "Execute",
        "ExternalComplete",
        "ToolAnswer",
        "ToolUnknown",
        "Crash",
        "Reconcile",
        "Cancel",
        "CloseCancelled",
        "Finish",
        "Idle",
    ] {
        assert!(
            total.get(action).copied().unwrap_or(0) >= 1,
            "missing effects action {action}"
        );
    }
    assert!(
        random.get("KeepForSteer").copied().unwrap_or(0) >= 1,
        "fixed random corpus must reach Keep chosen for pending steering on a reset-capable host"
    );
    for action in [
        "ModelIntent",
        "ModelAnswer",
        "Reserve",
        "Execute",
        "ExternalComplete",
        "ToolAnswer",
        "Reconcile",
        "Finish",
        "HostResolve",
        "StreamResolved",
        "Observation",
    ] {
        assert!(
            random.get(action).copied().unwrap_or(0) >= 10,
            "insufficient fixed effects coverage of {action}"
        );
    }
    if seed != "1" {
        println!("effects exploratory seed={seed}; no statistical minima");
        run_test(
            EffectsDriver::<PROJECT_OBSERVATIONS>::new(true, chat),
            Config {
                test_name: "effects/explore".into(),
                gen_config: RunConfig {
                    spec,
                    main: Some(main.into()),
                    init: Some("traceInit".into()),
                    step: Some("traceStep".into()),
                    max_samples: Some(256),
                    max_steps: Some(40),
                    seed,
                },
            },
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    fn completed_round<const PROJECT_OBSERVATIONS: bool>(
    ) -> Result<EffectsDriver<PROJECT_OBSERVATIONS>> {
        let mut d = EffectsDriver::<PROJECT_OBSERVATIONS>::new(true, PROJECT_OBSERVATIONS);
        d.advance()?;
        let model = d.current()?;
        d.world.wire.insert(model.clone());
        d.answer(model)?;
        d.reserve()?;
        let execution = Projection::from_driver(&d)?.k.execution;
        d.world.dispatches.push(execution.clone());
        d.world.started.insert(execution.clone());
        d.world.done.insert(execution.clone());
        d.tool_answer(execution, false)?;
        d.advance()?;
        Ok(d)
    }

    fn collected_effects_witness<const PROJECT_OBSERVATIONS: bool>() -> Result {
        let mut d = completed_round::<PROJECT_OBSERVATIONS>()?;
        let model = d.current()?;
        d.world.wire.insert(model.clone());
        d.fail(model, true)?;
        d.admit(
            "steer",
            ControlKind::Steer(
                Message {
                    role: Role::User,
                    ..message("steer", vec![])
                }
                .into(),
            ),
        )?;
        let retry = d.current()?;
        d.world.wire.insert(retry.clone());
        d.world.visible.insert(retry.clone());
        d.world.visible_tokens.insert(retry.clone());
        d.admit("cancel:1", ControlKind::Cancel)?;
        d.fail(retry, true)?;
        let resolution = d.current()?;
        d.host_resolve(resolution)?;
        d.restart()?;
        assert!(d.runtime.snapshot()?.tools.is_empty());
        let projected = Projection::from_driver(&d)?;
        assert_eq!(projected.k.tool, "done");
        assert!(projected.g.known && projected.g.wrote);
        Ok(())
    }

    #[test]
    fn collected_effects_witness_neutral() -> Result {
        collected_effects_witness::<false>()
    }
    #[test]
    fn collected_effects_witness_chat() -> Result {
        collected_effects_witness::<true>()
    }

    fn collected_effects_continue<const PROJECT_OBSERVATIONS: bool>() -> Result {
        let mut d = completed_round::<PROJECT_OBSERVATIONS>()?;
        let execution = Projection::from_driver(&d)?.k.execution;
        d.restart()?;
        let before = d.runtime.snapshot()?;
        d.tool_answer(execution, false)?;
        assert_eq!(
            d.runtime.snapshot()?,
            before,
            "late completion changed collected history"
        );
        d.advance()?;
        let next = d.current()?;
        d.world.wire.insert(next.clone());
        d.answer(next)?;
        let cp = d.runtime.snapshot()?;
        assert!(
            cp.tools.is_empty(),
            "script invented a second call after collection"
        );
        assert!(matches!(cp.phase, Phase::Finishing));
        assert_eq!(Projection::from_driver(&d)?.k.tool, "done");
        Ok(())
    }
    #[test]
    fn collected_effects_continue_neutral() -> Result {
        collected_effects_continue::<false>()
    }
    #[test]
    fn collected_effects_continue_chat() -> Result {
        collected_effects_continue::<true>()
    }

    #[test]
    fn logical_effects_refuse_lost_or_changed_current_facts() -> Result {
        let mut d = completed_round::<false>()?;
        d.restart()?;
        let cp = d.runtime.snapshot()?;
        for kind in 0..4 {
            let mut bad = cp.clone();
            match kind {
                0 => bad.messages.retain(|m| m.role != Role::Tool),
                1 => bad
                    .messages
                    .retain(|m| !m.content.iter().any(|c| matches!(c, Content::ToolCall(_)))),
                2 => {
                    for m in bad.messages.select_mut(|_| true) {
                        for c in &mut m.content {
                            if let Content::ToolResult { value, .. } = c {
                                *value = json!({"wrote":false});
                            }
                        }
                    }
                }
                3 => bad
                    .events
                    .retain(|e| !matches!(e.kind, EventKind::ToolIntent { .. })),
                _ => unreachable!(),
            }
            assert!(
                d.logical_tools(&bad).is_err(),
                "lost fact {kind} was masked by journal"
            );
        }
        // Missing unfinished records must not be projected from a historic record.
        let mut unfinished = EffectsDriver::<false>::new(true, false);
        unfinished.advance()?;
        unfinished.answer(unfinished.current()?)?;
        let mut bad = unfinished.runtime.snapshot()?;
        bad.tools.clear();
        assert!(unfinished.logical_tools(&bad).is_err());
        unfinished.reserve()?;
        unfinished.restart()?;
        let mut bad = unfinished.runtime.snapshot()?;
        assert!(matches!(bad.tools[0].state, ToolState::Uncertain { .. }));
        bad.tools.clear();
        assert!(unfinished.logical_tools(&bad).is_err());
        Ok(())
    }
}
