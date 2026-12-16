//! Atomic scheduling projection. Histories below are observations of actual
//! committed checkpoints, not a second reducer. The host descriptor fixes two
//! tools' exclusivity; generated controls/answers call the production API.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{switch, Config, Driver, Result, State, Step};
use sawyer_runtime::conformance::logical_tools;
use sawyer_runtime::{
    checkpoint::*,
    protocol::*,
    store::{Owner, Runtime, Store},
};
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
struct Offer {
    call: usize,
    payload: usize,
    scope: usize,
    policy: u64,
    epoch: u64,
    ticket: Ticket,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Tool {
    status: String,
    epoch: u64,
    auth: Ticket,
    execution: Ticket,
    exclusive: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Reservation {
    call: usize,
    grant: Offer,
    epoch: u64,
    policy: u64,
    owner: u64,
    expected: Ticket,
    before: Vec<String>,
    exclusive: bool,
    paused: bool,
    cancelled: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct AnswerRecord {
    supplied: Ticket,
    expected: Ticket,
    policy: u64,
    expected_policy: u64,
    kind: usize,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Context {
    steering_pending: bool,
    steering_used: bool,
    follow_used: bool,
    paired: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Projection {
    epoch: u64,
    policy: u64,
    owner: u64,
    operation: u64,
    phase: String,
    model_epoch: u64,
    tools: BTreeMap<usize, Tool>,
    offers: BTreeSet<Offer>,
    approvals: BTreeMap<usize, Offer>,
    paused: bool,
    pause_accepted: bool,
    cancelled: bool,
    pause_used: bool,
    steer_accepted: bool,
    follow_accepted: bool,
    steer_applied: bool,
    follow_applied: bool,
    completed: BTreeSet<usize>,
    paired: BTreeSet<usize>,
    reservations: Vec<Reservation>,
    contexts: Vec<Context>,
    auth_accepted: Vec<AnswerRecord>,
    pause_epochs: Vec<(u64, u64)>,
    held_grant: Ticket,
    resumed: bool,
}
#[derive(Default)]
struct Journal {
    image: Vec<u8>,
    commits: Vec<Checkpoint>,
    crashed: bool,
}
struct AtomicStore(Arc<Mutex<Journal>>);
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
type Counts = Arc<Mutex<BTreeMap<String, u64>>>;
struct SchedulingDriver {
    counts: Counts,
    seen: BTreeSet<&'static str>,
    owner: Option<Owner>,
    runtime: Runtime,
    journal: Arc<Mutex<Journal>>,
    exclusive: [bool; 2],
    offers: BTreeMap<Ticket, Grant>,
}
fn status(t: &ToolState) -> String {
    match t {
        ToolState::Pending => "pending",
        ToolState::Authorizing => "authorizing",
        ToolState::WaitingApproval => "waiting",
        ToolState::Prepared(_) => "prepared",
        ToolState::Running(_) => "running",
        ToolState::Uncertain { .. } => "uncertain",
        ToolState::Done(_) => "done",
        ToolState::Suppressed(_) => "suppressed",
    }
    .into()
}
fn policy(p: &str) -> u64 {
    p.parse().unwrap()
}
fn call_index(c: &Id) -> usize {
    c.0.parse().unwrap()
}
fn project_grant(g: &Grant) -> Offer {
    Offer {
        call: call_index(&g.call.id),
        payload: g.call.arguments.clone().complete_index(),
        scope: usize::from(g.scope != "scope"),
        policy: policy(&g.policy_revision),
        epoch: g.epoch,
        ticket: (&g.authorization).into(),
    }
}
trait FixtureArguments {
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
fn message(id: &str, role: Role, content: Vec<Content>) -> Message {
    Message {
        id: Id(id.into()),
        role,
        content,
        metadata: Default::default(),
    }
}
fn pending(s: &Checkpoint, id: &str) -> bool {
    s.controls
        .iter()
        .any(|c| c.id.0 == id && !c.applied && !c.closed)
}
impl SchedulingDriver {
    fn new(exclusive: [bool; 2]) -> Self {
        let journal = Arc::new(Mutex::new(Journal::default()));
        let mut initial = Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 2,
                model_retries: 12,
                ..Limits::default()
            },
        );
        initial.policy_revision = "0".into();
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
        }
    }
    fn token(&self) -> &OwnerToken {
        self.owner.as_ref().unwrap().token()
    }
    fn admit(&self, id: &str, kind: ControlKind) -> Result {
        self.runtime.admit(AdmittedControl {
            id: Id(id.into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind,
        })?;
        Ok(())
    }
    fn response(&self, tools: bool) -> Result {
        let s = self.runtime.snapshot()?;
        let Phase::Model { operation, .. } = &s.phase else {
            anyhow::bail!("no active model")
        };
        let logical = {
            let j = self.journal.lock().unwrap();
            logical_tools::observe(&s, j.commits.iter(), &["0", "1"])?
        };
        let calls = if tools && logical.is_empty() {
            (0..2)
                .map(|i| {
                    Content::ToolCall(Call {
                        id: Id(i.to_string()),
                        name: "write".into(),
                        arguments: Arguments::Complete(json!({"index":i})),
                        metadata: Default::default(),
                    })
                })
                .collect()
        } else {
            vec![]
        };
        self.runtime.transaction(|s| {
            s.model_result(
                operation,
                ModelResult {
                    message: message("answer", Role::Assistant, calls),
                    truncated: false,
                    usage: json!({}),
                },
            )
        })?;
        Ok(())
    }
    fn authorize(&mut self, i: usize) -> Result {
        let Some(Effect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        }) = self
            .runtime
            .transaction(|s| s.authorize_call(self.token(), i))?
        else {
            anyhow::bail!("authorization did not commit")
        };
        let grant = Grant {
            host: Default::default(),
            authorization: operation.clone(),
            run,
            round,
            epoch,
            scope,
            call,
            policy_revision,
            effect: EffectClass::NonIdempotent,
            parallel: !self.exclusive[i],
        };
        self.offers.insert((&operation).into(), grant);
        Ok(())
    }
    fn answer(&self, offer: Offer, kind: usize) -> Result {
        let g = self
            .offers
            .get(&offer.ticket)
            .ok_or_else(|| anyhow::anyhow!("unobserved offer"))?
            .clone();
        anyhow::ensure!(project_grant(&g) == offer, "fixture offer changed");
        let accepted = self.runtime.transaction(|s| match kind {
            0 => s.authorize(g.clone()),
            1 => s.wait_approval(&g.authorization, &g.policy_revision),
            _ => s.deny(&g.authorization, &g.policy_revision, "denied".into()),
        })?;
        if accepted {
            *self
                .counts
                .lock()
                .unwrap()
                .entry(format!("CurrentAnswer{kind}"))
                .or_default() += 1;
        }
        Ok(())
    }
    fn reserve(&self, i: usize) -> Result {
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
    fn complete(&self, i: usize, reconcile: bool) -> Result {
        let s = self.runtime.snapshot()?;
        let dispatch = match &s.tools[i].state {
            ToolState::Running(d) => d,
            ToolState::Uncertain { dispatch, .. } => dispatch,
            _ => anyhow::bail!("no external operation"),
        }
        .clone();
        let outcome = ToolOutcome::Completed {
            value: json!(i),
            error: false,
            terminate: false,
        };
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
impl State<SchedulingDriver> for Projection {
    fn from_driver(d: &SchedulingDriver) -> Result<Self> {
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
                if matches!(t.state, ToolState::Done(_)) {
                    completed.insert(i);
                }
                if t.paired {
                    paired.insert(i);
                }
            }
            for event in after.events.iter().skip(before.events.len()) {
                match &event.kind {
                    EventKind::AuthorizationIntent {
                        operation,
                        call,
                        policy_revision,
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
                        let i = after
                            .tools
                            .iter()
                            .position(|t| t.authorization.as_ref() == Some(operation))
                            .unwrap();
                        auth_accepted.push(AnswerRecord {
                            supplied: operation.into(),
                            expected: before.tools[i]
                                .authorization
                                .as_ref()
                                .map(Into::into)
                                .unwrap_or_default(),
                            policy: policy(policy_revision),
                            expected_policy: policy(&before.policy_revision),
                            kind: match answer {
                                AuthorizationAnswer::Granted => 0,
                                AuthorizationAnswer::Waiting => 1,
                                AuthorizationAnswer::Denied => 2,
                                AuthorizationAnswer::Refused => {
                                    anyhow::bail!("unexpected preflight refusal in policy trace")
                                }
                            },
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
                            before: before.tools.iter().map(|t| status(&t.state)).collect(),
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
                            status: status(&t.state),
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
impl SchedulingDriver {
    fn apply_step(&mut self, step: &Step) -> Result {
        switch!(step {
            init(exclusive0:bool,exclusive1:bool)=> {let counts=self.counts.clone(); *self=Self::new([exclusive0,exclusive1]); self.counts=counts;},
            Steer=>self.admit("steer",ControlKind::Steer(message("steer",Role::User,vec![])))?,
            FollowUp=>self.admit("follow",ControlKind::FollowUp(message("follow",Role::User,vec![])))?,
            Pause=>self.admit("pause",ControlKind::Pause)?,
            Resume=>self.admit("resume",ControlKind::Resume)?,
            Cancel=>self.admit("cancel",ControlKind::Cancel)?,
            Response(tools:bool)=>{self.response(tools)?;if !tools {*self.counts.lock().unwrap().entry("ResponseFalse".into()).or_default()+=1;}},
            Authorize(i:usize)=>self.authorize(i)?,
            Answer(offer:Offer,answer_kind:usize)=>self.answer(offer,answer_kind)?,
            PolicyChange=> {self.runtime.transaction(|s|s.change_policy_revision("1".into()))?;},
            Reserve(i:usize)=>self.reserve(i)?,
            Suppress=>{self.runtime.transaction(|s| {s.suppress_stale();Ok(())})?;},
            Complete(i:usize)=>self.complete(i,false)?,
            RetryModel=>{
                let s=self.runtime.snapshot()?;
                let Phase::Model {operation,..}=s.phase else {anyhow::bail!("no active model")};
                self.runtime.transaction(|s|s.model_failure(&operation,ModelFailure {message:"transient".into(),transient:true,output_started:false,partial:None,reset_supported:false,retry_after_ms:0}))?;
            },
            Restart=>self.restart()?,
            Reconcile(i:usize)=>self.complete(i,true)?,
            Pair=>{anyhow::ensure!(self.runtime.transaction(|s|s.pair_tools(self.token()))?,"pair missing");},
            NextModel=>{anyhow::ensure!(matches!(self.runtime.transaction(|s|s.request_model(self.token()))?,Effect::Model {..}),"model missing");},
            Idle=>{}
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
        *self
            .counts
            .lock()
            .unwrap()
            .entry(step.action_taken.clone())
            .or_default() += 1;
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
                *self.counts.lock().unwrap().entry(name.into()).or_default() += 1;
            }
        }
        Ok(())
    }
}
#[test]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_scheduling() -> Result {
    use quint_connect::runner::{run_test, Config, RunConfig, TestConfig};
    let spec = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/specs/kernel/scheduling_trace.qnt"
    )
    .to_string();
    let seed =
        std::env::var("QUINT_SEED").unwrap_or_else(|_| quint_connect::runner::gen_random_seed());
    let counts: Counts = Default::default();
    let driver = SchedulingDriver {
        counts: counts.clone(),
        ..SchedulingDriver::default()
    };
    // Coverage minima belong to a fixed corpus, never a random pass. A change
    // of the spec/weights must remeasure this corpus before changing its minima.
    run_test(
        driver,
        Config {
            test_name: "scheduling/coverage".into(),
            gen_config: RunConfig {
                spec: spec.clone(),
                main: Some("scheduling_trace".into()),
                init: Some("traceInit".into()),
                step: Some("traceStep".into()),
                max_samples: Some(256),
                max_steps: Some(40),
                seed: "1".into(),
            },
        },
    )?;
    let coverage = counts.lock().unwrap().clone();
    println!(
        "scheduling fixed seed=1 counts={}",
        serde_json::to_string(&coverage)?
    );
    assert_eq!(
        coverage.get("init"),
        Some(&256),
        "actual exported trace count"
    );
    for action in [
        "Reserve",
        "Complete",
        "Reconcile",
        "RetryModel",
        "ResponseFalse",
        "CurrentAnswer1",
        "CurrentAnswer2",
    ] {
        assert!(
            coverage.get(action).copied().unwrap_or(0) >= 10,
            "insufficient fixed scheduling coverage: {action}"
        );
    }
    for action in ["traces_parallel", "traces_uncertain"] {
        assert!(
            coverage.get(action).copied().unwrap_or(0) >= 5,
            "insufficient fixed scheduling coverage: {action}"
        );
    }
    assert!(coverage.get("traces_waiting").copied().unwrap_or(0) >= 10);
    assert!(coverage.get("traces_cancelled").copied().unwrap_or(0) <= 256 * 30 / 100);
    for test in [
        "parallel",
        "pauseHold",
        "approvalOrder",
        "recoverRunning",
        "oldAnswers",
        "policy",
        "followThenSteer",
        "retry",
        "cancel",
    ] {
        run_test(
            SchedulingDriver {
                counts: counts.clone(),
                ..SchedulingDriver::default()
            },
            Config {
                test_name: format!("scheduling/{test}"),
                gen_config: TestConfig {
                    spec: spec.clone(),
                    main: Some("scheduling_trace".into()),
                    test: format!("refine_{test}Test"),
                    max_samples: Some(1),
                    seed: "1".into(),
                },
            },
        )?;
    }
    let total = counts.lock().unwrap().clone();
    for action in [
        "Steer",
        "FollowUp",
        "Pause",
        "Resume",
        "Cancel",
        "Response",
        "Authorize",
        "Answer",
        "PolicyChange",
        "Reserve",
        "Suppress",
        "Complete",
        "RetryModel",
        "Restart",
        "Reconcile",
        "Pair",
        "NextModel",
        "Idle",
    ] {
        assert!(
            total.get(action).copied().unwrap_or(0) > 0,
            "missing scheduling action: {action}"
        );
    }
    if seed != "1" {
        println!("scheduling exploratory seed={seed}; no statistical minima");
        run_test(
            SchedulingDriver::default(),
            Config {
                test_name: "scheduling/explore".into(),
                gen_config: RunConfig {
                    spec,
                    main: Some("scheduling_trace".into()),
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

#[test]
fn collected_scheduling_calls_keep_only_logical_history() -> Result {
    let mut d = SchedulingDriver::new([false, false]);
    d.response(true)?;
    d.authorize(0)?;
    let first = project_grant(d.offers.values().next().unwrap());
    d.answer(first.clone(), 0)?;
    d.reserve(0)?;
    d.complete(0, false)?;
    d.authorize(1)?;
    let second = project_grant(d.offers.values().last().unwrap());
    d.answer(second.clone(), 2)?;
    assert!(d.runtime.transaction(|cp| cp.pair_tools(d.token()))?);
    let before = Projection::from_driver(&d)?;
    d.restart()?;
    assert!(d.runtime.snapshot()?.tools.is_empty());
    let after = Projection::from_driver(&d)?;
    assert_eq!(after.tools, before.tools);
    for offer in [first, second] {
        for kind in 0..3 {
            let cp = d.runtime.snapshot()?;
            d.answer(offer.clone(), kind)?;
            assert_eq!(
                d.runtime.snapshot()?,
                cp,
                "paired authorization changed state"
            );
        }
    }
    let cp = d.runtime.snapshot()?;
    let j = d.journal.lock().unwrap();
    for id in ["0", "1"] {
        for kind in 0..3 {
            let mut bad = cp.clone();
            match kind {
                0 => bad.messages.retain(|m| {
                    !m.content
                        .iter()
                        .any(|c| matches!(c, Content::ToolResult { call, .. } if call.0 == id))
                }),
                1 => bad.messages.retain(|m| {
                    !m.content
                        .iter()
                        .any(|c| matches!(c, Content::ToolCall(call) if call.id.0 == id))
                }),
                2 => {
                    for m in bad.messages.select_mut(|_| true) {
                        for c in &mut m.content {
                            if let Content::ToolResult { call, value, .. } = c {
                                if call.0 == id {
                                    *value = json!({"changed":true});
                                }
                            }
                        }
                    }
                }
                _ => unreachable!(),
            }
            assert!(
                logical_tools::observe(&bad, j.commits.iter(), &["0", "1"]).is_err(),
                "ghost masked missing/changed pair {id}/{kind}"
            );
        }
    }
    drop(j);
    assert!(matches!(
        d.owner.as_ref().unwrap().advance()?,
        Effect::Model { .. }
    ));
    d.response(true)?;
    assert!(
        d.runtime.snapshot()?.tools.is_empty(),
        "script made second batch"
    );
    assert!(matches!(d.runtime.snapshot()?.phase, Phase::Finishing));
    Ok(())
}
