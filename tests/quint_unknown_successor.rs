//! Atomic unknown-result continuation, driven by real Runtime calls. The
//! reachable prefix uses the kernel to archive one earlier unknown execution
//! and then close a mixed batch; no checkpoint state is fabricated.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{switch, Driver, Result, State, Step};
use sawyer_runtime::conformance::corpus::{self, Corpus, Counts};
use sawyer_runtime::{
    checkpoint::*,
    policy::*,
    protocol::*,
    store::{Owner, Runtime, Store},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};
mod common;
use common::{step, successor, OwnedCheckpoint};

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Tool {
    call: u64,
    state: String,
    dispatch: u64,
    value: i64,
}
/// One nested call in the result message of its parent call.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Listed {
    call: u64,
    end: String,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Entry {
    kind: String,
    id: u64,
    value: i64,
    /// For the result of a call: the list of its nested calls.
    nested: Vec<Listed>,
}
/// The list of the nested calls in a result message, in the words of the
/// model. The successor removes the nested records, so this reads the
/// message only.
fn listed(message: &Message) -> Vec<Listed> {
    let list = nested_calls(message).unwrap();
    // A message with no nested call has no key.
    assert_eq!(
        list.is_empty(),
        !message.metadata.contains_key(NESTED_METADATA)
    );
    list.into_iter()
        .map(|nested| Listed {
            call: call_number(&nested.call.id),
            end: match nested.end {
                NestedEnd::Completed { .. } => "done",
                NestedEnd::NotRun(_) => "not_run",
                NestedEnd::Skipped(_) => "suppressed",
                NestedEnd::Unknown => "uncertain",
            }
            .into(),
        })
        .collect()
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Record {
    call: u64,
    dispatch: u64,
    reason: i64,
    state: String,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Control {
    id: u64,
    sequence: u64,
    kind: String,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Image {
    run_id: u64,
    closed: bool,
    close_sequence: u64,
    controls: Vec<Control>,
    tools: Vec<Tool>,
    nested: Vec<Tool>,
    archive: Vec<Record>,
    transcript: Vec<Entry>,
    model: bool,
    next_tool: String,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Kernel {
    disk: Image,
    memory: Image,
    alive: bool,
    fenced: bool,
    owned: bool,
    reopens: u64,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Ghost {
    successors: Vec<bool>,
    dispatches: Vec<u64>,
    contexts: Vec<Vec<Entry>>,
    receipts: BTreeSet<u64>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Projection {
    #[serde(rename = "unknown_successor_fixed::unknown_successor_protocol::k")]
    k: Kernel,
    #[serde(rename = "unknown_successor_fixed::unknown_successor_protocol::g")]
    g: Ghost,
}
struct Journal {
    disk: Checkpoint,
    saved: Vec<(Checkpoint, Checkpoint)>,
    outcome: u64,
    dead: bool,
}
struct FaultStore(Arc<Mutex<Journal>>);
impl Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, s: &Checkpoint) -> std::result::Result<(), Error> {
        let mut j = self.0.lock().unwrap();
        if j.dead || j.outcome == 0 {
            return Err(Error::Storage("before write".into()));
        }
        let before = j.disk.clone();
        j.disk = s.clone();
        j.saved.push((before, s.clone()));
        if j.outcome == 2 {
            Err(Error::Storage("lost answer".into()))
        } else {
            Ok(())
        }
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
fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind,
    }
}
fn steer(id: &str) -> AdmittedControl {
    control(
        id,
        ControlKind::Steer(message(id, Role::User, vec![Content::Text(id.into())]).into()),
    )
}
fn answer(ids: &[u64]) -> ModelResult {
    ModelResult {
        message: message(
            "batch",
            Role::Assistant,
            ids.iter()
                .map(|id| {
                    Content::ToolCall(Call {
                        id: Id(id.to_string()),
                        name: "write".into(),
                        arguments: Arguments::Complete(json!({"id":id})),
                        metadata: Default::default(),
                    })
                })
                .collect(),
        ),
        truncated: false,
        usage: json!({}),
    }
}
fn grant(e: Effect) -> Grant {
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = e
    else {
        panic!("authorization required")
    };
    Grant {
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
    }
}
fn prefix_dispatch(s: &mut OwnedCheckpoint) -> Dispatch {
    let g = grant(step(s).unwrap());
    s.authorize(g).unwrap();
    let Effect::Execute(d) = step(s).unwrap() else {
        panic!("execution required")
    };
    d
}
fn prefix_model(s: &mut OwnedCheckpoint, ids: &[u64]) {
    let Effect::Model { operation, .. } = step(s).unwrap() else {
        panic!("model required")
    };
    s.model_result(&operation, answer(ids)).unwrap();
}
fn prefix_close(s: &mut OwnedCheckpoint, id: &str) {
    s.admit(control(id, ControlKind::Cancel), Durability::RestartSafe)
        .unwrap();
    assert_eq!(step(s).unwrap(), Effect::Finished(Terminal::Cancelled));
}
fn initial() -> Checkpoint {
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    cp.configure_execution_policy(ExecutionPolicy {
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    let mut s: OwnedCheckpoint = cp.into();
    prefix_model(&mut s, &[0]);
    let d = prefix_dispatch(&mut s);
    s.tool_result(
        &d,
        ToolOutcome::Uncertain {
            reason: "prior".into(),
        },
    )
    .unwrap();
    prefix_close(&mut s, "prefix-cancel");
    s.admit(steer("prefix-message"), Durability::RestartSafe)
        .unwrap();
    assert!(successor(&mut s).unwrap());
    prefix_model(&mut s, &[1, 2, 3]);
    let d = prefix_dispatch(&mut s);
    s.tool_result(
        &d,
        ToolOutcome::Completed {
            value: json!(7),
            error: false,
            terminate: false,
        },
    )
    .unwrap();
    let d = prefix_dispatch(&mut s);
    // Call 2 makes the nested call 2.1. The result of that nested call is
    // not known, and thus the result of call 2 is not known.
    let made = s
        .nest_call(&d, "read".into(), Arguments::Complete(json!({})))
        .unwrap();
    assert_eq!(made, NestedAdmission::Recorded(Id("2.1".into())));
    let nested = prefix_dispatch(&mut s);
    s.tool_result(
        &nested,
        ToolOutcome::Uncertain {
            reason: "lost nested".into(),
        },
    )
    .unwrap();
    s.tool_result(
        &d,
        ToolOutcome::Completed {
            value: json!(9),
            error: false,
            terminate: false,
        },
    )
    .unwrap();
    s.admit(steer("1"), Durability::RestartSafe).unwrap();
    prefix_close(&mut s, "2");
    s.into_inner()
}
struct UnknownDriver {
    runtime: Option<Runtime>,
    owner: Option<Owner>,
    journal: Arc<Mutex<Journal>>,
    memory: Checkpoint,
    owned: bool,
    fenced: bool,
    reopens: u64,
    receipts: BTreeSet<u64>,
    /// The number of steps of each action of the replay.
    counts: Counts,
}
impl Default for UnknownDriver {
    fn default() -> Self {
        let memory = initial();
        let journal = Arc::new(Mutex::new(Journal {
            disk: memory.clone(),
            saved: vec![],
            outcome: 1,
            dead: false,
        }));
        let runtime = Runtime::open(memory, Box::new(FaultStore(journal.clone()))).unwrap();
        let owner = runtime.claim().unwrap();
        let memory = runtime.snapshot().unwrap();
        journal.lock().unwrap().saved.clear();
        Self {
            runtime: Some(runtime),
            owner: Some(owner),
            journal,
            memory,
            owned: true,
            fenced: false,
            reopens: 0,
            receipts: BTreeSet::new(),
            counts: Default::default(),
        }
    }
}
// Stable renaming from actual persisted intent identities. Reusing an archived
// identity therefore retains its old number and fails the modeled invariant.
fn operation(s: &Checkpoint, id: &OperationId) -> u64 {
    let intents: Vec<_> = s
        .events
        .iter()
        .filter_map(|e| match &e.kind {
            EventKind::ToolIntent { operation, .. } => Some(operation),
            _ => None,
        })
        .collect();
    let index = intents
        .iter()
        .position(|o| *o == id)
        .expect("record must refer to a real intent");
    [77, 101, 102, 103, 201][index]
}
/// The number of a call in the model: 21 for the nested call `2.1`.
fn call_number(id: &Id) -> u64 {
    id.0.replace('.', "").parse().unwrap()
}
fn transcript(s: &Checkpoint) -> Vec<Entry> {
    let start = s
        .messages
        .iter()
        .position(|m| {
            m.content
                .iter()
                .any(|c| matches!(c,Content::ToolCall(call) if call.id.0=="1"))
        })
        .unwrap();
    s.messages[start..]
        .iter()
        .flat_map(|m| {
            if m.role == Role::User {
                return m
                    .id
                    .0
                    .parse()
                    .ok()
                    .map(|id| Entry {
                        kind: "message".into(),
                        id,
                        value: 0,
                        nested: vec![],
                    })
                    .into_iter()
                    .collect();
            }
            m.content
                .iter()
                .filter_map(|c| match c {
                    Content::ToolCall(call) if call.id.0 == "1" => Some(Entry {
                        kind: "batch".into(),
                        id: 0,
                        value: 0,
                        nested: vec![],
                    }),
                    Content::ToolResult { call, value, error } => {
                        let id = call.0.parse().unwrap();
                        let (kind, value) = if let Some(n) = value.as_i64() {
                            assert!(!error);
                            ("real", n)
                        } else if *error {
                            assert_eq!(
                                value.as_str(),
                                Some(include_str!("../prompts/unknown-tool-result.md").trim_end())
                            );
                            ("unknown", -1)
                        } else {
                            assert_eq!(
                                value.as_str(),
                                Some(include_str!("../prompts/tool-skipped-steer.md").trim_end())
                            );
                            ("not-run", -2)
                        };
                        Some(Entry {
                            kind: kind.into(),
                            id,
                            value,
                            nested: listed(m),
                        })
                    }
                    _ => None,
                })
                .collect::<Vec<_>>()
        })
        .collect()
}
fn image(s: &Checkpoint) -> Image {
    let controls = s
        .controls
        .iter()
        .filter(|c| c.id.0.parse::<u64>().is_ok())
        .enumerate()
        .map(|(index, c)| Control {
            id: c.id.0.parse().unwrap(),
            sequence: index as u64 + 1,
            kind: if matches!(c.kind, ControlKind::Cancel) {
                "cancel"
            } else {
                "message"
            }
            .into(),
        })
        .collect();
    let tools = s
        .tools
        .iter()
        .filter(|t| t.call.id.0 != "4")
        .map(|t| {
            let (state, value) = match &t.state {
                ToolState::Done(ToolOutcome::Completed { value, .. }) => {
                    ("done", value.as_i64().unwrap())
                }
                // The tool of call 2 gave a result. It is not a known
                // result, because the result of its nested call is not known.
                ToolState::Uncertain { reason, .. } => {
                    assert_eq!(reason, "nested call 2.1 has an unknown result: lost nested");
                    ("uncertain", 9)
                }
                ToolState::Suppressed(_) => ("not-run", 0),
                other => panic!("unexpected old tool {other:?}"),
            };
            Tool {
                call: t.call.id.0.parse().unwrap(),
                state: state.into(),
                dispatch: t.execution.as_ref().map_or(0, |op| operation(s, op)),
                value,
            }
        })
        .collect();
    let nested = s
        .nested
        .iter()
        .map(|n| {
            let NestedState::Uncertain { dispatch, reason } = &n.state else {
                panic!("unexpected nested call {n:?}")
            };
            assert_eq!(reason, "lost nested");
            Tool {
                call: call_number(&n.call.id),
                state: "uncertain".into(),
                dispatch: operation(s, &dispatch.operation),
                value: 5,
            }
        })
        .collect();
    let archive = s
        .unknown_archive
        .iter()
        .map(|r| Record {
            call: call_number(&r.dispatch.grant.call.id),
            dispatch: operation(s, &r.dispatch.operation),
            reason: match r.reason.as_str() {
                "prior" => 8,
                "nested call 2.1 has an unknown result: lost nested" => 9,
                "lost nested" => 5,
                _ => panic!("archive reason changed"),
            },
            state: "uncertain".into(),
        })
        .collect();
    let model = s
        .events
        .iter()
        .any(|e| e.run == 3 && matches!(e.kind, EventKind::ModelIntent { .. }));
    let next_tool = if let Some(t) = s.tools.iter().find(|t| t.call.id.0 == "4") {
        match t.state {
            ToolState::Pending => "pending",
            ToolState::Authorizing => "authorizing",
            ToolState::Prepared(_) => "prepared",
            ToolState::Running(_) => "reserved",
            ToolState::Uncertain { .. } => "uncertain",
            _ => panic!("unexpected next tool"),
        }
    } else if matches!(s.phase, Phase::Model { .. }) {
        "model"
    } else if model {
        "abandoned"
    } else {
        "absent"
    };
    Image {
        run_id: s.run - 1,
        closed: matches!(s.phase, Phase::Terminal(_)),
        close_sequence: 2,
        controls,
        tools,
        nested,
        archive,
        transcript: transcript(s),
        model,
        next_tool: next_tool.into(),
    }
}
impl UnknownDriver {
    /// The initial state of the model. The counts stay.
    fn reset(&mut self) {
        let counts = self.counts.clone();
        *self = Self {
            counts,
            ..Self::default()
        };
    }
    /// A seed state of the model, from the real calls of its seed test:
    /// the successor, then the answer of the model, then the grant.
    fn seed(&mut self, answered: bool, prepared: bool) {
        self.reset();
        self.admit(3, 1);
        self.successor(1);
        if answered {
            self.model(1);
            self.model_answer(1, false);
        }
        if prepared {
            self.authorize(1);
            self.grant(1);
        }
    }
    fn runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap()
    }
    fn configure(&self, outcome: u64) {
        self.journal.lock().unwrap().outcome = outcome;
    }
    fn observe<T>(&mut self, result: std::result::Result<T, Error>) -> Option<T> {
        if let Ok(s) = self.runtime().snapshot() {
            self.memory = s;
        }
        self.fenced = self.runtime().snapshot().is_err();
        match result {
            Ok(v) => Some(v),
            Err(Error::Storage(_)) => None,
            Err(e) => panic!("unexpected {e:?}"),
        }
    }
    fn admit(&mut self, id: u64, outcome: u64) {
        self.configure(outcome);
        let result = self.runtime().admit(steer(&id.to_string()));
        if self.observe(result).is_some() {
            self.receipts.insert(id);
        }
    }
    fn claim(&mut self, outcome: u64) {
        self.configure(outcome);
        let result = self.runtime().claim();
        if let Some(o) = self.observe(result) {
            self.owner = Some(o);
            self.owned = true;
        }
    }
    fn successor(&mut self, outcome: u64) {
        self.configure(outcome);
        let result = self.owner.as_mut().unwrap().start_successor();
        if let Some(v) = self.observe(result) {
            assert!(v);
        }
    }
    fn model(&mut self, outcome: u64) {
        self.configure(outcome);
        let result = self.owner.as_ref().unwrap().advance();
        if let Some(e) = self.observe(result) {
            assert!(matches!(e, Effect::Model { .. }));
        }
    }
    fn model_answer(&mut self, outcome: u64, late: bool) {
        let s = self.runtime().snapshot().unwrap();
        let operation = s
            .events
            .iter()
            .rev()
            .find_map(|e| match &e.kind {
                EventKind::ModelIntent { operation, .. } => Some(operation.clone()),
                _ => None,
            })
            .unwrap();
        self.configure(outcome);
        let result = self
            .runtime()
            .transaction(|s| s.model_result(&operation, answer(&[4])));
        if self.observe(result).is_some() {
            assert_eq!(self.memory != s, !late);
        }
    }
    fn authorize(&mut self, outcome: u64) {
        self.configure(outcome);
        let token = self.owner.as_ref().unwrap().token();
        let result = self.runtime().transaction(|s| s.authorize_call(token, 0));
        if let Some(e) = self.observe(result) {
            assert!(matches!(e, Some(Effect::Authorize { .. })));
        }
    }
    fn grant(&mut self, outcome: u64) {
        let s = self.runtime().snapshot().unwrap();
        let t = &s.tools[0];
        let g = Grant {
            host: Default::default(),
            authorization: t.authorization.clone().unwrap(),
            policy_revision: s.policy_revision.clone(),
            run: s.run,
            round: t.round,
            epoch: t.epoch,
            scope: s.scope.clone(),
            call: t.call.clone(),
            effect: EffectClass::NonIdempotent,
            parallel: false,
        };
        self.configure(outcome);
        let result = self.runtime().transaction(|s| s.authorize(g));
        if let Some(v) = self.observe(result) {
            assert!(v);
        }
    }
    fn reserve(&mut self, outcome: u64) {
        self.configure(outcome);
        let token = self.owner.as_ref().unwrap().token();
        let result = self.runtime().transaction(|s| s.reserve_call(token, 0));
        if let Some(e) = self.observe(result) {
            assert!(matches!(e, Some(Effect::Execute(_))));
        }
    }
    fn crash(&mut self) {
        self.journal.lock().unwrap().dead = true;
        drop(self.owner.take());
        self.runtime = None;
    }
    fn reopen(&mut self) {
        self.journal.lock().unwrap().dead = true;
        drop(self.owner.take());
        self.runtime = None;
        let disk = {
            let mut j = self.journal.lock().unwrap();
            j.dead = false;
            j.outcome = 1;
            j.disk.clone()
        };
        let r = Runtime::open(disk, Box::new(FaultStore(self.journal.clone()))).unwrap();
        self.memory = r.snapshot().unwrap();
        self.runtime = Some(r);
        self.owned = false;
        self.fenced = false;
        self.reopens += 1;
    }
}
impl State<UnknownDriver> for Projection {
    fn from_driver(d: &UnknownDriver) -> Result<Self> {
        let j = d.journal.lock().unwrap();
        let successors = j
            .saved
            .iter()
            .filter(|(b, a)| b.run != a.run)
            .map(|(b, _)| {
                let close = b
                    .events
                    .iter()
                    .rposition(|e| e.run == b.run && matches!(e.kind, EventKind::Finished(_)))
                    .unwrap();
                b.events[close + 1..]
                    .iter()
                    .any(|e| matches!(&e.kind,EventKind::Accepted{id,..} if id.0=="3"))
            })
            .collect();
        let contexts = j
            .saved
            .iter()
            .filter(|(b, a)| {
                a.events[b.events.len()..]
                    .iter()
                    .any(|e| matches!(e.kind, EventKind::ModelIntent { .. }))
            })
            .map(|(_, a)| transcript(a))
            .collect();
        let dispatches = j
            .disk
            .events
            .iter()
            .filter_map(|e| match &e.kind {
                EventKind::ToolIntent { operation: op, .. } => Some(operation(&j.disk, op)),
                _ => None,
            })
            .collect();
        Ok(Self {
            k: Kernel {
                disk: image(&j.disk),
                memory: image(&d.memory),
                alive: d.runtime.is_some(),
                fenced: d.fenced,
                owned: d.owned,
                reopens: d.reopens,
            },
            g: Ghost {
                successors,
                dispatches,
                contexts,
                receipts: d.receipts.clone(),
            },
        })
    }
}
impl Driver for UnknownDriver {
    type State = Projection;
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> Result {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(step.action_taken.clone())
            .or_default() += 1;
        switch!(step {
            init=>self.reset(),
            // A seed of the model. The real calls of its seed test make it.
            initSucceeded=>self.seed(false,false),
            initAnswered=>self.seed(true,false),
            initPrepared=>self.seed(true,true),
            Admit(id:u64,outcome:u64)=>self.admit(id,outcome),
            Claim(outcome:u64)=>self.claim(outcome),
            Successor(outcome:u64)=>self.successor(outcome),
            TrySuccessor=>{
                self.configure(1);
                let before=self.runtime().snapshot()?;
                assert!(!self.owner.as_mut().unwrap().start_successor()?);
                assert_eq!(self.runtime().snapshot()?,before);
            },
            RequestModel(outcome:u64)=>self.model(outcome),
            ModelAnswer(outcome:u64)=>self.model_answer(outcome,false),
            AuthorizeNext(outcome:u64)=>self.authorize(outcome),
            GrantNext(outcome:u64)=>self.grant(outcome),
            ReserveNext(outcome:u64)=>self.reserve(outcome),
            LateModelAnswer=>self.model_answer(1,true),
            Crash=>self.crash(),Reopen=>self.reopen(),Idle=>{}
        })
    }
}
/// Each action that `unknown_successor_fixed` can take. Each one has a
/// minimum of 10 in the sum of the fixed corpora. Only a fault module can
/// take `ProjectWithoutSuccessor`.
const ACTIONS: [&str; 13] = [
    "Admit",
    "Successor",
    "TrySuccessor",
    "RequestModel",
    "ModelAnswer",
    "AuthorizeNext",
    "GrantNext",
    "ReserveNext",
    "Crash",
    "Reopen",
    "Claim",
    "LateModelAnswer",
    "Idle",
];
/// The initial states of the fixed corpora: `init`, and the seeds of the
/// model. `ReserveNext` is 7 steps from `init`, and the corpus from `init`
/// does not take it. The corpora from the seeds take it. A fixed run of this
/// model has no record of its actions, so `Corpus::tests` cannot replay it.
const INITIAL: [&str; 4] = ["init", "initSucceeded", "initAnswered", "initPrepared"];

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_unknown_successor() -> Result {
    let corpus = |init| Corpus {
        name: "unknown_successor",
        spec: corpus::spec("specs/kernel/unknown_successor.qnt"),
        main: "unknown_successor_fixed",
        init,
        step: "step",
        max_steps: 40,
    };
    let counts: Counts = Default::default();
    let driver = || UnknownDriver {
        counts: counts.clone(),
        ..UnknownDriver::default()
    };
    let mut total: BTreeMap<String, u64> = BTreeMap::new();
    for init in INITIAL {
        counts.lock().unwrap().clear();
        corpus(init).fixed(init, driver(), 256)?;
        let name = format!("unknown_successor {init}");
        for (action, count) in corpus::fixed_counts(&name, &counts, init, 256) {
            *total.entry(action).or_default() += count;
        }
    }
    corpus::at_least("unknown_successor", &total, &ACTIONS, 10);
    corpus("init").explore(UnknownDriver::default, 256)
}

#[test]
fn composition_acknowledgment_two_restarts_and_new_dispatch() {
    let mut d = UnknownDriver::default();
    d.admit(3, 1);
    d.crash();
    d.reopen();
    d.claim(1);
    d.successor(2); // The atomic commit succeeds, its answer is lost.
    d.reopen();
    d.claim(1);
    d.model(1);
    let s = Projection::from_driver(&d).unwrap();
    assert_eq!(s.g.receipts, BTreeSet::from([3]));
    assert_eq!(s.g.successors, vec![true]);
    assert_eq!(
        s.k.disk
            .archive
            .iter()
            .map(|r| r.dispatch)
            .collect::<Vec<_>>(),
        vec![77, 102, 103]
    );
    assert_eq!(s.g.contexts.len(), 1);
    assert_eq!(
        s.g.contexts[0]
            .iter()
            .map(|e| e.kind.as_str())
            .collect::<Vec<_>>(),
        vec!["batch", "real", "unknown", "not-run", "message", "message"]
    );
    d.model_answer(1, false);
    d.authorize(1);
    d.grant(1);
    d.reserve(1);
    assert_eq!(
        Projection::from_driver(&d).unwrap().g.dispatches,
        vec![77, 101, 102, 103, 201]
    );
}

/// The steps of the fixed run `nestedListTest` of the model. The successor
/// writes the result message of call 2 with the list of its nested calls:
/// the call 2.1, with an unknown end. The fault module
/// `unknown_successor_drop_list` has the old rule, in which only the commit
/// of a pair wrote the list. The replay of the model compares the list in
/// each state of each explored trace. This test does not depend on the
/// traces that the replay explores.
#[test]
fn the_successor_writes_the_list_of_the_nested_calls() {
    let results = |d: &UnknownDriver| -> Vec<(u64, Vec<Listed>)> {
        let disk = Projection::from_driver(d).unwrap().k.disk;
        let is_result = |e: &Entry| ["real", "unknown", "not-run"].contains(&e.kind.as_str());
        let results = disk.transcript.into_iter().filter(is_result);
        results.map(|e| (e.id, e.nested)).collect()
    };
    let expected = || {
        let unknown = Listed {
            call: 21,
            end: "uncertain".into(),
        };
        vec![(1, vec![]), (2, vec![unknown]), (3, vec![])]
    };
    let mut d = UnknownDriver::default();
    d.admit(3, 1);
    assert_eq!(results(&d), vec![]);
    d.successor(1);
    assert_eq!(results(&d), expected());
    // The successor removed the nested records. The list is in the message.
    assert!(d.memory.nested.iter().next().is_none());
    d.crash();
    d.reopen();
    d.claim(1);
    d.model(1);
    assert_eq!(results(&d), expected());
}

#[test]
fn composition_reopen_retires_model_answer() {
    let mut d = UnknownDriver::default();
    d.admit(3, 1);
    d.successor(1);
    d.model(1);
    d.crash();
    d.reopen();
    d.model_answer(1, true);
    assert_eq!(
        Projection::from_driver(&d).unwrap().k.disk.next_tool,
        "abandoned"
    );
}
