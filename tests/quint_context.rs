//! Real Runtime transactions and committed observations, not a second reducer.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{switch, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::*,
    context::*,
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
fn ticket(o: &OperationId) -> Ticket {
    Ticket {
        owner: o.owner,
        run_id: o.run,
        operation: o.sequence,
    }
}
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Request {
    ticket: Ticket,
    length: usize,
    frontier: usize,
    overflow: bool,
    start: usize,
    summary: u64,
    finishing: bool,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct View {
    cut: usize,
    kind: u64,
    summary: u64,
    stamp: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Kernel {
    owner: u64,
    operation: u64,
    phase: String,
    active: Request,
    transcript: Vec<u64>,
    frontier: usize,
    view: View,
    durable: View,
    prepared: bool,
    preparations_started: u64,
    overflow_used: u32,
    needs_overflow: bool,
    accepted: bool,
    applied: bool,
    cancelled: bool,
    model_context: Vec<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct Summary {
    ticket: Ticket,
    start: usize,
    cut: usize,
    summary: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Answer {
    supplied: Request,
    expected: Request,
    length: usize,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Cut {
    before: usize,
    after: usize,
    frontier: usize,
    transcript: Vec<u64>,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Growth {
    before: Vec<u64>,
    after: Vec<u64>,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ghost {
    requests: BTreeSet<Request>,
    answers: Vec<Answer>,
    cuts: Vec<Cut>,
    growth: Vec<Growth>,
    contexts: Vec<Vec<u64>>,
    summaries: BTreeSet<Summary>,
    overflow_counts: Vec<u32>,
    overflow_current: u32,
    preparation_counts: Vec<u64>,
    preparation_current: u64,
    fallback_expired: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Projection {
    #[serde(
        rename = "context_trace::context_protocol::k",
        alias = "context_protocol::k"
    )]
    k: Kernel,
    #[serde(
        rename = "context_trace::context_protocol::g",
        alias = "context_protocol::g"
    )]
    g: Ghost,
    #[serde(
        rename = "context_trace::context_protocol::persisted",
        alias = "context_protocol::persisted"
    )]
    persisted: BTreeSet<Summary>,
}
#[derive(Clone, Default)]
struct Invocation {
    kind: &'static str,
    request: Option<ContextRequest>,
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
            return Err(Error::Storage("crash".into()));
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
fn msg(token: u64) -> Message {
    let role = match token {
        2 | 4 | 6 => Role::Assistant,
        3 => Role::Tool,
        7 => Role::System,
        _ => Role::User,
    };
    let content = match token {
        2 => Content::ToolCall(Call {
            id: Id("call".into()),
            name: "unused".into(),
            arguments: Arguments::Complete(json!({})),
            metadata: Default::default(),
        }),
        3 => Content::ToolResult {
            call: Id("call".into()),
            value: json!("read"),
            error: false,
        },
        _ => Content::Text(format!("token-{token}")),
    };
    Message {
        id: Id("wire-id-can-repeat".into()),
        role,
        content: vec![content],
        metadata: [("token".into(), json!(token))].into(),
    }
}
fn summary(id: u64) -> Vec<Message> {
    let mut m = msg(8);
    m.metadata.insert("summary".into(), json!(id));
    vec![m]
}
fn summary_id<'a>(ms: impl IntoIterator<Item = &'a Message>) -> u64 {
    ms.into_iter()
        .next()
        .map_or(0, |m| m.metadata["summary"].as_u64().unwrap())
}
fn tokens(ms: &sawyer_runtime::records::Records<Message>) -> Vec<u64> {
    ms.iter()
        .map(|m| {
            m.metadata.get("token").map_or_else(
                || {
                    assert!(matches!(m.content[0], Content::ToolResult { .. }));
                    3
                },
                |v| v.as_u64().unwrap(),
            )
        })
        .collect()
}
fn request(r: &ContextRequest) -> Request {
    Request {
        ticket: ticket(&r.operation),
        length: r.length,
        frontier: r.frontier,
        overflow: r.overflow,
        start: r.start,
        summary: summary_id(&r.summary),
        finishing: r.finishing,
    }
}
fn view(v: &ContextView) -> View {
    View {
        cut: v.cut,
        kind: match v.kind {
            ViewKind::Unchanged => 0,
            ViewKind::Compacted => 1,
            ViewKind::RequestOnly => 2,
            _ => panic!("unexpected view kind"),
        },
        summary: summary_id(&v.summary),
        stamp: v.stamp,
    }
}
struct ContextDriver {
    runtime: Runtime,
    owner: Option<Owner>,
    journal: Arc<Mutex<Journal>>,
    persisted: BTreeSet<Summary>,
    counts: Arc<Mutex<BTreeMap<String, usize>>>,
}
impl ContextDriver {
    fn new(unread: bool) -> Self {
        let journal = Arc::new(Mutex::new(Journal::default()));
        let ts = if unread {
            vec![1, 4, 2, 3]
        } else {
            vec![1, 2, 3, 4]
        };
        let mut s = Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            ts.into_iter().map(msg).collect::<Vec<_>>(),
            Limits {
                model_retries: 1,
                ..Limits::default()
            },
        );
        s.configure_context(vec![msg(7)], 1).unwrap();
        let runtime = Runtime::open(s, Box::new(AtomicStore(journal.clone()))).unwrap();
        let owner = Some(runtime.claim().unwrap());
        Self {
            runtime,
            owner,
            journal,
            persisted: BTreeSet::new(),
            counts: Default::default(),
        }
    }
    fn observe(&self, kind: &'static str, request: Option<ContextRequest>) {
        self.journal.lock().unwrap().invocation = Invocation { kind, request };
    }
    fn advance(&self, kind: &'static str) -> Result {
        self.observe(kind, None);
        self.owner.as_ref().unwrap().advance()?;
        Ok(())
    }
    fn find_request(&self, r: &Request) -> Result<ContextRequest> {
        self.runtime
            .snapshot()?
            .events
            .iter()
            .find_map(|e| match &e.kind {
                EventKind::ContextIntent { request: old } if request(old) == *r => {
                    Some(old.clone())
                }
                _ => None,
            })
            .ok_or_else(|| anyhow::anyhow!("unpublished context ticket"))
    }
    fn current_model(&self) -> Result<OperationId> {
        match self.runtime.snapshot()?.phase {
            Phase::Model { operation, .. } => Ok(operation),
            _ => anyhow::bail!("no model"),
        }
    }
    fn admit(&self, cancel: bool) -> Result {
        self.observe("admit", None);
        self.runtime.admit(AdmittedControl {
            id: Id(if cancel { "cancel" } else { "steer" }.into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            kind: if cancel {
                ControlKind::Cancel
            } else {
                ControlKind::Steer(msg(5).into())
            },
        })?;
        Ok(())
    }
    fn answer(&self, r: Request, cut: usize, kind: u64, id: u64, start: usize) -> Result {
        let r = self.find_request(&r)?;
        self.observe("answer", Some(r.clone()));
        let answer = match kind {
            0 => ContextAnswer::Unchanged,
            1 => ContextAnswer::Compacted {
                start,
                cut,
                summary: summary(id),
            },
            2 => ContextAnswer::RequestOnly { cut },
            _ => anyhow::bail!("kind"),
        };
        // Unchanged has no cut in the Rust API: an invalid proposed cut is
        // rejected before invocation, rather than manufacturing another answer.
        if kind == 0 && cut != self.runtime.snapshot()?.context.unwrap().view.cut {
            return Ok(());
        }
        let accepted = self.runtime.transaction(|s| s.context_result(&r, answer))?;
        if accepted && kind == 0 {
            *self
                .counts
                .lock()
                .unwrap()
                .entry("acceptedUnchanged".into())
                .or_default() += 1;
        }
        Ok(())
    }
    fn fail(&self, r: Request, keep: bool) -> Result {
        let r = self.find_request(&r)?;
        self.observe("failure", Some(r.clone()));
        self.runtime
            .transaction(|s| s.context_failure(&r, "preparation failed".into(), keep))?;
        Ok(())
    }
    fn model_answer(&self, tools: bool) -> Result {
        let op = self.current_model()?;
        self.observe("model_answer", None);
        self.runtime.transaction(|s| {
            s.model_result(
                &op,
                ModelResult {
                    message: msg(if tools { 2 } else { 6 }),
                    truncated: tools,
                    usage: json!({}),
                },
            )
        })?;
        Ok(())
    }
    fn overflow(&self) -> Result {
        let op = self.current_model()?;
        self.observe("overflow", None);
        self.runtime.transaction(|s| {
            s.model_overflow(
                &op,
                ModelFailure {
                    message: "overflow".into(),
                    transient: false,
                    output_started: false,
                    partial: None,
                    reset_supported: false,
                    retry_after_ms: 0,
                },
            )
        })?;
        Ok(())
    }
    fn restart(&mut self) -> Result {
        self.observe("restart", None);
        self.journal.lock().unwrap().dead = true;
        drop(self.owner.take());
        let image = self.journal.lock().unwrap().image.clone();
        self.journal.lock().unwrap().dead = false;
        self.runtime = Runtime::open(
            serde_json::from_slice(&image)?,
            Box::new(AtomicStore(self.journal.clone())),
        )?;
        self.owner = Some(self.runtime.claim()?);
        Ok(())
    }
}
impl Default for ContextDriver {
    fn default() -> Self {
        Self::new(false)
    }
}
impl State<ContextDriver> for Projection {
    fn from_driver(d: &ContextDriver) -> Result<Self> {
        let s = d.runtime.snapshot()?;
        let c = s.context.as_ref().unwrap();
        let mut g = Ghost::default();
        for saved in &d.journal.lock().unwrap().saved {
            let Saved {
                before,
                after,
                invocation,
            } = saved;
            let bc = before.context.as_ref().unwrap();
            let ac = after.context.as_ref().unwrap();
            if before.messages != after.messages
                || after
                    .events
                    .iter()
                    .skip(before.events.len())
                    .any(|e| matches!(e.kind, EventKind::ModelIntent { .. }))
            {
                g.growth.push(Growth {
                    before: tokens(&before.messages),
                    after: tokens(&after.messages),
                });
            }
            if before != after {
                match invocation.kind {
                    "restart" | "overflow" => g.fallback_expired = true,
                    _ => {}
                }
            }
            for e in after.events.iter().skip(before.events.len()) {
                match &e.kind {
                    EventKind::ContextIntent { request: r } => {
                        g.requests.insert(request(r));
                        g.preparation_current += 1;
                        g.preparation_counts.push(g.preparation_current);
                        if r.overflow {
                            g.overflow_current += 1;
                            g.overflow_counts.push(g.overflow_current);
                        }
                        g.fallback_expired = false;
                    }
                    EventKind::ContextResult { request: r, answer } => {
                        g.answers.push(Answer {
                            supplied: request(invocation.request.as_ref().unwrap()),
                            expected: request(bc.active.as_ref().unwrap()),
                            length: before.messages.len(),
                        });
                        g.cuts.push(Cut {
                            before: bc.view.cut,
                            after: ac.view.cut,
                            frontier: bc.frontier,
                            transcript: tokens(&before.messages),
                        });
                        if let ContextAnswer::Compacted {
                            start,
                            cut,
                            summary: ms,
                        } = answer
                        {
                            g.summaries.insert(Summary {
                                ticket: ticket(&r.operation),
                                start: *start,
                                cut: *cut,
                                summary: summary_id(ms),
                            });
                        }
                        g.fallback_expired = false;
                    }
                    EventKind::ContextFailed { .. } => {
                        g.answers.push(Answer {
                            supplied: request(invocation.request.as_ref().unwrap()),
                            expected: request(bc.active.as_ref().unwrap()),
                            length: before.messages.len(),
                        });
                        g.fallback_expired = true;
                    }
                    EventKind::ModelIntent { .. } => {
                        g.contexts.push(tokens(after.model_context()));
                        g.fallback_expired = true;
                    }
                    EventKind::ModelResult { .. } => {
                        g.preparation_current = 0;
                        g.overflow_current = 0;
                        g.fallback_expired = true;
                    }
                    _ => {}
                }
            }
        }
        let active = if let Some(r) = &c.active {
            request(r)
        } else if let Phase::Model { operation, .. } = &s.phase {
            Request {
                ticket: ticket(operation),
                length: s.messages.len(),
                ..Request::default()
            }
        } else {
            Request::default()
        };
        let phase = if c.active.is_some() {
            "preparing"
        } else {
            match s.phase {
                Phase::Ready => "ready",
                Phase::Model { .. } => "model",
                Phase::Tools => "tools",
                Phase::Finishing => "finishing",
                Phase::Terminal(Terminal::Budget) => "budget",
                Phase::Terminal(Terminal::Cancelled) => "closed",
                Phase::Terminal(Terminal::Completed) => "completed",
                Phase::Terminal(Terminal::Failed(_)) => "failed",
                Phase::ModelFailed { .. } => {
                    anyhow::bail!("partial stream excluded from context model")
                }
                _ => anyhow::bail!("unexpected phase"),
            }
        };
        Ok(Self {
            k: Kernel {
                owner: s.owner_generation,
                operation: s.next_operation,
                phase: phase.into(),
                active,
                transcript: tokens(&s.messages),
                frontier: c.frontier,
                view: view(&c.view),
                durable: view(&c.durable),
                prepared: c.prepared,
                preparations_started: c.preparations_started,
                overflow_used: c.overflow_used,
                needs_overflow: c.needs_overflow,
                accepted: s.controls.iter().any(|c| c.id.0 == "steer"),
                applied: s.controls.iter().any(|c| c.id.0 == "steer" && c.applied),
                cancelled: s.cancel_requested,
                model_context: tokens(&c.model_request),
            },
            g,
            persisted: d.persisted.clone(),
        })
    }
}
impl Driver for ContextDriver {
    type State = Projection;
    fn config() -> quint_connect::Config {
        quint_connect::Config {
            state: &[],
            nondet: &["taken"],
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
            traceInit(unread:bool)=>{let counts=self.counts.clone();*self=Self::new(unread);self.counts=counts;},
            TAdmit=>self.admit(false)?, TCancel=>self.admit(true)?,
            TPrepare=>self.advance("prepare")?,
            TContextAnswer(request:Request,cut:usize,kind:u64,summary:u64,start:usize)=>self.answer(request,cut,kind,summary,start)?,
            TPreparationFailure(request:Request,continueOnFailure:bool)=>self.fail(request,continueOnFailure)?,
            TModel=>self.advance("model")?,TModelAnswer(withTools:bool)=>self.model_answer(withTools)?,
            TOverflow=>self.overflow()?,TCrash=>self.restart()?,
            TFinish=>self.advance("finish")?,TCloseCancelled=>self.advance("cancel_close")?,
            TPersist(record:Summary)=>{let real=Projection::from_driver(self)?.g.summaries.get(&record).cloned().ok_or_else(||anyhow::anyhow!("uncommitted summary"))?;self.persisted.insert(real);},
            TIdle=>{}
        })
    }
}
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_context() -> Result {
    use quint_connect::runner::{run_test, Config, RunConfig, TestConfig};
    let spec = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/specs/kernel/context_trace.qnt"
    )
    .to_string();
    let counts: Arc<Mutex<BTreeMap<String, usize>>> = Default::default();
    let seed =
        std::env::var("QUINT_SEED").unwrap_or_else(|_| quint_connect::runner::gen_random_seed());
    for current in ["1".to_string(), seed].into_iter().collect::<BTreeSet<_>>() {
        let driver = ContextDriver {
            counts: if current == "1" {
                counts.clone()
            } else {
                Default::default()
            },
            ..Default::default()
        };
        run_test(
            driver,
            Config {
                test_name: format!("context/{current}"),
                gen_config: RunConfig {
                    spec: spec.clone(),
                    main: Some("context_trace".into()),
                    init: Some("traceInit".into()),
                    step: Some("traceStep".into()),
                    max_samples: Some(256),
                    max_steps: Some(40),
                    seed: current,
                },
            },
        )?;
    }
    for test in TESTS {
        let driver = ContextDriver {
            counts: counts.clone(),
            ..Default::default()
        };
        run_test(
            driver,
            Config {
                test_name: format!("context/{test}"),
                gen_config: TestConfig {
                    spec: spec.clone(),
                    main: Some("context_trace".into()),
                    test: (*test).into(),
                    max_samples: Some(1),
                    seed: "1".into(),
                },
            },
        )?;
    }
    let fixed = counts.lock().unwrap();
    eprintln!("context fixed seed=1 counts={fixed:?}");
    assert_eq!(fixed.get("traceInit"), Some(&275));
    assert!(
        fixed.get("acceptedUnchanged").copied().unwrap_or(0) >= 20,
        "normal accepted context answers missing"
    );
    for action in [
        "TAdmit",
        "TCancel",
        "TPrepare",
        "TContextAnswer",
        "TPreparationFailure",
        "TModel",
        "TModelAnswer",
        "TOverflow",
        "TCrash",
        "TFinish",
        "TCloseCancelled",
        "TPersist",
        "TIdle",
    ] {
        assert!(
            fixed.get(action).copied().unwrap_or(0) > 0,
            "missing action {action}"
        );
    }
    for action in [
        "TPrepare",
        "TContextAnswer",
        "TModel",
        "TModelAnswer",
        "TPersist",
        "TOverflow",
        "TPreparationFailure",
        "TCloseCancelled",
        "TFinish",
    ] {
        assert!(
            fixed.get(action).copied().unwrap_or(0) >= 20,
            "insufficient fixed context coverage: {action}"
        );
    }
    Ok(())
}
const TESTS: &[&str] = &[
    "refine_staleAnswerTest",
    "refine_unreadCutTest",
    "refine_pairCutTest",
    "refine_admittedDuringPreparationTest",
    "refine_fallbackRestartTest",
    "refine_overflowRestartTest",
    "refine_cancelledPreparationTest",
    "refine_committedSummaryTest",
    "refine_fallbackOneRequestTest",
    "refine_summaryGapTest",
    "refine_failureUsesDurableTest",
    "refine_failureIsFatalTest",
    "refine_oldFailureTest",
    "refine_unreadToolResultTest",
    "refine_controlInLaterRequestTest",
    "refine_toolRoundPreparationTest",
    "refine_completedModelTest",
    "refine_preparationRestartTest",
    "refine_droppedControlTest",
];
