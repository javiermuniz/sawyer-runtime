//! Presentation over the model's fact domain, not execution or scheduling.
//! Producer actions change test-owned facts; they never inspect expected model
//! state. Every output decision calls the production reducer. Real-runner
//! projection properties separately connect these facts to reachable states.
use super::{
    facts::{Disposition, Facts, ToolFact},
    *,
};
use crate::{controller::render_tool, AgentEvent};
use quint_connect::{quint_run, quint_test, switch, Config, Driver, Result, State, Step};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Emitted {
    generation: u64,
    call: i64,
    kind: String,
    began: bool,
    uncertain: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Ghost {
    output: Vec<Emitted>,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Offered {
    start: i64,
    #[serde(rename = "finalCall")]
    final_call: i64,
    progress: BTreeSet<usize>,
    error: bool,
    end: u8,
}
impl Default for Offered {
    fn default() -> Self {
        Self {
            start: -1,
            final_call: -1,
            progress: BTreeSet::new(),
            error: false,
            end: 0,
        }
    }
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Spec {
    #[serde(
        rename = "host_presentation_fixed::host_presentation_protocol::g",
        alias = "host_presentation_trace_fixed::host_presentation_protocol::g"
    )]
    g: Ghost,
    #[serde(
        rename = "host_presentation_fixed::host_presentation_protocol::offered",
        alias = "host_presentation_trace_fixed::host_presentation_protocol::offered"
    )]
    offered: Offered,
}
struct PresentationDriver {
    facts: Facts,
    observer: Option<PresentationState>,
    generation: u64,
    sequential: bool,
    output: Vec<Emitted>,
    traces: usize,
    completed: usize,
    label: &'static str,
}
impl PresentationDriver {
    fn new() -> Self {
        Self {
            facts: Facts {
                lane: Id("model-facts".into()),
                run: 1,
                owner: 1,
                rounds: 0,
                terminal: false,
                messages: 0,
                events: 0,
                tools: vec![],
            },
            observer: None,
            generation: 0,
            sequential: false,
            output: vec![],
            traces: 0,
            completed: 0,
            label: "presentation",
        }
    }
    fn named(label: &'static str) -> Self {
        let mut d = Self::new();
        d.label = label;
        d
    }
    fn complete_rounds(&self) -> usize {
        self.output
            .iter()
            .filter(|event| {
                event.kind == "agent_end"
                    && self
                        .output
                        .iter()
                        .filter(|e| e.generation == event.generation && e.kind == "message")
                        .count()
                        == 3
            })
            .count()
    }
    fn offered(&self) -> Result<Offered> {
        let Some(p) = &self.observer else {
            return Ok(Offered::default());
        };
        let cp = self.facts.checkpoint();
        let mode = self.mode();
        // Each query has its own clone: probing one output must not enable another.
        let start = p
            .clone()
            .next_start(&cp, mode)?
            .map_or(-1, |at| at.index as i64);
        let final_call = p
            .clone()
            .next_final(&cp, mode)?
            .map_or(-1, |at| at.index as i64);
        let mut progress = BTreeSet::new();
        for i in 0..cp.tools.len() {
            let mut probe = p.clone();
            probe.observe(&cp)?;
            if probe.accepts_progress_at(&cp, i, mode) {
                progress.insert(i);
            }
        }
        let error = p.clone().report_error(&cp)?;
        let end = match p.clone().end(&cp)? {
            None => 0,
            Some(false) => 1,
            Some(true) => 2,
        };
        Ok(Offered {
            start,
            final_call,
            progress,
            error,
            end,
        })
    }
    fn mode(&self) -> ToolExecutionMode {
        if self.sequential {
            ToolExecutionMode::Sequential
        } else {
            ToolExecutionMode::Parallel
        }
    }
    fn assistant(&mut self, sequential: bool) {
        self.sequential = sequential;
        self.facts.rounds = 1;
        self.facts.messages += 1;
        self.facts.tools = (0..3)
            .map(|_| ToolFact {
                round: 1,
                state: Disposition::Pending,
                execution: None,
            })
            .collect();
    }
    fn reserve(&mut self, last: usize) {
        for (i, tool) in self.facts.tools.iter_mut().enumerate().take(last + 1) {
            if tool.state == Disposition::Pending {
                tool.state = Disposition::Running;
                tool.execution = Some(OperationId {
                    lane: self.facts.lane.clone(),
                    owner: 1,
                    run: self.facts.run,
                    sequence: i as u64 + 1,
                });
            }
        }
    }
    fn bind(&mut self) {
        self.generation += 1;
        self.observer = Some(PresentationState::bind(&self.facts.checkpoint()));
    }
    fn seed(&mut self, seed: usize) {
        self.completed += self.complete_rounds();
        self.traces += 1;
        let mut fresh = Self::new();
        std::mem::swap(&mut self.facts, &mut fresh.facts);
        self.observer = None;
        self.generation = 0;
        self.sequential = false;
        self.output.clear();
        if seed == 0 {
            return;
        }
        self.assistant(seed == 2 || seed == 3);
        if seed == 1 || seed == 2 {
            self.bind();
        }
        if seed == 3 || seed == 4 {
            self.reserve(usize::from(seed == 4));
            self.facts.tools[0].state = Disposition::Done;
        }
        if seed == 4 {
            self.facts.tools[1].state = Disposition::Uncertain;
            self.facts.tools[2].state = Disposition::Suppressed;
            self.facts.terminal = true;
            self.generation = 1;
        }
    }
    fn emit(&mut self, call: i64, kind: &str) {
        self.output.push(Emitted {
            generation: self.generation,
            call,
            kind: kind.into(),
            began: self.observer.as_ref().unwrap().began(),
            uncertain: call >= 0
                && self
                    .facts
                    .tools
                    .get(call as usize)
                    .is_some_and(|t| t.state == Disposition::Uncertain),
        });
    }
    fn act(&mut self, step: &Step) -> Result {
        switch!(step {
            init=>self.seed(0),initParallel=>self.seed(1),initSequential=>self.seed(2),initResume=>self.seed(3),initUnpaired=>self.seed(4),
            Bind=>self.bind(),
            CommitAssistant(sequential:bool)=>self.assistant(sequential),
            Reserve(c:usize)=>self.reserve(c),
            Announce(c:usize)=>{
                let cp=self.facts.checkpoint();let mode=self.mode();
                let at=self.observer.as_mut().unwrap().next_start(&cp,mode)?.unwrap();assert_eq!(at.index,c);
                assert!(matches!(render_tool::start(&cp, at).unwrap(), AgentEvent::ToolExecutionStart { .. }));
                self.emit(c as i64,"start");
            },
            Progress(c:usize)=>{
                let cp=self.facts.checkpoint();let mode=self.mode();let p=self.observer.as_mut().unwrap();
                p.observe(&cp)?;assert!(p.accepts_progress_at(&cp,c,mode));
            },
            // Ready producer data has not changed any committed observation.
            ProposeFinal(c:usize)=>{let _=c;},
            CommitFinal(c:usize)=>{self.facts.tools[c].state=Disposition::Done;},
            FailCommit(c:usize)=>{let _=c;
                if let Some(p)=&mut self.observer {p.fail();}
            },
            Suppress(c:usize)=>{self.facts.tools[c].state=Disposition::Suppressed;},
            MarkUncertain(c:usize)=>{self.facts.tools[c].state=Disposition::Uncertain;},
            Pair=>{self.facts.messages+=3;self.facts.terminal=true;},
            Cancel=>{
                for tool in &mut self.facts.tools {if tool.state==Disposition::Pending {tool.state=Disposition::Suppressed;}}
                self.facts.terminal=true;
            },
            Publish(c:usize)=>{
                let cp=self.facts.checkpoint();let mode=self.mode();
                let at=self.observer.as_mut().unwrap().next_final(&cp,mode)?.unwrap();assert_eq!(at.index,c);
                let mut cursor = render_tool::ToolFinal::new(&cp, at).unwrap();
                let kind = match cursor.next().unwrap().unwrap() {
                    AgentEvent::ToolExecutionSkipped { .. } => "skip",
                    AgentEvent::ToolExecutionEnd { .. } => "end",
                    other => panic!("unexpected tool final: {other:?}"),
                };
                self.emit(c as i64,kind);
                assert!(matches!(cursor.next().unwrap(), Some(AgentEvent::MessageStart { .. })));
                assert!(matches!(cursor.next().unwrap(), Some(AgentEvent::MessageEnd { .. })));
                assert!(cursor.next().unwrap().is_none());
                self.emit(c as i64,"message");
            },
            ReportError=>{
                assert!(self.observer.as_mut().unwrap().report_error(&self.facts.checkpoint())?);self.emit(-1,"run_error");
            },
            End=>{
                if self.observer.as_mut().unwrap().end(&self.facts.checkpoint())?.unwrap() {self.emit(-1,"agent_end");}
            },
            DropObserver=>{self.observer=None;},
            PairAtSuccessor=>{
                self.facts.run=2;self.facts.rounds=0;self.facts.terminal=false;self.facts.messages+=3;self.facts.tools.clear();
            },
            CompleteEmptySuccessor=>{self.facts.terminal=true;},
        })
    }
}
impl State<PresentationDriver> for Spec {
    fn from_driver(d: &PresentationDriver) -> Result<Self> {
        Ok(Self {
            g: Ghost {
                output: d.output.clone(),
            },
            offered: d.offered()?,
        })
    }
}
impl Drop for PresentationDriver {
    fn drop(&mut self) {
        if self.traces > 0 {
            println!(
                "presentation coverage {}: traces={} complete_round_ends={}",
                self.label,
                self.traces,
                self.completed + self.complete_rounds()
            );
        }
    }
}
impl Driver for PresentationDriver {
    type State = Spec;
    fn step(&mut self, step: &Step) -> Result {
        self.act(step)?;
        self.facts.checkpoint().validate()?;
        Ok(())
    }
}
#[quint_run(
    spec = "../../specs/host/presentation.qnt",
    main = "host_presentation_fixed",
    max_samples = 500,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_host_presentation() -> impl Driver {
    PresentationDriver::named("random")
}
#[quint_run(
    spec = "../../specs/host/presentation.qnt",
    main = "host_presentation_fixed",
    init = "initParallel",
    max_samples = 500,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_host_presentation_parallel() -> impl Driver {
    PresentationDriver::named("random_parallel")
}
#[quint_run(
    spec = "../../specs/host/presentation.qnt",
    main = "host_presentation_fixed",
    init = "initSequential",
    max_samples = 500,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_host_presentation_sequential() -> impl Driver {
    PresentationDriver::named("random_sequential")
}
#[quint_run(
    spec = "../../specs/host/presentation.qnt",
    main = "host_presentation_fixed",
    init = "initResume",
    max_samples = 500,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_host_presentation_resume() -> impl Driver {
    PresentationDriver::named("random_resume")
}
#[quint_run(
    spec = "../../specs/host/presentation.qnt",
    main = "host_presentation_fixed",
    init = "initUnpaired",
    max_samples = 500,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_host_presentation_unpaired() -> impl Driver {
    PresentationDriver::named("random_unpaired")
}

struct FixedDriver(PresentationDriver);
impl State<FixedDriver> for Spec {
    fn from_driver(d: &FixedDriver) -> Result<Self> {
        <Spec as State<PresentationDriver>>::from_driver(&d.0)
    }
}
impl Driver for FixedDriver {
    type State = Spec;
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
// Generated macro entries stay in step with every fixed run in the model.
include!("fixed_entries.rs");

#[quint_run(
    spec = "../../specs/host/presentation.qnt",
    main = "host_presentation_fixed",
    step = "completionStep",
    max_samples = 500,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_host_presentation_complete_rounds() -> impl Driver {
    PresentationDriver::named("completion_paths")
}
struct WrongProbeDriver(FixedDriver);
impl State<WrongProbeDriver> for Spec {
    fn from_driver(d: &WrongProbeDriver) -> Result<Self> {
        let mut state = <Spec as State<FixedDriver>>::from_driver(&d.0)?;
        // Deliberately offer work even when no call exists. The trace state
        // comparison, not a driver action assertion, must catch this fault.
        state.offered.start = 99;
        Ok(state)
    }
}
impl Driver for WrongProbeDriver {
    type State = Spec;
    fn config() -> Config {
        FixedDriver::config()
    }
    fn step(&mut self, step: &Step) -> Result {
        self.0.step(step)
    }
}
#[quint_test(
    spec = "../../specs/host/presentation_trace.qnt",
    main = "host_presentation_trace_fixed",
    test = "refine_parallelStartTest",
    max_samples = 1
)]
#[ignore = "negative driver control; needs the quint CLI"]
#[should_panic(expected = "State invariant failed")]
fn quint_host_presentation_wrong_probe() -> impl Driver {
    WrongProbeDriver(FixedDriver(PresentationDriver::named(
        "deliberately_wrong_probe",
    )))
}
