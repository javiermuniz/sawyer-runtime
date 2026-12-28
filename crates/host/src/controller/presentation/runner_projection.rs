//! The bridge from real runner observations to the model's fact domain.
//! Both reducers see the same observations, one through the deliberately small
//! fact projection. An independent checker reads only the emitted plans.
use super::{facts::Facts, tests::Fixture, *};
use futures::{
    stream::{self, BoxStream},
    StreamExt,
};
use proptest::{
    prelude::*,
    test_runner::{Config, TestRunner},
};
use sawyer_runtime::{
    checkpoint::Effect,
    protocol::*,
    runner::{self, Completion, Frame, Host, InterruptedOutput, ModelProgress, Output},
    store::{Runtime, Store},
};
use serde_json::{json, Value};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Case {
    Done,
    Error,
    Denied,
    Uncertain,
    Cancel,
    StoreFailure,
    Successor,
    Resume,
    NoWork,
}
const CASES: [Case; 9] = [
    Case::Done,
    Case::Error,
    Case::Denied,
    Case::Uncertain,
    Case::Cancel,
    Case::StoreFailure,
    Case::Successor,
    Case::Resume,
    Case::NoWork,
];
#[derive(Clone, Debug)]
struct Progress(OperationId);
struct NoModelProgress;
impl ModelProgress<Progress> for NoModelProgress {
    fn observe(&mut self, _: &Progress) {}
    fn interrupted(self) -> InterruptedOutput {
        InterruptedOutput::default()
    }
}
struct ScriptHost {
    case: Case,
    n: usize,
    parallel: bool,
    fail: Arc<AtomicBool>,
    seen: Arc<Mutex<BTreeSet<&'static str>>>,
}
impl ScriptHost {
    fn mark(&self, what: &'static str) {
        self.seen.lock().unwrap().insert(what);
    }
}
impl Host for ScriptHost {
    type Event = Progress;
    type Progress = NoModelProgress;
    type Operation = BoxStream<'static, Frame<Progress>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, _: &OperationId) -> NoModelProgress {
        NoModelProgress
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, effect: Effect, _snapshot: Arc<Checkpoint>) -> Self::Operation {
        let mut frames = Vec::new();
        match effect {
            Effect::Model {
                operation,
                run,
                round,
                ..
            } => {
                let n = if round == 1 { self.n } else { 0 };
                let message = Message {
                    id: Id(format!("{run}:{round}:{}:answer", operation.sequence)),
                    role: Role::Assistant,
                    content: (0..n)
                        .map(|i| {
                            Content::ToolCall(Call {
                                id: Id(format!("call-{i}")),
                                name: format!("tool-{i}"),
                                arguments: Arguments::Complete(json!({})),
                                metadata: Default::default(),
                            })
                        })
                        .collect(),
                    metadata: Default::default(),
                };
                frames.push(Frame::complete(Completion::Model(Ok(ModelResult {
                    message,
                    usage: Value::Null,
                    truncated: false,
                }))));
            }
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => {
                let denied =
                    self.case == Case::Denied && call.id.0 == format!("call-{}", self.n - 1);
                let answer = if denied {
                    self.mark("denied");
                    runner::Authorization::Denied("policy refused".into())
                } else {
                    runner::Authorization::Granted(Box::new(Grant {
                        authorization: operation,
                        policy_revision,
                        run,
                        round,
                        epoch,
                        scope,
                        call,
                        effect: EffectClass::NonIdempotent,
                        parallel: self.parallel,
                        host: Value::Null,
                    }))
                };
                frames.push(Frame::complete(Completion::Authorization(answer)));
            }
            Effect::Execute(dispatch) => {
                frames.push(Frame::Output(Progress(dispatch.operation.clone())));
                let last = dispatch.grant.call.id.0 == format!("call-{}", self.n - 1);
                let outcome = if self.case == Case::Uncertain && last {
                    self.mark("uncertain");
                    ToolOutcome::Uncertain {
                        reason: "reply missing".into(),
                    }
                } else {
                    let error = self.case == Case::Error && last;
                    self.mark(if error { "error" } else { "done" });
                    ToolOutcome::Completed {
                        value: json!({"tool":dispatch.grant.call.id.0}),
                        error,
                        terminate: false,
                    }
                };
                if self.case == Case::StoreFailure {
                    self.fail.store(true, Ordering::SeqCst);
                }
                frames.push(Frame::complete(Completion::Tool(outcome)));
            }
            other => panic!("unexpected scripted effect: {other:?}"),
        }
        stream::iter(frames).boxed()
    }
}
struct FaultStore(Arc<AtomicBool>);
impl Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        if self.0.load(Ordering::SeqCst) {
            return Err(Error::Storage("injected commit failure".into()));
        }
        cp.validate()
    }
}
#[derive(Clone, Debug)]
enum Plan {
    Start(ToolPosition, RawObservation),
    Final(ToolPosition, RawObservation),
    Progress(ToolPosition, RawObservation),
    RunError,
    End,
}

#[derive(Clone, Debug)]
struct RawObservation {
    terminal: bool,
    round_settled: bool,
    reserved: BTreeSet<usize>,
    suppressed: BTreeSet<usize>,
    uncertain: BTreeSet<usize>,
    unsettled: BTreeSet<usize>,
}
impl RawObservation {
    fn new(cp: &Checkpoint, round: u64, store_failed: bool) -> Self {
        Self {
            terminal: store_failed
                || matches!(cp.phase, sawyer_runtime::checkpoint::Phase::Terminal(_)),
            reserved: cp
                .tools
                .iter()
                .enumerate()
                .filter(|(_, t)| {
                    t.round == round
                        && t.execution.is_some()
                        && !matches!(t.state, ToolState::Uncertain { .. })
                })
                .map(|(i, _)| i)
                .collect(),
            suppressed: cp
                .tools
                .iter()
                .enumerate()
                .filter(|(_, t)| t.round == round && matches!(t.state, ToolState::Suppressed(_)))
                .map(|(i, _)| i)
                .collect(),
            round_settled: cp
                .tools
                .iter()
                .filter(|t| t.round == round)
                .all(|t| matches!(t.state, ToolState::Done(_) | ToolState::Suppressed(_))),
            unsettled: cp
                .tools
                .iter()
                .enumerate()
                .filter(|(_, t)| {
                    t.round == round
                        && !matches!(
                            t.state,
                            ToolState::Done(_)
                                | ToolState::Suppressed(_)
                                | ToolState::Uncertain { .. }
                        )
                })
                .map(|(i, _)| i)
                .collect(),
            uncertain: cp
                .tools
                .iter()
                .enumerate()
                .filter(|(_, t)| t.round == round && matches!(t.state, ToolState::Uncertain { .. }))
                .map(|(i, _)| i)
                .collect(),
        }
    }
}

/// No reducer helper or guard is called here. The checker reads emitted plans
/// and the raw began/uncertain tags captured when each plan was produced.
fn check_output(plans: &[Plan], began: bool, parallel: bool) {
    let mut starts = BTreeSet::new();
    let mut finals = BTreeSet::new();
    let mut last_start = std::collections::BTreeMap::new();
    let mut last_message = std::collections::BTreeMap::new();

    let mut ended = false;
    for plan in plans {
        assert!(!ended, "output after AgentEnd");
        if !matches!(plan, Plan::RunError) {
            assert!(began, "output without begin");
        }
        match plan {
            Plan::Start(p, raw) => {
                assert!(!raw.uncertain.contains(&p.index), "uncertain call started");
                if !parallel && !raw.terminal {
                    assert!(
                        raw.unsettled.range(..p.index).next().is_none(),
                        "sequential start skipped unsettled earlier call"
                    );
                    for &(run, round, index) in &starts {
                        if run == p.run && round == p.round && index < p.index {
                            assert!(
                                finals.contains(&(run, round, index))
                                    || raw.uncertain.contains(&index),
                                "sequential start precedes earlier final"
                            );
                        }
                    }
                }
                let round = (p.run, p.round);
                let key = (p.run, p.round, p.index);
                if let Some(previous) = last_start.insert(round, p.index) {
                    assert!(previous < p.index, "start order");
                }
                assert!(starts.insert(key), "repeated start");
                assert!(raw.reserved.contains(&p.index), "unreserved start");
            }
            Plan::Final(p, raw) => {
                assert!(
                    !parallel || raw.terminal || raw.round_settled,
                    "parallel final before settled round"
                );
                let round = (p.run, p.round);
                let key = (p.run, p.round, p.index);
                assert_eq!(starts.contains(&key), !raw.suppressed.contains(&p.index));
                assert!(finals.insert(key), "repeated final");
                if let Some(previous) = last_message.insert(round, p.index) {
                    assert!(previous < p.index, "message order");
                }
            }
            Plan::Progress(p, raw) => {
                assert!(starts.contains(&(p.run, p.round, p.index)));
                if parallel {
                    assert!(raw
                        .reserved
                        .iter()
                        .all(|&i| starts.contains(&(p.run, p.round, i))));
                }
            }
            Plan::RunError => {}
            Plan::End => {
                ended = true;
            }
        }
    }
}
struct Pair {
    baseline_done: BTreeSet<usize>,
    real: PresentationState,
    rebuilt: PresentationState,
    plans: Vec<Plan>,
    store_failed: bool,
}
impl Pair {
    fn new(cp: &Checkpoint) -> Self {
        let facts = Facts::from_checkpoint(cp);
        let rebuilt = facts.checkpoint();
        let real = PresentationState::bind(cp);
        let copy = PresentationState::bind(&rebuilt);
        assert_eq!(real.began(), copy.began());
        assert_eq!(real.message_baseline(), copy.message_baseline());
        Self {
            baseline_done: cp
                .tools
                .iter()
                .enumerate()
                .filter(|(_, t)| matches!(t.state, ToolState::Done(_)))
                .map(|(i, _)| i)
                .collect(),
            real,
            rebuilt: copy,
            plans: vec![],
            store_failed: false,
        }
    }
    fn drain(&mut self, cp: &Checkpoint, mode: ToolExecutionMode) {
        let rebuilt = Facts::from_checkpoint(cp).checkpoint();
        for _ in 0..1024 {
            assert_eq!(
                self.real.current_round(cp).unwrap(),
                self.rebuilt.current_round(&rebuilt).unwrap()
            );
            let start = self.real.next_start(cp, mode).unwrap();
            assert_eq!(start, self.rebuilt.next_start(&rebuilt, mode).unwrap());
            if let Some(at) = start {
                self.plans.push(Plan::Start(
                    at,
                    RawObservation::new(cp, at.round, self.store_failed),
                ));
                continue;
            }
            let final_value = self.real.next_final(cp, mode).unwrap();
            assert_eq!(
                final_value,
                self.rebuilt.next_final(&rebuilt, mode).unwrap()
            );
            if let Some(at) = final_value {
                self.plans.push(Plan::Final(
                    at,
                    RawObservation::new(cp, at.round, self.store_failed),
                ));
                continue;
            }
            let recovery = self.real.next_recovery(cp).unwrap();
            assert_eq!(recovery, self.rebuilt.next_recovery(&rebuilt).unwrap());
            if recovery.is_some() {
                continue;
            }
            return;
        }
        panic!("unbounded presentation drain");
    }
    fn progress(&mut self, cp: &Checkpoint, operation: &OperationId, mode: ToolExecutionMode) {
        let rebuilt = Facts::from_checkpoint(cp).checkpoint();
        let accepted = self.real.accepts_progress(cp, operation, mode).unwrap();
        assert_eq!(
            accepted,
            self.rebuilt
                .accepts_progress(&rebuilt, operation, mode)
                .unwrap()
        );
        if accepted {
            let (index, tool) = cp
                .tools
                .iter()
                .enumerate()
                .find(|(_, t)| t.execution.as_ref() == Some(operation))
                .unwrap();
            let mut raw = RawObservation::new(cp, tool.round, self.store_failed);
            raw.reserved.retain(|i| !self.baseline_done.contains(i));
            self.plans.push(Plan::Progress(
                ToolPosition {
                    run: cp.run,
                    round: tool.round,
                    index,
                },
                raw,
            ));
        }
        let mut wrong = operation.clone();
        wrong.lane = Id("another lane".into());
        assert!(!self.real.accepts_progress(cp, &wrong, mode).unwrap());
        assert!(!self
            .rebuilt
            .accepts_progress(&rebuilt, &wrong, mode)
            .unwrap());
    }
    fn end(&mut self, cp: &Checkpoint) {
        let rebuilt = Facts::from_checkpoint(cp).checkpoint();
        let ended = self.real.end(cp).unwrap();
        assert_eq!(ended, self.rebuilt.end(&rebuilt).unwrap());
        assert!(ended.is_some());
        if ended == Some(true) {
            self.plans.push(Plan::End);
        }
    }
}
fn admit_cancel(runtime: &Runtime, id: &str) {
    let cp = runtime.snapshot_shared().unwrap();
    runtime
        .admit(AdmittedControl {
            id: Id(id.into()),
            lane: cp.lane.clone(),
            scope: cp.scope.clone(),
            principal: "test".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
}

fn run_case(case: Case, n: usize, parallel: bool) -> BTreeSet<&'static str> {
    futures::executor::block_on(async {
        let mut base = Fixture::new();
        if case == Case::Resume {
            base.assistant(n + 1);
            base.done(0, json!("old"));
        }
        if case == Case::Successor {
            base.assistant(3);
            base.done(0, json!("old"));
            let d = base.start(1, true);
            base.cp
                .tool_result(
                    &d,
                    ToolOutcome::Uncertain {
                        reason: "lost".into(),
                    },
                )
                .unwrap();
            base.deny(2);
            base.cancel();
        }
        if case == Case::NoWork {
            base.assistant(0);
            assert!(matches!(
                base.cp.advance(&base.owner).unwrap(),
                Effect::Finished(_)
            ));
        }
        let fail = Arc::new(AtomicBool::new(false));
        let runtime = Runtime::open(base.cp, Box::new(FaultStore(fail.clone()))).unwrap();
        let seen = Arc::new(Mutex::new(BTreeSet::new()));
        if case == Case::Successor {
            let cp = runtime.snapshot_shared().unwrap();
            runtime
                .admit(AdmittedControl {
                    id: Id("new-input".into()),
                    lane: cp.lane.clone(),
                    scope: cp.scope.clone(),
                    principal: "test".into(),
                    kind: ControlKind::Steer(
                        Message {
                            id: Id("input".into()),
                            role: Role::User,
                            content: vec![Content::Text("next".into())],
                            metadata: Default::default(),
                        }
                        .into(),
                    ),
                })
                .unwrap();
        }
        let before = runtime.snapshot_shared().unwrap();
        let owner = runtime.claim().unwrap();
        let host = Arc::new(ScriptHost {
            case,
            n,
            parallel,
            fail,
            seen: seen.clone(),
        });
        let mut stream = Box::pin(runner::run_owned(owner, host));
        let mut pair = None;
        let mut last = before.clone();
        let mut cancelled = false;
        let mode = if parallel {
            ToolExecutionMode::Parallel
        } else {
            ToolExecutionMode::Sequential
        };
        for _ in 0..2048 {
            let output = stream
                .next()
                .await
                .expect("runner ended without terminal output");
            match output {
                Output::Started { .. } => {
                    last = runtime.snapshot_shared().unwrap();
                    let mut p = Pair::new(&last);
                    if case == Case::Successor {
                        assert!(last.run > before.run);
                        assert!(last.messages.len() > before.messages.len());
                        let mut stale = PresentationState::bind(&before);
                        assert_eq!(
                            stale.next_start(&last, mode),
                            Err(PresentationError::Identity)
                        );
                        assert_eq!(p.real.message_baseline(), last.messages.len());
                        seen.lock().unwrap().insert("successor");
                    }
                    if case == Case::Resume {
                        assert!(p.real.old.contains(&0));
                        seen.lock().unwrap().insert("resume");
                    }
                    p.drain(&last, mode);
                    pair = Some(p);
                }
                Output::Runtime(_) => {
                    last = runtime.snapshot_shared().unwrap();
                    pair.as_mut().unwrap().drain(&last, mode);
                    if case == Case::Uncertain
                        && !cancelled
                        && last
                            .tools
                            .iter()
                            .any(|t| matches!(t.state, ToolState::Uncertain { .. }))
                    {
                        admit_cancel(&runtime, "close-uncertain");
                        cancelled = true;
                    }
                }
                Output::Host(Progress(operation)) => {
                    pair.as_mut().unwrap().progress(&last, &operation, mode);
                    if case == Case::Cancel && !cancelled {
                        admit_cancel(&runtime, "cancel");
                        cancelled = true;
                        seen.lock().unwrap().insert("cancel");
                    }
                }
                Output::Finished(_) | Output::NoWork(_) => {
                    last = runtime.snapshot_shared().unwrap();
                    let p = pair.as_mut().unwrap();
                    p.drain(&last, mode);
                    p.end(&last);
                    if case == Case::NoWork {
                        assert!(!p.real.began());
                        seen.lock().unwrap().insert("no_work");
                    }
                    drop(stream);
                    check_output(&p.plans, p.real.began(), parallel);
                    if case == Case::Resume {
                        assert!(!p.plans.iter().any(
                            |e| matches!(e,Plan::Start(at,_)|Plan::Final(at,_) if at.index==0)
                        ));
                    }
                    if case == Case::Successor {
                        assert!(p.plans.iter().all(|e| match e {
                            Plan::Start(at, _) | Plan::Final(at, _) | Plan::Progress(at, _) =>
                                at.run == last.run,
                            _ => true,
                        }));
                    }
                    return seen.lock().unwrap().clone();
                }
                Output::Error(error) => {
                    assert_eq!(
                        case,
                        Case::StoreFailure,
                        "unexpected runtime error: {error}"
                    );
                    assert!(matches!(runtime.claim(), Err(Error::Busy)));
                    drop(stream);
                    assert!(runtime.fenced());
                    assert!(
                        matches!(runtime.claim(), Err(Error::Storage(_))),
                        "owner must be released before error presentation"
                    );
                    let p = pair.as_mut().unwrap();
                    p.store_failed = true;
                    p.real.fail();
                    p.rebuilt.fail();
                    p.drain(&last, mode);
                    let rebuilt = Facts::from_checkpoint(&last).checkpoint();
                    assert!(p.real.report_error(&last).unwrap());
                    assert!(p.rebuilt.report_error(&rebuilt).unwrap());
                    p.plans.push(Plan::RunError);
                    p.end(&last);
                    check_output(&p.plans, p.real.began(), parallel);
                    seen.lock().unwrap().insert("store_failure");
                    return seen.lock().unwrap().clone();
                }
                _ => panic!("unexpected runner output"),
            }
        }
        panic!("scripted runner exceeded observation bound");
    })
}
fn label(case: Case) -> &'static str {
    match case {
        Case::Done => "done",
        Case::Error => "error",
        Case::Denied => "denied",
        Case::Uncertain => "uncertain",
        Case::Cancel => "cancel",
        Case::StoreFailure => "store_failure",
        Case::Successor => "successor",
        Case::Resume => "resume",
        Case::NoWork => "no_work",
    }
}

#[test]
fn prop_real_runner_and_rebuilt_facts_have_equal_plans() {
    let counts = Mutex::new([[0usize; 2]; 9]);
    let mut runner = TestRunner::new(Config {
        cases: 16,
        source_file: Some(file!()),
        test_name: Some("prop_real_runner_and_rebuilt_facts_have_equal_plans"),
        ..Default::default()
    });
    runner
        .run(&(1usize..5), |n| {
            for (i, case) in CASES.iter().copied().enumerate() {
                for parallel in [false, true] {
                    let seen = run_case(case, n, parallel);
                    prop_assert!(
                        seen.contains(label(case)),
                        "missing observed case {:?}",
                        case
                    );
                    counts.lock().unwrap()[i][usize::from(parallel)] += 1;
                }
            }
            Ok(())
        })
        .unwrap();
    for (i, case) in CASES.iter().enumerate() {
        let row = counts.lock().unwrap()[i];
        println!(
            "projection coverage {case:?}: sequential={} parallel={}",
            row[0], row[1]
        );
        assert!(row[0] > 0 && row[1] > 0);
    }
}
#[test]
fn successor_baseline_includes_old_done_and_unknown_before_started() {
    run_case(Case::Successor, 2, true);
}
#[test]
fn store_failure_releases_owner_before_error_and_agent_end() {
    run_case(Case::StoreFailure, 3, true);
}

struct PendingHost(Arc<std::sync::atomic::AtomicUsize>);
struct PendingOperation(Arc<std::sync::atomic::AtomicUsize>);
impl Drop for PendingOperation {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
impl futures::Stream for PendingOperation {
    type Item = Frame<Progress>;
    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        std::task::Poll::Pending
    }
}
impl Host for PendingHost {
    type Event = Progress;
    type Progress = NoModelProgress;
    type Operation = PendingOperation;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, _: &OperationId) -> NoModelProgress {
        NoModelProgress
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, _: Effect, _: Arc<Checkpoint>) -> Self::Operation {
        self.0.fetch_add(1, Ordering::SeqCst);
        PendingOperation(self.0.clone())
    }
}

#[test]
fn dropping_unpolled_runner_releases_owner_without_host_work() {
    let runtime = Runtime::open(
        Fixture::new().cp,
        Box::new(FaultStore(Arc::new(AtomicBool::new(false)))),
    )
    .unwrap();
    let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let stream = runner::run_owned(
        runtime.claim().unwrap(),
        Arc::new(PendingHost(active.clone())),
    );
    assert!(matches!(runtime.claim(), Err(Error::Busy)));
    drop(stream);
    assert_eq!(active.load(Ordering::SeqCst), 0);
    drop(runtime.claim().unwrap());
}

#[test]
fn dropping_pending_runner_drops_operation_and_releases_owner() {
    futures::executor::block_on(async {
        let runtime = Runtime::open(
            Fixture::new().cp,
            Box::new(FaultStore(Arc::new(AtomicBool::new(false)))),
        )
        .unwrap();
        let active = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut stream = Box::pin(runner::run_owned(
            runtime.claim().unwrap(),
            Arc::new(PendingHost(active.clone())),
        ));
        assert!(matches!(stream.next().await, Some(Output::Started { .. })));
        // Drain committed reservation notices until the actual host future waits.
        for _ in 0..32 {
            match futures::poll!(stream.next()) {
                std::task::Poll::Ready(Some(Output::Runtime(_))) => continue,
                std::task::Poll::Pending => break,
                other => panic!("unexpected pending runner observation: {other:?}"),
            }
        }
        assert_eq!(active.load(Ordering::SeqCst), 1);
        assert!(matches!(runtime.claim(), Err(Error::Busy)));
        drop(stream);
        assert_eq!(active.load(Ordering::SeqCst), 0);
        drop(runtime.claim().unwrap());
    });
}

mod gated;

#[test]
#[should_panic(expected = "sequential start precedes earlier final")]
fn independent_checker_refuses_early_sequential_start() {
    let raw = RawObservation {
        terminal: false,
        round_settled: false,
        uncertain: BTreeSet::new(),
        unsettled: BTreeSet::new(),
        reserved: [0, 1].into_iter().collect(),
        suppressed: BTreeSet::new(),
    };
    check_output(
        &[
            Plan::Start(
                ToolPosition {
                    run: 1,
                    round: 1,
                    index: 0,
                },
                raw.clone(),
            ),
            Plan::Start(
                ToolPosition {
                    run: 1,
                    round: 1,
                    index: 1,
                },
                raw,
            ),
        ],
        true,
        false,
    );
}

#[test]
#[should_panic(expected = "parallel final before settled round")]
fn independent_checker_refuses_early_parallel_final() {
    let raw = RawObservation {
        terminal: false,
        round_settled: false,
        uncertain: BTreeSet::new(),
        unsettled: BTreeSet::new(),
        reserved: [0].into_iter().collect(),
        suppressed: BTreeSet::new(),
    };
    let at = ToolPosition {
        run: 1,
        round: 1,
        index: 0,
    };
    check_output(
        &[Plan::Start(at, raw.clone()), Plan::Final(at, raw)],
        true,
        true,
    );
}

#[test]
#[should_panic(expected = "sequential start skipped unsettled earlier call")]
fn independent_checker_refuses_start_after_unannounced_pending_call() {
    let mut fixture = Fixture::new();
    fixture.assistant(2);
    let raw = RawObservation::new(&fixture.cp, 1, false);
    assert!(raw.unsettled.contains(&0));
    check_output(
        &[Plan::Start(
            ToolPosition {
                run: 1,
                round: 1,
                index: 1,
            },
            raw,
        )],
        true,
        false,
    );
}
