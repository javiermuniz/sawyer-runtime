//! Generated producer order, independent of the fact driver and model guards.
use super::*;
use futures::channel::oneshot;
use std::collections::BTreeMap;
use std::sync::atomic::AtomicUsize;

#[derive(Clone, Debug)]
struct Scenario {
    // 0 done, 1 known error, 2 authorization denial, 3 unknown outcome.
    outcomes: Vec<u8>,
    priority: [u8; 4],
    cancel_after: Option<usize>,
    fail_commit: Option<usize>,
}
struct CountedStore {
    count: Arc<AtomicUsize>,
    fail_at: Arc<AtomicUsize>,
}
impl Store for CountedStore {
    fn durability(&self) -> Durability {
        Durability::Volatile
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        let n = self.count.fetch_add(1, Ordering::SeqCst) + 1;
        if self.fail_at.load(Ordering::SeqCst) == n {
            return Err(Error::Storage("generated commit failure".into()));
        }
        cp.validate()
    }
}
#[derive(Default)]
struct Gates {
    pending: BTreeMap<usize, oneshot::Sender<()>>,
    released: Vec<usize>,
}
struct GatedHost {
    scenario: Scenario,
    parallel: bool,
    gates: Arc<Mutex<Gates>>,
}
fn call_index(id: &Id) -> usize {
    id.0.strip_prefix("call-").unwrap().parse().unwrap()
}
impl Host for GatedHost {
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
    fn perform(&self, effect: Effect, snapshot: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            model @ Effect::Model { .. } => ScriptHost {
                case: Case::Done,
                n: self.scenario.outcomes.len(),
                parallel: self.parallel,
                fail: Arc::new(AtomicBool::new(false)),
                seen: Arc::new(Mutex::new(BTreeSet::new())),
            }
            .perform(model, snapshot),
            Effect::Authorize {
                operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
            } => {
                let answer = if self.scenario.outcomes[call_index(&call.id)] == 2 {
                    runner::Authorization::Denied("generated denial".into())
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
                stream::once(async move { Frame::complete(Completion::Authorization(answer)) })
                    .boxed()
            }
            Effect::Execute(dispatch) => {
                let index = call_index(&dispatch.grant.call.id);
                let kind = self.scenario.outcomes[index];
                let (tx, rx) = oneshot::channel();
                assert!(self
                    .gates
                    .lock()
                    .unwrap()
                    .pending
                    .insert(index, tx)
                    .is_none());
                let progress = Frame::Output(Progress(dispatch.operation));
                let terminal = async move {
                    rx.await.expect("test gate must release an owned execution");
                    Frame::complete(Completion::Tool(if kind == 3 {
                        ToolOutcome::Uncertain {
                            reason: "generated lost answer".into(),
                        }
                    } else {
                        ToolOutcome::Completed {
                            value: json!({"call":index}),
                            error: kind == 1,
                            terminate: false,
                        }
                    }))
                };
                stream::once(async move { progress })
                    .chain(stream::once(terminal))
                    .boxed()
            }
            other => panic!("unexpected generated effect {other:?}"),
        }
    }
}
#[derive(Default)]
struct Observed {
    outcomes: BTreeSet<(usize, u8)>,
    cancel: bool,
    failure: bool,
    reverse: bool,
}
impl Observed {
    fn checkpoint(&mut self, cp: &Checkpoint) {
        for (index, t) in cp.tools.iter().enumerate() {
            let kind = match &t.state {
                ToolState::Done(ToolOutcome::Completed { error, .. }) => Some(u8::from(*error)),
                ToolState::Suppressed(SuppressionCause::PolicyDenied(reason))
                    if reason == "generated denial" =>
                {
                    Some(2)
                }
                ToolState::Uncertain { .. } => Some(3),
                _ => None,
            };
            if let Some(kind) = kind {
                self.outcomes.insert((index, kind));
            }
        }
    }
}
// Admission is also a commit and may be the generated failure. Preserve the
// fence and let the real runner report it; do not turn it into a test panic.
fn generated_cancel(runtime: &Runtime, id: &str) -> bool {
    let cp = runtime.snapshot_shared().unwrap();
    match runtime.admit(AdmittedControl {
        id: Id(id.into()),
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "test".into(),
        kind: ControlKind::Cancel,
    }) {
        Ok(_) => true,
        Err(Error::Storage(_)) => {
            assert!(runtime.fenced());
            false
        }
        Err(error) => panic!("unexpected generated admission error: {error}"),
    }
}

fn execute(scenario: Scenario, parallel: bool) -> Observed {
    futures::executor::block_on(async {
        let count = Arc::new(AtomicUsize::new(0));
        let fail_at = Arc::new(AtomicUsize::new(0));
        let runtime = Runtime::open(
            Fixture::new().cp,
            Box::new(CountedStore {
                count: count.clone(),
                fail_at: fail_at.clone(),
            }),
        )
        .unwrap();
        let owner = runtime.claim().unwrap();
        count.store(0, Ordering::SeqCst);
        fail_at.store(scenario.fail_commit.unwrap_or(0), Ordering::SeqCst);
        let gates = Arc::new(Mutex::new(Gates::default()));
        let host = Arc::new(GatedHost {
            scenario: scenario.clone(),
            parallel,
            gates: gates.clone(),
        });
        let mut stream = Box::pin(runner::run_owned(owner, host));
        let mode = if parallel {
            ToolExecutionMode::Parallel
        } else {
            ToolExecutionMode::Sequential
        };
        let mut pair: Option<Pair> = None;
        let mut last = runtime.snapshot_shared().unwrap();
        let mut observed = Observed::default();
        let mut cancelled = false;
        for _ in 0..2048 {
            match futures::poll!(stream.next()) {
                std::task::Poll::Ready(Some(Output::Started { .. })) => {
                    last = runtime.snapshot_shared().unwrap();
                    let mut p = Pair::new(&last);
                    p.drain(&last, mode);
                    pair = Some(p);
                    if scenario.cancel_after == Some(0) {
                        let admitted = generated_cancel(&runtime, "generated-cancel");
                        cancelled = true;
                        observed.cancel = admitted;
                    }
                }
                std::task::Poll::Ready(Some(Output::Runtime(_))) => {
                    last = runtime.snapshot_shared().unwrap();
                    observed.checkpoint(&last);
                    pair.as_mut().unwrap().drain(&last, mode);
                }
                std::task::Poll::Ready(Some(Output::Host(Progress(operation)))) => {
                    pair.as_mut().unwrap().progress(&last, &operation, mode);
                }
                std::task::Poll::Ready(Some(Output::Finished(_) | Output::NoWork(_))) => {
                    last = runtime.snapshot_shared().unwrap();
                    observed.checkpoint(&last);
                    let p = pair.as_mut().unwrap();
                    p.drain(&last, mode);
                    p.end(&last);
                    drop(stream);
                    check_output(&p.plans, p.real.began(), parallel);
                    let released = &gates.lock().unwrap().released;
                    observed.reverse = released.windows(2).any(|w| w[0] > w[1]);
                    if parallel && scenario.cancel_after.is_none() && scenario.fail_commit.is_none()
                    {
                        let mut expected: Vec<_> = (0..scenario.outcomes.len())
                            .filter(|&i| scenario.outcomes[i] != 2)
                            .collect();
                        expected.sort_by_key(|&i| (scenario.priority[i], i));
                        assert_eq!(
                            released, &expected,
                            "gates must enforce the generated completion order"
                        );
                    }
                    if !parallel {
                        assert!(!observed.reverse);
                    }
                    return observed;
                }
                std::task::Poll::Ready(Some(Output::Error(error))) => {
                    assert!(matches!(error, Error::Storage(_)), "{error}");
                    assert!(matches!(runtime.claim(), Err(Error::Busy)));
                    drop(stream);
                    assert!(matches!(runtime.claim(), Err(Error::Storage(_))));
                    if let Some(p) = &mut pair {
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
                    }
                    observed.failure = true;
                    return observed;
                }
                std::task::Poll::Ready(Some(_)) => panic!("unexpected runner output"),
                std::task::Poll::Ready(None) => panic!("generated runner ended without terminal"),
                std::task::Poll::Pending => {
                    let release = {
                        let mut state = gates.lock().unwrap();
                        let chosen = state
                            .pending
                            .keys()
                            .copied()
                            .min_by_key(|&i| (scenario.priority[i], i));
                        chosen.map(|i| {
                            let sender = state.pending.remove(&i).unwrap();
                            state.released.push(i);
                            (sender, state.released.len())
                        })
                    };
                    if let Some((sender, released)) = release {
                        if !cancelled && scenario.cancel_after == Some(released) {
                            let admitted = generated_cancel(&runtime, "generated-cancel");
                            cancelled = true;
                            observed.cancel = admitted;
                        }
                        sender
                            .send(())
                            .expect("runner must still own selected execution");
                    } else if !cancelled
                        && last
                            .tools
                            .iter()
                            .any(|t| matches!(t.state, ToolState::Uncertain { .. }))
                    {
                        generated_cancel(&runtime, "close-generated-uncertain");
                        cancelled = true;
                    } else {
                        panic!("generated runner stalled without a gate: {scenario:?}");
                    }
                }
            }
        }
        panic!("generated runner exceeded observation bound: {scenario:?}");
    })
}

#[test]
fn prop_gated_outcomes_orders_cancellation_and_commit_failures() {
    let counts = Mutex::new([[[0usize; 4]; 4]; 2]);
    let transitions = Mutex::new([0usize; 3]);
    let strategy = (
        prop::collection::vec(0u8..4, 1..5),
        any::<[u8; 4]>(),
        prop_oneof![3=>Just(None),1=>(0usize..5).prop_map(Some)],
        prop_oneof![3=>Just(None),1=>(1usize..36).prop_map(Some)],
    );
    let mut runner = TestRunner::new(Config {
        source_file: Some(file!()),
        test_name: Some("prop_gated_outcomes_orders_cancellation_and_commit_failures"),
        ..Default::default()
    });
    runner
        .run(
            &strategy,
            |(outcomes, priority, cancel_after, fail_commit)| {
                let scenario = Scenario {
                    outcomes,
                    priority,
                    cancel_after,
                    fail_commit,
                };
                for parallel in [false, true] {
                    let seen = execute(scenario.clone(), parallel);
                    for (i, kind) in seen.outcomes {
                        counts.lock().unwrap()[usize::from(parallel)][i][usize::from(kind)] += 1;
                    }
                    let mut t = transitions.lock().unwrap();
                    t[0] += usize::from(seen.cancel);
                    t[1] += usize::from(seen.failure);
                    t[2] += usize::from(seen.reverse);
                }
                Ok(())
            },
        )
        .unwrap();
    for (mode, rows) in counts.lock().unwrap().iter().enumerate() {
        for (position, counts) in rows.iter().enumerate() {
            println!("gated random mode={mode} position={position} [done,error,denied,uncertain]={counts:?}");
        }
    }
    let transitions = *transitions.lock().unwrap();
    println!("gated random [cancel,commit_failure,out_of_order]={transitions:?}");
    assert!(
        transitions[0] > 0,
        "generated cancellation was not exercised"
    );
    assert!(
        transitions[1] > 0,
        "generated commit failure was not exercised"
    );
    assert!(
        transitions[2] > 0,
        "generated completion order was never reversed"
    );
}

#[test]
fn each_outcome_at_each_position_with_reversed_parallel_completion() {
    for parallel in [false, true] {
        for position in 0..4 {
            for kind in 0..4 {
                let mut outcomes = vec![0; 4];
                outcomes[position] = kind;
                let seen = execute(
                    Scenario {
                        outcomes,
                        priority: [3, 2, 1, 0],
                        cancel_after: None,
                        fail_commit: None,
                    },
                    parallel,
                );
                assert!(
                    seen.outcomes.contains(&(position, kind)),
                    "mode={parallel} position={position} kind={kind}"
                );
                if parallel {
                    assert!(seen.reverse);
                }
            }
        }
    }
}

#[test]
fn generated_failure_can_fence_the_cancel_admission() {
    for parallel in [false, true] {
        let seen = execute(
            Scenario {
                outcomes: vec![0, 3],
                priority: [0; 4],
                cancel_after: None,
                fail_commit: Some(8),
            },
            parallel,
        );
        assert!(seen.failure);
    }
}
