//! Atomic scheduling projection. Histories below are observations of actual
//! committed checkpoints, not a second reducer. The host descriptor fixes two
//! tools' exclusivity; generated controls/answers call the production API.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{switch, Config, Driver, Result, State, Step};
use sawyer_runtime::conformance::{
    corpus::{self, Corpus},
    logical_tools,
};
use sawyer_runtime::{checkpoint::*, protocol::*};
use serde_json::json;

mod scheduling_driver;
use scheduling_driver::*;

impl State<SchedulingDriver> for Projection {
    fn from_driver(d: &SchedulingDriver) -> Result<Self> {
        Projection::observe(d)
    }
}
impl SchedulingDriver {
    fn apply_step(&mut self, step: &Step) -> Result {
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
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_scheduling() -> Result {
    let corpus = Corpus {
        name: "scheduling",
        spec: corpus::spec("specs/kernel/scheduling_trace.qnt"),
        main: "scheduling_trace",
        init: "traceInit",
        step: "traceStep",
        max_steps: 40,
    };
    let counts: Counts = Default::default();
    let driver = || SchedulingDriver {
        counts: counts.clone(),
        ..SchedulingDriver::default()
    };
    corpus.fixed("coverage", driver(), 256)?;
    let coverage = corpus::fixed_counts("scheduling", &counts, "init", 256);
    corpus::at_least(
        "scheduling",
        &coverage,
        &[
            "Reserve",
            "Complete",
            "Reconcile",
            "RetryModel",
            "ResponseFalse",
            "CurrentAnswer1",
            "CurrentAnswer2",
            "traces_waiting",
        ],
        10,
    );
    corpus::at_least(
        "scheduling",
        &coverage,
        &["traces_parallel", "traces_uncertain"],
        5,
    );
    assert!(coverage.get("traces_cancelled").copied().unwrap_or(0) <= 256 * 30 / 100);
    corpus.tests(
        &[
            "parallel",
            "pauseHold",
            "approvalOrder",
            "recoverRunning",
            "lostResult",
            "oldAnswers",
            "policy",
            "followThenSteer",
            "retry",
            "cancel",
        ],
        driver,
    )?;
    let total = counts.lock().unwrap().clone();
    corpus::at_least(
        "scheduling",
        &total,
        &[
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
            "Lose",
            "RetryModel",
            "Restart",
            "Reconcile",
            "Pair",
            "NextModel",
            "Idle",
        ],
        1,
    );
    corpus.explore(SchedulingDriver::default, 256)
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
