use super::*;
use proptest::prelude::*;
use sawyer_runtime::{checkpoint::Effect, protocol::*};
use serde_json::{json, Value};

pub(super) struct Fixture {
    pub(super) cp: Checkpoint,
    pub(super) owner: OwnerToken,
}
impl Fixture {
    pub(super) fn new() -> Self {
        let mut cp = Checkpoint::new(
            Id("presentation".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 8,
                ..Default::default()
            },
        );
        cp.configure_execution_policy(sawyer_runtime::policy::ExecutionPolicy {
            successor: sawyer_runtime::policy::SuccessorPolicy {
                unknown_outcome: sawyer_runtime::policy::UnknownOutcomePolicy::RequireNewMessage,
                ..Default::default()
            },
            ..Default::default()
        })
        .unwrap();
        let owner = cp.claim_owner().unwrap();
        Self { cp, owner }
    }
    pub(super) fn assistant(&mut self, n: usize) {
        let Effect::Model { operation, .. } = self.cp.request_model(&self.owner).unwrap() else {
            panic!("model");
        };
        let content = (0..n)
            .map(|i| {
                Content::ToolCall(Call {
                    id: Id(format!("call-{i}")),
                    name: "tool".into(),
                    arguments: Arguments::Complete(json!({})),
                    metadata: Default::default(),
                })
            })
            .collect();
        self.cp
            .model_result(
                &operation,
                ModelResult {
                    message: Message {
                        id: Id(format!("{}:{}:assistant", self.cp.run, self.cp.rounds)),
                        role: Role::Assistant,
                        content,
                        metadata: Default::default(),
                    },
                    usage: Default::default(),
                    truncated: false,
                },
            )
            .unwrap();
    }
    pub(super) fn start(&mut self, i: usize, parallel: bool) -> Dispatch {
        let Some(Effect::Authorize {
            operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
        }) = self.cp.authorize_call(&self.owner, i).unwrap()
        else {
            panic!("authorize");
        };
        assert!(self
            .cp
            .authorize(Grant {
                authorization: operation,
                policy_revision,
                run,
                round,
                epoch,
                scope,
                call,
                effect: EffectClass::NonIdempotent,
                parallel,
                host: Value::Null
            })
            .unwrap());
        let Some(Effect::Execute(d)) = self.cp.reserve_call(&self.owner, i).unwrap() else {
            panic!("dispatch");
        };
        d
    }
    pub(super) fn done(&mut self, i: usize, value: Value) {
        let d = self.start(i, true);
        assert!(self
            .cp
            .tool_result(
                &d,
                ToolOutcome::Completed {
                    value,
                    error: false,
                    terminate: false
                }
            )
            .unwrap());
    }
    pub(super) fn deny(&mut self, i: usize) {
        let Some(Effect::Authorize {
            operation,
            policy_revision,
            ..
        }) = self.cp.authorize_call(&self.owner, i).unwrap()
        else {
            panic!("authorize");
        };
        assert!(self
            .cp
            .deny(&operation, &policy_revision, "denied".into())
            .unwrap());
    }
    pub(super) fn admit(&mut self, kind: ControlKind) {
        self.cp
            .admit(
                AdmittedControl {
                    id: Id(format!("control-{}", self.cp.next_control)),
                    lane: self.cp.lane.clone(),
                    principal: "test".into(),
                    scope: self.cp.scope.clone(),
                    kind,
                },
                Durability::RestartSafe,
            )
            .unwrap();
    }
    pub(super) fn cancel(&mut self) {
        self.admit(ControlKind::Cancel);
        assert!(matches!(
            self.cp.advance(&self.owner).unwrap(),
            Effect::Finished(_)
        ));
    }
    pub(super) fn finish(&mut self) {
        self.assistant(0);
        assert!(matches!(
            self.cp.advance(&self.owner).unwrap(),
            Effect::Finished(_)
        ));
    }
    pub(super) fn successor(&mut self) {
        self.admit(ControlKind::Steer(
            Message {
                id: Id(format!("input-{}", self.cp.run)),
                role: Role::User,
                content: vec![Content::Text("next".into())],
                metadata: Default::default(),
            }
            .into(),
        ));
        assert!(self.cp.start_successor(&mut self.owner).unwrap());
    }
}

#[test]
fn parallel_starts_precede_immediate_progress() {
    let mut f = Fixture::new();
    let mut p = PresentationState::bind(&f.cp);
    f.assistant(3);
    let d = f.start(0, true);
    assert_eq!(
        p.next_start(&f.cp, ToolExecutionMode::Parallel)
            .unwrap()
            .unwrap()
            .index,
        0
    );
    assert!(p
        .accepts_progress(&f.cp, &d.operation, ToolExecutionMode::Parallel)
        .unwrap());
    assert!(p
        .next_start(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    f.start(1, true);
    f.start(2, true);
    assert!(!p
        .accepts_progress(&f.cp, &d.operation, ToolExecutionMode::Parallel)
        .unwrap());
    for i in 1..3 {
        assert_eq!(
            p.next_start(&f.cp, ToolExecutionMode::Parallel)
                .unwrap()
                .unwrap()
                .index,
            i
        );
    }
    assert!(p
        .accepts_progress(&f.cp, &d.operation, ToolExecutionMode::Parallel)
        .unwrap());
}

#[test]
fn sequential_late_refusal_waits_for_earlier_final() {
    let mut f = Fixture::new();
    let mut p = PresentationState::bind(&f.cp);
    f.assistant(3);
    f.deny(2);
    f.done(0, json!("zero"));
    assert_eq!(
        p.next_start(&f.cp, ToolExecutionMode::Sequential)
            .unwrap()
            .unwrap()
            .index,
        0
    );
    assert!(p
        .next_start(&f.cp, ToolExecutionMode::Sequential)
        .unwrap()
        .is_none());

    assert_eq!(
        p.next_final(&f.cp, ToolExecutionMode::Sequential)
            .unwrap()
            .unwrap()
            .index,
        0
    );
    f.done(1, json!("one"));
    assert_eq!(
        p.next_start(&f.cp, ToolExecutionMode::Sequential)
            .unwrap()
            .unwrap()
            .index,
        1
    );
    assert_eq!(
        p.next_final(&f.cp, ToolExecutionMode::Sequential)
            .unwrap()
            .unwrap()
            .index,
        1
    );
    assert!(p
        .next_start(&f.cp, ToolExecutionMode::Sequential)
        .unwrap()
        .is_none());
    assert_eq!(
        p.next_final(&f.cp, ToolExecutionMode::Sequential)
            .unwrap()
            .unwrap()
            .index,
        2
    );
    assert!(f.cp.pair_tools(&f.owner).unwrap());
    assert!(p
        .next_final(&f.cp, ToolExecutionMode::Sequential)
        .unwrap()
        .is_none());
}

#[test]
fn inherited_uncertain_gets_notice_and_no_start() {
    let mut f = Fixture::new();
    f.assistant(3);
    f.done(0, json!("old"));
    let d = f.start(1, true);
    f.cp.tool_result(
        &d,
        ToolOutcome::Uncertain {
            reason: "lost".into(),
        },
    )
    .unwrap();
    let mut p = PresentationState::bind(&f.cp);
    assert_eq!(p.next_recovery(&f.cp).unwrap().unwrap().index, 1);
    assert!(p.next_recovery(&f.cp).unwrap().is_none());

    assert!(p
        .next_start(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    f.deny(2);
    f.cancel();
    assert_eq!(
        p.next_final(&f.cp, ToolExecutionMode::Parallel)
            .unwrap()
            .unwrap()
            .index,
        2
    );
    assert!(p
        .next_final(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    assert_eq!(p.end(&f.cp).unwrap(), Some(true));
}

#[test]
fn cancelled_partial_batch_reports_uncertain_done_and_skip_once() {
    use crate::controller::render_tool::{recovery, ToolFinal};
    use crate::{AgentEvent, SkipCauseCode};
    let mut f = Fixture::new();
    let mut observer = PresentationState::bind(&f.cp);
    f.assistant(3);
    let dispatch = f.start(0, true);
    f.done(1, json!("completed"));
    f.cp.tool_result(
        &dispatch,
        ToolOutcome::Uncertain {
            reason: "lost".into(),
        },
    )
    .unwrap();
    f.cancel();
    let mode = ToolExecutionMode::Parallel;
    assert_eq!(observer.next_start(&f.cp, mode).unwrap().unwrap().index, 1);
    assert!(observer.next_start(&f.cp, mode).unwrap().is_none());
    let notice = observer.next_recovery(&f.cp).unwrap().unwrap();
    assert_eq!(notice.index, 0);
    assert!(matches!(
        recovery(&f.cp, notice).unwrap(),
        AgentEvent::ToolRecoveryRequired { .. }
    ));
    for i in [1, 2] {
        let at = observer.next_final(&f.cp, mode).unwrap().unwrap();
        assert_eq!(at.index, i);
        let mut final_event = ToolFinal::new(&f.cp, at).unwrap().events();
        let e = final_event.next().unwrap();
        if i == 1 {
            assert!(matches!(e, AgentEvent::ToolExecutionEnd { .. }));
        } else {
            assert!(matches!(
                e,
                AgentEvent::ToolExecutionSkipped {
                    cause: SkipCauseCode::ControlCancel,
                    is_error: false,
                    ..
                }
            ));
        }
        assert!(matches!(
            final_event.next(),
            Some(AgentEvent::MessageStart { .. })
        ));
        assert!(matches!(
            final_event.next(),
            Some(AgentEvent::MessageEnd { .. })
        ));
        assert!(final_event.next().is_none());
    }
    assert!(observer.next_final(&f.cp, mode).unwrap().is_none());
    assert!(observer.next_recovery(&f.cp).unwrap().is_none());
    f.successor();
    let mut next = PresentationState::bind(&f.cp);
    assert!(next.next_start(&f.cp, mode).unwrap().is_none());
    assert!(next.next_final(&f.cp, mode).unwrap().is_none());
    assert!(next.next_recovery(&f.cp).unwrap().is_none());
}

#[test]
fn terminal_bind_never_begins_or_replays_settled_tools() {
    let mut f = Fixture::new();
    f.assistant(1);
    f.done(0, json!("old"));
    f.cancel();
    let mut p = PresentationState::bind(&f.cp);
    assert!(!p.began());
    assert_eq!(p.message_baseline(), f.cp.messages.len());
    assert!(p
        .next_start(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    assert!(p
        .next_final(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    assert_eq!(p.end(&f.cp).unwrap(), Some(false));
    assert_eq!(p.end(&f.cp).unwrap(), None);
}

#[test]
fn failed_commit_flushes_only_committed_then_error_then_end() {
    let mut f = Fixture::new();
    let mut p = PresentationState::bind(&f.cp);
    f.assistant(3);
    f.done(0, json!("committed"));
    assert_eq!(
        p.next_start(&f.cp, ToolExecutionMode::Parallel)
            .unwrap()
            .unwrap()
            .index,
        0
    );
    let failed = f.start(1, true);
    // The failed candidate never enters this checkpoint. A real store hook is
    // separately required for owner release; this test checks the pure reducer.
    p.fail();
    assert!(!p
        .accepts_progress(&f.cp, &failed.operation, ToolExecutionMode::Parallel)
        .unwrap());
    assert!(!p.report_error(&f.cp).unwrap());
    assert_eq!(p.end(&f.cp).unwrap(), None);
    assert_eq!(
        p.next_final(&f.cp, ToolExecutionMode::Parallel)
            .unwrap()
            .unwrap()
            .index,
        0
    );
    assert!(p
        .next_final(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .is_none());
    assert_eq!(p.end(&f.cp).unwrap(), None);
    assert!(p.report_error(&f.cp).unwrap());
    assert!(!p.report_error(&f.cp).unwrap());
    assert_eq!(p.end(&f.cp).unwrap(), Some(true));
    assert_eq!(p.end(&f.cp).unwrap(), None);
}

#[test]
fn completion_can_reserve_next_round_before_old_finals_are_pulled() {
    let mut f = Fixture::new();
    let mut p = PresentationState::bind(&f.cp);
    f.assistant(1);
    f.done(0, json!("answer"));
    p.next_start(&f.cp, ToolExecutionMode::Parallel).unwrap();
    assert!(f.cp.pair_tools(&f.owner).unwrap());
    f.assistant(1);
    let old = p
        .next_final(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .unwrap();
    assert_eq!(
        old,
        ToolPosition {
            run: 1,
            round: 1,
            index: 0
        }
    );
    f.start(1, true);
    let next = p
        .next_start(&f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .unwrap();
    assert_eq!(
        next,
        ToolPosition {
            run: 1,
            round: 2,
            index: 1
        }
    );
}

#[test]
fn stale_run_and_older_snapshot_are_refused() {
    let mut f = Fixture::new();
    let mut p = PresentationState::bind(&f.cp);
    let before = f.cp.clone();
    f.assistant(1);
    p.next_start(&f.cp, ToolExecutionMode::Parallel).unwrap();
    assert_eq!(
        p.next_start(&before, ToolExecutionMode::Parallel),
        Err(PresentationError::OlderSnapshot)
    );
    f.done(0, json!("done"));
    p.next_final(&f.cp, ToolExecutionMode::Parallel).unwrap();
    assert!(f.cp.pair_tools(&f.owner).unwrap());
    f.finish();
    f.successor();
    assert_eq!(
        p.next_start(&f.cp, ToolExecutionMode::Parallel),
        Err(PresentationError::Identity)
    );
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_reused_call_ids_across_rounds_and_runs(n in 1usize..6, text in ".{0,40}") {
        let mut f=Fixture::new(); let mut all=BTreeSet::new();
        for run in 1..=2 {
            if run>1 { f.successor(); }
            let mut p=PresentationState::bind(&f.cp);
            for round in 1..=2 {
                f.assistant(n); let base=f.cp.tools.len()-n;
                for i in 0..n {
                    let expected=json!({"run":run,"round":round,"call":i,"text":text});
                    f.done(base+i,expected);
                    let at=p.next_start(&f.cp,ToolExecutionMode::Parallel).unwrap().unwrap();
                    prop_assert_eq!(at,ToolPosition {run,round,index:base+i});
                }
                for i in 0..n {
                    let at=p.next_final(&f.cp,ToolExecutionMode::Parallel).unwrap().unwrap();
                    prop_assert_eq!(at,ToolPosition {run,round,index:base+i});
                    let t=&f.cp.tools[at.index];
                    prop_assert!(all.insert((at.run,at.round,t.call.id.clone())));
                    prop_assert_eq!(&t.state,&ToolState::Done(ToolOutcome::Completed{
                        value:json!({"run":run,"round":round,"call":i,"text":text}),error:false,terminate:false}));
                }
                prop_assert!(f.cp.pair_tools(&f.owner).unwrap());
                prop_assert!(p.next_final(&f.cp,ToolExecutionMode::Parallel).unwrap().is_none());
                f.cp.validate().unwrap();
            }
            f.finish(); prop_assert_eq!(p.end(&f.cp).unwrap(),Some(true));
        }
        prop_assert_eq!(all.len(),4*n);
    }
}

#[test]
fn failed_sequential_commit_does_not_start_later_pending_call() {
    let mut f = Fixture::new();
    let mut p = PresentationState::bind(&f.cp);
    f.assistant(3);
    let mode = ToolExecutionMode::Sequential;
    f.done(0, json!("committed"));
    assert_eq!(p.next_start(&f.cp, mode).unwrap().unwrap().index, 0);
    assert_eq!(p.next_final(&f.cp, mode).unwrap().unwrap().index, 0);
    f.start(1, false);
    assert_eq!(p.next_start(&f.cp, mode).unwrap().unwrap().index, 1);
    // A refused commit leaves this last observed checkpoint nonterminal.
    assert!(!matches!(f.cp.phase, Phase::Terminal(_)));
    p.fail();
    assert_eq!(p.next_start(&f.cp, mode).unwrap(), None);
    assert_eq!(p.next_final(&f.cp, mode).unwrap(), None);
    assert!(p.report_error(&f.cp).unwrap());
    assert_eq!(p.end(&f.cp).unwrap(), Some(true));
}

#[test]
fn fixed_point_drain_restarts_at_starts_after_a_sequential_final() {
    use super::super::{
        catalog::ToolCatalog,
        drain::{next_tool, ToolPlan},
    };
    let catalog = ToolCatalog::new([]).unwrap();
    let mut f = Fixture::new();
    let mut p = PresentationState::bind(&f.cp);
    f.assistant(3);
    f.done(0, json!("first"));
    f.start(1, false);
    assert!(matches!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Sequential).unwrap(),
        Some(ToolPlan::Start(ToolPosition { index: 0, .. }))
    ));
    assert!(!p.presented_or_old(&f.cp, 0).unwrap());
    let events = f.cp.events.len();
    assert!(matches!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Sequential).unwrap(),
        Some(ToolPlan::Final(ToolPosition { index: 0, .. }))
    ));
    assert!(p.presented_or_old(&f.cp, 0).unwrap());
    assert!(!p.presented_or_old(&f.cp, 1).unwrap());
    assert!(matches!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Sequential).unwrap(),
        Some(ToolPlan::Start(ToolPosition { index: 1, .. }))
    ));
    assert!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Sequential)
            .unwrap()
            .is_none()
    );
    assert_eq!(
        f.cp.events.len(),
        events,
        "no runner transition between final and next start"
    );
}

#[test]
fn tool_message_barrier_distinguishes_old_current_and_future_records() {
    use super::super::{
        catalog::ToolCatalog,
        drain::{next_tool, ToolPlan},
    };
    let catalog = ToolCatalog::new([]).unwrap();
    let mut f = Fixture::new();
    f.assistant(2);
    f.done(0, json!("old"));
    let mut p = PresentationState::bind(&f.cp);
    assert!(p.presented_or_old(&f.cp, 0).unwrap());
    assert!(!p.presented_or_old(&f.cp, 1).unwrap());
    assert!(!p.presented_or_old(&f.cp, 2).unwrap());
    f.done(1, json!("new"));
    assert!(matches!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Parallel).unwrap(),
        Some(ToolPlan::Start(ToolPosition { index: 1, .. }))
    ));
    assert!(!p.presented_or_old(&f.cp, 1).unwrap());
    assert!(matches!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Parallel).unwrap(),
        Some(ToolPlan::Final(ToolPosition { index: 1, .. }))
    ));
    assert!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Parallel)
            .unwrap()
            .is_none()
    );
    assert!(f.cp.pair_tools(&f.owner).unwrap());
    f.assistant(1);
    f.start(2, true);
    assert!(matches!(
        next_tool(&mut p, &f.cp, &catalog, ToolExecutionMode::Parallel).unwrap(),
        Some(ToolPlan::Start(ToolPosition { index: 2, .. }))
    ));
    assert!(p.presented_or_old(&f.cp, 0).unwrap());
    assert!(p.presented_or_old(&f.cp, 1).unwrap());
    assert!(!p.presented_or_old(&f.cp, 2).unwrap());
}
