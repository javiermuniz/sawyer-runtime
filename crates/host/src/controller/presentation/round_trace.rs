//! Real kernel transitions for the reserved-round ordering model. Structural
//! offers are deliberately invalid input; no legitimate action edits counters.
use super::{tests::Fixture, *};
use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use sawyer_runtime::{checkpoint::Effect, protocol::*};
use serde::Deserialize;
use serde_json::json;
use std::collections::BTreeMap;

#[derive(Clone, Debug, Deserialize)]
struct SnapshotKey {
    events: u64,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct SnapshotProjection {
    round: u64,
    phase: String,
    tools: BTreeSet<u64>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct CursorProjection {
    round: u64,
    floor: usize,
    speculative: bool,
    old: BTreeSet<u64>,
    starts: BTreeSet<u64>,
    finals: BTreeSet<u64>,
    recovery: BTreeSet<u64>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Spec {
    #[serde(rename = "host_presentation_round_fixed::host_presentation_round_protocol::cp")]
    cp: SnapshotProjection,
    #[serde(rename = "host_presentation_round_fixed::host_presentation_round_protocol::cursor")]
    cursor: CursorProjection,
}
struct RoundDriver {
    f: Fixture,
    p: PresentationState,
    resolution: Option<OperationId>,
    snapshots: BTreeMap<u64, Checkpoint>,
    logical_events: u64,
}
impl RoundDriver {
    fn new() -> Self {
        let f = Fixture::new();
        let p = PresentationState::bind(&f.cp);
        let snapshots = BTreeMap::from([(0, f.cp.clone())]);
        Self {
            f,
            p,
            resolution: None,
            snapshots,
            logical_events: 0,
        }
    }
    fn save(&mut self, n: u64) {
        self.logical_events += n;
        self.snapshots
            .insert(self.logical_events, self.f.cp.clone());
    }
    fn model_operation(&self) -> OperationId {
        let Phase::Model { operation, .. } = &self.f.cp.phase else {
            panic!("model phase")
        };
        operation.clone()
    }
    fn reserve(&mut self) {
        if self.f.cp.paused {
            self.f.admit(ControlKind::Resume);
        }
        assert!(matches!(
            self.f.cp.advance(&self.f.owner).unwrap(),
            Effect::Model { .. }
        ));
        self.save(1);
    }
    fn fail(&mut self) {
        let operation = self.model_operation();
        let partial = Message {
            id: Id(format!(
                "{}:{}:{}:interrupted",
                operation.owner, operation.run, operation.sequence
            )),
            role: Role::Assistant,
            content: vec![Content::Text("partial".into())],
            metadata: Default::default(),
        };
        let Some(Effect::ResolveStream { operation, .. }) = self
            .f
            .cp
            .model_failure(
                &operation,
                ModelFailure {
                    message: "fixture".into(),
                    transient: true,
                    output_started: true,
                    partial: Some(partial),
                    reset_supported: false,
                    retry_after_ms: 0,
                },
            )
            .unwrap()
        else {
            panic!("resolution")
        };
        self.resolution = Some(operation);
        self.save(1);
    }
    fn rollback(&mut self, terminal: bool) {
        self.f.admit(if terminal {
            ControlKind::Cancel
        } else {
            ControlKind::Pause
        });
        assert!(self
            .f
            .cp
            .stream_resolved(&self.resolution.take().unwrap())
            .unwrap());
        let effect = self.f.cp.advance(&self.f.owner).unwrap();
        assert!(matches!(effect, Effect::Wait | Effect::Finished(_)));
        self.save(1);
    }
    fn result(&mut self, tools: bool) {
        let operation = self.model_operation();
        let message = Message {
            id: Id(format!("{}:{}:assistant", self.f.cp.run, self.f.cp.rounds)),
            role: Role::Assistant,
            content: if tools {
                vec![Content::ToolCall(Call {
                    id: Id(format!("call:{}", self.f.cp.rounds)),
                    name: "tool".into(),
                    arguments: Arguments::Complete(json!({})),
                    metadata: Default::default(),
                })]
            } else {
                vec![]
            },
            metadata: Default::default(),
        };
        self.f
            .cp
            .model_result(
                &operation,
                ModelResult {
                    message,
                    usage: json!({}),
                    truncated: false,
                },
            )
            .unwrap();
        if tools {
            let i = self.f.cp.tools.len() - 1;
            self.f.done(i, json!("result"));
        } else {
            assert!(matches!(
                self.f.cp.advance(&self.f.owner).unwrap(),
                Effect::Finished(_)
            ));
        }
        self.save(1);
    }
    fn structural(&self, kind: &str) {
        let mut cp = self.f.cp.clone();
        cp.rounds = self.p.round - if kind == "skip_round" { 2 } else { 1 };
        cp.phase = if kind == "wrong_phase" {
            Phase::Model {
                operation: OperationId {
                    lane: cp.lane.clone(),
                    owner: cp.owner_generation,
                    run: cp.run,
                    sequence: cp.next_operation,
                },
                round: cp.rounds,
                epoch: cp.epoch,
                attempt: 0,
            }
        } else {
            Phase::Ready
        };
        if kind == "changed_floor" {
            cp.tools.push(ToolRecord {
                round: self.p.round,
                epoch: cp.epoch,
                call: Call {
                    id: Id("adversary".into()),
                    name: "tool".into(),
                    arguments: Arguments::Complete(json!({})),
                    metadata: Default::default(),
                },
                state: ToolState::Pending,
                authorization: None,
                execution: None,
                paired: false,
                held: None,
            });
        }
        // Deliberately not cp.validate(): this tests a corrupt reducer input.
        assert_eq!(
            self.p.check(&cp),
            Err(PresentationError::OlderSnapshot),
            "{kind}"
        );
    }
}
impl RoundDriver {
    fn act(&mut self, step: &Step) -> Result {
        switch!(step {
            init=>{*self=Self::new();},
            Reserve=>self.reserve(),
            Fail=>self.fail(),
            Rollback(terminal:bool)=>self.rollback(terminal),
            CommitTools=>self.result(true),
            FinishEmpty=>self.result(false),
            PairReserve=>{
                assert!(matches!(self.f.cp.advance(&self.f.owner)?,Effect::Model{..}));self.save(2);
            },
            FinishTools=>{
                self.f.admit(ControlKind::Cancel);
                assert!(matches!(self.f.cp.advance(&self.f.owner)?,Effect::Finished(_)));self.save(1);
            },
            ObserveCurrent=>self.p.observe(&self.f.cp)?,
            AdvanceCursor=>self.p.observe(&self.f.cp)?,
            Present=>{
                let before=self.p.round;
                let at=self.p.next_start(&self.f.cp,ToolExecutionMode::Parallel)?.unwrap();
                assert_eq!(at.round,before);
                assert_eq!(self.p.next_final(&self.f.cp,ToolExecutionMode::Parallel)?.unwrap(),at);
            },
            OfferOld(old:SnapshotKey)=>{
                assert_eq!(self.p.check(&self.snapshots[&old.events]),Err(PresentationError::OlderSnapshot));
            },
            OfferStructural(kind:String)=>self.structural(&kind),
        })
    }
}
impl Driver for RoundDriver {
    type State = Spec;
    fn step(&mut self, step: &Step) -> Result {
        self.act(step)?;
        self.f.cp.validate()?;
        Ok(())
    }
}
impl State<RoundDriver> for Spec {
    fn from_driver(d: &RoundDriver) -> Result<Self> {
        let cp = &d.f.cp;
        let rounds =
            |indices: &BTreeSet<usize>| indices.iter().map(|i| cp.tools[*i].round).collect();
        let phase = match cp.phase {
            Phase::Ready => "ready",
            Phase::Model { .. } => "model",
            Phase::ModelFailed { .. } => "failed",
            Phase::Tools => "tools",
            Phase::Terminal(_) => "terminal",
            Phase::Finishing => panic!("unobserved finishing"),
            _ => anyhow::bail!("unexpected phase"),
        };
        Ok(Self {
            cp: SnapshotProjection {
                round: cp.rounds,
                phase: phase.into(),
                tools: cp.tools.iter().map(|t| t.round).collect(),
            },
            cursor: CursorProjection {
                round: d.p.round,
                floor: d.p.floor,
                speculative: d.p.speculative_round,
                old: rounds(&d.p.old),
                starts: rounds(&d.p.starts),
                finals: rounds(&d.p.finals),
                recovery: rounds(&d.p.recovery),
            },
        })
    }
}
#[quint_run(
    spec = "../../specs/host/presentation.qnt",
    main = "host_presentation_round_fixed",
    max_samples = 500,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_host_presentation_round_order() -> impl Driver {
    RoundDriver::new()
}

#[test]
fn two_rollbacks_and_reservations_can_be_missed_before_one_observation() {
    let mut d = RoundDriver::new();
    d.reserve();
    d.p.observe(&d.f.cp).unwrap();
    d.result(true);
    d.p.next_start(&d.f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .unwrap();
    d.p.next_final(&d.f.cp, ToolExecutionMode::Parallel)
        .unwrap()
        .unwrap();
    assert!(matches!(
        d.f.cp.advance(&d.f.owner).unwrap(),
        Effect::Model { .. }
    ));
    d.p.observe(&d.f.cp).unwrap();
    assert_eq!(d.p.round, 2);
    let before = d.p.seen_events;
    for i in 0..2 {
        d.fail();
        d.rollback(false);
        if i == 0 {
            d.reserve();
        }
    }
    assert_eq!(d.f.cp.rounds, 1);
    d.p.observe(&d.f.cp).unwrap();
    assert_eq!(d.p.round, 1);
    assert!(d.p.seen_events > before);
    assert_eq!(d.p.floor, 1);
    assert!(d.p.starts.is_empty() && d.p.finals.is_empty());
}

#[test]
fn two_real_overflow_retries_reuse_a_model_round_without_rejecting_the_snapshot() {
    use sawyer_runtime::context::ContextAnswer;
    let mut cp = Checkpoint::new(
        Id("overflow".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    cp.configure_context(vec![], 2).unwrap();
    let owner = cp.claim_owner().unwrap();
    let mut p = PresentationState::bind(&cp);
    let Effect::PrepareContext(initial) = cp.advance(&owner).unwrap() else {
        panic!("initial context")
    };
    assert!(cp
        .context_result(&initial, ContextAnswer::Unchanged)
        .unwrap());
    let mut effect = cp.advance(&owner).unwrap();
    for _ in 0..2 {
        let Effect::Model { operation, .. } = effect else {
            panic!("model")
        };
        p.observe(&cp).unwrap();
        assert_eq!(cp.rounds, 1);
        let failure = ModelFailure {
            message: "overflow".into(),
            transient: false,
            output_started: true,
            partial: Some(Message {
                id: Id(format!(
                    "{}:{}:{}:interrupted",
                    operation.owner, operation.run, operation.sequence
                )),
                role: Role::Assistant,
                content: vec![],
                metadata: Default::default(),
            }),
            reset_supported: false,
            retry_after_ms: 0,
        };
        let Some(Effect::ResolveStream { operation, .. }) =
            cp.model_overflow(&operation, failure).unwrap()
        else {
            panic!("resolve")
        };
        p.observe(&cp).unwrap();
        assert!(cp.stream_resolved(&operation).unwrap());
        let Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
            panic!("overflow context")
        };
        assert!(request.overflow);
        assert_eq!(cp.rounds, 0);
        p.observe(&cp).unwrap();
        // Kernel projection test, not a claim that the typed compactor returns
        // Unchanged on overflow. Public tests cover actual shrinking summaries.
        assert!(cp
            .context_result(&request, ContextAnswer::Unchanged)
            .unwrap());
        effect = cp.advance(&owner).unwrap();
    }
    assert_eq!(cp.context.as_ref().unwrap().overflow_used, 2);
    assert_eq!(cp.rounds, 1);
    p.observe(&cp).unwrap();
    cp.validate().unwrap();
}

#[test]
fn bind_on_failed_keep_accepts_settlement_but_retained_older_snapshot_refuses() {
    let mut d = RoundDriver::new();
    d.reserve();
    let stale = d.f.cp.clone();
    d.fail();
    d.p = PresentationState::bind(&d.f.cp);
    d.rollback(true);
    d.p.observe(&d.f.cp).unwrap();
    assert_eq!(d.p.round, 0);
    assert_eq!(d.p.check(&stale), Err(PresentationError::OlderSnapshot));
}

#[test]
fn committed_tool_round_cannot_be_decremented_even_with_equal_history() {
    let mut d = RoundDriver::new();
    d.reserve();
    d.p.observe(&d.f.cp).unwrap();
    d.result(true);
    d.p.observe(&d.f.cp).unwrap();
    let mut corrupt = d.f.cp.clone();
    corrupt.rounds = 0;
    corrupt.phase = Phase::Ready;
    assert_eq!(d.p.check(&corrupt), Err(PresentationError::OlderSnapshot));
}

#[test]
fn epoch_change_rolls_back_and_reserves_same_round_in_one_observed_commit() {
    let mut d = RoundDriver::new();
    d.reserve();
    d.p.observe(&d.f.cp).unwrap();
    d.fail();
    d.p.observe(&d.f.cp).unwrap();
    d.f.admit(ControlKind::Steer(
        Message {
            id: Id("new-steer".into()),
            role: Role::User,
            content: vec![Content::Text("new".into())],
            metadata: Default::default(),
        }
        .into(),
    ));
    assert!(d
        .f
        .cp
        .stream_resolved(&d.resolution.take().unwrap())
        .unwrap());
    let Effect::Model { round, .. } = d.f.cp.advance(&d.f.owner).unwrap() else {
        panic!("replacement model")
    };
    assert_eq!(round, 1);
    d.p.observe(&d.f.cp).unwrap();
    assert_eq!(d.p.round, 1);
    assert!(d.p.speculative_round);
}
