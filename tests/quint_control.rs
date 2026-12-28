#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use sawyer_runtime::{checkpoint::*, protocol::*};
use serde::Deserialize;
use serde_json::json;
mod common;
use common::{step as advance, OwnedCheckpoint};

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ModelState {
    #[serde(rename = "control_fixed::control::phase")]
    phase: i64,
    #[serde(rename = "control_fixed::control::epoch")]
    epoch: i64,
    #[serde(rename = "control_fixed::control::accepted")]
    accepted: bool,
    #[serde(rename = "control_fixed::control::applied")]
    applied: bool,
    #[serde(rename = "control_fixed::control::target")]
    target: i64,
    #[serde(rename = "control_fixed::control::badDispatch")]
    bad_dispatch: bool,
    #[serde(rename = "control_fixed::control::effects")]
    effects: i64,
}
struct RuntimeDriver {
    checkpoint: OwnedCheckpoint,
    dispatched_after_barrier: bool,
}
impl Default for RuntimeDriver {
    fn default() -> Self {
        let mut checkpoint = OwnedCheckpoint::from(Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ));
        advance(&mut checkpoint).unwrap();
        Self {
            checkpoint,
            dispatched_after_barrier: false,
        }
    }
}
fn control() -> AdmittedControl {
    AdmittedControl {
        id: Id("control".into()),
        lane: Id("lane".into()),
        principal: "operator".into(),
        scope: "scope".into(),
        kind: ControlKind::Steer(
            Message {
                id: Id("steer".into()),
                role: Role::User,
                content: vec![Content::Text("change".into())],
                metadata: Default::default(),
            }
            .into(),
        ),
    }
}
fn model_result(round: u64, with_tool: bool) -> ModelResult {
    ModelResult {
        message: Message {
            id: Id(format!("response-{round}")),
            role: Role::Assistant,
            content: if with_tool {
                vec![Content::ToolCall(Call {
                    id: Id("call".into()),
                    name: "write".into(),
                    arguments: Arguments::Complete(json!({})),
                    metadata: Default::default(),
                })]
            } else {
                vec![Content::Text("done".into())]
            },
            metadata: Default::default(),
        },
        truncated: false,
        usage: json!({}),
    }
}
fn outcome() -> ToolOutcome {
    ToolOutcome::Completed {
        value: json!("written"),
        error: false,
        terminate: false,
    }
}
impl State<RuntimeDriver> for ModelState {
    fn from_driver(d: &RuntimeDriver) -> Result<Self> {
        let s = &d.checkpoint;
        let phase = match &s.phase {
            Phase::Model { .. } | Phase::ModelFailed { .. } => 0,
            Phase::Terminal(_) => 4,
            Phase::Tools => match &s.tools[0].state {
                ToolState::Running(_) => 2,
                ToolState::Uncertain { .. } => 5,
                ToolState::Done(_) | ToolState::Suppressed(_) => 3,
                _ => 1,
            },
            Phase::Ready | Phase::Finishing => 3,
            _ => anyhow::bail!("unexpected phase"),
        };
        Ok(Self {
            phase,
            epoch: s.epoch as i64,
            accepted: !s.controls.is_empty(),
            applied: s.controls.first().is_some_and(|c| c.applied),
            target: s.controls.first().map_or(0, |c| c.run as i64),
            bad_dispatch: d.dispatched_after_barrier,
            effects: s.dispatched as i64,
        })
    }
}
impl Driver for RuntimeDriver {
    type State = ModelState;
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init => { *self=Self::default(); },
            Admit => { self.checkpoint.admit(control(),Durability::Volatile)?; },
            Duplicate => { self.checkpoint.admit(control(),Durability::Volatile)?; },
            Response => { let Phase::Model {operation,..}=self.checkpoint.phase.clone() else { anyhow::bail!("expected model"); }; self.checkpoint.model_result(&operation,model_result(1,true))?; },
            Reserve => {
                let Effect::Authorize {operation,policy_revision,run,round,epoch,scope,call}=advance(&mut self.checkpoint)? else { anyhow::bail!("expected authorization"); };
                self.checkpoint.authorize(Grant { host: Default::default(),authorization:operation,run,round,epoch,scope,call,policy_revision,effect:EffectClass::NonIdempotent,parallel:false})?;
                let Effect::Execute(grant)=advance(&mut self.checkpoint)? else { anyhow::bail!("expected reservation"); };
                self.dispatched_after_barrier=grant.grant.epoch!=self.checkpoint.epoch;
            },
            Suppress => { self.checkpoint.suppress_stale(); },
            Complete => {
                let ToolState::Running(grant)=self.checkpoint.tools[0].state.clone() else { anyhow::bail!("expected in-flight tool"); };
                self.checkpoint.tool_result(&grant,outcome())?;
            },
            Apply => {
                let Effect::Model {operation,round,..}=advance(&mut self.checkpoint)? else { anyhow::bail!("expected revised model"); };
                self.checkpoint.model_result(&operation,model_result(round,false))?;
            },
            Finish => {
                let effect=advance(&mut self.checkpoint)?;
                if let Effect::Model {operation,round,..}=effect {
                    self.checkpoint.model_result(&operation,model_result(round,false))?;
                    advance(&mut self.checkpoint)?;
                }
            },
            Crash => { self.checkpoint.recover()?; },
            Reconcile => {
                let ToolState::Uncertain {dispatch:grant,..}=self.checkpoint.tools[0].state.clone() else { anyhow::bail!("expected uncertain tool"); };
                self.checkpoint.reconcile(&grant,outcome())?;
            },
            Restart => { self.checkpoint.state=serde_json::from_slice(&serde_json::to_vec(&self.checkpoint.state)?)?; }
        })
    }
}
#[quint_run(
    spec = "specs/kernel/control.qnt",
    main = "control_fixed",
    max_samples = 64,
    max_steps = 20
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_control() -> impl Driver {
    RuntimeDriver::default()
}
