use super::*;
use quint_connect::{switch, Driver, State, Step};
use serde::Deserialize;

struct Matrix {
    checkpoint: Checkpoint,
    kind: usize,
}

impl Matrix {
    fn case(n: usize) -> Self {
        let phases = [
            "pending",
            "authorizing",
            "waiting",
            "prepared",
            "reserved",
            "done",
            "uncertain",
        ];
        let (checkpoint, _) = at(phases[(n / 6) % 7], n >= 42);
        Self {
            checkpoint,
            kind: n % 6,
        }
    }
}

#[derive(Debug, Deserialize, PartialEq)]
struct View {
    phase: String,
    epoch: u64,
    reserved: u64,
    sibling: bool,
    cause: String,
    events: usize,
    paused: bool,
    cancelled: bool,
}
impl State<Matrix> for View {
    fn from_driver(driver: &Matrix) -> quint_connect::Result<Self> {
        let cp = &driver.checkpoint;
        let record = cp.tools.last().unwrap();
        let phase = match record.state {
            ToolState::Pending => "pending",
            ToolState::Authorizing => "authorizing",
            ToolState::WaitingApproval => "waiting",
            ToolState::Prepared(_) => "prepared",
            ToolState::Running(_) => "reserved",
            ToolState::Done(_) => "done",
            ToolState::Uncertain { .. } => "uncertain",
            ToolState::Suppressed(_) => "skipped",
        };
        let cause = match &record.state {
            ToolState::Suppressed(SuppressionCause::Steer(id)) if id.0 == "new" => "Steer",
            ToolState::Suppressed(SuppressionCause::Cancel(id)) if id.0 == "new" => "Cancel",
            ToolState::Suppressed(_) => anyhow::bail!("unexpected suppression cause"),
            _ => "none",
        };
        cp.validate()?;
        Ok(Self {
            phase: phase.into(),
            epoch: cp.epoch,
            reserved: cp.dispatched,
            sibling: cp
                .tools
                .iter()
                .any(|t| t.call.id.0 == "reserved" && matches!(t.state, ToolState::Running(_))),
            cause: cause.into(),
            events: cp
                .events
                .iter()
                .filter(|e| matches!(e.kind, EventKind::Suppressed { .. }))
                .count(),
            paused: cp.paused,
            cancelled: cp.cancel_requested,
        })
    }
}
impl Driver for Matrix {
    type State = View;
    fn config() -> quint_connect::Config {
        quint_connect::Config {
            state: &["observed"],
            nondet: &["taken"],
        }
    }
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> quint_connect::Result {
        switch!(step {
            init => *self = Self::case(0),
            Setup(index:usize) => *self = Self::case(index),
            Admit => {
                admit(&mut self.checkpoint, controls()[self.kind].clone());
                self.checkpoint.suppress_stale();
            }
        })
    }
}
#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_control_cut_stage_matrix() -> quint_connect::Result {
    use quint_connect::runner::{run_test, Config, TestConfig};
    run_test(
        Matrix::case(0),
        Config {
            test_name: "control-cut/matrix".into(),
            gen_config: TestConfig {
                spec: "specs/control-cut/matrix.qnt".into(),
                main: Some("control_cut_matrix".into()),
                test: "matrixTest".into(),
                seed: "1".into(),
                max_samples: Some(1),
            },
        },
    )
}
