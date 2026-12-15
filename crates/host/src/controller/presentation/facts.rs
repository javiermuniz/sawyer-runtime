//! Test-only observation boundary. These are the complete checkpoint fields
//! read by the reducer: lane/run/owner, rounds, terminal phase, message/event
//! lengths, ordered tool rounds, disposition and execution operation identity.
//! No payload, grant policy or scheduling eligibility is inferred here.
use sawyer_runtime::{
    checkpoint::{Checkpoint, Phase, ToolRecord, ToolState},
    protocol::*,
};
use serde_json::Value;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Disposition {
    Pending,
    Running,
    Done,
    Suppressed,
    Uncertain,
}
#[derive(Clone, Debug)]
pub(super) struct ToolFact {
    pub round: u64,
    pub state: Disposition,
    pub execution: Option<OperationId>,
}
#[derive(Clone, Debug)]
pub(super) struct Facts {
    pub lane: Id,
    pub run: u64,
    pub owner: u64,
    pub rounds: u64,
    pub terminal: bool,
    pub messages: usize,
    pub events: usize,
    pub tools: Vec<ToolFact>,
}
impl Facts {
    pub fn from_checkpoint(cp: &Checkpoint) -> Self {
        Self {
            lane: cp.lane.clone(),
            run: cp.run,
            owner: cp.owner_generation,
            rounds: cp.rounds,
            terminal: matches!(cp.phase, Phase::Terminal(_)),
            messages: cp.messages.len(),
            events: cp.events.len(),
            tools: cp
                .tools
                .iter()
                .map(|t| ToolFact {
                    round: t.round,
                    execution: t.execution.clone(),
                    state: match t.state {
                        ToolState::Running(_) => Disposition::Running,
                        ToolState::Done(_) => Disposition::Done,
                        ToolState::Suppressed(_) => Disposition::Suppressed,
                        ToolState::Uncertain { .. } => Disposition::Uncertain,
                        _ => Disposition::Pending,
                    },
                })
                .collect(),
        }
    }
    /// Reconstruct only observable facts, with small dummy payloads. Every
    /// reconstruction validates, but is not claimed to be scheduler-reachable.
    pub fn checkpoint(&self) -> Checkpoint {
        let mut cp = Checkpoint::new(self.lane.clone(), "facts".into(), vec![], Limits::default());
        cp.run = self.run;
        cp.owner_generation = self.owner;
        cp.owner_active = true;
        cp.rounds = self.rounds;
        cp.phase = if self.terminal {
            Phase::Terminal(Terminal::Completed)
        } else {
            Phase::Ready
        };
        for i in 0..self.messages {
            cp.messages.push(Message {
                id: Id(format!("message-{i}")),
                role: Role::User,
                content: vec![],
                metadata: Default::default(),
            });
        }
        for i in 0..self.events {
            cp.events.push(Event {
                sequence: i as u64 + 1,
                run: self.run,
                epoch: 0,
                kind: EventKind::Finished(Terminal::Completed),
            });
        }
        cp.next_event = self.events as u64;
        for (i, f) in self.tools.iter().enumerate() {
            let call = Call {
                id: Id(format!("call-{i}")),
                name: "fact-tool".into(),
                arguments: Arguments::Complete(Value::Null),
                metadata: Default::default(),
            };
            let state = match f.state {
                Disposition::Pending => ToolState::Pending,
                Disposition::Done => {
                    assert!(
                        f.execution.is_some(),
                        "completed fact lacks its execution identity"
                    );
                    ToolState::Done(ToolOutcome::Completed {
                        value: Value::Null,
                        error: false,
                        terminate: false,
                    })
                }
                Disposition::Suppressed => {
                    ToolState::Suppressed(SuppressionCause::PolicyDenied("fact".into()))
                }
                Disposition::Uncertain | Disposition::Running => {
                    let operation = f
                        .execution
                        .clone()
                        .expect("uncertain fact needs its execution identity");
                    let dispatch = Dispatch {
                        operation: operation.clone(),
                        grant: Grant {
                            authorization: operation,
                            run: self.run,
                            round: f.round,
                            epoch: 0,
                            scope: "facts".into(),
                            policy_revision: "facts".into(),
                            call: call.clone(),
                            effect: EffectClass::NonIdempotent,
                            parallel: true,
                            host: Value::Null,
                        },
                    };
                    if f.state == Disposition::Running {
                        ToolState::Running(dispatch)
                    } else {
                        ToolState::Uncertain {
                            dispatch,
                            reason: "fact".into(),
                        }
                    }
                }
            };
            cp.tools.push(ToolRecord {
                round: f.round,
                epoch: 0,
                call,
                state,
                authorization: None,
                execution: f.execution.clone(),
                paired: false,
                held: None,
            });
        }
        cp.validate()
            .expect("fact builder must produce a valid checkpoint");
        cp
    }
}
