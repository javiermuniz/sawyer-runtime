//! Refinement points inside two actual combined Runtime commits. Intermediate
//! candidates are captured inside the real completion closure; they are neither
//! durable nor externally observed. The next spec action exposes the committed
//! final state without a second Rust mutation. No actor may interleave the pair.
#![allow(clippy::unwrap_used)]
use quint_connect::{switch, Driver, Result, State, Step};
use sawyer_runtime::{checkpoint::*, protocol::*, store::*};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::BTreeSet,
    sync::{Arc, Mutex},
};
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticket {
    owner: u64,
    run_id: u64,
    operation: u64,
}
#[derive(Debug, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Kernel {
    run_id: u64,
    owner: u64,
    operation: u64,
    phase: String,
    tool: String,
    active: Ticket,
    execution: Ticket,
    closed: bool,
    cancelled: bool,
}
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
struct World {
    wire: BTreeSet<Ticket>,
    dispatches: Vec<Ticket>,
    started: BTreeSet<Ticket>,
    done: BTreeSet<Ticket>,
}
#[derive(Debug, PartialEq, Deserialize)]
struct Known {
    known: bool,
    wrote: bool,
}
#[derive(Debug, PartialEq, Deserialize)]
struct Projection {
    #[serde(rename = "effects_trace_protocol::effects_protocol::k")]
    k: Kernel,
    #[serde(rename = "effects_trace_protocol::effects_protocol::w")]
    w: World,
    #[serde(rename = "effects_trace_protocol::effects_protocol::g")]
    g: Known,
}
#[derive(Clone, Default)]
struct Disk(Arc<Mutex<Vec<Checkpoint>>>);
impl Store for Disk {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, cp: &Checkpoint) -> std::result::Result<(), Error> {
        self.0.lock().unwrap().push(cp.clone());
        Ok(())
    }
}
struct Intermediate {
    cp: Checkpoint,
    next: &'static str,
    writes: usize,
}
struct Composed {
    runtime: Runtime,
    owner: Owner,
    disk: Disk,
    world: World,
    intermediate: Option<Intermediate>,
    pairs: Arc<Mutex<usize>>,
}
fn operations(cp: &Checkpoint) -> Vec<&OperationId> {
    cp.events
        .iter()
        .filter_map(|event| match &event.kind {
            EventKind::ModelIntent { operation, .. } | EventKind::ToolIntent { operation, .. } => {
                Some(operation)
            }
            _ => None,
        })
        .collect()
}
fn ticket(cp: &Checkpoint, op: &OperationId) -> Ticket {
    Ticket {
        owner: op.owner,
        run_id: op.run,
        operation: operations(cp).iter().position(|v| *v == op).unwrap() as u64 + 1,
    }
}
impl Composed {
    fn new(pairs: Arc<Mutex<usize>>) -> Self {
        let disk = Disk::default();
        let runtime = Runtime::open(
            Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
            Box::new(disk.clone()),
        )
        .unwrap();
        let owner = runtime.claim().unwrap();
        Self {
            runtime,
            owner,
            disk,
            world: World::default(),
            intermediate: None,
            pairs,
        }
    }
    fn writes(&self) -> usize {
        self.disk.0.lock().unwrap().len()
    }
    fn model(&self) -> (OperationId, Ticket) {
        let cp = self.runtime.snapshot().unwrap();
        let Phase::Model { operation, .. } = &cp.phase else {
            panic!("model")
        };
        (operation.clone(), ticket(&cp, operation))
    }
    fn dispatch(&self) -> Dispatch {
        let cp = self.runtime.snapshot().unwrap();
        let ToolState::Running(dispatch) = &cp.tools[0].state else {
            panic!("running")
        };
        dispatch.clone()
    }
    fn combined(
        &mut self,
        next: &'static str,
        complete: impl FnOnce(&mut Checkpoint) -> std::result::Result<(), Error>,
    ) -> Result {
        let writes = self.writes();
        let mut intermediate = None;
        let effect = self.owner.complete_and_advance(|cp| {
            complete(cp)?;
            intermediate = Some(cp.clone());
            Ok(None)
        })?;
        assert!(matches!(
            (next, effect),
            ("ModelIntent", Effect::Model { .. })
                | ("Finish", Effect::Finished(Terminal::Completed))
        ));
        assert_eq!(
            self.writes(),
            writes + 1,
            "one actual store commit for the pair"
        );
        self.intermediate = Some(Intermediate {
            cp: intermediate.unwrap(),
            next,
            writes: self.writes(),
        });
        Ok(())
    }
    fn expose(&mut self, next: &str) -> bool {
        let Some(intermediate) = self.intermediate.take() else {
            return false;
        };
        assert_eq!(next, intermediate.next);
        assert_eq!(
            self.writes(),
            intermediate.writes,
            "the second logical action must not commit again"
        );
        assert_eq!(
            &self.runtime.snapshot().unwrap(),
            self.disk.0.lock().unwrap().last().unwrap()
        );
        *self.pairs.lock().unwrap() += 1;
        true
    }
}
impl State<Composed> for Projection {
    fn from_driver(d: &Composed) -> Result<Self> {
        let cp = if let Some(mid) = &d.intermediate {
            mid.cp.clone()
        } else {
            d.runtime.snapshot()?
        };
        let tool = cp.tools.first();
        let tool_state = match tool.map(|t| &t.state) {
            None => "absent",
            Some(ToolState::Pending | ToolState::Authorizing | ToolState::Prepared(_)) => {
                "prepared"
            }
            Some(ToolState::Running(_)) => "reserved",
            Some(ToolState::Done(_)) => "done",
            _ => panic!("outside fixed witness"),
        };
        let active = match &cp.phase {
            Phase::Model { operation, .. } => ticket(&cp, operation),
            _ => Ticket::default(),
        };
        let phase = match cp.phase {
            Phase::Ready => "ready",
            Phase::Model { .. } => "model",
            Phase::Tools if tool_state == "done" => "ready",
            Phase::Tools => "tools",
            Phase::Finishing => "finishing",
            Phase::Terminal(_) => "closed",
            _ => panic!("outside fixed witness"),
        };
        let (known, wrote) = match tool.map(|t| &t.state) {
            Some(ToolState::Done(ToolOutcome::Completed { value, .. })) => {
                (true, value["wrote"] == true)
            }
            _ => (false, false),
        };
        Ok(Self {
            k: Kernel {
                run_id: cp.run,
                owner: cp.owner_generation,
                operation: operations(&cp).len() as u64,
                phase: phase.into(),
                tool: tool_state.into(),
                active,
                execution: tool
                    .and_then(|t| t.execution.as_ref())
                    .map(|op| ticket(&cp, op))
                    .unwrap_or_default(),
                closed: matches!(cp.phase, Phase::Terminal(_)),
                cancelled: cp.cancel_requested,
            },
            w: d.world.clone(),
            g: Known { known, wrote },
        })
    }
}
impl Driver for Composed {
    type State = Projection;
    fn config() -> quint_connect::Config {
        quint_connect::Config {
            state: &[],
            nondet: &["effects_trace::effects_trace_protocol::taken"],
        }
    }
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> Result {
        if let Some(mid) = &self.intermediate {
            assert_eq!(
                step.action_taken, mid.next,
                "no actor between refinement points"
            );
        }
        switch!(step {
            init=>*self=Self::new(self.pairs.clone()),
            ModelIntent=>{if !self.expose("ModelIntent") {assert!(matches!(self.owner.advance()?,Effect::Model{..}));}},
            ModelDispatch=>{let (_,ticket)=self.model();assert!(self.world.wire.insert(ticket));},
            ModelAnswer(modelTicket:Ticket)=>{
                let (operation,ticket)=self.model();assert_eq!(ticket,modelTicket);
                let tool=self.runtime.snapshot()?.tools.is_empty();
                let result=ModelResult {message:Message {id:Id("answer".into()),role:Role::Assistant,content:if tool {vec![Content::ToolCall(Call {id:Id("call".into()),name:"write".into(),arguments:Arguments::Complete(json!({})),metadata:Default::default()})]} else {vec![Content::Text("done".into())]},metadata:Default::default()},truncated:false,usage:json!({})};
                if tool {self.runtime.transaction(|cp|cp.model_result(&operation,result))?;}
                else {self.combined("Finish",|cp|cp.model_result(&operation,result))?;}
            },
            Reserve=>{
                // Same scheduling abstraction as effects.qnt: authorization
                // identities do not enter its model/tool ticket numbering.
                let Effect::Authorize {run,round,epoch,scope,call,operation,policy_revision}=self.owner.advance()? else {panic!("authorize")};
                self.runtime.transaction(|cp|cp.authorize(Grant {run,round,epoch,scope,call,authorization:operation,policy_revision,effect:EffectClass::NonIdempotent,parallel:false,host:Default::default()}))?;
                assert!(matches!(self.owner.advance()?,Effect::Execute(_)));
            },
            Execute=>{let dispatch=self.dispatch();let t=ticket(&self.runtime.snapshot()?,&dispatch.operation);assert!(self.world.started.insert(t.clone()));self.world.dispatches.push(t);},
            ExternalComplete=>{let dispatch=self.dispatch();let t=ticket(&self.runtime.snapshot()?,&dispatch.operation);assert!(self.world.started.contains(&t));assert!(self.world.done.insert(t));},
            ToolAnswer=>{
                let dispatch=self.dispatch();let t=ticket(&self.runtime.snapshot()?,&dispatch.operation);assert!(self.world.done.contains(&t));
                self.combined("ModelIntent",|cp|cp.tool_result(&dispatch,ToolOutcome::Completed {value:json!({"wrote":true}),error:false,terminate:false}).map(|_|()))?;
            },
            Finish=>assert!(self.expose("Finish"))
        })
    }
}
#[test]
#[ignore = "needs the quint CLI; run by verify.yml"]
fn quint_composed_completion_and_advance_refine_two_steps_with_one_commit() -> Result {
    use quint_connect::runner::{run_test, Config, TestConfig};
    let pairs = Arc::new(Mutex::new(0));
    run_test(
        Composed::new(pairs.clone()),
        Config {
            test_name: "composition/two-steps-one-commit".into(),
            gen_config: TestConfig {
                spec: concat!(
                    env!("CARGO_MANIFEST_DIR"),
                    "/specs/kernel/effects_trace.qnt"
                )
                .into(),
                main: Some("effects_trace".into()),
                test: "refine_composedCycleTest".into(),
                max_samples: Some(1),
                seed: "1".into(),
            },
        },
    )?;
    assert_eq!(*pairs.lock().unwrap(), 2);
    Ok(())
}
