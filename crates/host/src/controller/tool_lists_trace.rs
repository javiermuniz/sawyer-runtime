//! The replay of `specs/kernel/tool_list_trace.qnt` on the real code. The
//! model imports nested.qnt, and this driver holds the driver of the nested
//! trace test in the same way: `NestedDriver` runs the round and the nested
//! calls on a real `Runtime`, and this file adds the tool lists.
//!
//! The real parts of the controller: `ToolLists` makes each change and each
//! restart, `ControllerHost::perform` answers each authorization, starts
//! each tool, and sends each model request. The policy, the tools, and the
//! provider are fixtures. Each history of the projection is an observation:
//! of a committed checkpoint, of a tool that started, of a result that the
//! controller gave, or of a request that the provider got.
//!
//! The last test of this file is not a replay. It gives the real runner the
//! order of the fixed run `swappedTest`: a change of the list between the
//! commit of a dispatch reservation and the read of the session.
use super::*;
use crate::controller::lists::{tool_list_label, Lists, ToolList, ToolLists, Withheld};
use quint_connect::{switch, Config, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::*,
    conformance::{
        corpus::{self, Corpus, Counts},
        logical_tools,
        nested::{slot, Nested, NestedDriver, NestedOffer, SLOTS},
        scheduling::{
            answer_kind, call_index, policy, project_grant, Offer, Projection as Round,
            SchedulingDriver, Ticket,
        },
    },
};
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

/// The policy text of the session. The round driver reads the number of a
/// policy revision after its last `:`, which is the serial of the list.
const POLICY: &str = "0";
/// The label and the system text of the complete list and of the reduced
/// list: the lists 0 and 1 of the model.
const LABELS: [&str; 2] = ["complete", "reduced"];
const TEXTS: [&str; 2] = ["the complete list", "the reduced list"];

fn expected_prompt(text: &str) -> String {
    format!(
        "{text}\n\n{}",
        sawyer_runtime_messages::call_description::guidance()
    )
}

/// Each tool start records the call, the implementation, and the live handle.
type Starts = Arc<Mutex<Vec<(String, u64, NestedCalls)>>>;

/// One implementation of a tool. It records its start, and it does not end.
struct Implementation {
    name: &'static str,
    number: u64,
    starts: Starts,
}
impl Tool for Implementation {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.into(),
            label: self.name.into(),
            description: String::new(),
            parameters: json!({"type":"object"}),
        }
    }
    /// The check tells the policy which implementation checked the call.
    fn check(&self, _: &Value) -> std::result::Result<ToolCheck, ToolError> {
        Ok(ToolCheck {
            effect: if self.number == 1 {
                ToolEffect::ReadOnly
            } else {
                ToolEffect::NonIdempotent
            },
        })
    }
    fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        panic!("the controller calls execute_nested")
    }
    fn execute_nested(
        &self,
        invocation: ToolInvocation,
        _: AbortSignal,
        calls: NestedCalls,
    ) -> ToolEventStream<'_> {
        self.starts
            .lock()
            .unwrap()
            .push((invocation.call_id, self.number, calls));
        Box::pin(stream::pending())
    }
}
fn implementation(name: &'static str, number: u64, starts: &Starts) -> Arc<dyn Tool> {
    Arc::new(Implementation {
        name,
        number,
        starts: starts.clone(),
    })
}
/// The list `number` of the model. `kept` is the one implementation that
/// each list has. The reduced list withholds `removed`, and it has its own
/// implementation of `swapped`. No list has the name `wrong`.
fn list(number: usize, kept: &Arc<dyn Tool>, starts: &Starts) -> ToolList {
    let parallel = |tool| (tool, ToolExecutionMode::Parallel);
    let mut tools = vec![parallel(kept.clone())];
    let mut withheld = vec![];
    if number == 0 {
        tools.push(parallel(implementation("removed", 1, starts)));
        tools.push(parallel(implementation("swapped", 1, starts)));
    } else {
        tools.push(parallel(implementation("swapped", 2, starts)));
        withheld.push(Withheld {
            name: "removed".into(),
            reason: "the reduced list withholds this tool".into(),
        });
    }
    ToolList {
        label: Some(LABELS[number].into()),
        tools: tools.into_iter().map(Into::into).collect(),
        system: Some(TEXTS[number].into()),
        withheld,
    }
}

/// The policy of the host. The trace gives the decision of each answer
/// step: 0 is a grant, 1 is a wait, and 2 is a denial.
#[derive(Default)]
struct Scripted {
    /// The decision, and the exclusive flag of the call.
    next: Mutex<(usize, bool)>,
}
impl Authorizer for Scripted {
    fn decide<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Decision> {
        let (kind, exclusive) = *self.next.lock().unwrap();
        let checked = match request.check.effect {
            ToolEffect::ReadOnly => 1,
            ToolEffect::NonIdempotent => 2,
        };
        futures::future::ready(match kind {
            0 => Decision::Allow {
                effect: EffectClass::NonIdempotent,
                parallel: !exclusive,
                host: json!({ "impl": checked }),
            },
            1 => Decision::Waiting,
            _ => Decision::Deny("denied".into()),
        })
        .boxed()
    }
}
/// The implementation that checked a call for its grant.
fn checked(grant: &Grant) -> u64 {
    grant.host["impl"].as_u64().unwrap_or(0)
}

/// The controller host of one process, on the lists of the session. The
/// model answers each request of a trace with no call.
fn controller(lists: &ToolLists) -> (Arc<ControllerHost>, Arc<Provider>, Arc<Scripted>) {
    let header = reply(vec![], StopReason::Stop);
    controller_with(lists, (0..128).map(|_| done(header.clone())).collect())
}
/// The same host, with the answers of the model.
fn controller_with(
    lists: &ToolLists,
    replies: Vec<Vec<AssistantMessageEvent>>,
) -> (Arc<ControllerHost>, Arc<Provider>, Arc<Scripted>) {
    let header = reply(vec![], StopReason::Stop);
    let (fixture, provider, _) =
        make_host(&header, replies, vec![], None, ToolExecutionMode::Parallel);
    let policy = Arc::new(Scripted::default());
    let host = Arc::new(ControllerHost {
        model: fixture.model.clone(),
        context: fixture.context.clone(),
        dispatch: Arc::new(dispatch::Inputs {
            lists: Arc::new(Lists::new(lists.clone(), vec![], vec![])),
            mode: ToolExecutionMode::Parallel,
            verify: Arc::new(|grant| checked(grant) != 0),
            signal: AbortSignal::new(),
            clock: fixture.dispatch.clock.clone(),
            delay: fixture.delay.clone(),
            job_timeout: None,
            sync_grace: std::time::Duration::ZERO,
            jobs: None,
            diagnostics: Arc::new(dispatch::Diagnostics::default()),
            families: Default::default(),
        }),
        authorizer: policy.clone(),
        delay: fixture.delay.clone(),
    });
    (host, provider, policy)
}

/// One model request that the provider got.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Requested {
    version: u64,
    tools: usize,
    text: usize,
}
/// One answer of the controller that the kernel took.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Answered {
    nested: bool,
    call: usize,
    name: String,
    revision: u64,
    kind: usize,
    cause: String,
}
/// One dispatch reservation of the kernel.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Reserved {
    nested: bool,
    call: usize,
    name: String,
    grant: u64,
    checked: u64,
    version: u64,
}
/// One start of a tool by the controller. `grant` and `epoch` are the policy
/// revision and the epoch of the grant. `revision` and `at` are those of the
/// session at the read before the start.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Began {
    nested: bool,
    call: usize,
    name: String,
    #[serde(rename = "impl")]
    implementation: u64,
    checked: u64,
    grant: u64,
    revision: u64,
    epoch: u64,
    at: u64,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct UnrunEnded {
    nested: bool,
    call: usize,
}
/// The variable `l` of tool_list.qnt. The driver compares actual starts and
/// refusals, not the gate history or the fields of the fault modules.
/// `checks` gives `checked` for each reservation and start.
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListState {
    first: usize,
    version: u64,
    names: BTreeMap<usize, String>,
    kids: BTreeMap<usize, String>,
    dispatched: BTreeMap<usize, u64>,
    begun: BTreeSet<usize>,
    kids_begun: BTreeSet<usize>,
    unrun: BTreeSet<usize>,
    kids_unrun: BTreeSet<usize>,
    unrun_causes: BTreeMap<usize, String>,
    kids_unrun_causes: BTreeMap<usize, String>,
    unrun_ended: BTreeSet<UnrunEnded>,
    requests: Vec<Requested>,
    answers: Vec<Answered>,
    reserved: Vec<Reserved>,
    starts: Vec<Began>,
}
/// The three variables of the composed model.
#[derive(Debug, PartialEq, Deserialize)]
struct Projection {
    #[serde(rename = "nested_protocol::top::s")]
    round: Round,
    #[serde(rename = "tool_list_protocol::rt::n")]
    nested: Nested,
    #[serde(rename = "tool_list_trace::tool_list_protocol::l")]
    lists: ListState,
}

struct ListDriver {
    nested: NestedDriver,
    /// The lists of the session, and the controller of this process.
    lists: ToolLists,
    kept: Arc<dyn Tool>,
    host: Arc<ControllerHost>,
    provider: Arc<Provider>,
    policy: Arc<Scripted>,
    starts: Starts,
    /// The calls with a dispatch reservation that the controller did not
    /// start: a nested call or a model call, and its number.
    unrun: BTreeSet<(bool, usize)>,
    /// The stable cause code for each call that did not start.
    unrun_causes: BTreeMap<(bool, usize), String>,
    /// The calls that committed their not_run receipt.
    unrun_ended: BTreeSet<UnrunEnded>,
    /// The result that the controller gave for such a call. The kernel
    /// takes it in the step that ends the call.
    results: BTreeMap<(bool, usize), ToolOutcome>,
    /// The tools that execute. A nested call starts only while the tool of
    /// its parent call executes.
    executing: Vec<BoxStream<'static, Frame<HostFrame>>>,
    /// Streams created before Seal for an immediately following BeginNested.
    before_seal: BTreeMap<usize, BoxStream<'static, Frame<HostFrame>>>,
    /// The starts and the model requests of the controller, in their order.
    began: Vec<Began>,
    requests: Vec<Requested>,
}
impl ListDriver {
    fn start(first: usize, exclusive: [bool; 2], counts: Counts) -> Result<Self> {
        let starts = Starts::default();
        let kept = implementation("kept", 1, &starts);
        let lists = ToolLists::new(POLICY, list(first, &kept, &starts))?;
        let mut round = SchedulingDriver::with_revision(exclusive, &lists.revision());
        round.refusals = true;
        round.counts = counts;
        let (host, provider, policy) = controller(&lists);
        let mut driver = Self {
            nested: NestedDriver::on(round),
            lists,
            kept,
            host,
            provider,
            policy,
            starts,
            unrun: BTreeSet::new(),
            unrun_causes: BTreeMap::new(),
            unrun_ended: BTreeSet::new(),
            results: BTreeMap::new(),
            executing: vec![],
            before_seal: BTreeMap::new(),
            began: vec![],
            requests: vec![],
        };
        // The run starts with a model request.
        driver.request()?;
        Ok(driver)
    }
    fn runtime(&self) -> &sawyer_runtime::store::Runtime {
        &self.nested.round.runtime
    }
    /// The controller sends the model request of the checkpoint.
    fn request(&mut self) -> Result {
        let s = self.runtime().snapshot_shared()?;
        let Phase::Model {
            operation,
            round,
            epoch,
            attempt,
        } = &s.phase
        else {
            anyhow::bail!("no model request")
        };
        let effect = Effect::Model {
            operation: operation.clone(),
            run: s.run,
            round: *round,
            epoch: *epoch,
            attempt: *attempt,
        };
        let version = policy(&s.policy_revision);
        let before = self.provider.contexts.lock().unwrap().len();
        block_on(self.host.perform(effect, s).collect::<Vec<_>>());
        let contexts = self.provider.contexts.lock().unwrap();
        anyhow::ensure!(
            contexts.len() == before + 1,
            "the controller sent no model request"
        );
        let context = &contexts[before];
        // Only the complete list has the tool `removed`.
        let complete = context
            .tools
            .iter()
            .flatten()
            .any(|tool| tool.name == "removed");
        let text = TEXTS
            .iter()
            .position(|text| context.system_prompt == Some(expected_prompt(text)))
            .ok_or_else(|| anyhow::anyhow!("the system text {:?}", context.system_prompt))?;
        self.requests.push(Requested {
            version,
            tools: usize::from(!complete),
            text,
        });
        Ok(())
    }
    /// The answer of the model, as the controller stores it: the host codec
    /// makes the message. A later model request of the controller reads it.
    fn respond(&self, tools: bool, names: [&str; 2]) -> Result {
        self.nested
            .round
            .response_with(tools, names, |s, round, calls| {
                let calls = calls
                    .into_iter()
                    .map(|call| {
                        let Arguments::Complete(arguments) = call.arguments else {
                            anyhow::bail!("the arguments of a fixture call are complete")
                        };
                        Ok(ToolCall {
                            id: call.id.0,
                            name: call.name,
                            arguments,
                            thought_signature: None,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let reason = if calls.is_empty() {
                    StopReason::Stop
                } else {
                    StopReason::ToolUse
                };
                let message = sawyer_runtime_messages::Message::Assistant(reply(calls, reason));
                let id = crate::controller::frame::assistant_message_id(s.run, round);
                Ok(crate::projection::encode(id, &message)?)
            })
    }
    /// The controller answers the offer with this ticket: the real lookup
    /// of the list, the schema, `Tool::check`, and the policy. The kernel
    /// gets that answer.
    fn answer(&mut self, ticket: &Ticket, kind: usize) -> Result {
        let Some((effect, committed)) = self.nested.round.asked.get(ticket).cloned() else {
            anyhow::bail!("unobserved offer")
        };
        let Effect::Authorize {
            operation,
            policy_revision,
            call,
            ..
        } = &effect
        else {
            anyhow::bail!("no authorization effect")
        };
        let exclusive = match slot(&committed, &call.id) {
            Some(c) => self.nested.exclusive[c],
            None => self.nested.round.exclusive[call_index(&call.id)],
        };
        *self.policy.next.lock().unwrap() = (kind, exclusive);
        let (operation, revision) = (operation.clone(), policy_revision.clone());
        let frames = block_on(
            self.host
                .perform(effect, Arc::new(committed))
                .collect::<Vec<_>>(),
        );
        let answer = frames.into_iter().find_map(|frame| match frame {
            Frame::Complete(completion) => match *completion {
                Completion::Authorization(answer) => Some(answer),
                _ => None,
            },
            _ => None,
        });
        let Some(answer) = answer else {
            anyhow::bail!("the controller gave no answer")
        };
        let name = match &answer {
            Authorization::Granted(_) => "AnswerGranted",
            Authorization::Waiting => "AnswerWaiting",
            Authorization::Denied(_) => "AnswerDenied",
            Authorization::Refused(SuppressionCause::ToolWithheld(_)) => "AnswerWithheld",
            Authorization::Refused(SuppressionCause::UnknownTool(_)) => "AnswerUnknownTool",
            Authorization::Refused(_) => "AnswerNoList",
            _ => anyhow::bail!("unexpected authorization answer"),
        };
        let taken = self.runtime().transaction(|s| match answer {
            Authorization::Granted(grant) => s.authorize(*grant),
            Authorization::Waiting => s.wait_approval(&operation, &revision),
            Authorization::Denied(reason) => s.deny(&operation, &revision, reason),
            Authorization::Refused(cause) => s.refuse(&operation, &revision, cause),
            _ => Err(sawyer_runtime::protocol::Error::Operation(
                "unexpected authorization answer".into(),
            )),
        })?;
        self.nested.count(&format!(
            "{name}{}",
            if taken { "Taken" } else { "Dropped" }
        ));
        Ok(())
    }
    /// The fixture keeps the handle of each real entry in the same order as `began`.
    fn seal(&mut self, parent: usize) -> Result {
        // Seal changes no checkpoint. Create streams for pending entries
        // now, but let BeginNested poll them only after the seal.
        let session = self.runtime().snapshot_shared()?;
        let operation = &self.nested.dispatches[&parent].operation;
        for (call, record) in session.nested.iter().enumerate() {
            let NestedState::Running(dispatch) = &record.state else {
                continue;
            };
            if &record.parent == operation
                && !self.unrun.contains(&(true, call))
                && !self.began.iter().any(|b| b.nested && b.call == call)
            {
                self.before_seal.insert(
                    call,
                    self.host
                        .perform(Effect::Execute(dispatch.clone()), session.clone()),
                );
            }
        }
        let index = self
            .began
            .iter()
            .position(|b| !b.nested && b.call == parent)
            .ok_or_else(|| anyhow::anyhow!("no entry for parent {parent}"))?;
        let calls = self.starts.lock().unwrap()[index].2.clone();
        anyhow::ensure!(
            calls.seal_starts(),
            "the controller gave the parent no start gate"
        );
        Ok(())
    }
    /// The controller gets a dispatch, with the session at this step: the
    /// runner reads the session after the commit of the dispatch
    /// reservation, and a commit of the host can come between the two. The
    /// controller starts the tool, or it gives the result of a call that
    /// did not run.
    fn begin(&mut self, nested: bool, call: usize) -> Result {
        let session = self.runtime().snapshot_shared()?;
        let dispatch = if nested {
            let Some(NestedState::Running(dispatch)) = session.nested.get(call).map(|n| &n.state)
            else {
                anyhow::bail!("no dispatch of the nested call")
            };
            dispatch.clone()
        } else {
            let Some(dispatch) = self.nested.dispatches.get(&call) else {
                anyhow::bail!("no dispatch of the model call")
            };
            dispatch.clone()
        };
        let grant = &dispatch.grant;
        let (revision, at) = (policy(&session.policy_revision), session.epoch);
        let changed = grant.policy_revision != session.policy_revision;
        let before = self.starts.lock().unwrap().len();
        let mut stream = self.before_seal.remove(&call).unwrap_or_else(|| {
            self.host
                .perform(Effect::Execute(dispatch.clone()), session)
        });
        let mut frames = vec![];
        let ended = loop {
            match stream.next().now_or_never() {
                Some(Some(frame)) => frames.push(frame),
                Some(None) => break true,
                None => break false,
            }
        };
        let started = self.starts.lock().unwrap()[before..].to_vec();
        match started.as_slice() {
            // The controller did not start the tool. Its one frame is the
            // result of the call.
            [] => {
                anyhow::ensure!(ended, "a call with no tool and no result");
                let mut frames = frames.into_iter();
                let (Some(Frame::Complete(completion)), None) = (frames.next(), frames.next())
                else {
                    anyhow::bail!("a call that did not start has one frame")
                };
                let Completion::Tool(outcome) = *completion else {
                    anyhow::bail!("a call that did not start has a tool result")
                };
                // The result names the cause that the session shows.
                let cause = if changed {
                    dispatch::NotRun::ListChanged
                } else if grant.epoch != at {
                    dispatch::NotRun::Interrupted
                } else {
                    dispatch::NotRun::Sealed
                };
                let named = matches!(&outcome, ToolOutcome::NotRun { value, code }
                    if *code == cause.code() && value.to_string().contains(cause.text()));
                anyhow::ensure!(named, "the result {outcome:?} does not name {cause:?}");
                self.unrun.insert((nested, call));
                self.unrun_causes
                    .insert((nested, call), cause.code().as_str().to_owned());
                self.results.insert((nested, call), outcome);
                self.nested.count(match cause {
                    dispatch::NotRun::ListChanged => "NotRunAfterChange",
                    dispatch::NotRun::Sealed => "NotRunAfterSeal",
                    _ => "NotRunAfterSteer",
                });
            }
            [(identity, implementation, _)] => {
                anyhow::ensure!(*identity == grant.call.id.0, "a different call started");
                anyhow::ensure!(!ended, "a tool of the fixture does not end");
                self.executing.push(stream);
                self.began.push(Began {
                    nested,
                    call,
                    name: grant.call.name.clone(),
                    implementation: *implementation,
                    checked: checked(grant),
                    grant: policy(&grant.policy_revision),
                    revision,
                    epoch: grant.epoch,
                    at,
                });
            }
            _ => anyhow::bail!("one dispatch started two tools"),
        }
        Ok(())
    }
    /// The end of a call. The kernel takes the result that the controller
    /// gave for a call that it did not start. Each other end is a step of
    /// the nested driver, with the result of a fixture tool.
    fn end(&mut self, nested: bool, call: usize, known: bool, step: &Step) -> Result {
        let given = if known {
            self.results.remove(&(nested, call))
        } else {
            None
        };
        match given {
            Some(outcome) if nested => {
                self.unrun_ended.insert(UnrunEnded { nested: true, call });
                self.nested.complete_with(call, outcome)
            }
            Some(outcome) => {
                self.unrun_ended.insert(UnrunEnded {
                    nested: false,
                    call,
                });
                self.nested.parent_end_with(call, outcome)
            }
            None => self.nested.apply_step(step),
        }
    }
    /// The host gives the session the other list.
    fn change(&mut self) -> Result {
        let s = self.runtime().snapshot()?;
        let version = policy(&s.policy_revision) + 1;
        let first = first_list(&self.nested.round)?;
        let next = (first + version as usize) % 2;
        self.lists
            .change(self.runtime(), list(next, &self.kept, &self.starts))?;
        Ok(())
    }
    /// A new process after a restart. The host reads the label of the list
    /// from the stored session, and it gives the session that list.
    fn reopen(&mut self) -> Result {
        let s = self.runtime().snapshot()?;
        let label = tool_list_label(&s)
            .ok_or_else(|| anyhow::anyhow!("the stored session names no tool list"))?;
        let number = LABELS
            .iter()
            .position(|known| *known == label)
            .ok_or_else(|| anyhow::anyhow!("the label {label}"))?;
        // The process ended: its tools, and each result that the kernel
        // did not take.
        self.executing.clear();
        self.results.clear();
        self.kept = implementation("kept", 1, &self.starts);
        self.lists = ToolLists::resume(POLICY, list(number, &self.kept, &self.starts), &s)?;
        anyhow::ensure!(
            *self.lists.revision() == *s.policy_revision,
            "the restart gave the session a new policy revision"
        );
        (self.host, self.provider, self.policy) = controller(&self.lists);
        Ok(())
    }
    fn apply_step(&mut self, step: &Step) -> Result {
        // A different step can change the session before the entry check.
        if step.action_taken != "BeginNested" {
            self.before_seal.clear();
        }
        switch!(step {
            init(first:usize,exclusive0:bool,exclusive1:bool)=> {let counts=self.nested.round.counts.clone(); *self=Self::start(first,[exclusive0,exclusive1],counts)?;},
            Response(flag:bool,name:String,second:String)=>self.respond(flag,[name.as_str(),second.as_str()])?,
            ModelAnswer(model:Offer,answer_kind:usize)=>{
                let kept=self.nested.round.offers.get(&model.ticket).ok_or_else(|| anyhow::anyhow!("unobserved offer"))?;
                anyhow::ensure!(project_grant(kept)==model,"fixture offer changed");
                self.answer(&model.ticket,answer_kind)?
            },
            Answer(offer:NestedOffer,answer_kind:usize)=>self.answer(&offer.ticket,answer_kind)?,
            Begin(i:usize)=>self.begin(false,i)?,
            BeginNested(i:usize)=>self.begin(true,i)?,
            Seal(i:usize)=>self.seal(i)?,
            Nest(i:usize,flag:bool,name:String)=>self.nested.nest_named(i,flag,&name)?,
            ParentEnd(i:usize,flag:bool)=>self.end(false,i,flag,step)?,
            Complete(i:usize,flag:bool)=>self.end(true,i,flag,step)?,
            Change=>self.change()?,
            Restart=>{self.nested.apply_step(step)?;self.reopen()?},
            NextModel=>{self.nested.apply_step(step)?;self.request()?},
            // The steps of the round and of the nested calls.
            _ => self.nested.apply_step(step)?
        })
    }
}

/// The list of the start of the run, from the label of the first commit.
fn first_list(round: &SchedulingDriver) -> Result<usize> {
    let journal = round.journal.lock().unwrap();
    let Some(first) = journal.commits.first() else {
        anyhow::bail!("no commit")
    };
    LABELS
        .iter()
        .position(|label| tool_list_label(first) == Some(*label))
        .ok_or_else(|| anyhow::anyhow!("the first commit names no tool list"))
}

impl ListState {
    fn observe(d: &ListDriver) -> Result<Self> {
        let round = &d.nested.round;
        let s = round.runtime.snapshot()?;
        let first = first_list(round)?;
        let version = policy(&s.policy_revision);
        // The stored label names the list of each change, and of a restart.
        anyhow::ensure!(
            tool_list_label(&s) == Some(LABELS[(first + version as usize) % 2]),
            "the session has the label {:?} at version {version}",
            tool_list_label(&s)
        );
        let journal = round.journal.lock().unwrap();
        let mut kids: BTreeMap<_, _> = (0..SLOTS).map(|c| (c, "kept".to_owned())).collect();
        let mut dispatched = BTreeMap::from([(0, 0), (1, 0)]);
        let mut answers = vec![];
        let mut reserved = vec![];
        for pair in journal.commits.windows(2) {
            let (before, after) = (&pair[0], &pair[1]);
            for (c, record) in after.nested.iter().enumerate() {
                kids.insert(c, record.call.name.clone());
            }
            let fresh = after
                .events
                .iter()
                .filter(|event| event.sequence > before.next_event);
            for event in fresh {
                match &event.kind {
                    EventKind::AuthorizationAnswered {
                        operation,
                        policy_revision,
                        answer,
                    } => {
                        let asked = |authorization: &Option<OperationId>| {
                            authorization.as_ref() == Some(operation)
                        };
                        // The call that the offer bound, and its state
                        // after the commit.
                        let (nested, call, name, cause) = if let Some(tool) =
                            before.tools.iter().find(|t| asked(&t.authorization))
                        {
                            let now = after.tools.iter().find(|t| t.call.id == tool.call.id);
                            let cause = match now.map(|t| &t.state) {
                                Some(ToolState::Suppressed(cause)) => Some(cause),
                                _ => None,
                            };
                            (false, call_index(&tool.call.id), &tool.call.name, cause)
                        } else if let Some(c) =
                            before.nested.iter().position(|n| asked(&n.authorization))
                        {
                            let cause = match after.nested.get(c).map(|n| &n.state) {
                                Some(NestedState::Suppressed(cause)) => Some(cause),
                                _ => None,
                            };
                            (true, c, &before.nested[c].call.name, cause)
                        } else {
                            anyhow::bail!("an answer for no call")
                        };
                        let cause = match (answer, cause) {
                            (
                                AuthorizationAnswer::Refused,
                                Some(SuppressionCause::ToolWithheld(_)),
                            ) => "withheld",
                            (
                                AuthorizationAnswer::Refused,
                                Some(SuppressionCause::UnknownTool(_)),
                            ) => "unknown",
                            (AuthorizationAnswer::Refused, other) => {
                                anyhow::bail!("a refusal with the cause {other:?}")
                            }
                            _ => "policy",
                        };
                        answers.push(Answered {
                            nested,
                            call,
                            name: name.clone(),
                            revision: policy(policy_revision),
                            kind: answer_kind(answer, true)?,
                            cause: cause.into(),
                        });
                    }
                    EventKind::ToolIntent {
                        operation,
                        call,
                        parent,
                        ..
                    } => {
                        let (index, dispatch) = if parent.is_some() {
                            let c = slot(after, call)
                                .ok_or_else(|| anyhow::anyhow!("an intent of no nested call"))?;
                            let NestedState::Running(dispatch) = &after.nested[c].state else {
                                anyhow::bail!("an intent with no running nested call")
                            };
                            (c, dispatch)
                        } else {
                            let tool = after
                                .tools
                                .iter()
                                .find(|t| t.execution.as_ref() == Some(operation))
                                .ok_or_else(|| anyhow::anyhow!("an intent of no call"))?;
                            let ToolState::Running(dispatch) = &tool.state else {
                                anyhow::bail!("an intent with no running call")
                            };
                            let p = call_index(&tool.call.id);
                            dispatched.insert(p, policy(&before.policy_revision));
                            (p, dispatch)
                        };
                        reserved.push(Reserved {
                            nested: parent.is_some(),
                            call: index,
                            name: dispatch.grant.call.name.clone(),
                            grant: policy(&dispatch.grant.policy_revision),
                            checked: checked(&dispatch.grant),
                            version: policy(&after.policy_revision),
                        });
                    }
                    _ => {}
                }
            }
        }
        let logical = logical_tools::observe(&s, journal.commits.iter(), &["0", "1"])?;
        let names = (0..2)
            .map(|p| {
                let name = logical
                    .get(p)
                    .map_or("kept", |tool| tool.call.name.as_str());
                (p, name.to_owned())
            })
            .collect();
        let begun = |nested: bool| {
            let calls = d.began.iter().filter(move |began| began.nested == nested);
            calls.map(|began| began.call).collect()
        };
        let unrun = |nested: bool| {
            let calls = d.unrun.iter().filter(move |(kind, _)| *kind == nested);
            calls.map(|(_, call)| *call).collect()
        };
        let unrun_causes = (0..2)
            .map(|p| {
                (
                    p,
                    d.unrun_causes.get(&(false, p)).cloned().unwrap_or_default(),
                )
            })
            .collect();
        let kids_unrun_causes = (0..SLOTS)
            .map(|c| {
                (
                    c,
                    d.unrun_causes.get(&(true, c)).cloned().unwrap_or_default(),
                )
            })
            .collect();
        Ok(Self {
            first,
            version,
            names,
            kids,
            dispatched,
            begun: begun(false),
            kids_begun: begun(true),
            unrun: unrun(false),
            kids_unrun: unrun(true),
            unrun_causes,
            kids_unrun_causes,
            unrun_ended: d.unrun_ended.clone(),
            requests: d.requests.clone(),
            answers,
            reserved,
            starts: d.began.clone(),
        })
    }
}
impl State<ListDriver> for Projection {
    fn from_driver(d: &ListDriver) -> Result<Self> {
        Ok(Self {
            round: Round::observe(&d.nested.round)?,
            nested: Nested::observe(&d.nested)?,
            lists: ListState::observe(d)?,
        })
    }
}
impl Driver for ListDriver {
    type State = Projection;
    fn config() -> Config {
        Config {
            state: &[],
            nondet: &["taken"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        self.nested.count(&step.action_taken);
        self.apply_step(step)
    }
}

/// Each one has a minimum of 10 in the fixed corpus: a change of the list,
/// each start of a tool, and each answer of the controller that the kernel
/// took, with each cause of a refusal.
const MINIMA: [&str; 7] = [
    "Change",
    "Begin",
    "BeginNested",
    "AnswerGrantedTaken",
    "AnswerDeniedTaken",
    "AnswerWithheldTaken",
    "AnswerUnknownToolTaken",
];
/// Each one has a minimum of 3 in the fixed corpus: a wait for the user, an
/// answer for an old offer, a call that did not start because a change of
/// the list came after its dispatch reservation, and a restart.
const RARE: [&str; 4] = [
    "AnswerWaitingTaken",
    "AnswerGrantedDropped",
    "NotRunAfterChange",
    "Restart",
];
const FIXED: [&str; 17] = [
    "reduced",
    "queued",
    "returned",
    "swapped",
    "reserved",
    "steered",
    "scriptReserved",
    "sealReserved",
    "sealApproval",
    "script",
    "waitingWithheld",
    "waitingSwapped",
    "scriptRunsOn",
    "answered",
    "thereAndBack",
    "restart",
    "request",
];
const ACTIONS: [&str; 30] = [
    "init",
    "Response",
    "ModelAuthorize",
    "ModelAnswer",
    "ModelReserve",
    "Begin",
    "Nest",
    "Authorize",
    "Answer",
    "Reserve",
    "BeginNested",
    "Complete",
    "Seal",
    "Close",
    "ToolEnds",
    "ParentEnd",
    "Reconcile",
    "ReconcileNested",
    "Change",
    "Suppress",
    "Schedule",
    "Restart",
    "Steer",
    "FollowUp",
    "Pause",
    "Resume",
    "Cancel",
    "Pair",
    "NextModel",
    "Idle",
];

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_tool_list() -> Result {
    let corpus = Corpus {
        name: "tool_list",
        spec: corpus::spec("specs/kernel/tool_list_trace.qnt"),
        main: "tool_list_trace",
        init: "traceInit",
        step: "traceStep",
        max_steps: 60,
    };
    let counts = Counts::default();
    let driver = || ListDriver::start(0, [false, false], counts.clone()).unwrap();
    // The fixed runs come first: a failure there names one rule.
    corpus.tests(&FIXED, driver)?;
    counts.lock().unwrap().clear();
    // A state of this model has the round, the nested calls, and the
    // histories of the lists. Thus the fixed corpus comes from 8 commands.
    corpus.fixed_parts("coverage", driver, 256, 8)?;
    let coverage = corpus::fixed_counts_of("tool_list", &counts, "init", 256, 8);
    corpus::at_least("tool_list", &coverage, &MINIMA, 10);
    corpus::at_least("tool_list", &coverage, &RARE, 3);
    corpus::at_least("tool_list", &coverage, &ACTIONS, 1);
    // One command, so it has the number of runs of one part.
    corpus.explore(driver, 32)
}

/// The real runner commits a dispatch reservation, and then it reads the
/// session. A change of the list commits between the two: the step of the
/// runner gives that order, with no timer. This is the fixed run
/// `swappedTest` of tool_list.qnt, and the rules `StartWhileGrantBinds` and
/// `UnrunGetsEnd`: the tool does not start, the model gets a result that
/// names the cause, and the run continues with the new list.
#[test]
fn a_change_between_the_reservation_and_the_start_starts_no_tool() {
    let starts = Starts::default();
    let kept = implementation("kept", 1, &starts);
    let lists = ToolLists::new(POLICY, list(0, &kept, &starts)).unwrap();
    // Each list has a tool with the name `swapped`.
    let call = ToolCall {
        id: "call-0".into(),
        name: "swapped".into(),
        arguments: json!({}),
        thought_signature: None,
    };
    let replies = vec![
        done(reply(vec![call], StopReason::ToolUse)),
        done(reply(vec![], StopReason::Stop)),
    ];
    let (host, provider, _) = controller_with(&lists, replies);
    let runtime = runtime();
    let first = lists.revision().to_string();
    runtime
        .transaction(|s| s.change_policy_revision(first))
        .unwrap();
    let reservations = Arc::new(AtomicUsize::new(0));
    let step = {
        let (lists, starts, reservations) = (lists.clone(), starts.clone(), reservations.clone());
        move |runtime: &Runtime, action: &NextAction| {
            let reserved = matches!(action, NextAction::Perform(OperationEffect::Execute(_)));
            if reserved && reservations.fetch_add(1, Ordering::Relaxed) == 0 {
                lists.change(runtime, list(1, &kept, &starts)).unwrap();
            }
        }
    };
    let owner = runtime.claim().unwrap();
    let mut run = Box::pin(sawyer_runtime::runner::run_owned_with_step(
        owner,
        host.clone(),
        step,
    ));
    // A tool of the fixture does not end. Thus a run that waits started one.
    loop {
        match run.next().now_or_never() {
            Some(Some(sawyer_runtime::runner::Output::Error(error))) => panic!("{error:?}"),
            Some(Some(_)) => {}
            Some(None) => break,
            None => panic!("the run waits: a tool started"),
        }
    }
    assert_eq!(reservations.load(Ordering::Relaxed), 1);
    assert!(starts.lock().unwrap().is_empty(), "a tool started");
    // The order of the two commits is not an internal error.
    assert_eq!(host.dispatch.diagnostics.mismatches(), 0);
    let session = runtime.snapshot().unwrap();
    assert_eq!(tool_list_label(&session), Some(LABELS[1]));
    let stored = serde_json::to_string(&session.messages).unwrap();
    let text = dispatch::NotRun::ListChanged.text();
    assert!(stored.contains(text), "{stored}");
    // The next model request has the new list.
    let contexts = provider.contexts.lock().unwrap();
    assert_eq!(contexts.len(), 2);
    assert_eq!(contexts[1].system_prompt, Some(expected_prompt(TEXTS[1])));
}
