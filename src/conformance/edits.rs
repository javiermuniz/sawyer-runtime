//! Closed-lane edit traces through the real Runtime and checkpoint reducer.
//! Active-run mail scheduling is covered by the separate lane/delivery traces.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use crate::{checkpoint::*, edits::*, policy::*, protocol::*, store::*};
use quint_connect::{switch, Driver, Result, State, Step};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Stamp {
    run_id: u64,
    epoch: u64,
    control: u64,
    event: u64,
}
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Ticket {
    run_id: u64,
    owner: u64,
    operation: u64,
}
fn ticket(op: &OperationId) -> Ticket {
    Ticket {
        run_id: op.run,
        owner: op.owner,
        operation: op.sequence,
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize, Serialize)]
pub struct Branch {
    pub messages: Vec<i64>,
    pub pending: Vec<i64>,
    pub summary: BTreeSet<i64>,
    pub host: BTreeSet<i64>,
    pub unknown: BTreeSet<i64>,
    pub cut: usize,
}
fn neutral_branches(cp: &Checkpoint) -> Vec<Branch> {
    let names: Vec<String> = cp
        .host
        .get_inline("archive-index")
        .map(|v| serde_json::from_value(v.clone()).unwrap())
        .unwrap_or_default();
    names
        .into_iter()
        .map(|name| {
            let raw = cp.host.inline(&name).unwrap();
            let messages: Vec<Message> = serde_json::from_value(raw["messages"].clone()).unwrap();
            let pending: Vec<ControlRecord> =
                serde_json::from_value(raw["pending"].clone()).unwrap();
            Branch {
                messages: messages.iter().map(|m| m.id.0.parse().unwrap()).collect(),
                pending: pending
                    .iter()
                    .map(|c| match &c.kind {
                        ControlKind::Steer(m) | ControlKind::FollowUp(m) => m.id.0.parse().unwrap(),
                        _ => panic!("only pending user inputs are sealed"),
                    })
                    .collect(),
                summary: BTreeSet::new(),
                host: serde_json::from_value(raw["host"].clone()).unwrap(),
                unknown: BTreeSet::new(),
                cut: 0,
            }
        })
        .collect()
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Kernel {
    run_id: u64,
    epoch: u64,
    owner: u64,
    owned: bool,
    control: u64,
    event: u64,
    operation: u64,
    phase: String,
    active: Ticket,
    messages: Vec<i64>,
    summary: BTreeSet<i64>,
    frozen: BTreeSet<i64>,
    host: BTreeSet<i64>,
    mail: String,
    mail_sequence: u64,
    mail_late: bool,
    user: String,
    user_sequence: u64,
    user_late: bool,
    retry: u64,
    unknown_tail: bool,
    unknown_audit: bool,
    unknown_payload: BTreeSet<i64>,
    restricted: bool,
    cut: usize,
    archives: Vec<Branch>,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
pub struct Projection {
    #[serde(rename = "edits_fixed::edit_protocol::alive")]
    alive: bool,
    #[serde(rename = "edits_fixed::edit_protocol::k")]
    k: Kernel,
}
struct Journal {
    image: Checkpoint,
    event: u64,
    dead: bool,
}
struct Disk(Arc<Mutex<Journal>>);
impl Store for Disk {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, cp: &Checkpoint) -> std::result::Result<(), Error> {
        let mut j = self.0.lock().unwrap();
        if j.dead {
            return Err(Error::Storage("process died".into()));
        }
        // Count the spec's logical event classes from committed events, not the
        // selected action. Applied/Transferred are internal to its boundaries;
        // a Retry admission and HistoryEdited are one atomic logical edit.
        let previous = j.image.next_event;
        j.event += cp
            .events
            .iter()
            .filter(|e| e.sequence > previous)
            .filter(|e| match &e.kind {
                EventKind::Accepted { id, .. } => !cp
                    .controls
                    .iter()
                    .any(|c| c.id == *id && matches!(c.kind, ControlKind::Retry(_))),
                EventKind::HistoryEdited { .. }
                | EventKind::ModelIntent { .. }
                | EventKind::ModelResult { .. }
                | EventKind::Finished(_) => true,
                _ => false,
            })
            .count() as u64;
        j.image = cp.clone();
        Ok(())
    }
}
fn message<F: EditFixture>(id: i64, role: Role, content: Vec<Content>) -> Message {
    // Construct consumer wire fixtures before they enter the real Runtime.
    // The neutral hook is identity; no model-state field reaches this hook.
    F::fixture_message(Message {
        id: Id(id.to_string()),
        role,
        content,
        metadata: Default::default(),
    })
}
fn text<F: EditFixture>(id: i64, role: Role) -> Message {
    message::<F>(id, role, vec![Content::Text(id.to_string())])
}
fn call(id: &str) -> Call {
    Call {
        id: Id(id.into()),
        name: "fixture".into(),
        arguments: Arguments::Complete(json!({})),
        metadata: Default::default(),
    }
}
fn mail() -> ControlKind {
    ControlKind::Observation(crate::input::external(
        Id("201".into()),
        "agent".into(),
        "201".into(),
    ))
}
fn control(id: &str, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id.into()),
        lane: Id("lane".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind,
    }
}
fn transcript(cp: &Checkpoint) -> Vec<i64> {
    cp.messages
        .iter()
        .map(|m| m.id.0.parse().unwrap())
        .collect()
}
/// Host hooks around the real edits operation and its observable archive.
pub trait EditFixture {
    fn fixture_message(message: Message) -> Message {
        message
    }
    fn prepare(_: &Checkpoint) -> std::result::Result<Option<AdmittedEdit>, Error> {
        Ok(None)
    }
    fn record(_: HistoryEdit, _: bool, _: &Checkpoint, _: &std::result::Result<Edited, Error>) {}
    fn branches(cp: &Checkpoint) -> Vec<Branch> {
        neutral_branches(cp)
    }
}

pub struct NeutralEdits;
impl EditFixture for NeutralEdits {}

pub struct EditDriver<F: EditFixture> {
    fixture: std::marker::PhantomData<F>,
    runtime: Option<Runtime>,
    owner: Option<Owner>,
    journal: Arc<Mutex<Journal>>,
    targets: BTreeMap<Stamp, EditTarget>,
    tickets: BTreeMap<Ticket, OperationId>,
}
impl<F: EditFixture> Default for EditDriver<F> {
    fn default() -> Self {
        Self::imported(false)
    }
}
impl<F: EditFixture> EditDriver<F> {
    pub fn imported(attachments: bool) -> Self {
        let mut messages = vec![
            text::<F>(-1, Role::User),
            text::<F>(-2, Role::Assistant),
            text::<F>(1, Role::User),
            message::<F>(2, Role::Assistant, vec![Content::ToolCall(call("initial"))]),
            message::<F>(
                3,
                Role::Tool,
                vec![Content::ToolResult {
                    call: Id("initial".into()),
                    value: json!(3),
                    error: false,
                }],
            ),
            text::<F>(4, Role::Assistant),
        ];
        let turns = if attachments {
            messages.insert(0, text::<F>(501, Role::User));
            messages.insert(messages.len() - 1, text::<F>(502, Role::User));
            vec![1, 3]
        } else {
            vec![0, 2]
        };
        let mut cp = Checkpoint::new_closed(
            Id("lane".into()),
            "scope".into(),
            ImportedHistory::new(messages, turns).unwrap(),
            Limits::default(),
        );
        cp.configure_execution_policy(ExecutionPolicy {
            observation_continuation: true,
            successor: SuccessorPolicy {
                fresh_budget: true,
                unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
            },
            ..Default::default()
        })
        .unwrap();
        cp.host = json!({"messages":transcript(&cp),"restricted":true}).into();
        let journal = Arc::new(Mutex::new(Journal {
            image: cp.clone(),
            event: 0,
            dead: false,
        }));
        let runtime = Runtime::open(cp, Box::new(Disk(journal.clone()))).unwrap();
        let mut d = Self {
            fixture: std::marker::PhantomData,
            runtime: Some(runtime),
            owner: None,
            journal,
            targets: BTreeMap::new(),
            tickets: BTreeMap::new(),
        };
        d.observe();
        d
    }
}
impl<F: EditFixture> EditDriver<F> {
    fn runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap()
    }
    fn cp(&self) -> Checkpoint {
        self.journal.lock().unwrap().image.clone()
    }
    fn observe(&mut self) {
        let cp = self.cp();
        self.targets.insert(
            Stamp {
                run_id: cp.run,
                epoch: cp.epoch,
                control: cp.next_control,
                event: self.journal.lock().unwrap().event,
            },
            cp.edit_target(),
        );
    }
    fn edit(&mut self, target: Stamp, history: HistoryEdit, refused: bool) {
        let cp = self.cp();
        let clear = matches!(history, HistoryEdit::Clear(_));
        let retained = if clear {
            0
        } else {
            cp.input_turns().last().map_or(0, |i| i + 1)
        };
        // This is the host's seed preparation. Only the real reducer decides
        // whether it may be committed, and the trace compares the whole image.
        let target_cp = self.targets[&target].clone();
        let result = self.runtime().transaction(|current| {
            if !refused && history == HistoryEdit::Clear(HistoryDisposition::Preserve) {
                if let Some(request) = F::prepare(current)? {
                    return current.edit(request, Durability::RestartSafe);
                }
            }
            // This neutral host prepares inside the real Runtime lock, but
            // keeps the trace's caller-observed target to exercise stale edits.
            let mut host = if history == HistoryEdit::Clear(HistoryDisposition::Erase) {
                json!({"restricted":true}).into()
            } else {
                current.host.clone()
            };
            let mut sealed_inputs = vec![];
            if history == HistoryEdit::Clear(HistoryDisposition::Preserve) {
                let pending: Vec<_> = current
                    .controls
                    .iter()
                    .filter(|c| {
                        !c.applied
                            && !c.closed
                            && matches!(c.kind, ControlKind::Steer(_) | ControlKind::FollowUp(_))
                    })
                    .cloned()
                    .collect();
                let prior_host: BTreeSet<i64> =
                    serde_json::from_value(current.host.inline("messages").unwrap().clone())
                        .unwrap();
                if !current.messages.is_empty() || !pending.is_empty() || !prior_host.is_empty() {
                    let name = format!("archive:{}", current.epoch);
                    *host.inline_mut(&name).unwrap() =
                        json!({"messages":current.messages,"pending":pending,"host":prior_host});
                    let sealed: Vec<ControlRecord> =
                        serde_json::from_value(host.inline(&name).unwrap()["pending"].clone())
                            .unwrap();
                    sealed_inputs = sealed.into_iter().map(|c| c.id).collect();
                    let mut index: Vec<String> = host
                        .get_inline("archive-index")
                        .map(|v| serde_json::from_value(v.clone()).unwrap())
                        .unwrap_or_default();
                    index.push(name);
                    *host.inline_mut("archive-index").unwrap() = json!(index);
                }
            }
            *host.inline_mut("messages").unwrap() = json!(current.messages[..retained]
                .iter()
                .map(|m| m.id.0.parse::<i64>().unwrap())
                .collect::<Vec<_>>());
            let request = AdmittedEdit {
                lane: current.lane.clone(),
                scope: current.scope.clone(),
                principal: "operator".into(),
                target: target_cp,
                kind: match history {
                    HistoryEdit::Clear(disposition) => EditKind::Clear {
                        disposition,
                        branch_observations: Default::default(),
                        sealed_inputs,
                    },
                    HistoryEdit::Retract => EditKind::Retract {
                        settings: json!({}),
                    },
                },
                host,
            };
            current.edit(request, Durability::RestartSafe)
        });
        F::record(history, refused, &cp, &result);
        if refused {
            // Empty Preserve may return its unchanged receipt even for a stale
            // target. Both outcomes refine the model's unchanged RefusedEdit.
            assert!(result.is_err() || result.is_ok_and(|edited| !edited.changed));
            assert_eq!(self.cp(), cp);
        } else {
            result.unwrap_or_else(|error| {
                panic!(
                    "edit clear={clear} target={target:?} actual={:?}: {error}",
                    cp.edit_target()
                )
            });
        }
    }
    fn crash(&mut self) {
        self.journal.lock().unwrap().dead = true;
        drop(self.owner.take());
        self.runtime = None;
    }
    fn reopen(&mut self) {
        let cp = {
            let mut j = self.journal.lock().unwrap();
            j.dead = false;
            j.image.clone()
        };
        self.runtime = Some(Runtime::open(cp, Box::new(Disk(self.journal.clone()))).unwrap());
    }
}
fn disposition(cp: &Checkpoint, id: &str) -> (String, u64) {
    cp.controls
        .iter()
        .find(|c| c.id.0 == id)
        .map_or(("absent".into(), 0), |c| {
            (
                if matches!(c.kind, ControlKind::Erased(_)) {
                    "erased"
                } else if c.applied {
                    "applied"
                } else {
                    "pending"
                }
                .into(),
                c.sequence,
            )
        })
}
impl<F: EditFixture> State<EditDriver<F>> for Projection {
    fn from_driver(d: &EditDriver<F>) -> Result<Self> {
        let cp = d.cp();
        let messages = transcript(&cp);
        let (mail, mail_sequence) = disposition(&cp, "mail");
        let (user, user_sequence) = disposition(&cp, "user");
        let active = match &cp.phase {
            Phase::Model { operation, .. } => ticket(operation),
            _ => Ticket::default(),
        };
        Ok(Self {
            alive: d.runtime.is_some(),
            k: Kernel {
                run_id: cp.run,
                epoch: cp.epoch,
                owner: cp.owner_generation,
                owned: cp.owner_active,
                control: cp.next_control,
                event: d.journal.lock().unwrap().event,
                operation: cp.next_operation,
                phase: match cp.phase {
                    Phase::Terminal(_) => "closed",
                    Phase::Model { .. } => "model",
                    Phase::Finishing if cp.rounds > 0 => "finishing",
                    Phase::Finishing | Phase::Ready => "ready",
                    _ => panic!("unexpected phase"),
                }
                .into(),
                active,
                summary: BTreeSet::new(),
                frozen: if matches!(cp.phase, Phase::Model { .. }) {
                    messages.iter().copied().collect()
                } else {
                    BTreeSet::new()
                },
                host: serde_json::from_value(cp.host.inline("messages").unwrap().clone()).unwrap(),
                restricted: *cp.host.inline("restricted").unwrap() == json!(true),
                messages,
                mail_late: matches!(mail.as_str(), "pending" | "applied"),
                mail,
                mail_sequence,
                user_late: matches!(user.as_str(), "pending" | "applied"),
                user,
                user_sequence,
                retry: cp
                    .controls
                    .iter()
                    .find(|c| !c.applied && !c.closed && matches!(c.kind, ControlKind::Retry(_)))
                    .map_or(0, |c| c.sequence),
                unknown_tail: cp
                    .tools
                    .iter()
                    .any(|t| matches!(t.state, ToolState::Uncertain { .. })),
                unknown_audit: !cp.unknown_archive.is_empty() || !cp.erased_unknown.is_empty(),
                unknown_payload: BTreeSet::new(),
                cut: 0,
                archives: F::branches(&cp),
            },
        })
    }
}
impl<F: EditFixture> Driver for EditDriver<F> {
    type State = Projection;
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            initImported=>*self=Self::default(),
            initImportedAttachments=>*self=Self::imported(true),
            Observe=>self.observe(),
            CaptureArchive=>{let _ = self.runtime().snapshot_shared()?;},
            Preserve(target:Stamp)=>self.edit(target,HistoryEdit::Clear(HistoryDisposition::Preserve),false),
            EmptyPreserve(target:Stamp)=>self.edit(target,HistoryEdit::Clear(HistoryDisposition::Preserve),false),
            Clear(target:Stamp)=>self.edit(target,HistoryEdit::Clear(HistoryDisposition::Erase),false),
            Retract(target:Stamp)=>self.edit(target,HistoryEdit::Retract,false),
            EmptyClear(target:Stamp)=>self.edit(target,HistoryEdit::Clear(HistoryDisposition::Erase),false),
            RefusedEdit(target:Stamp)=>{
                self.edit(target.clone(),HistoryEdit::Retract,true);
                self.edit(target.clone(),HistoryEdit::Clear(HistoryDisposition::Preserve),true);
                self.edit(target,HistoryEdit::Clear(HistoryDisposition::Erase),true);
            },
            TraceMailAdmit=>{self.runtime().admit(control("mail",mail()))?;},
            UserAdmit=>{self.runtime().admit(control("user",ControlKind::FollowUp(text::<F>(401,Role::User))))?;},
            Claim=>self.owner=Some(self.runtime().claim()?),
            Release=>{drop(self.owner.take());},
            Successor=>{assert!(self.owner.as_mut().unwrap().start_successor()?);},
            ModelIntent=>{let Effect::Model{operation,..}=self.owner.as_ref().unwrap().advance()? else{panic!("model")};self.tickets.insert(ticket(&operation),operation);},
            ModelAnswer(ticket:Ticket)=>{let operation=self.tickets[&ticket].clone();self.runtime().transaction(|cp|cp.model_result(&operation,ModelResult{message:text::<F>(100+ticket.operation as i64,Role::Assistant),usage:json!({}),truncated:false}))?;},
            Close=>{assert!(matches!(self.owner.as_ref().unwrap().advance()?,Effect::Finished(Terminal::Completed)));},
            Crash=>self.crash(),Reopen=>self.reopen(),Idle=>{}
        })
    }
}
