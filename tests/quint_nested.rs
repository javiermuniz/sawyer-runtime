//! Nested tool calls on the real checkpoint, with the real round around
//! them. nested.qnt imports scheduling.qnt, and this driver holds the driver
//! of the scheduling trace test in the same way: `scheduling_driver` runs the
//! two calls of the model and projects the round, and this file adds the
//! nested calls and their projection. Each history below is an observation of
//! committed checkpoints. The driver decides nothing: an action that the
//! kernel refuses is a step that commits no change.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{switch, Config, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::*,
    conformance::{
        calls,
        corpus::{self, Corpus},
    },
    protocol::*,
};
use serde::Deserialize;
use serde_json::json;
use std::collections::{BTreeMap, BTreeSet};

mod scheduling_driver;
use scheduling_driver::{
    answer_kind, call_index, policy, Offer, Projection as Round, SchedulingDriver, Ticket,
};

/// The slots of the model: one more than two parents can fill.
const SLOTS: usize = 5;
/// The steps that change nested records only.
const NESTED_STEPS: [&str; 6] = [
    "Nest",
    "Authorize",
    "Answer",
    "Reserve",
    "Complete",
    "Close",
];

fn ticket(operation: &Option<OperationId>) -> Ticket {
    operation.as_ref().map(Into::into).unwrap_or_default()
}
#[derive(Clone, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Deserialize)]
struct NestedOffer {
    call: usize,
    policy: u64,
    epoch: u64,
    ticket: Ticket,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Child {
    parent: usize,
    status: String,
    auth: Ticket,
    exclusive: bool,
    grant: NestedOffer,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Start {
    call: usize,
    grant: NestedOffer,
    expected: Ticket,
    policy: u64,
    epoch: u64,
    current: u64,
    owner: u64,
    parent: String,
    paused: bool,
    cancelled: bool,
    denied: bool,
    unknown: bool,
    before: Vec<String>,
    exclusive: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Accepted {
    supplied: Ticket,
    expected: Ticket,
    policy: u64,
    expected_policy: u64,
    epoch: u64,
    current: u64,
    parent: String,
    kind: usize,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Made {
    owner: usize,
    parent: String,
    stale: bool,
    unknown: bool,
}
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct End {
    parent: usize,
    known: bool,
    saw: bool,
}
/// One receipt of a nested call, with the state of its parent at that commit.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Receipt {
    call: usize,
    parent: String,
}
/// The variable `n` of nested.qnt. The model has three more fields:
/// `closing`, `aborted`, and `lost`. They are facts of the controller, and
/// the checkpoint does not hold them. The controller tests check their rules.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Nested {
    made: usize,
    children: BTreeMap<usize, Child>,
    offers: BTreeSet<NestedOffer>,
    starts: Vec<Start>,
    accepted: Vec<Accepted>,
    denied: BTreeSet<usize>,
    nests: Vec<Made>,
    ends: Vec<End>,
    ended: BTreeMap<usize, String>,
    /// The nested calls with a recovery event.
    announced: BTreeSet<usize>,
    /// The nested calls with an unknown result whose record left the
    /// checkpoint with no archive entry and no audit entry.
    dropped: BTreeSet<usize>,
    /// The model calls whose tool gave a known result.
    gave: BTreeSet<usize>,
    /// The model calls whose record holds that result.
    held: BTreeSet<usize>,
    reconciled: Vec<Reconciled>,
    /// The parents with a nested call that had an unknown result at some time.
    saw: BTreeSet<usize>,
    receipts: Vec<Receipt>,
    /// The model calls with a dispatch, no result of their tool, and no
    /// restart since. The events give it, and not the state of the record.
    executing: BTreeSet<usize>,
    /// The model calls with a result message.
    messages: BTreeSet<usize>,
    /// The list of the nested calls in the result message of each model call.
    results: BTreeMap<usize, Vec<Listed>>,
}
/// One nested call in the result message of its parent call.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Listed {
    call: usize,
    end: String,
}
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
struct Reconciled {
    parent: usize,
    gave: bool,
    held: bool,
}
/// Both variables of the composed model.
#[derive(Debug, PartialEq, Deserialize)]
struct Projection {
    #[serde(rename = "nested_protocol::top::s")]
    round: Round,
    #[serde(rename = "nested_trace::nested_protocol::n")]
    nested: Nested,
}

/// The slot of the nested call with this identity.
fn slot(s: &Checkpoint, call: &Id) -> Option<usize> {
    s.nested.iter().position(|n| n.call.id == *call)
}
/// The model call that made this nested call.
fn parent_index(s: &Checkpoint, nested: &NestedRecord) -> Option<usize> {
    s.model_call(&nested.parent)
        .map(|tool| call_index(&tool.call.id))
}
fn parent_status(s: &Checkpoint, nested: &NestedRecord) -> String {
    s.model_call(&nested.parent)
        .map_or("absent", |tool| tool.state.name())
        .into()
}
fn unknown_of(s: &Checkpoint, parent: &OperationId) -> bool {
    s.siblings(parent)
        .any(|n| matches!(n.state, NestedState::Uncertain { .. }))
}
fn statuses(s: &Checkpoint) -> Vec<String> {
    (0..SLOTS)
        .map(|c| s.nested.get(c).map_or("absent", |n| n.state.name()).into())
        .collect()
}
fn project_grant(s: &Checkpoint, g: &Grant) -> Result<NestedOffer> {
    let call = slot(s, &g.call.id).ok_or_else(|| anyhow::anyhow!("a grant of no nested call"))?;
    Ok(NestedOffer {
        call,
        policy: policy(&g.policy_revision),
        epoch: g.epoch,
        ticket: (&g.authorization).into(),
    })
}

struct NestedDriver {
    round: SchedulingDriver,
    /// The dispatch of each model call, from its reservation.
    dispatches: BTreeMap<usize, Dispatch>,
    /// The exclusive flag of each nested call. It is an input of the step
    /// that makes the call. The kernel gets it in the grant.
    exclusive: Vec<bool>,
    /// The model calls whose tool gave a known result. This is an input of
    /// the trace, not a fact of the kernel.
    gave: BTreeSet<usize>,
    /// Each reconciliation of a model call that the kernel took.
    reconciled: Vec<Reconciled>,
}
impl Default for NestedDriver {
    fn default() -> Self {
        Self::new([false, false])
    }
}
impl NestedDriver {
    fn new(exclusive: [bool; 2]) -> Self {
        Self {
            round: SchedulingDriver::new(exclusive),
            dispatches: BTreeMap::new(),
            exclusive: vec![],
            gave: BTreeSet::new(),
            reconciled: vec![],
        }
    }
    fn count(&self, name: &str) {
        self.round.count(name);
    }
    fn model_reserve(&mut self, i: usize) -> Result {
        self.round.reserve(i)?;
        let s = self.round.runtime.snapshot()?;
        let ToolState::Running(dispatch) = &s.tools[i].state else {
            anyhow::bail!("a reservation with no dispatch")
        };
        self.dispatches.insert(i, dispatch.clone());
        Ok(())
    }
    fn dispatch(&self, p: usize) -> Result<&Dispatch> {
        self.dispatches
            .get(&p)
            .ok_or_else(|| anyhow::anyhow!("no dispatch of model call {p}"))
    }
    fn nest(&mut self, p: usize, exclusive: bool) -> Result {
        let parent = self.dispatch(p)?.clone();
        let made = self.round.runtime.transaction(|s| {
            s.nest_call(
                &parent,
                "read".into(),
                Arguments::Complete(json!({"path": "a.txt"})),
            )
        })?;
        match made {
            NestedAdmission::Recorded(_) => {
                self.exclusive.push(exclusive);
                self.count("NestMade");
            }
            NestedAdmission::Refused(cause) => {
                self.count("NestRefused");
                self.count(&format!("NestRefused{cause:?}"));
            }
        }
        Ok(())
    }
    fn keep_offer(&mut self, effect: Effect) -> Result {
        let Effect::Authorize { call, .. } = &effect else {
            anyhow::bail!("no authorization effect")
        };
        let s = self.round.runtime.snapshot()?;
        let c = slot(&s, &call.id)
            .ok_or_else(|| anyhow::anyhow!("an authorization of no nested call"))?;
        self.round.keep(effect, !self.exclusive[c]);
        Ok(())
    }
    fn authorize(&mut self, c: usize) -> Result {
        let asked = self
            .round
            .runtime
            .transaction(|s| s.authorize_nested_call(self.round.token(), c))?;
        // No effect is the refusal of the kernel. The model keeps its state.
        let Some(effect) = asked else {
            self.count("AuthorizeRefused");
            return Ok(());
        };
        self.keep_offer(effect)?;
        self.count("AuthorizeMade");
        Ok(())
    }
    fn answer(&self, offer: NestedOffer, kind: usize) -> Result {
        let accepted = self.round.give(&offer.ticket, kind)?;
        self.count(&format!(
            "Answer{kind}{}",
            if accepted { "Accepted" } else { "Refused" }
        ));
        Ok(())
    }
    fn reserve(&self, c: usize) -> Result {
        let reserved = self
            .round
            .runtime
            .transaction(|s| s.reserve_nested_call(self.round.token(), c))?;
        anyhow::ensure!(
            matches!(reserved, None | Some(Effect::Execute(_))),
            "a reservation gives a dispatch or nothing"
        );
        self.count(if reserved.is_some() {
            "ReserveMade"
        } else {
            "ReserveRefused"
        });
        Ok(())
    }
    /// One step of the production scheduler, not a direct transition. The
    /// model takes this step only in a state where each effect is the effect
    /// of a nested call.
    fn schedule(&mut self) -> Result {
        let effect = self.round.owner.as_ref().expect("an owner").advance()?;
        match effect {
            Effect::Authorize { .. } => {
                self.keep_offer(effect)?;
                self.count("ScheduleAuthorize");
            }
            Effect::Execute(dispatch) => {
                let s = self.round.runtime.snapshot()?;
                anyhow::ensure!(
                    s.nested
                        .iter()
                        .any(|n| n.execution.as_ref() == Some(&dispatch.operation)),
                    "the scheduler starts a model call"
                );
                self.count("ScheduleExecute");
            }
            Effect::Wait => self.count("ScheduleWait"),
            other => anyhow::bail!("the scheduler gives {other:?} while a model call runs"),
        }
        Ok(())
    }
    fn complete(&self, c: usize, known: bool) -> Result {
        let s = self.round.runtime.snapshot()?;
        let Some(NestedState::Running(dispatch)) = s.nested.get(c).map(|n| &n.state) else {
            anyhow::bail!("no dispatch of the nested call")
        };
        let outcome = if known {
            calls::known(json!("a result value that the record does not keep"))
        } else {
            ToolOutcome::Uncertain {
                reason: "lost".into(),
            }
        };
        anyhow::ensure!(
            self.round
                .runtime
                .transaction(|s| s.tool_result(dispatch, outcome))?,
            "the receipt of a running nested call commits"
        );
        self.count(if known {
            "CompleteKnown"
        } else {
            "CompleteUnknown"
        });
        Ok(())
    }
    fn close(&self, p: usize) -> Result {
        let parent = self.dispatch(p)?;
        self.round.runtime.transaction(|s| s.close_nested(parent))?;
        Ok(())
    }
    /// The result that the tool of a model call gives.
    fn parent_end(&mut self, p: usize, known: bool) -> Result {
        let outcome = if known {
            calls::known(json!(p))
        } else {
            ToolOutcome::Uncertain {
                reason: "tool stream ended".into(),
            }
        };
        let parent = self.dispatch(p)?;
        match self
            .round
            .runtime
            .transaction(|s| s.tool_result(parent, outcome))
        {
            Ok(true) => {
                if known {
                    self.gave.insert(p);
                }
                self.count(if known {
                    "ParentEndKnown"
                } else {
                    "ParentEndUnknown"
                })
            }
            Ok(false) => anyhow::bail!("the model call does not run"),
            // The kernel commits nothing. The model keeps its state.
            Err(Error::Operation(text)) if text.contains("nested call runs") => {
                self.count("ParentEndRefused")
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
    fn reconcile(&mut self, p: usize) -> Result {
        let parent = self.dispatch(p)?.clone();
        // The value that the host gives is not the value of the tool. It is
        // a number: the round driver takes a text value for a suppression.
        let outcome = calls::known(json!(100 + p));
        let held = self.round.runtime.snapshot()?.tools[p].held.clone();
        match self
            .round
            .runtime
            .transaction(|s| s.reconcile(&parent, outcome))
        {
            Ok(()) => {
                // The result of the call is the result that its tool gave,
                // if the tool gave one. If not, it is the outcome of the host.
                let s = self.round.runtime.snapshot()?;
                let ToolState::Done(ToolOutcome::Completed { value, .. }) = &s.tools[p].state
                else {
                    anyhow::bail!("a reconciled call has no known result")
                };
                let gave = self.gave.contains(&p);
                let expected = if gave { json!(p) } else { json!(100 + p) };
                if held.is_some() || !gave {
                    anyhow::ensure!(*value == expected, "the reconciled result is {value}");
                }
                self.reconciled.push(Reconciled {
                    parent: p,
                    gave,
                    held: held.is_some(),
                });
                self.count("ReconcileMade")
            }
            // The kernel commits nothing. The model keeps its state.
            Err(Error::Operation(text))
                if text.contains("receipt of a nested call")
                    || text.contains("its nested call with an unknown result") =>
            {
                self.count("ReconcileRefused")
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
}

impl NestedDriver {
    /// The host gives a nested call with an unknown result a known receipt.
    fn reconcile_nested(&self, c: usize) -> Result {
        let s = self.round.runtime.snapshot()?;
        // The model keeps its state for a call with a different status.
        let Some(NestedState::Uncertain { dispatch, .. }) = s.nested.get(c).map(|n| &n.state)
        else {
            self.count("ReconcileNestedRefused");
            return Ok(());
        };
        let outcome = calls::known(json!("reconciled"));
        match self
            .round
            .runtime
            .transaction(|s| s.reconcile(dispatch, outcome))
        {
            Ok(()) => self.count("ReconcileNestedMade"),
            // The kernel commits nothing while the parent runs. The model
            // keeps its state.
            Err(Error::Operation(text)) if text.contains("while its parent call runs") => {
                self.count("ReconcileNestedRefused")
            }
            Err(error) => return Err(error.into()),
        }
        Ok(())
    }
}

impl Nested {
    fn observe(d: &NestedDriver) -> Result<Self> {
        let s = d.round.runtime.snapshot()?;
        s.validate()?;
        let j = d.round.journal.lock().unwrap();
        let mut offers = BTreeSet::new();
        let mut grants: BTreeMap<usize, NestedOffer> = BTreeMap::new();
        let mut starts = vec![];
        let mut accepted = vec![];
        let mut denied = BTreeSet::new();
        let mut nests = vec![];
        let mut ends = vec![];
        let mut ended = BTreeMap::from([(0, "none".to_owned()), (1, "none".to_owned())]);
        let mut announced = BTreeSet::new();
        let mut dropped = BTreeSet::new();
        let mut saw = BTreeSet::new();
        let mut receipts = vec![];
        let mut executing = BTreeSet::new();
        // The retention of a round removes its records from the checkpoint.
        // The model keeps them, so the last committed copy of each one stays.
        let mut logical: Vec<(NestedRecord, usize)> = vec![];
        for pair in j.commits.windows(2) {
            let (before, after) = (&pair[0], &pair[1]);
            // The identity of an unknown result stays: in the record, in
            // the archive, or in an audit.
            for (c, record) in before.nested.iter().enumerate() {
                let NestedState::Uncertain { dispatch, .. } = &record.state else {
                    continue;
                };
                let kept = slot(after, &record.call.id).is_some()
                    || calls::keeps_unknown(after, &dispatch.operation);
                if !kept {
                    dropped.insert(c);
                }
            }
            for (c, record) in after.nested.iter().enumerate() {
                let parent = parent_index(after, record)
                    .ok_or_else(|| anyhow::anyhow!("a nested call with no parent record"))?;
                // Each nested record names the dispatch of its parent call.
                anyhow::ensure!(
                    d.dispatches.get(&parent).map(|p| &p.operation) == Some(&record.parent),
                    "a nested call names another dispatch"
                );
                if c < logical.len() {
                    anyhow::ensure!(logical[c].1 == parent, "a nested call changed its parent");
                    logical[c].0 = record.clone();
                } else {
                    logical.push((record.clone(), parent));
                }
            }
            let fresh = || {
                after
                    .events
                    .iter()
                    .filter(|event| event.sequence > before.next_event)
            };
            // How a model call left the running state: with its own result,
            // at a restart, or with the result of a nested call.
            for (p, tool) in before.tools.iter().enumerate() {
                let Some(now) = after.tools.iter().find(|t| t.call.id == tool.call.id) else {
                    continue;
                };
                if tool.state.name() != "running" || now.state.name() == "running" {
                    continue;
                }
                let own = fresh().any(|event| {
                    matches!(&event.kind, EventKind::ToolResult { call, parent: None, .. } if *call == tool.call.id)
                });
                // A result of one of its nested calls in the same commit.
                let nested = fresh().any(|event| {
                    matches!(&event.kind, EventKind::ToolResult { parent: Some(parent), .. } if *parent == tool.call.id)
                });
                let cause = if own {
                    "tool"
                } else if nested {
                    "nested"
                } else {
                    "restart"
                };
                ended.insert(p, cause.to_owned());
                if own {
                    ends.push(End {
                        parent: p,
                        known: now.state.name() == "done",
                        saw: saw.contains(&p),
                    });
                }
            }
            // A restart ends each tool that executed.
            if after.owner_generation != before.owner_generation {
                executing.clear();
            }
            for record in after.nested.iter() {
                if matches!(record.state, NestedState::Uncertain { .. }) {
                    saw.extend(parent_index(after, record));
                }
            }
            for event in fresh() {
                match &event.kind {
                    EventKind::NestedCall { parent, call } => {
                        let record = after
                            .nested
                            .iter()
                            .find(|n| n.call.id == *call)
                            .expect("the record of the call");
                        let tool = &before.tools[parent_index(before, record).expect("a parent")];
                        // The event names the parent call.
                        anyhow::ensure!(tool.call.id == *parent, "wrong parent in {event:?}");
                        nests.push(Made {
                            owner: parent_index(before, record).expect("a parent"),
                            parent: tool.state.name().into(),
                            stale: tool.epoch != before.epoch,
                            unknown: unknown_of(before, &record.parent),
                        });
                    }
                    EventKind::AuthorizationIntent {
                        operation,
                        call,
                        policy_revision,
                        parent: Some(parent),
                    } => {
                        let c = slot(after, call).expect("the record of the call");
                        let tool = &after.tools[parent_index(after, &after.nested[c]).unwrap()];
                        anyhow::ensure!(tool.call.id == *parent, "wrong parent in {event:?}");
                        offers.insert(NestedOffer {
                            call: c,
                            policy: policy(policy_revision),
                            epoch: event.epoch,
                            ticket: operation.into(),
                        });
                    }
                    EventKind::AuthorizationAnswered {
                        operation,
                        policy_revision,
                        answer,
                    } => {
                        let Some(c) = before
                            .nested
                            .iter()
                            .position(|n| n.authorization.as_ref() == Some(operation))
                        else {
                            continue;
                        };
                        let old = &before.nested[c];
                        accepted.push(Accepted {
                            supplied: operation.into(),
                            expected: ticket(&old.authorization),
                            policy: policy(policy_revision),
                            expected_policy: policy(&before.policy_revision),
                            epoch: old.epoch,
                            current: before.epoch,
                            parent: parent_status(before, old),
                            kind: answer_kind(answer)?,
                        });
                        match (answer, &after.nested[c].state) {
                            (AuthorizationAnswer::Granted, NestedState::Prepared(g)) => {
                                grants.insert(c, project_grant(after, g)?);
                            }
                            // An exclusive grant under a parallel parent.
                            (AuthorizationAnswer::Granted, NestedState::Suppressed(cause)) => {
                                anyhow::ensure!(
                                    *cause == SuppressionCause::ExclusiveNested,
                                    "a grant suppressed the call with {cause:?}"
                                );
                            }
                            (AuthorizationAnswer::Granted, state) => {
                                anyhow::bail!("a grant gave the state {state:?}")
                            }
                            (AuthorizationAnswer::Denied, _) => {
                                denied.insert(c);
                            }
                            _ => {}
                        }
                    }
                    EventKind::ToolIntent {
                        call,
                        parent: Some(parent),
                        ..
                    } => {
                        let c = slot(after, call).expect("the record of the call");
                        let NestedState::Running(dispatch) = &after.nested[c].state else {
                            anyhow::bail!("intent without running nested call")
                        };
                        let old = &before.nested[c];
                        let tool = &before.tools[parent_index(before, old).expect("a parent")];
                        anyhow::ensure!(tool.call.id == *parent, "wrong parent in {event:?}");
                        starts.push(Start {
                            call: c,
                            grant: project_grant(after, &dispatch.grant)?,
                            expected: ticket(&old.authorization),
                            policy: policy(&before.policy_revision),
                            epoch: old.epoch,
                            current: before.epoch,
                            owner: before.owner_generation,
                            parent: tool.state.name().into(),
                            paused: before.paused,
                            cancelled: before.cancel_requested,
                            denied: denied.contains(&c),
                            unknown: unknown_of(before, &old.parent),
                            before: statuses(before),
                            exclusive: !dispatch.grant.parallel,
                        });
                    }
                    EventKind::RecoveryRequired { call, parent, .. } => {
                        let slot = logical.iter().position(|(n, _)| n.call.id == *call);
                        // The event of a nested call names its parent call.
                        anyhow::ensure!(
                            slot.is_some() == parent.is_some(),
                            "wrong parent in {event:?}"
                        );
                        announced.extend(slot);
                    }
                    // The dispatch of a model call: its tool executes.
                    EventKind::ToolIntent {
                        call, parent: None, ..
                    } => {
                        executing.extend(before.tools.iter().position(|t| t.call.id == *call));
                    }
                    // The receipt of a nested call, with the state of its
                    // parent before the commit.
                    EventKind::ToolResult {
                        call,
                        parent: Some(_),
                        ..
                    } => {
                        let c = slot(before, call).expect("the record of the call");
                        receipts.push(Receipt {
                            call: c,
                            parent: parent_status(before, &before.nested[c]),
                        });
                    }
                    // The result of the tool of a model call.
                    EventKind::ToolResult {
                        call, parent: None, ..
                    } => {
                        anyhow::ensure!(
                            before.nested.iter().all(|n| n.call.id != *call),
                            "an event of a nested call names no parent: {event:?}"
                        );
                        if let Some(p) = before.tools.iter().position(|t| t.call.id == *call) {
                            executing.remove(&p);
                        }
                    }
                    // Each event of a nested call names its parent.
                    EventKind::Suppressed {
                        call, parent: None, ..
                    } => {
                        anyhow::ensure!(
                            before.nested.iter().all(|n| n.call.id != *call),
                            "an event of a nested call names no parent: {event:?}"
                        );
                    }
                    _ => {}
                }
            }
        }
        // A completed record keeps the receipt and has no value field. The
        // record of a model call does not hold its nested calls.
        for row in serde_json::to_value(&s.nested)?
            .as_array()
            .into_iter()
            .flatten()
        {
            if let Some(completed) = row["state"].get("Completed") {
                anyhow::ensure!(
                    *completed == json!({"error": false, "value": "NotKept"}),
                    "a nested record kept a result value: {row}"
                );
            }
        }
        for tool in s.tools.iter() {
            anyhow::ensure!(
                serde_json::to_value(tool)?.get("nested").is_none(),
                "the tool record holds nested calls"
            );
        }
        let children = (0..SLOTS)
            .map(|c| {
                let child = match logical.get(c) {
                    Some((record, parent)) => Child {
                        parent: *parent,
                        status: record.state.name().into(),
                        auth: ticket(&record.authorization),
                        exclusive: d.exclusive[c],
                        grant: grants.get(&c).cloned().unwrap_or_default(),
                    },
                    None => Child {
                        parent: 0,
                        status: "absent".into(),
                        auth: Ticket::default(),
                        exclusive: false,
                        grant: NestedOffer::default(),
                    },
                };
                (c, child)
            })
            .collect();
        // The list is in the result message. The message stays after the
        // retention of the round, so this reads the messages only.
        let mut messages = BTreeSet::new();
        let mut results = BTreeMap::from([(0, vec![]), (1, vec![])]);
        for message in s.messages.iter() {
            let [Content::ToolResult { call, .. }] = message.content.as_slice() else {
                continue;
            };
            let parent = call_index(call);
            anyhow::ensure!(messages.insert(parent), "a call has two result messages");
            let mut list = vec![];
            for nested in nested_calls(message)? {
                let call = logical
                    .iter()
                    .position(|(record, _)| record.call.id == nested.call.id)
                    .ok_or_else(|| anyhow::anyhow!("the list names a call with no record"))?;
                anyhow::ensure!(
                    logical[call].0.call == nested.call && logical[call].1 == parent,
                    "the list has a different call"
                );
                let end = match nested.end {
                    NestedEnd::Completed { .. } => "done",
                    NestedEnd::Skipped(_) => "suppressed",
                    NestedEnd::Unknown => "uncertain",
                };
                list.push(Listed {
                    call,
                    end: end.into(),
                });
            }
            // A message with no nested call has no key.
            anyhow::ensure!(
                list.is_empty() != message.metadata.contains_key(NESTED_METADATA),
                "the list key does not agree with the list"
            );
            results.insert(parent, list);
        }
        Ok(Self {
            messages,
            results,
            made: logical.len(),
            children,
            offers,
            starts,
            accepted,
            denied,
            nests,
            ends,
            ended,
            announced,
            dropped,
            gave: d.gave.clone(),
            saw,
            receipts,
            executing,
            held: (0..2)
                .filter(|p| {
                    let call = Id(p.to_string());
                    let record = s.tools.iter().find(|tool| tool.call.id == call);
                    record.is_some_and(|tool| tool.held.is_some())
                })
                .collect(),
            reconciled: d.reconciled.clone(),
        })
    }
}
impl State<NestedDriver> for Projection {
    fn from_driver(d: &NestedDriver) -> Result<Self> {
        Ok(Self {
            round: Round::observe(&d.round)?,
            nested: Nested::observe(d)?,
        })
    }
}
impl NestedDriver {
    fn apply_step(&mut self, step: &Step) -> Result {
        switch!(step {
            init(exclusive0:bool,exclusive1:bool)=> {let counts=self.round.counts.clone(); *self=Self::new([exclusive0,exclusive1]); self.round.counts=counts;},
            Response(flag:bool)=>self.round.response(flag)?,
            ModelAuthorize(i:usize)=>self.round.authorize(i)?,
            ModelAnswer(model:Offer,answer_kind:usize)=>self.round.answer(model,answer_kind)?,
            ModelReserve(i:usize)=>self.model_reserve(i)?,
            Nest(i:usize,flag:bool)=>self.nest(i,flag)?,
            Authorize(i:usize)=>self.authorize(i)?,
            Answer(offer:NestedOffer,answer_kind:usize)=>self.answer(offer,answer_kind)?,
            Reserve(i:usize)=>self.reserve(i)?,
            Complete(i:usize,flag:bool)=>self.complete(i,flag)?,
            Close(i:usize)=>self.close(i)?,
            ParentEnd(i:usize,flag:bool)=>self.parent_end(i,flag)?,
            Reconcile(i:usize)=>self.reconcile(i)?,
            // A step of the controller. The checkpoint does not change.
            ToolEnds=>{},
            ReconcileNested(i:usize)=>self.reconcile_nested(i)?,
            Schedule=>self.schedule()?,
            // The steps of the round.
            _ => self.round.round_step(step)?
        })
    }
}
impl Driver for NestedDriver {
    type State = Projection;
    fn config() -> Config {
        Config {
            state: &[],
            nondet: &["taken"],
        }
    }
    fn step(&mut self, step: &Step) -> Result {
        self.count(&step.action_taken);
        let before = self.round.runtime.snapshot()?;
        self.apply_step(step)?;
        let after = self.round.runtime.snapshot()?;
        // A nested call is a record of its own. A step of a nested call that
        // keeps the state of a model call does not write the record of that
        // call.
        if NESTED_STEPS.contains(&step.action_taken.as_str()) {
            for (old, new) in before.tools.iter().zip(after.tools.iter()) {
                if old.state.name() == new.state.name() {
                    anyhow::ensure!(old == new, "a nested step wrote the record of a model call");
                }
            }
        }
        let parents: BTreeSet<_> = after
            .nested
            .iter()
            .filter(|n| matches!(n.state, NestedState::Running(_)))
            .map(|n| n.parent.clone())
            .collect();
        let unknown_model_call = after
            .tools
            .iter()
            .any(|t| matches!(t.state, ToolState::Uncertain { .. }));
        for (name, reached) in [
            // Two parents, each with a nested call that runs.
            ("traces_two_parents", parents.len() == 2),
            // The scheduler takes an effect for a nested call beside a model
            // call with an unknown result.
            (
                "traces_unknown_sibling",
                step.action_taken == "Schedule"
                    && after.next_operation > before.next_operation
                    && unknown_model_call,
            ),
        ] {
            if reached && self.round.seen.insert(name) {
                self.count(name);
            }
        }
        Ok(())
    }
}

/// Each one has a minimum of 10 in the fixed corpus: each kernel transition,
/// and each refusal of the kernel.
const MINIMA: [&str; 25] = [
    "NestMade",
    "NestRefusedBudget",
    "NestRefusedParentEnded",
    "NestRefusedNestedUnknown",
    "AuthorizeMade",
    "AuthorizeRefused",
    "Answer0Accepted",
    "Answer0Refused",
    "Answer1Accepted",
    "Answer2Accepted",
    "Answer2Refused",
    "ReserveMade",
    "ReserveRefused",
    "CompleteKnown",
    "CompleteUnknown",
    "ParentEndKnown",
    "ParentEndUnknown",
    "ParentEndRefused",
    "ReconcileMade",
    "ReconcileRefused",
    "ReconcileNestedMade",
    "ScheduleAuthorize",
    "ScheduleExecute",
    "ScheduleWait",
    "Restart",
];
/// Each one has a minimum of 3 in the fixed corpus. They count traces, not
/// steps: two parents with a nested call that runs in each, and an effect of
/// the scheduler for a nested call beside a model call with an unknown result.
const RARE: [&str; 2] = ["traces_two_parents", "traces_unknown_sibling"];
const FIXED: [&str; 17] = [
    "twoParents",
    "deny",
    "cancel",
    "steer",
    "parentEnd",
    "detached",
    "nestedUnknown",
    "sibling",
    "schedule",
    "exclusive",
    "exclusiveParent",
    "capacity",
    "restart",
    "policy",
    "reconcile",
    "list",
    "listCancel",
];
const ACTIONS: [&str; 27] = [
    "Response",
    "ModelAuthorize",
    "ModelAnswer",
    "ModelReserve",
    "Nest",
    "Authorize",
    "Answer",
    "Reserve",
    "Complete",
    "Close",
    "ParentEnd",
    "Reconcile",
    "ReconcileNested",
    "ToolEnds",
    "PolicyChange",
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
    "init",
];

#[test]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_nested() -> Result {
    let corpus = Corpus {
        name: "nested",
        spec: corpus::spec("specs/kernel/nested_trace.qnt"),
        main: "nested_trace",
        init: "traceInit",
        step: "traceStep",
        max_steps: 60,
    };
    let counts = NestedDriver::default().round.counts;
    let driver = || {
        let mut driver = NestedDriver::default();
        driver.round.counts = counts.clone();
        driver
    };
    // The fixed runs come first: a failure there names one rule.
    corpus.tests(&FIXED, driver)?;
    counts.lock().unwrap().clear();
    corpus.fixed("coverage", driver(), 256)?;
    let coverage = corpus::fixed_counts("nested", &counts, "init", 256);
    // Each kernel transition is taken, and each refusal of the kernel too.
    corpus::at_least("nested", &coverage, &MINIMA, 10);
    corpus::at_least("nested", &coverage, &RARE, 3);
    corpus::at_least("nested", &coverage, &ACTIONS, 1);
    corpus.explore(NestedDriver::default, 256)
}
