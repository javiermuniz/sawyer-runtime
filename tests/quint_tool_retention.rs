//! Release retention traces through real kernel and Runtime transactions.
//! Setup prefixes use real model/tool calls. Reconcile is Checkpoint::reconcile
//! inside Runtime::transaction; that API deliberately requires no owner token.
#![allow(clippy::unwrap_used, clippy::expect_used)]
use quint_connect::{quint_run, switch, Driver, Result, State, Step};
use sawyer_runtime::{
    checkpoint::*,
    protocol::*,
    store::{Owner, Runtime, Store},
};
use serde::Deserialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Mutex},
};

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Image {
    terminal: bool,
    owner_active: bool,
    generation: u64,
    retained: BTreeSet<u64>,
    status: BTreeMap<u64, String>,
    paired: BTreeSet<u64>,
    messages: BTreeSet<u64>,
    round: BTreeMap<u64, u64>,
    rounds: u64,
    model_active: bool,
}
// The model retains slots for removed records as history. Native code has no
// such slots: compare status/pairing only for extant records, while Removal
// below compares the complete pre-removal status map independently.
impl PartialEq for Image {
    fn eq(&self, b: &Self) -> bool {
        self.terminal == b.terminal
            && self.owner_active == b.owner_active
            && self.generation == b.generation
            && self.retained == b.retained
            && self.messages == b.messages
            && self.rounds == b.rounds
            && self.model_active == b.model_active
            && self.retained.iter().all(|i| {
                self.status.get(i) == b.status.get(i)
                    && self.round.get(i) == b.round.get(i)
                    && self.paired.contains(i) == b.paired.contains(i)
            })
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Removal {
    kind: String,
    needed_on_reopen: bool,
    current: bool,
    terminal: bool,
    before: BTreeSet<u64>,
    after: BTreeSet<u64>,
    paired: BTreeSet<u64>,
    status: BTreeMap<u64, String>,
    round: BTreeMap<u64, u64>,
    messages_before: BTreeSet<u64>,
    messages_after: BTreeSet<u64>,
}
impl Removal {
    fn observed(kind: &str, current: bool, before: Image, after: Image) -> Self {
        let needed_on_reopen = matches!(kind, "read" | "reopen")
            && (before.owner_active
                || before.model_active
                || before.retained.iter().any(|id| {
                    before
                        .retained
                        .iter()
                        .filter(|other| before.round[*other] == before.round[id])
                        .all(|other| {
                            before.paired.contains(other)
                                && matches!(before.status[other].as_str(), "done" | "suppressed")
                        })
                }));
        Self {
            kind: kind.into(),
            needed_on_reopen,
            current,
            terminal: before.terminal,
            before: before.retained,
            after: after.retained,
            paired: before.paired,
            status: before.status,
            round: before.round,
            messages_before: before.messages,
            messages_after: after.messages,
        }
    }
}
impl PartialEq for Removal {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.needed_on_reopen == other.needed_on_reopen
            && self.current == other.current
            && self.terminal == other.terminal
            && self.before == other.before
            && self.after == other.after
            && self.messages_before == other.messages_before
            && self.messages_after == other.messages_after
            && self.before.iter().all(|id| {
                self.status.get(id) == other.status.get(id)
                    && self.round.get(id) == other.round.get(id)
                    && self.paired.contains(id) == other.paired.contains(id)
            })
    }
}
impl Default for Removal {
    fn default() -> Self {
        Self {
            kind: "none".into(),
            needed_on_reopen: false,
            current: false,
            terminal: false,
            before: BTreeSet::new(),
            after: BTreeSet::new(),
            paired: BTreeSet::new(),
            status: BTreeMap::from([(0, "pending".into()), (1, "pending".into())]),
            round: BTreeMap::from([(0, 1), (1, 1), (2, 1)]),
            messages_before: BTreeSet::new(),
            messages_after: BTreeSet::new(),
        }
    }
}
#[derive(Debug, PartialEq, Deserialize)]
struct Projection {
    #[serde(rename = "tool_retention_fixed::tool_retention_protocol::disk")]
    disk: Image,
    #[serde(rename = "tool_retention_fixed::tool_retention_protocol::memory")]
    memory: Image,
    #[serde(rename = "tool_retention_fixed::tool_retention_protocol::alive")]
    alive: bool,
    #[serde(rename = "tool_retention_fixed::tool_retention_protocol::fenced")]
    fenced: bool,
    #[serde(rename = "tool_retention_fixed::tool_retention_protocol::observation")]
    observation: BTreeSet<u64>,
    #[serde(rename = "tool_retention_fixed::tool_retention_protocol::removal")]
    removal: Removal,
}
fn image(cp: &Checkpoint) -> Image {
    Image {
        terminal: matches!(cp.phase, Phase::Terminal(_)),
        owner_active: cp.owner_active,
        generation: cp.owner_generation - 1,
        retained: cp
            .tools
            .iter()
            .map(|t| t.call.id.0.parse().unwrap())
            .collect(),
        status: cp
            .tools
            .iter()
            .map(|t| {
                (
                    t.call.id.0.parse().unwrap(),
                    match t.state {
                        ToolState::Done(ToolOutcome::Completed { .. }) => "done",
                        ToolState::Suppressed(_) => "suppressed",
                        ToolState::Uncertain { .. } | ToolState::Running(_) => "uncertain",
                        ToolState::Pending
                        | ToolState::Authorizing
                        | ToolState::WaitingApproval
                        | ToolState::Prepared(_) => "pending",
                        _ => panic!("unexpected setup state {:?}", t.state),
                    }
                    .into(),
                )
            })
            .collect(),
        paired: cp
            .tools
            .iter()
            .filter(|t| t.paired)
            .map(|t| t.call.id.0.parse().unwrap())
            .collect(),
        round: cp
            .tools
            .iter()
            .map(|t| (t.call.id.0.parse().unwrap(), t.round))
            .collect(),
        rounds: cp.rounds,
        model_active: matches!(cp.phase, Phase::Model { .. }),
        messages: cp
            .messages
            .iter()
            .flat_map(|m| m.content.iter())
            .filter_map(|c| match c {
                Content::ToolResult { call, .. } => Some(call.0.parse().unwrap()),
                _ => None,
            })
            .collect(),
    }
}
fn control(cp: &Checkpoint, id: String, kind: ControlKind) -> AdmittedControl {
    AdmittedControl {
        id: Id(id),
        lane: cp.lane.clone(),
        scope: cp.scope.clone(),
        principal: "person".into(),
        kind,
    }
}
fn text(id: String) -> Message {
    Message {
        id: Id(id),
        role: Role::User,
        content: vec![Content::Text("new input".into())],
        metadata: Default::default(),
    }
}
fn completed() -> ToolOutcome {
    ToolOutcome::Completed {
        value: json!("result"),
        error: false,
        terminate: false,
    }
}
fn batch(cp: &mut Checkpoint, owner: &OwnerToken, ids: &[u64]) {
    let Effect::Model { operation, .. } = cp.advance(owner).unwrap() else {
        panic!("model")
    };
    cp.model_result(
        &operation,
        ModelResult {
            message: Message {
                id: Id(format!("answer-{}", cp.rounds)),
                role: Role::Assistant,
                content: ids
                    .iter()
                    .map(|id| {
                        Content::ToolCall(Call {
                            id: Id(id.to_string()),
                            name: "tool".into(),
                            arguments: Arguments::Complete(json!({"id":id})),
                            metadata: Default::default(),
                        })
                    })
                    .collect(),
                metadata: Default::default(),
            },
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
}
fn execute(
    cp: &mut Checkpoint,
    owner: &OwnerToken,
    index: usize,
    suppressed: bool,
    uncertain: bool,
) {
    let Some(Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    }) = cp.authorize_call(owner, index).unwrap()
    else {
        panic!("authorize")
    };
    if suppressed {
        assert!(cp
            .deny(&operation, &policy_revision, "policy".into())
            .unwrap());
        return;
    }
    assert!(cp
        .authorize(Grant {
            host: Default::default(),
            authorization: operation,
            policy_revision,
            run,
            round,
            epoch,
            scope,
            call,
            effect: EffectClass::NonIdempotent,
            parallel: false
        })
        .unwrap());
    let Some(Effect::Execute(dispatch)) = cp.reserve_call(owner, index).unwrap() else {
        panic!("execute")
    };
    assert!(cp
        .tool_result(
            &dispatch,
            if uncertain {
                ToolOutcome::Uncertain {
                    reason: "lost".into(),
                }
            } else {
                completed()
            }
        )
        .unwrap());
}
fn prefix(cp: &mut Checkpoint, owner: &OwnerToken, kind: u64) {
    if kind >= 4 {
        if kind == 5 {
            batch(cp, owner, &[0, 1]);
            execute(cp, owner, 0, false, false);
            execute(cp, owner, 1, true, false);
            assert!(cp.pair_tools(owner).unwrap());
        } else {
            for id in 0..2 {
                batch(cp, owner, &[id]);
                execute(cp, owner, id as usize, false, false);
                assert!(cp.pair_tools(owner).unwrap());
            }
        }
        if kind == 6 {
            assert!(matches!(cp.advance(owner).unwrap(), Effect::Model { .. }));
        } else {
            batch(cp, owner, &[2]);
        }
    } else if kind == 2 {
        batch(cp, owner, &[0]);
        execute(cp, owner, 0, false, false);
        assert!(cp.pair_tools(owner).unwrap());
        batch(cp, owner, &[1]);
        execute(cp, owner, 1, false, true);
    } else {
        batch(cp, owner, &[0, 1]);
        execute(cp, owner, 0, kind == 3, false);
        execute(cp, owner, 1, false, kind == 1);
        if kind != 1 {
            assert!(cp.pair_tools(owner).unwrap());
        }
    }
    cp.validate().unwrap();
}
fn setup(kind: u64) -> (Checkpoint, OwnerToken) {
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let owner = cp.claim_owner().unwrap();
    prefix(&mut cp, &owner, kind);
    (cp, owner)
}
fn expected_prefix(kind: u64) -> Image {
    let pair = if kind == 0 || kind == 3 || kind >= 4 {
        BTreeSet::from([0, 1])
    } else if kind == 2 {
        BTreeSet::from([0])
    } else {
        BTreeSet::new()
    };
    Image {
        terminal: false,
        owner_active: true,
        generation: 1,
        retained: if kind == 4 || kind == 5 {
            BTreeSet::from([0, 1, 2])
        } else {
            BTreeSet::from([0, 1])
        },
        status: BTreeMap::from([
            (0, if kind == 3 { "suppressed" } else { "done" }.into()),
            (
                1,
                if kind == 1 || kind == 2 {
                    "uncertain"
                } else if kind == 5 {
                    "suppressed"
                } else {
                    "done"
                }
                .into(),
            ),
            (2, "pending".into()),
        ]),
        paired: pair.clone(),
        messages: pair,
        round: if kind == 2 {
            BTreeMap::from([(0, 1), (1, 2), (2, 2)])
        } else if kind == 4 || kind == 6 {
            BTreeMap::from([(0, 1), (1, 2), (2, 3)])
        } else if kind == 5 {
            BTreeMap::from([(0, 1), (1, 1), (2, 2)])
        } else {
            BTreeMap::from([(0, 1), (1, 1), (2, 1)])
        },
        rounds: if kind == 2 || kind == 5 {
            2
        } else if kind >= 4 {
            3
        } else {
            1
        },
        model_active: kind == 6,
    }
}

struct Journal {
    disk: Checkpoint,
    outcome: u64,
    dead: bool,
    kind: &'static str,
    current: bool,
    removal: Removal,
}
struct FaultStore(Arc<Mutex<Journal>>);
impl Store for FaultStore {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, cp: &Checkpoint) -> std::result::Result<(), Error> {
        let mut j = self.0.lock().unwrap();
        if j.dead || j.outcome == 0 {
            return Err(Error::Storage("before write".into()));
        }
        if matches!(j.kind, "release" | "reopen")
            || (j.kind == "close" && j.disk.tools.len() != cp.tools.len())
        {
            let before = image(&j.disk);
            let after = image(cp);
            j.removal = Removal::observed(j.kind, j.current, before, after);
        }
        j.disk = cp.clone();
        if j.outcome == 2 {
            Err(Error::Storage("lost reply".into()))
        } else {
            Ok(())
        }
    }
}
struct RetentionDriver {
    runtime: Option<Runtime>,
    owner: Option<Owner>,
    tokens: BTreeMap<u64, OwnerToken>,
    journal: Arc<Mutex<Journal>>,
    memory: Checkpoint,
    observation: Option<Arc<Checkpoint>>,
    serial: u64,
}
impl Default for RetentionDriver {
    fn default() -> Self {
        Self::new(0)
    }
}
impl RetentionDriver {
    fn new(kind: u64) -> Self {
        let cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
        let journal = Arc::new(Mutex::new(Journal {
            disk: cp.clone(),
            outcome: 1,
            dead: false,
            kind: "setup",
            current: false,
            removal: Removal::default(),
        }));
        let runtime = Runtime::open(cp, Box::new(FaultStore(journal.clone()))).unwrap();
        let first = runtime.claim().unwrap();
        let stale = first.token().clone();
        drop(first);
        let owner = runtime.claim().unwrap();
        runtime
            .transaction(|cp| {
                prefix(cp, owner.token(), kind);
                Ok(())
            })
            .unwrap();
        let memory = runtime.snapshot().unwrap();
        let tokens = BTreeMap::from([(0, stale), (1, owner.token().clone())]);
        let result = Self {
            runtime: Some(runtime),
            owner: Some(owner),
            tokens,
            journal,
            memory,
            observation: None,
            serial: 0,
        };
        // Assert the native prefix before any modeled action, not just after
        // its first release. This catches a fabricated or unpairable setup.
        let expected = expected_prefix(kind);
        assert_eq!(image(&result.memory), expected);
        result
    }
    fn runtime(&self) -> &Runtime {
        self.runtime.as_ref().unwrap()
    }
    fn configured(&self, kind: &'static str, outcome: u64, current: bool) {
        let mut j = self.journal.lock().unwrap();
        j.kind = kind;
        j.outcome = outcome;
        j.current = current;
    }
    fn refresh(&mut self) {
        if let Ok(cp) = self.runtime().snapshot() {
            self.memory = cp;
        }
    }
    fn close(&mut self) {
        self.configured("close", 1, true);
        self.serial += 1;
        self.runtime()
            .admit(control(
                &self.memory,
                format!("cancel-{}", self.serial),
                ControlKind::Cancel,
            ))
            .unwrap();
        assert!(matches!(
            self.owner.as_ref().unwrap().advance().unwrap(),
            Effect::Finished(_)
        ));
        self.refresh();
        self.observation = Some(self.runtime().snapshot_shared().unwrap());
    }
    fn reconcile(&mut self, id: u64) {
        self.configured("reconcile", 1, false);
        let dispatch = self
            .memory
            .tools
            .iter()
            .find_map(|t| match &t.state {
                ToolState::Uncertain { dispatch, .. } if t.call.id.0 == id.to_string() => {
                    Some(dispatch.clone())
                }
                _ => None,
            })
            .unwrap();
        self.runtime()
            .transaction(|cp| cp.reconcile(&dispatch, completed()))
            .unwrap();
        self.refresh();
    }
    fn release(&mut self, cookie: u64, outcome: u64) {
        // A future opaque token cannot be supplied by the host; its modeled
        // no-op is checked without fabricating a token. 0 is a real stale token.
        let Some(token) = self.tokens.get(&cookie).cloned() else {
            return;
        };
        let current = self.memory.owns(&token);
        self.configured("release", outcome, current);
        let result = self.runtime().transaction(|cp| cp.release_owner(&token));
        assert!(result.is_ok() || matches!(result, Err(Error::Storage(_))));
        if current {
            drop(self.owner.take());
        }
        self.refresh();
    }
    fn crash(&mut self) {
        self.journal.lock().unwrap().dead = true;
        drop(self.owner.take());
        self.runtime = None;
        self.observation = None;
    }
    fn reopen(&mut self) {
        let cp = {
            let mut j = self.journal.lock().unwrap();
            j.dead = false;
            j.outcome = 1;
            j.kind = "reopen";
            // A real commit overwrites this observation inside FaultStore.
            j.removal = Removal::observed("read", false, image(&j.disk), image(&j.disk));
            j.current = false;
            j.disk.clone()
        };
        self.runtime =
            Some(Runtime::reopen_for_test(cp, Box::new(FaultStore(self.journal.clone()))).unwrap());
        self.refresh();
    }
    fn claim(&mut self) {
        self.configured("claim", 1, false);
        self.owner = Some(self.runtime().claim().unwrap());
        self.refresh();
        self.tokens.insert(
            self.memory.owner_generation - 1,
            self.owner.as_ref().unwrap().token().clone(),
        );
    }
    fn successor(&mut self) {
        self.configured("successor", 1, false);
        self.serial += 1;
        let id = format!("fresh-{}", self.serial);
        self.runtime()
            .admit(control(
                &self.memory,
                id.clone(),
                ControlKind::Steer(text(id).into()),
            ))
            .unwrap();
        assert!(self.owner.as_mut().unwrap().start_successor().unwrap());
        self.refresh();
        self.tokens.insert(
            self.memory.owner_generation - 1,
            self.owner.as_ref().unwrap().token().clone(),
        );
    }
}
impl State<RetentionDriver> for Projection {
    fn from_driver(d: &RetentionDriver) -> Result<Self> {
        let j = d.journal.lock().unwrap();
        Ok(Self {
            disk: image(&j.disk),
            memory: if d.runtime.is_some() {
                image(&d.memory)
            } else {
                Image {
                    terminal: false,
                    owner_active: true,
                    generation: 1,
                    retained: BTreeSet::from([0, 1]),
                    status: BTreeMap::from([(0, "pending".into()), (1, "pending".into())]),
                    paired: BTreeSet::new(),
                    messages: BTreeSet::new(),
                    round: BTreeMap::from([(0, 1), (1, 1), (2, 1)]),
                    rounds: 1,
                    model_active: false,
                }
            },
            alive: d.runtime.is_some(),
            fenced: d.runtime.as_ref().is_some_and(|r| r.snapshot().is_err()),
            observation: d
                .observation
                .as_ref()
                .map(|cp| image(cp).retained)
                .unwrap_or_default(),
            removal: j.removal.clone(),
        })
    }
}
impl Driver for RetentionDriver {
    type State = Projection;
    #[allow(non_snake_case)]
    fn step(&mut self, step: &Step) -> Result {
        switch!(step {
            init(kind:u64)=>*self=Self::new(kind),
            initWith(kind:u64)=>*self=Self::new(kind),
            initClosed=>{*self=Self::new(0);self.close();},
            initUnpaired=>{*self=Self::new(1);self.close();self.reconcile(1);},
            initMixed=>{*self=Self::new(2);self.close();},
            Close=>self.close(),Reconcile(i:u64)=>self.reconcile(i),Release(cookie:u64,outcome:u64)=>self.release(cookie,outcome),
            Crash=>self.crash(),Reopen=>self.reopen(),Claim=>self.claim(),
            Observe=>self.observation=Some(self.runtime().snapshot_shared()?),DropObservation=>self.observation=None,
            Successor=>self.successor()
        })
    }
}
#[quint_run(
    spec = "specs/kernel/tool_retention.qnt",
    main = "tool_retention_fixed",
    max_samples = 256,
    max_steps = 40
)]
#[ignore = "needs the quint CLI; run by ci.yml"]
fn quint_tool_retention() -> impl Driver {
    RetentionDriver::default()
}

#[test]
fn native_prefixes_and_release_retention() {
    for kind in 0..7 {
        let _ = RetentionDriver::new(kind);
    }
    for kind in 0..4 {
        let mut d = RetentionDriver::new(kind);
        d.close();
        let before = d.memory.clone();
        d.release(1, 1);
        assert_eq!(d.memory.tools.len(), [0, 2, 1, 0][kind as usize]);
        assert_eq!(d.memory.messages, before.messages);
        assert_eq!(d.observation.as_ref().unwrap().tools, before.tools);
    }
}
#[test]
fn release_reopen_and_successor_keep_paired_history() {
    let mut d = RetentionDriver::new(0);
    d.close();
    d.release(1, 1);
    assert!(d.memory.tools.is_empty());
    d.crash();
    d.reopen();
    d.claim();
    d.successor();
    assert_eq!(image(&d.memory).messages, BTreeSet::from([0, 1]));
}
#[test]
fn crash_before_release_keeps_records_and_reconcile_needs_no_owner() {
    let mut d = RetentionDriver::new(1);
    d.close();
    d.crash();
    d.reopen();
    assert!(!d.memory.owner_active);
    assert_eq!(d.memory.tools.len(), 2);
    d.reconcile(1);
    assert!(d
        .memory
        .tools
        .iter()
        .all(|t| matches!(t.state, ToolState::Done(_))));
    d.claim();
    d.release(2, 1);
    assert_eq!(d.memory.tools.len(), 2);
}

#[test]
fn released_snapshot_faults_and_nonterminal_release() {
    for outcome in [0, 2] {
        let mut d = RetentionDriver::new(0);
        d.close();
        let before = d.memory.clone();
        d.release(1, outcome);
        assert!(d.runtime().snapshot().is_err());
        assert_eq!(d.memory, before);
        assert_eq!(
            d.journal.lock().unwrap().disk.tools.is_empty(),
            outcome == 2
        );
        d.crash();
        d.reopen();
        assert!(
            d.memory.tools.is_empty(),
            "successful reopen collects either crash prefix"
        );
    }
    let mut d = RetentionDriver::new(0);
    let before = d.memory.clone();
    d.release(0, 1);
    assert_eq!(d.memory, before);
    d.release(1, 1);
    assert!(d.memory.tools.is_empty());
    assert_eq!(d.memory.messages, before.messages);
    assert!(!d.memory.owner_active);
}

#[test]
fn release_guard_keeps_every_unsettled_or_unpaired_shape() {
    // Structural guard tests deliberately include paired nonterminal states:
    // validate does not establish that paired implies Done. Trace setups above
    // remain exclusively native transitions.
    let (original, owner) = setup(1);
    let ToolState::Uncertain { dispatch, .. } = original.tools[1].state.clone() else {
        panic!("uncertain")
    };
    let states = [
        ToolState::Pending,
        ToolState::Authorizing,
        ToolState::WaitingApproval,
        ToolState::Prepared(dispatch.grant.clone()),
        ToolState::Running(dispatch.clone()),
        ToolState::Done(ToolOutcome::Uncertain {
            reason: "unknown".into(),
        }),
        ToolState::Uncertain {
            dispatch,
            reason: "unknown".into(),
        },
        ToolState::Done(completed()),
        ToolState::Suppressed(SuppressionCause::PolicyDenied("policy".into())),
    ];
    for (index, state) in states.into_iter().enumerate() {
        for paired in [false, true] {
            let mut cp = original.clone();
            cp.admit(
                control(&cp, "stop".into(), ControlKind::Cancel),
                Durability::RestartSafe,
            )
            .unwrap();
            assert!(matches!(cp.advance(&owner).unwrap(), Effect::Finished(_)));
            cp.tools[0].paired = true;
            cp.tools[1].state = state.clone();
            if matches!(state, ToolState::Suppressed(_)) {
                cp.tools[1].execution = None;
            }
            cp.tools[1].paired = paired;
            let mut expected = cp.clone();
            expected.recover().unwrap();
            if index >= 7 && paired {
                expected.tools.clear();
            }
            cp.release_owner(&owner).unwrap();
            assert_eq!(cp, expected, "state {index}, paired {paired}");
        }
    }
}

use sawyer_runtime::conformance::canonical;

#[test]
fn platform_released_records_persist_and_crash_prefix_collects_at_open() {
    use sawyer_runtime::repository::{
        envelope::{Body, Envelope},
        Profile,
    };
    let mut d = RetentionDriver::new(0);
    d.close();
    let before = d.memory.clone();
    let dir = tempfile::tempdir().unwrap();
    let crash = tempfile::tempdir().unwrap();
    let repository =
        canonical::repository(dir.path(), std::path::Path::new(""), before.clone()).unwrap();
    canonical::copy_image(dir.path(), crash.path()).unwrap();
    let file = dir.path().join(".runtime/kernel.session");
    let before_bytes = std::fs::metadata(&file).unwrap().len();
    let profile = canonical::profile(&before);
    let logical = |cp: Checkpoint| {
        Envelope {
            changed_secs: 0,
            schema: sawyer_runtime::repository::envelope::SCHEMA,
            profile: profile.format(),
            identity: "kernel".into(),
            revision: 1,
            body: Body::Live(Box::new(sawyer_runtime::repository::envelope::Live {
                display: profile.metadata(&cp).unwrap(),
                checkpoint: cp.into(),
            })),
        }
        .encode(&profile)
        .unwrap()
        .len()
    };
    let old_snapshot = logical(before.clone());
    let runtime = repository.runtime().unwrap();
    drop(repository);
    drop(runtime.claim().unwrap());
    assert!(runtime.snapshot().unwrap().tools.is_empty());
    let after = runtime.snapshot().unwrap();
    let new_snapshot = logical(after.clone());
    assert!(new_snapshot < old_snapshot);
    assert!(std::fs::metadata(&file).unwrap().len() >= before_bytes);
    drop(runtime);
    let reopened = canonical::open(dir.path(), before.clone()).unwrap();
    assert_eq!(reopened.snapshot().unwrap(), after);
    reopened
        .admit(control(
            &after,
            "next".into(),
            ControlKind::Steer(text("next".into()).into()),
        ))
        .unwrap();
    let mut owner = reopened.claim().unwrap();
    assert!(owner.start_successor().unwrap());
    assert!(matches!(owner.advance().unwrap(), Effect::Model { .. }));
    assert_eq!(
        canonical::read_checkpoint(crash.path(), &before)
            .tools
            .len(),
        2
    );
    let crashed = canonical::open(crash.path(), before).unwrap();
    assert!(crashed.snapshot().unwrap().tools.is_empty());
    let owner = crashed.claim().unwrap();
    assert!(crashed.snapshot().unwrap().tools.is_empty());
    drop(owner);
    assert!(crashed.snapshot().unwrap().tools.is_empty());
    println!("release storage: physical before={before_bytes}, after={}, complete snapshot before={old_snapshot}, after={new_snapshot}",std::fs::metadata(file).unwrap().len());
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config {
        cases: 64,
        failure_persistence: Some(Box::new(proptest::test_runner::FileFailurePersistence::Direct("proptest-regressions/terminal_retention.txt"))),
        ..proptest::test_runner::Config::default()
    })]
    #[test]
    fn prop_release_changes_only_recovery_and_whole_eligible_rounds(
        codes in proptest::array::uniform2(0u8..3), paired in proptest::array::uniform2(proptest::bool::ANY),
        terminal in proptest::bool::ANY, current in proptest::bool::ANY,
        rounds in proptest::array::uniform2(1u64..4),
    ) {
        let (mut cp,owner)=setup(1);
        let ToolState::Uncertain{dispatch,..}=cp.tools[1].state.clone() else {panic!("uncertain")};
        if terminal {
            cp.admit(control(&cp,"stop".into(),ControlKind::Cancel),Durability::RestartSafe).unwrap();
            assert!(matches!(cp.advance(&owner).unwrap(),Effect::Finished(_)));
        }
        for i in 0..2 {
            cp.tools[i].state=match codes[i] {0=>ToolState::Done(completed()),1=>ToolState::Suppressed(SuppressionCause::PolicyDenied("policy".into())),_=>ToolState::Uncertain{dispatch:dispatch.clone(),reason:"lost".into()}};
            if codes[i]==1 {cp.tools[i].execution=None;}
            cp.tools[i].paired=paired[i];
            cp.tools[i].round=rounds[i];
        }
        if !current {cp.recover().unwrap();cp.claim_owner().unwrap();}
        let mut expected=cp.clone();
        if current {
            expected.recover().unwrap();
            expected.tools.retain(|t| (0..2).any(|i|rounds[i]==t.round && (!paired[i] || codes[i]>=2)));
        }
        cp.release_owner(&owner).unwrap();
        proptest::prop_assert_eq!(serde_json::to_value(&cp).unwrap(),serde_json::to_value(&expected).unwrap());
    }
}

#[test]
fn nonterminal_release_removes_two_completed_rounds_and_keeps_current_plan() {
    let mut cp = Checkpoint::new(
        Id("retention-three-rounds".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    let owner = cp.claim_owner().unwrap();
    for id in 0..2 {
        batch(&mut cp, &owner, &[id]);
        execute(&mut cp, &owner, id as usize, false, false);
        assert!(cp.pair_tools(&owner).unwrap());
    }
    batch(&mut cp, &owner, &[2]);
    let Some(Effect::Authorize { call, .. }) = cp.authorize_call(&owner, 2).unwrap() else {
        panic!("third round authorization")
    };
    assert_eq!(cp.rounds, 3);
    assert_eq!(
        cp.tools
            .iter()
            .map(|t| (t.round, t.paired))
            .collect::<Vec<_>>(),
        vec![(1, true), (2, true), (3, false)]
    );
    let observation = Arc::new(cp.clone());
    let mut expected = cp.clone();
    expected.recover().unwrap();
    expected.tools.retain(|tool| tool.round == 3);
    cp.release_owner(&owner).unwrap();
    assert_eq!(
        cp.tools.iter().map(|t| t.round).collect::<Vec<_>>(),
        vec![3],
        "earlier paired rounds must not stay live after owner release"
    );
    assert_eq!(
        serde_json::to_value(&cp).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
    assert_eq!(
        observation.tools.len(),
        3,
        "the old observer keeps its complete image"
    );
    cp.validate().unwrap();
    let next_owner = cp.claim_owner().unwrap();
    let Some(Effect::Authorize {
        call: resumed,
        round,
        ..
    }) = cp.authorize_call(&next_owner, 0).unwrap()
    else {
        panic!("resume retained plan")
    };
    assert_eq!(round, 3);
    assert_eq!(resumed, call);
}

#[test]
fn model_drop_release_removes_paired_round_even_after_round_counter_rewinds() {
    let mut cp = Checkpoint::new(
        Id("retention-model-drop".into()),
        "scope".into(),
        vec![],
        Limits::default(),
    );
    let owner = cp.claim_owner().unwrap();
    for id in 0..2 {
        batch(&mut cp, &owner, &[id]);
        execute(&mut cp, &owner, id as usize, false, false);
        assert!(cp.pair_tools(&owner).unwrap());
    }
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
    assert_eq!(cp.rounds, 3);
    let mut expected = cp.clone();
    expected.recover().unwrap();
    assert_eq!(expected.rounds, 2);
    expected.tools.clear();
    cp.release_owner(&owner).unwrap();
    assert!(
        cp.tools.is_empty(),
        "paired data must not stay merely because recover rewound the round counter"
    );
    assert_eq!(
        serde_json::to_value(&cp).unwrap(),
        serde_json::to_value(expected).unwrap()
    );
    let next_owner = cp.claim_owner().unwrap();
    assert!(matches!(
        cp.advance(&next_owner).unwrap(),
        Effect::Model { .. }
    ));
    assert_eq!(cp.rounds, 3);
    cp.validate().unwrap();
}

#[test]
fn platform_open_preserves_bytes_of_fresh_and_released_checkpoints() {
    use sawyer_runtime::repository;
    for finished in [false, true] {
        let initial = if finished {
            let (mut cp, owner) = setup(0);
            cp.admit(
                control(&cp, "stop".into(), ControlKind::Cancel),
                Durability::Volatile,
            )
            .unwrap();
            assert!(matches!(cp.advance(&owner).unwrap(), Effect::Finished(_)));
            cp.release_owner(&owner).unwrap();
            assert!(cp.tools.is_empty());
            cp
        } else {
            Checkpoint::new(Id("new".into()), "scope".into(), vec![], Limits::default())
        };
        let directory = tempfile::tempdir().unwrap();
        let profile = Arc::new(canonical::profile(&initial));
        let repo = repository::native::open(
            directory.path(),
            std::path::Path::new(""),
            "kernel",
            profile,
        )
        .unwrap();
        repo.create(initial.clone()).unwrap();
        let path = directory.path().join(".runtime/kernel.session");
        let expected = std::fs::read(&path).unwrap();
        let runtime = repo.runtime().unwrap();
        assert_eq!(*runtime.snapshot_shared().unwrap(), initial);
        assert_eq!(
            std::fs::read(path).unwrap(),
            expected,
            "finished={finished}"
        );
    }
}

#[test]
fn runtime_open_collects_paired_history_before_exposing_the_lane() {
    let (before, _) = setup(2);
    let mut expected = before.clone();
    expected.recover().unwrap();
    expected.tools.retain(|t| t.round == 2);
    let runtime = Runtime::open(before, Box::new(sawyer_runtime::store::MemoryStore)).unwrap();
    assert_eq!(
        runtime.snapshot_shared().unwrap().tools.len(),
        1,
        "reopen must not retain the completed earlier round"
    );
    assert_eq!(*runtime.snapshot_shared().unwrap(), expected);
}

#[test]
fn platform_open_collection_failure_returns_no_runtime_and_reopen_is_safe() {
    use sawyer_runtime::repository::{
        envelope::Body,
        file_codec,
        native::{self, Fault},
    };
    for (replacement, fault, saved) in [
        (true, Fault::ImportCommitBefore, false),
        (true, Fault::ImportCommitAfter, true),
        (false, Fault::LostAppendAnswer, true),
    ] {
        let (mut seed, _) = setup(2);
        let directory = tempfile::tempdir().unwrap();
        drop(
            canonical::repository(directory.path(), std::path::Path::new(""), seed.clone())
                .unwrap(),
        );
        let path = directory.path().join(".runtime/kernel.session");
        if replacement {
            // Force the existing replacement boundary without a new fault hook.
            // This is valid encoded host data, not a corrupt file or a real session.
            let mut bytes = std::fs::read(&path).unwrap();
            let profile = canonical::profile(&seed);
            let decoded = file_codec::decode(&bytes, &profile).unwrap();
            seed.host = json!({"fixture_padding":"x".repeat(bytes.len()*2)}).into();
            let mut next = decoded.image.clone();
            next.revision += 1;
            let Body::Live(live) = &mut next.body else {
                panic!("live")
            };
            live.checkpoint = seed.clone().into();
            bytes.extend(
                file_codec::append(&decoded.image, &next, decoded.position, &profile).unwrap(),
            );
            assert!(file_codec::decode(&bytes, &profile)
                .unwrap()
                .position
                .replace_due());
            std::fs::write(&path, bytes).unwrap();
        }
        let original = std::fs::read(&path).unwrap();
        let fs = native::FaultFs::armed(fault);
        let repository = canonical::repository_with_fs(
            directory.path(),
            std::path::Path::new(""),
            seed.clone(),
            fs,
        )
        .unwrap();
        assert!(
            repository.runtime().is_err(),
            "a failed open must expose no Runtime"
        );
        drop(repository);
        let persisted = canonical::read_checkpoint(directory.path(), &seed);
        assert_eq!(persisted.tools.len(), if saved { 1 } else { 2 });
        if !saved {
            assert_eq!(std::fs::read(&path).unwrap(), original);
        }
        let runtime = canonical::open(directory.path(), seed.clone()).unwrap();
        let mut expected = seed;
        expected.recover().unwrap();
        expected.tools.retain(|tool| tool.round == 2);
        assert_eq!(*runtime.snapshot_shared().unwrap(), expected);
        if saved {
            // A second open finds no additional collectable records.
            assert_eq!(runtime.snapshot_shared().unwrap().tools, persisted.tools);
        }
    }
}
#[test]
fn platform_dirty_open_commits_once_across_two_native_opens() {
    let empty = || Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let mut owner = empty();
    owner.claim_owner().unwrap();
    let mut context = empty();
    context.configure_context(vec![], 1).unwrap();
    // A structural stored image: the durable prepared bit alone needs recovery.
    context.context.as_mut().unwrap().prepared = true;
    let (mut collection, _) = setup(0);
    // Recovery on an older kernel could leave this complete paired round behind.
    collection.recover().unwrap();
    let (mixed, _) = setup(2);
    for (case, initial, remaining_tools) in [
        ("owner", owner, 0),
        ("context only", context, 0),
        ("collection only", collection, 0),
        ("mixed rounds", mixed, 1),
    ] {
        initial.validate().unwrap();
        let directory = tempfile::tempdir().unwrap();
        let open = || {
            canonical::repository(directory.path(), std::path::Path::new(""), initial.clone())
                .unwrap()
        };
        let revision = open().snapshot().unwrap().unwrap().revision;
        for _ in 0..2 {
            let repo = open();
            let runtime = repo.runtime().unwrap();
            let cp = runtime.snapshot_shared().unwrap();
            assert!(!cp.owner_active, "{case}");
            assert!(!cp.context.as_ref().is_some_and(|c| c.prepared), "{case}");
            assert_eq!(cp.tools.len(), remaining_tools, "{case}");
            assert_eq!(
                repo.snapshot().unwrap().unwrap().revision,
                revision + 1,
                "{case}"
            );
        }
    }
}
