use super::{apply_completion, Authorization, Completion, PreparationFailure};
use crate::{checkpoint::*, protocol::*, store::*};
use proptest::prelude::*;
use serde_json::json;
use std::sync::{
    atomic::{AtomicU8, Ordering},
    Arc, Mutex,
};

#[derive(Clone, Default)]
struct Saved(Arc<Mutex<Vec<Checkpoint>>>, Arc<AtomicU8>);
impl Store for Saved {
    fn durability(&self) -> Durability {
        Durability::RestartSafe
    }
    fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
        let failure = self.1.load(Ordering::SeqCst);
        if failure != 1 {
            self.0.lock().unwrap().push(cp.clone());
        }
        if failure != 0 {
            return Err(Error::Storage("injected commit failure".into()));
        }
        Ok(())
    }
}
fn running() -> (Runtime, Owner, Dispatch, Saved) {
    let saved = Saved::default();
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(saved.clone()),
    )
    .unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    runtime
        .transaction(|cp| {
            cp.model_result(
                &operation,
                ModelResult {
                    message: Message {
                        id: Id("answer".into()),
                        role: Role::Assistant,
                        content: vec![Content::ToolCall(Call {
                            id: Id("call".into()),
                            name: "write".into(),
                            arguments: Arguments::Complete(json!({})),
                            metadata: Default::default(),
                        })],
                        metadata: Default::default(),
                    },
                    truncated: false,
                    usage: json!({}),
                },
            )
        })
        .unwrap();
    let Effect::Authorize {
        run,
        round,
        epoch,
        scope,
        call,
        operation,
        policy_revision,
    } = owner.advance().unwrap()
    else {
        panic!("authorization")
    };
    runtime
        .transaction(|cp| {
            cp.authorize(Grant {
                run,
                round,
                epoch,
                scope,
                call,
                authorization: operation,
                policy_revision,
                effect: EffectClass::NonIdempotent,
                parallel: false,
                host: Default::default(),
            })
        })
        .unwrap();
    let Effect::Execute(dispatch) = owner.advance().unwrap() else {
        panic!("dispatch")
    };
    (runtime, owner, dispatch, saved)
}
fn known() -> ToolOutcome {
    ToolOutcome::Completed {
        value: json!("completed external effect"),
        error: false,
        terminate: false,
    }
}
#[test]
fn failed_next_reservation_cannot_discard_a_known_tool_completion() {
    let (runtime, owner, dispatch, saved) = running();
    runtime
        .transaction(|cp| {
            cp.next_operation = u64::MAX;
            Ok(())
        })
        .unwrap();
    let before = runtime.snapshot().unwrap();
    let writes = saved.0.lock().unwrap().len();
    let result = owner.complete_and_advance(|cp| cp.tool_result(&dispatch, known()).map(|_| None));
    assert!(result.is_err());
    assert!(!runtime.fenced());
    let actual = runtime.snapshot().unwrap();
    assert!(
        matches!(actual.tools[0].state, ToolState::Done(_)),
        "the result must survive a failed next reservation"
    );
    assert_eq!(
        actual.messages, before.messages,
        "failed advance must not leave partial pairing"
    );
    assert_eq!(saved.0.lock().unwrap().len(), writes + 1);
    let durable = saved.0.lock().unwrap().last().unwrap().clone();
    let reopened = Runtime::open(durable, Box::new(MemoryStore)).unwrap();
    assert!(matches!(
        reopened.snapshot().unwrap().tools[0].state,
        ToolState::Done(_)
    ));
}

fn fresh(context: bool) -> (Runtime, Owner, Saved) {
    let saved = Saved::default();
    let mut cp = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![],
        Limits {
            model_retries: 1,
            parallel: 2,
            ..Limits::default()
        },
    );
    if context {
        cp.configure_context(vec![], 1).unwrap();
    }
    let runtime = Runtime::open(cp, Box::new(saved.clone())).unwrap();
    let owner = runtime.claim().unwrap();
    (runtime, owner, saved)
}
fn answer(calls: usize, text: &str) -> ModelResult {
    ModelResult {
        message: Message {
            id: Id("reply".into()),
            role: Role::Assistant,
            content: if calls == 0 {
                vec![Content::Text(text.into())]
            } else {
                (0..calls)
                    .map(|i| {
                        Content::ToolCall(Call {
                            id: Id(format!("call-{i}")),
                            name: "write".into(),
                            arguments: Arguments::Complete(json!({"text":text})),
                            metadata: Default::default(),
                        })
                    })
                    .collect()
            },
            metadata: Default::default(),
        },
        truncated: false,
        usage: json!({"input":3}),
    }
}
fn failure(started: bool, reset: bool) -> ModelFailure {
    ModelFailure {
        message: "transient".into(),
        transient: true,
        output_started: started,
        partial: started.then(|| answer(0, "visible partial").message),
        reset_supported: reset,
        retry_after_ms: 7,
    }
}
fn grant(effect: &Effect, parallel: bool) -> Grant {
    let Effect::Authorize {
        run,
        round,
        epoch,
        scope,
        call,
        operation,
        policy_revision,
    } = effect
    else {
        panic!("authorize")
    };
    Grant {
        run: *run,
        round: *round,
        epoch: *epoch,
        scope: scope.clone(),
        call: call.clone(),
        authorization: operation.clone(),
        policy_revision: policy_revision.clone(),
        effect: EffectClass::NonIdempotent,
        parallel,
        host: Default::default(),
    }
}
fn authorize_fixture(calls: usize) -> (Runtime, Owner, Saved, Effect) {
    let (runtime, owner, saved) = fresh(false);
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    runtime
        .transaction(|cp| cp.model_result(&operation, answer(calls, "tool input")))
        .unwrap();
    let effect = owner.advance().unwrap();
    (runtime, owner, saved, effect)
}
fn check(runtime: &Runtime, owner: &Owner, saved: &Saved, effect: Effect, completion: Completion) {
    use crate::checkpoint::NextAction;
    let NextAction::Perform(op) = NextAction::from(effect) else {
        panic!("expected performable effect");
    };
    let before = runtime.snapshot().unwrap();
    let writes = saved.0.lock().unwrap().len();
    let mut expected = before.clone();
    let result = apply_completion(&mut expected, op.clone(), completion.clone());
    let expected_effect = match result {
        Ok((_, Some(action))) => Ok(action),
        Ok((_, None)) => expected.advance_action(owner.token()),
        Err(error) => Err(error),
    };
    let actual = owner
        .complete_and_advance_action(|cp| apply_completion(cp, op, completion))
        .map(|(_, action)| action);
    assert_eq!(
        actual.as_ref().map_err(ToString::to_string),
        expected_effect.as_ref().map_err(ToString::to_string)
    );
    if actual.is_ok() {
        assert_eq!(runtime.snapshot().unwrap(), expected);
        assert_eq!(
            saved.0.lock().unwrap().len() - writes,
            usize::from(expected != before)
        );
    } else {
        assert_eq!(runtime.snapshot().unwrap(), before);
        assert_eq!(saved.0.lock().unwrap().len(), writes);
    }
}
fn check_case(case: u8, text: &str) {
    match case {
        0..=4 => {
            let (runtime, owner, saved) = fresh(false);
            let effect = owner.advance().unwrap();
            let completion = match case {
                0 => Completion::Model(Ok(answer(0, text))),
                1 => Completion::Model(Ok(answer(3, text))),
                2 => Completion::Model(Err(failure(false, false))),
                3 => Completion::Model(Err(failure(true, true))),
                _ => Completion::Model(Err(failure(true, false))),
            };
            check(&runtime, &owner, &saved, effect, completion);
        }
        5..=8 => {
            let (runtime, owner, saved) = fresh(true);
            let effect = owner.advance().unwrap();
            if case == 8 {
                let crate::checkpoint::NextAction::Perform(op) =
                    crate::checkpoint::NextAction::from(effect)
                else {
                    panic!("expected performable effect");
                };
                runtime
                    .transaction(|cp| {
                        apply_completion(
                            cp,
                            op,
                            Completion::Context(Ok(crate::context::ContextAnswer::Unchanged)),
                        )
                    })
                    .unwrap();
                let effect = owner.advance().unwrap();
                check(
                    &runtime,
                    &owner,
                    &saved,
                    effect,
                    Completion::ModelOverflow(failure(false, false)),
                );
            } else {
                let completion = if case == 5 {
                    Completion::Context(Ok(crate::context::ContextAnswer::Unchanged))
                } else {
                    Completion::Context(Err(PreparationFailure {
                        reason: text.into(),
                        continue_on_failure: case == 6,
                    }))
                };
                check(&runtime, &owner, &saved, effect, completion);
            }
        }
        9..=11 | 17 => {
            let (runtime, owner, saved, effect) = authorize_fixture(1);
            let decision = match case {
                9 => Authorization::Granted(Box::new(grant(&effect, false))),
                10 => Authorization::Waiting,
                11 => Authorization::Denied(text.into()),
                _ => Authorization::Refused(SuppressionCause::CheckFailed(text.into())),
            };
            check(
                &runtime,
                &owner,
                &saved,
                effect,
                Completion::Authorization(decision),
            );
        }
        12..=13 => {
            let (runtime, owner, dispatch, saved) = running();
            let outcome = if case == 12 {
                known()
            } else {
                ToolOutcome::Uncertain {
                    reason: text.into(),
                }
            };
            check(
                &runtime,
                &owner,
                &saved,
                Effect::Execute(dispatch),
                Completion::Tool(outcome),
            );
        }
        14..=16 => {
            let (runtime, owner, saved) = fresh(false);
            let crate::checkpoint::NextAction::Perform(op) = owner.advance_action().unwrap() else {
                panic!("expected performable effect");
            };
            let resolution = runtime
                .transaction(|cp| {
                    apply_completion(cp, op, Completion::Model(Err(failure(true, case != 15))))
                })
                .unwrap()
                .1
                .unwrap();
            let resolution = Effect::from(resolution);
            assert!(matches!(resolution, Effect::ResolveStream { .. }));
            let completion = if case == 16 {
                Completion::StreamResolutionFailed(text.into())
            } else {
                Completion::StreamResolved
            };
            check(&runtime, &owner, &saved, resolution, completion);
        }
        _ => unreachable!(),
    }
}
#[test]
fn every_completion_kind_matches_the_two_existing_transitions_in_one_commit() {
    for case in 0..18 {
        check_case(case, "fixture");
    }
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_completion_then_reservation_equals_sequential_transitions(case in 0u8..18,text in ".{1,100}") {
        check_case(case,&text);
    }
}
#[test]
fn parallel_answers_and_preceding_controls_keep_the_same_barriers() {
    for control in [
        None,
        Some(ControlKind::Pause),
        Some(ControlKind::Cancel),
        Some(ControlKind::Steer(
            Message {
                id: Id("steer".into()),
                role: Role::User,
                content: vec![Content::Text("new instruction".into())],
                metadata: Default::default(),
            }
            .into(),
        )),
    ] {
        let (runtime, owner, saved, first) = authorize_fixture(2);
        runtime
            .transaction(|cp| cp.authorize(grant(&first, true)))
            .unwrap();
        let first = owner.advance().unwrap();
        let second = owner.advance().unwrap();
        runtime
            .transaction(|cp| cp.authorize(grant(&second, true)))
            .unwrap();
        let second = owner.advance().unwrap();
        if let Some(kind) = control {
            runtime
                .admit(AdmittedControl {
                    id: Id("control".into()),
                    lane: Id("lane".into()),
                    scope: "scope".into(),
                    principal: "operator".into(),
                    kind,
                })
                .unwrap();
        }
        check(&runtime, &owner, &saved, first, Completion::Tool(known()));
        check(&runtime, &owner, &saved, second, Completion::Tool(known()));
    }
}

#[test]
fn late_host_receipts_cannot_answer_a_replacement_authorization() {
    let (runtime, owner, _, original) = authorize_fixture(1);
    runtime
        .transaction(|cp| cp.change_policy_revision("replacement".into()))
        .unwrap();
    let replacement = owner.advance().unwrap();
    let NextAction::Perform(operation) = NextAction::from(original.clone()) else {
        panic!("authorization")
    };
    let before = runtime.snapshot().unwrap();
    for answer in [
        Authorization::Granted(Box::new(grant(&original, true))),
        Authorization::Granted(Box::new(grant(&replacement, true))),
        Authorization::Waiting,
        Authorization::Denied("late".into()),
        Authorization::Refused(SuppressionCause::AuthorizationUnavailable),
    ] {
        runtime
            .transaction(|cp| {
                apply_completion(cp, operation.clone(), Completion::Authorization(answer))
            })
            .unwrap();
        assert_eq!(before, runtime.snapshot().unwrap());
    }
}

#[test]
fn invalid_next_candidate_also_preserves_the_valid_completion() {
    let (runtime, owner, dispatch, saved) = running();
    runtime
        .transaction(|cp| {
            cp.next_event = u64::MAX - 2;
            Ok(())
        })
        .unwrap();
    let before = runtime.snapshot().unwrap();
    let result = owner.complete_and_advance(|cp| cp.tool_result(&dispatch, known()).map(|_| None));
    assert!(result.is_err());
    let actual = runtime.snapshot().unwrap();
    assert!(matches!(actual.tools[0].state, ToolState::Done(_)));
    assert_eq!(actual.next_event, u64::MAX - 1);
    assert_eq!(actual.messages, before.messages);
    assert_eq!(saved.0.lock().unwrap().last().unwrap(), &actual);
}

#[test]
fn unknown_combined_commit_returns_no_effect_and_restart_never_replays_the_tool() {
    for persisted in [false, true] {
        let (runtime, owner, dispatch, saved) = running();
        saved
            .1
            .store(if persisted { 2 } else { 1 }, Ordering::SeqCst);
        assert!(matches!(
            owner.complete_and_advance(|cp| cp.tool_result(&dispatch, known()).map(|_| None)),
            Err(Error::Storage(_))
        ));
        assert!(runtime.fenced());
        assert!(runtime.snapshot().is_err());
        let durable = saved.0.lock().unwrap().last().unwrap().clone();
        drop(owner);
        let messages = durable.messages.clone();
        if persisted {
            assert!(matches!(durable.tools[0].state, ToolState::Done(_)));
            assert!(durable.tools[0].paired);
        }
        let reopened = Runtime::open(durable, Box::new(MemoryStore)).unwrap();
        let cp = reopened.snapshot().unwrap();
        if persisted {
            assert!(cp.tools.is_empty());
            assert_eq!(cp.messages, messages);
        } else {
            assert!(matches!(cp.tools[0].state, ToolState::Uncertain { .. }));
        }
        let next = reopened.claim().unwrap();
        assert!(!matches!(next.advance().unwrap(), Effect::Execute(_)));
    }
}

#[test]
fn stale_owner_never_calls_the_completion_and_wrong_answer_commits_nothing() {
    let (runtime, owner, saved) = fresh(false);
    let effect = owner.advance().unwrap();
    check(&runtime, &owner, &saved, effect, Completion::Tool(known()));
    runtime.transaction(|cp| cp.recover()).unwrap();
    let mut called = false;
    assert!(matches!(
        owner.complete_and_advance(|_| {
            called = true;
            Ok(None)
        }),
        Err(Error::StaleOwner)
    ));
    assert!(!called);
}

struct NoProgress;
impl super::ModelProgress<()> for NoProgress {
    fn observe(&mut self, _: &()) {}
    fn interrupted(self) -> super::InterruptedOutput {
        Default::default()
    }
}
struct Scripted {
    tools: u64,
    observed: Arc<Mutex<Vec<Event>>>,
    executed: Arc<Mutex<u64>>,
    stop_before: Option<StopBefore>,
}
#[derive(Clone, Copy, PartialEq)]
enum StopBefore {
    Model,
    Tool,
    BareTool,
}
struct StopObserver {
    stop_before: Option<StopBefore>,
}
impl super::RunnerObserver for StopObserver {
    fn after_completion_committed(
        &self,
        runtime: &Runtime,
        action: &crate::checkpoint::NextAction,
    ) {
        use crate::checkpoint::NextAction;
        if !matches!(
            (self.stop_before, action),
            (
                Some(StopBefore::Model),
                NextAction::Perform(OperationEffect::Model { .. })
            ) | (
                Some(StopBefore::Tool),
                NextAction::Perform(OperationEffect::Execute(_))
            ) | (
                Some(StopBefore::BareTool),
                NextAction::Perform(OperationEffect::Execute(_))
            )
        ) {
            return;
        }
        runtime
            .transaction(|cp| {
                cp.admit(
                    AdmittedControl {
                        id: Id("stop-between-passes".into()),
                        lane: cp.lane.clone(),
                        scope: cp.scope.clone(),
                        principal: "operator".into(),
                        kind: ControlKind::Cancel,
                    },
                    Durability::RestartSafe,
                )?;
                if let (
                    Some(StopBefore::Tool),
                    NextAction::Perform(OperationEffect::Execute(dispatch)),
                ) = (self.stop_before, action)
                {
                    // Chat Stop combines Cancel with Unknown for reserved or
                    // running tools. Bare kernel Cancel deliberately waits for
                    // running tools; do not silently change that contract here.
                    cp.tool_result(
                        dispatch,
                        ToolOutcome::Uncertain {
                            reason: "stopped while the tool may still be running".into(),
                        },
                    )?;
                }
                Ok(())
            })
            .unwrap();
    }
}
impl super::Host for Scripted {
    type Event = ();
    type Progress = NoProgress;
    type Operation = futures::stream::Iter<std::vec::IntoIter<super::Frame<()>>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, _: &OperationId) -> NoProgress {
        NoProgress
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, effect: Effect, snapshot: Arc<Checkpoint>) -> Self::Operation {
        let observed = self.observed.lock().unwrap();
        let events = snapshot.events.to_vec();
        let later = observed
            .strip_prefix(events.as_slice())
            .expect("all reservation events precede host entry");
        if self.stop_before == Some(StopBefore::BareTool) && matches!(effect, Effect::Execute(_)) {
            // The revision pass applies Cancel before polling the reserved execution.
            assert!(
                matches!(later, [Event { kind: EventKind::Applied { id, .. }, .. }] if id.0 == "stop-between-passes")
            );
        } else {
            assert!(later.is_empty());
        }
        drop(observed);
        let completion = match &effect {
            Effect::PrepareContext(_) => {
                Completion::Context(Ok(crate::context::ContextAnswer::Unchanged))
            }
            Effect::Model { round, .. } => {
                assert!(
                    self.stop_before != Some(StopBefore::Model),
                    "a carried model must not be polled after Stop"
                );
                Completion::Model(Ok(answer(usize::from(*round <= self.tools), "answer")))
            }
            Effect::Authorize { .. } => {
                Completion::Authorization(Authorization::Granted(Box::new(grant(&effect, false))))
            }
            Effect::Execute(_) => {
                assert!(
                    self.stop_before != Some(StopBefore::Tool),
                    "a carried tool must not be polled after chat Stop"
                );
                *self.executed.lock().unwrap() += 1;
                Completion::Tool(known())
            }
            _ => panic!("unexpected host effect"),
        };
        futures::stream::iter(vec![super::Frame::complete(completion)])
    }
}
fn scripted(tools: u64, stop_after_result: bool, stop_before: Option<StopBefore>) -> (usize, u64) {
    use futures::StreamExt;
    let (runtime, owner, saved) = fresh(true);
    let observed = Arc::new(Mutex::new(vec![]));
    let executed = Arc::new(Mutex::new(0));
    let mut finished_observation = None;
    let host = Arc::new(Scripted {
        tools,
        observed: observed.clone(),
        executed: executed.clone(),
        stop_before,
    });
    futures::executor::block_on(async {
        let stream = super::run_owned_with_observer(owner, host, StopObserver { stop_before });
        futures::pin_mut!(stream);
        while let Some(output) = stream.next().await {
            match output {
                super::Output::Runtime(event) => {
                    let stop =
                        stop_after_result && matches!(event.kind, EventKind::ToolResult { .. });
                    observed.lock().unwrap().push(event);
                    if stop {
                        runtime
                            .admit(AdmittedControl {
                                id: Id("stop".into()),
                                lane: Id("lane".into()),
                                scope: "scope".into(),
                                principal: "operator".into(),
                                kind: ControlKind::Cancel,
                            })
                            .unwrap();
                    }
                }
                super::Output::Error(error) => panic!("{error}"),
                super::Output::Finished(reason) => {
                    finished_observation = Some(runtime.snapshot_shared().unwrap());
                    assert_eq!(
                        reason,
                        if stop_after_result || stop_before.is_some() {
                            Terminal::Cancelled
                        } else {
                            Terminal::Completed
                        }
                    );
                }
                _ => {}
            }
        }
    });
    let cp = runtime.snapshot().unwrap();
    assert!(!cp.owner_active);
    if stop_before.is_some() {
        assert_eq!(cp.phase, Phase::Terminal(Terminal::Cancelled));
        assert!(cp
            .controls
            .iter()
            .any(|c| c.id.0 == "stop-between-passes" && c.applied));
    }
    if stop_before == Some(StopBefore::Tool) {
        assert!(matches!(cp.tools[0].state, ToolState::Uncertain { .. }));
    }
    if stop_before == Some(StopBefore::BareTool) {
        let finished = finished_observation.as_ref().unwrap();
        assert!(matches!(finished.tools[0].state, ToolState::Done(_)));
        assert!(finished.tools[0].paired);
        assert!(cp.tools.is_empty());
        assert_eq!(cp.messages, finished.messages);
    }
    let writes = saved.0.lock().unwrap().len();
    let executed = *executed.lock().unwrap();
    (writes, executed)
}
#[test]
fn runner_emits_committed_events_first_and_adds_four_commits_per_context_tool_cycle() {
    let (one, calls) = scripted(1, false, None);
    assert_eq!(calls, 1);
    let (three, calls) = scripted(3, false, None);
    assert_eq!(calls, 3);
    assert_eq!(three - one, 8, "two extra tools require four commits each");
}
#[test]
fn cancel_from_completion_observation_prevents_the_queued_model_from_starting() {
    assert_eq!(scripted(3, true, None).1, 1);
}

#[test]
fn cancel_after_composed_commit_before_revision_read_never_polls_carried_model() {
    assert_eq!(scripted(1, false, Some(StopBefore::Model)).1, 0);
}

#[test]
fn chat_stop_after_composed_commit_before_revision_read_never_polls_carried_tool() {
    assert_eq!(scripted(1, false, Some(StopBefore::Tool)).1, 0);
}

#[test]
fn bare_cancel_after_composed_reservation_waits_for_the_reserved_tool() {
    assert_eq!(scripted(1, false, Some(StopBefore::BareTool)).1, 1);
}

#[derive(Clone, Copy, PartialEq)]
enum Interleave {
    CarriedAuthorize,
    CarriedWait,
    BusyAuthorization,
}

impl super::RunnerObserver for Interleave {
    fn after_completion_committed(&self, runtime: &Runtime, action: &NextAction) {
        if !matches!(
            (self, action),
            (
                Self::CarriedAuthorize,
                NextAction::Perform(OperationEffect::Authorize { .. })
            ) | (Self::CarriedWait, NextAction::Wait)
        ) {
            return;
        }
        for (id, kind) in [
            ("pause", ControlKind::Pause),
            (
                "steer",
                ControlKind::Steer(
                    Message {
                        id: Id("redirect".into()),
                        role: Role::User,
                        content: vec![Content::Text("redirect".into())],
                        metadata: Default::default(),
                    }
                    .into(),
                ),
            ),
        ] {
            runtime
                .admit(AdmittedControl {
                    id: Id(id.into()),
                    lane: Id("lane".into()),
                    scope: "scope".into(),
                    principal: "operator".into(),
                    kind,
                })
                .unwrap();
        }
    }
}

struct ParallelHost {
    scenario: Interleave,
    executions: AtomicU8,
}
impl super::Host for ParallelHost {
    type Event = ();
    type Progress = NoProgress;
    type Delay = futures::future::Ready<()>;
    type Operation = futures::stream::BoxStream<'static, super::Frame<()>>;
    fn model_progress(&self, _: &OperationId) -> NoProgress {
        NoProgress
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, effect: Effect, _: Arc<Checkpoint>) -> Self::Operation {
        use futures::{stream, StreamExt};
        let completion = match &effect {
            Effect::Model { .. } => Completion::Model(Ok(answer(2, "parallel"))),
            Effect::Authorize { call, .. } if call.id.0 == "call-0" => {
                assert!(self.scenario != Interleave::CarriedAuthorize);
                Completion::Authorization(Authorization::Granted(Box::new(grant(&effect, true))))
            }
            Effect::Authorize { .. } if self.scenario == Interleave::BusyAuthorization => {
                return stream::repeat_with(|| super::Frame::Output(())).boxed();
            }
            Effect::Authorize { .. } => Completion::Authorization(Authorization::Waiting),
            Effect::Execute(_) => {
                self.executions.fetch_add(1, Ordering::SeqCst);
                return stream::pending().boxed();
            }
            _ => panic!("unexpected effect {effect:?}"),
        };
        stream::iter([super::Frame::complete(completion)]).boxed()
    }
}

#[test]
fn carried_actions_do_not_consume_the_control_wake() {
    use futures::{FutureExt, StreamExt};
    for scenario in [Interleave::CarriedAuthorize, Interleave::CarriedWait] {
        let (runtime, owner, _) = fresh(false);
        let host = Arc::new(ParallelHost {
            scenario,
            executions: AtomicU8::new(0),
        });
        let mut output = Box::pin(super::run_owned_with_observer(
            owner,
            host.clone(),
            scenario,
        ));
        while let Some(event) = output.next().now_or_never() {
            assert!(matches!(
                event,
                Some(super::Output::Started { .. } | super::Output::Runtime(_))
            ));
        }
        let state = runtime.snapshot().unwrap();
        assert!(state
            .controls
            .iter()
            .any(|c| c.id.0 == "pause" && c.applied));
        assert!(state.events.iter().any(|e| matches!(&e.kind, EventKind::Suppressed {call, reason: SuppressionCause::Steer(id), ..} if call.0 == "call-1" && id.0 == "steer")));
        assert_eq!(
            host.executions.load(Ordering::SeqCst),
            u8::from(scenario == Interleave::CarriedWait)
        );
    }
}

#[test]
fn continuously_ready_authorization_does_not_starve_a_reserved_execution() {
    use futures::{FutureExt, StreamExt};
    let (_, owner, _) = fresh(false);
    let host = Arc::new(ParallelHost {
        scenario: Interleave::BusyAuthorization,
        executions: AtomicU8::new(0),
    });
    let mut output = Box::pin(super::run_owned(owner, host.clone()));
    let mut frames = 0;
    while frames < 8 && host.executions.load(Ordering::SeqCst) == 0 {
        match output.next().now_or_never().flatten() {
            Some(super::Output::Host(())) => frames += 1,
            Some(super::Output::Runtime(_) | super::Output::Started { .. }) => (),
            other => panic!("expected live operations, got {other:?}"),
        }
    }
    assert_eq!(host.executions.load(Ordering::SeqCst), 1);
}

#[test]
fn live_authorization_eof_releases_the_host_before_its_only_receipt() {
    use futures::{FutureExt, StreamExt};
    struct EofHost(Arc<()>);
    impl super::Host for EofHost {
        type Event = ();
        type Progress = NoProgress;
        type Delay = futures::future::Ready<()>;
        type Operation = futures::stream::BoxStream<'static, super::Frame<()>>;
        fn model_progress(&self, _: &OperationId) -> NoProgress {
            unreachable!()
        }
        fn delay(&self, _: u64) -> Self::Delay {
            unreachable!()
        }
        fn perform(&self, _: Effect, _: Arc<Checkpoint>) -> Self::Operation {
            let resource = self.0.clone();
            futures::stream::poll_fn(move |_| {
                assert_eq!(Arc::strong_count(&resource), 3);
                std::task::Poll::Ready(None)
            })
            .boxed()
        }
    }
    let (runtime, _owner, _, effect) = authorize_fixture(1);
    let NextAction::Perform(effect) = NextAction::from(effect) else {
        panic!("authorization")
    };
    let resource = Arc::new(());
    let host = Arc::new(EofHost(resource.clone()));
    let mut stream = Box::pin(super::perform_operation(
        host.clone(),
        effect,
        runtime.snapshot_shared().unwrap(),
        0,
        None,
    ));
    let Some(Some(super::OperationItem::Complete(_, receipt))) = stream.next().now_or_never()
    else {
        panic!("expected EOF receipt")
    };
    assert!(matches!(
        *receipt,
        Completion::Authorization(Authorization::Refused(
            SuppressionCause::AuthorizationUnavailable
        ))
    ));
    assert_eq!(Arc::strong_count(&resource), 2);
    assert!(matches!(stream.next().now_or_never(), Some(None)));
}

#[test]
fn completed_operation_releases_progress_and_host_stream_before_receipt_delivery() {
    use super::{Frame, Host, ModelProgress};
    use futures::{executor::block_on, Stream, StreamExt};
    use std::{
        collections::VecDeque,
        pin::Pin,
        task::{Context, Poll},
    };
    #[derive(Default)]
    struct Lifetime {
        drops: Mutex<Vec<&'static str>>,
    }
    struct Progress(Arc<Lifetime>);
    impl Drop for Progress {
        fn drop(&mut self) {
            self.0.drops.lock().unwrap().push("progress");
        }
    }
    impl ModelProgress<()> for Progress {
        fn observe(&mut self, _: &()) {}
        fn interrupted(self) -> super::InterruptedOutput {
            panic!("a real terminal must not become an interruption")
        }
    }
    struct Operation {
        frames: VecDeque<Frame<()>>,
        life: Arc<Lifetime>,
    }
    impl Drop for Operation {
        fn drop(&mut self) {
            self.life.drops.lock().unwrap().push("host");
        }
    }
    impl Stream for Operation {
        type Item = Frame<()>;
        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            Poll::Ready(self.frames.pop_front())
        }
    }
    struct Endpoint {
        life: Arc<Lifetime>,
        result: Result<ModelResult, ModelFailure>,
    }
    impl Host for Endpoint {
        type Event = ();
        type Progress = Progress;
        type Operation = Operation;
        type Delay = futures::future::Ready<()>;
        fn model_progress(&self, _: &OperationId) -> Progress {
            Progress(self.life.clone())
        }
        fn delay(&self, _: u64) -> Self::Delay {
            futures::future::ready(())
        }
        fn perform(&self, _: Effect, _: Arc<Checkpoint>) -> Operation {
            Operation {
                frames: [
                    Frame::Output(()),
                    Frame::complete(Completion::Model(self.result.clone())),
                ]
                .into(),
                life: self.life.clone(),
            }
        }
    }
    for result in [
        Ok(ModelResult {
            message: Message {
                id: Id("receipt".into()),
                role: Role::Assistant,
                content: vec![Content::Text("final".into())],
                metadata: Default::default(),
            },
            usage: json!({"tokens":3}),
            truncated: false,
        }),
        Err(ModelFailure {
            message: "final failure".into(),
            transient: false,
            output_started: true,
            partial: None,
            reset_supported: false,
            retry_after_ms: 0,
        }),
    ] {
        let (runtime, owner, _) = fresh(false);
        let crate::checkpoint::NextAction::Perform(effect) = owner.advance_action().unwrap() else {
            panic!("expected model effect");
        };
        assert!(matches!(
            effect,
            crate::checkpoint::OperationEffect::Model { .. }
        ));
        let life = Arc::new(Lifetime::default());
        let host = Arc::new(Endpoint {
            life: life.clone(),
            result: result.clone(),
        });
        let operation = super::perform_operation(
            host,
            effect.clone(),
            runtime.snapshot_shared().unwrap(),
            0,
            None,
        );
        let mut operation = Box::pin(operation);
        block_on(async {
            assert!(matches!(
                operation.next().await.unwrap(),
                super::OperationItem::Output(())
            ));
            assert!(life.drops.lock().unwrap().is_empty());
            let super::OperationItem::Complete(actual_effect, completion) =
                operation.next().await.unwrap()
            else {
                panic!("terminal")
            };
            assert_eq!(*actual_effect, effect);
            let Completion::Model(actual) = *completion else {
                panic!("same completion")
            };
            assert_eq!(actual, result);
            let mut drops = life.drops.lock().unwrap().clone();
            drops.sort();
            assert_eq!(
                drops,
                ["host", "progress"],
                "resources must be gone while the terminal frame is held, before another poll"
            );
            assert!(operation.next().await.is_none());
        });
        drop(operation);
        assert_eq!(life.drops.lock().unwrap().len(), 2);
    }
}
