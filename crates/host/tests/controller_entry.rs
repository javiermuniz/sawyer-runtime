//! Public consumer: no private Host, frame, reducer or drain is accessible here.
#![allow(clippy::unwrap_used)]
use futures::{executor::block_on, future::BoxFuture, stream, FutureExt, StreamExt};
use sawyer_runtime::{
    checkpoint::{Checkpoint, Phase},
    protocol::*,
    store::{MemoryStore, Runtime},
};
use sawyer_runtime_host::{controller::*, AgentEvent};
use sawyer_runtime_interfaces::*;
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    Context, Model, ModelCost, StopReason, ToolCall,
};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
};
#[derive(Default)]
struct Provider {
    replies: Mutex<VecDeque<AssistantMessage>>,
    requests: Mutex<Vec<(Model, Context, SimpleStreamOptions)>>,
}
impl ApiProvider for Provider {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        panic!("simple only")
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.requests
            .lock()
            .unwrap()
            .push((model.clone(), context.clone(), options));
        let message = self.replies.lock().unwrap().pop_front().unwrap();
        let event = if message.stop_reason == StopReason::Error {
            AssistantMessageEvent::Error {
                reason: StopReason::Error,
                error: message,
            }
        } else {
            AssistantMessageEvent::Done {
                reason: message.stop_reason,
                message,
            }
        };
        AssistantMessageEventStream::new(stream::iter([event]))
    }
}
struct Policy(Arc<Mutex<Vec<Value>>>);
impl Authorizer for Policy {
    fn decide<'a>(
        &'a self,
        request: AuthorizationRequest<'a>,
    ) -> BoxFuture<'a, AuthorizationDecision> {
        self.0
            .lock()
            .unwrap()
            .push(serde_json::to_value(&request.identity.call).unwrap());
        futures::future::ready(AuthorizationDecision::Allow {
            effect: EffectClass::NonIdempotent,
            parallel: true,
            host: json!("bound"),
        })
        .boxed()
    }
}
struct Echo(Arc<Mutex<Vec<ToolInvocation>>>);
impl Tool for Echo {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "echo".into(),
            label: "Echo".into(),
            description: "fixture".into(),
            parameters: json!({"type":"object","properties":{"count":{"type":"integer"}},"required":["count"]}),
        }
    }
    fn check(&self, arguments: &Value) -> Result<ToolCheck, ToolError> {
        assert!(arguments.get("_call_description").is_none());
        Ok(ToolCheck::default())
    }
    fn execute(&self, invocation: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        self.0.lock().unwrap().push(invocation);
        Box::pin(stream::iter([ToolEvent::Complete(ToolCompletion::Known {
            output: ToolOutput::text("done"),
            error: false,
        })]))
    }
}
fn answer(tool: bool, reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        api: "fixture".into(),
        provider: "fixture".into(),
        model: "model".into(),
        stop_reason: reason,
        content: if tool {
            vec![AssistantContent::ToolCall(ToolCall {
                id: "call".into(),
                name: "echo".into(),
                arguments: json!({"count":"7"}),
                thought_signature: None,
            })]
        } else {
            vec![]
        },
        ..Default::default()
    }
}
fn configuration(
    provider: Arc<Provider>,
    tool: Arc<dyn Tool>,
    policy: Arc<dyn Authorizer>,
) -> Configuration {
    Configuration {
        skills: None,
        model: ModelConfiguration {
            provider,
            model: Model {
                id: "model".into(),
                name: "fixture".into(),
                api: "fixture".into(),
                provider: "fixture".into(),
                base_url: "http://unused.invalid".into(),
                reasoning: false,
                thinking_level_map: None,
                input: vec![],
                cost: ModelCost::default(),
                context_window: 4096,
                max_tokens: 512,
                headers: None,
                compat: None,
            },
            system: Arc::from("system"),
            options: SimpleStreamOptions {
                base: StreamOptions {
                    max_tokens: Some(23),
                    ..Default::default()
                },
                ..Default::default()
            },
            truncated_calls: TruncatedCalls::Allow,
            classify_failure: |_| FailureKind {
                transient: true,
                overflow: false,
            },
        },
        tools: ToolConfiguration {
            lists: lists(vec![(tool, ToolExecutionMode::Parallel)]),
            mode: ToolExecutionMode::Parallel,
            signal: AbortSignal::new(),
            job_timeout: None,
            sync_grace: std::time::Duration::ZERO,
            jobs: None,
        },
        authorization: AuthorizationConfiguration {
            authorizer: policy,
            verify: Arc::new(|grant| grant.host == json!("bound")),
        },
        context: ContextConfiguration {
            settings: None,
            options: StreamOptions::default(),
            reasoning: None,
            prompts: Arc::new(SummaryPrompts {
                system: Arc::from("summary system"),
                summarize: Arc::from("summarize"),
                update: Arc::from("update"),
                retry: Arc::from("shorter"),
                omitted: Arc::from("omitted"),
                summary_prefix: Arc::from("<summary>"),
                summary_suffix: Arc::from("</summary>"),
            }),
            extract_file_operations: |_, _| {},
        },
        clock: Arc::new(|| 123),
        delay: Arc::new(|_| futures::future::ready(()).boxed()),
    }
}
fn runtime(limits: Limits) -> Runtime {
    Runtime::open(
        Checkpoint::new(Id("entry".into()), "scope".into(), vec![], limits),
        Box::new(MemoryStore),
    )
    .unwrap()
}
fn admit(runtime: &Runtime, id: &str) {
    runtime
        .admit(AdmittedControl {
            id: Id(id.into()),
            lane: Id("entry".into()),
            scope: "scope".into(),
            principal: "fixture".into(),
            kind: ControlKind::Steer(
                sawyer_runtime_host::codec::encode(
                    Id(format!("message:{id}")),
                    &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
                        content: sawyer_runtime_messages::UserContent::Text(id.into()),
                        timestamp: 123,
                    }),
                )
                .unwrap()
                .into(),
            ),
        })
        .unwrap();
}
/// One list with no label: its revision is the policy revision of a new session.
fn lists(tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>) -> ToolLists {
    ToolLists::new("initial", ToolList::unlabeled(tools)).unwrap()
}
struct Setup {
    config: Configuration,
    provider: Arc<Provider>,
    calls: Arc<Mutex<Vec<ToolInvocation>>>,
    policy: Arc<Mutex<Vec<Value>>>,
}
fn setup(replies: Vec<AssistantMessage>) -> Setup {
    let provider = Arc::new(Provider {
        replies: Mutex::new(replies.into()),
        ..Default::default()
    });
    let calls = Arc::new(Mutex::new(vec![]));
    let policy = Arc::new(Mutex::new(vec![]));
    Setup {
        config: configuration(
            provider.clone(),
            Arc::new(Echo(calls.clone())),
            Arc::new(Policy(policy.clone())),
        ),
        provider,
        calls,
        policy,
    }
}
fn collect(controller: Controller, runtime: &Runtime) -> Vec<AgentEvent> {
    block_on(controller.run_owned(runtime.claim().unwrap()).collect())
}
/// The run errors that the events show.
fn errors(events: &[AgentEvent]) -> Vec<&str> {
    events
        .iter()
        .filter_map(|event| match event {
            AgentEvent::RunError { error } => Some(error.as_str()),
            _ => None,
        })
        .collect()
}
/// The events of a run until it waits, or until its end.
fn poll_wait(run: &mut sawyer_runtime_host::AgentEventStream) -> Vec<AgentEvent> {
    let mut events = Vec::new();
    while let Some(event) = run.next().now_or_never() {
        match event {
            Some(event) => events.push(event),
            None => break,
        }
    }
    events
}
fn with_guidance(prompt: &str) -> String {
    format!(
        "{prompt}\n\n{}",
        sawyer_runtime_messages::call_description::guidance()
    )
}

#[test]
fn requests_without_tools_keep_the_original_system_prompt() {
    let runtime = runtime(Limits::default());
    admit(&runtime, "input");
    let mut s = setup(vec![answer(false, StopReason::Stop)]);
    s.config.tools.lists = lists(vec![]);
    let events = collect(Controller::new(s.config).unwrap(), &runtime);
    assert!(errors(&events).is_empty());
    let requests = s.provider.requests.lock().unwrap();
    assert!(requests[0].1.tools.is_none());
    assert_eq!(requests[0].1.system_prompt.as_deref(), Some("system"));
}

#[test]
fn public_owned_run_preserves_grant_identity_and_uses_one_catalog() {
    let mut message = answer(true, StopReason::ToolUse);
    let AssistantContent::ToolCall(call) = &mut message.content[0] else {
        unreachable!()
    };
    call.arguments["_call_description"] = json!("Count entries");
    let original = call.arguments.clone();
    let mut s = setup(vec![message, answer(false, StopReason::Stop)]);
    let grants = Arc::new(Mutex::new(vec![]));
    let seen = grants.clone();
    s.config.authorization.verify = Arc::new(move |grant| {
        seen.lock().unwrap().push(grant.clone());
        grant.host == json!("bound")
    });
    let controller = Controller::new(s.config).unwrap();
    assert!(s.provider.requests.lock().unwrap().is_empty());
    let runtime = runtime(Limits::default());
    admit(&runtime, "input");
    let events = collect(controller, &runtime);
    assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
    assert!(!events
        .iter()
        .any(|e| matches!(e, AgentEvent::RunError { .. })));
    assert!(events
        .iter()
        .any(|e| matches!(e, AgentEvent::ToolExecutionStart { args, .. } if args == &original)));
    let invocations = s.calls.lock().unwrap();
    assert_eq!(invocations.len(), 1);
    assert_eq!(invocations[0].arguments, json!({"count":7}));
    let grants = grants.lock().unwrap();
    assert_eq!(grants.len(), 1);
    let grant = &grants[0];
    assert_eq!(
        serde_json::to_value(&grant.call).unwrap(),
        s.policy.lock().unwrap()[0]
    );
    assert_eq!(*grant.call.arguments.parsed().unwrap(), original);
    assert_eq!(grant.scope, "scope");
    assert_eq!(grant.authorization.lane, Id("entry".into()));
    assert_eq!(grant.policy_revision, "initial");
    let requests = s.provider.requests.lock().unwrap();
    assert_eq!(requests.len(), 2);
    for (_, context, options) in requests.iter() {
        assert_eq!(context.tools.as_ref().unwrap().len(), 1);
        let tool = &context.tools.as_ref().unwrap()[0];
        assert_eq!(tool.name, "echo");
        assert_eq!(
            tool.parameters["properties"]["_call_description"]["type"],
            "string"
        );
        assert_eq!(options.base.max_tokens, Some(23));
    }
    assert!(!runtime.snapshot_shared().unwrap().owner_active);
}
#[test]
fn construction_rejects_before_claim_and_unpolled_drop_performs_no_io() {
    let mut s = setup(vec![]);
    s.config.model.model.api = "wrong".into();
    assert!(matches!(
        Controller::new(s.config),
        Err(ConfigurationError::Model(
            ModelConfigurationError::ApiMismatch { .. }
        ))
    ));
    assert!(s.provider.requests.lock().unwrap().is_empty());
    assert!(s.policy.lock().unwrap().is_empty());
    let s = setup(vec![]);
    let controller = Controller::new(s.config).unwrap();
    let runtime = runtime(Limits::default());
    let events = controller.run_owned(runtime.claim().unwrap());
    assert!(runtime.snapshot_shared().unwrap().owner_active);
    drop(events);
    assert!(!runtime.snapshot_shared().unwrap().owner_active);
    assert!(s.provider.requests.lock().unwrap().is_empty());
    assert!(s.policy.lock().unwrap().is_empty());
}
#[test]
fn policy_mismatch_after_committed_successor_can_run_again_on_same_lane() {
    let s = setup(vec![answer(false, StopReason::Stop)]);
    let runtime = runtime(Limits::default());
    collect(Controller::new(s.config).unwrap(), &runtime);
    let before = runtime.snapshot_shared().unwrap();
    assert!(matches!(before.phase, Phase::Terminal(_)));
    let old_run = before.run;
    drop(before);
    admit(&runtime, "second");
    let mut s = setup(vec![]);
    s.config.tools.lists = ToolLists::new(
        "wrong",
        ToolList::unlabeled(vec![(
            Arc::new(Echo(s.calls.clone())) as Arc<dyn Tool>,
            ToolExecutionMode::Parallel,
        )]),
    )
    .unwrap();
    let events = collect(Controller::new(s.config).unwrap(), &runtime);
    assert_eq!(events.len(), 1);
    assert!(
        matches!(&events[0],AgentEvent::RunError{error} if error=="controller policy revision does not match the session")
    );
    let cp = runtime.snapshot_shared().unwrap();
    assert_eq!(cp.run, old_run + 1);
    assert_eq!(cp.lane, Id("entry".into()));
    assert!(!cp.owner_active);
    drop(cp);
    assert!(s.provider.requests.lock().unwrap().is_empty());
    assert!(s.policy.lock().unwrap().is_empty());
    let s = setup(vec![answer(false, StopReason::Stop)]);
    let events = collect(Controller::new(s.config).unwrap(), &runtime);
    assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
    assert!(!events
        .iter()
        .any(|e| matches!(e, AgentEvent::RunError { .. })));
    assert_eq!(s.provider.requests.lock().unwrap().len(), 1);
    assert_eq!(runtime.snapshot_shared().unwrap().run, old_run + 1);
}
#[test]
fn truncation_retry_and_round_labels_use_enforced_inputs() {
    let s = setup(vec![answer(false, StopReason::Length)]);
    let rt = runtime(Limits {
        rounds: 1,
        ..Default::default()
    });
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(events.iter().any(|e| matches!(
        e,
        AgentEvent::Truncated {
            max_tokens: Some(23),
            ..
        }
    )));
    assert_eq!(
        s.provider.requests.lock().unwrap()[0].2.base.max_tokens,
        Some(23)
    );
    for retry in [0, 1, 2] {
        let s = setup(
            (0..=retry)
                .map(|_| {
                    let mut m = answer(false, StopReason::Error);
                    m.error_message = Some("fixture retry".into());
                    m
                })
                .collect(),
        );
        let rt = runtime(Limits {
            model_retries: retry,
            ..Default::default()
        });
        let events = collect(Controller::new(s.config).unwrap(), &rt);
        let labels: Vec<_> = events
            .iter()
            .filter_map(|e| {
                if let AgentEvent::Retry { max_attempts, .. } = e {
                    Some(*max_attempts)
                } else {
                    None
                }
            })
            .collect();
        assert_eq!(labels, vec![retry as usize; retry as usize]);
        assert_eq!(
            s.provider.requests.lock().unwrap().len(),
            retry as usize + 1
        );
    }
    for rounds in [0, 1] {
        let s = setup(vec![answer(true, StopReason::ToolUse)]);
        let rt = runtime(Limits {
            rounds,
            ..Default::default()
        });
        let events = collect(Controller::new(s.config).unwrap(), &rt);
        assert!(events
            .iter()
            .any(|e| matches!(e,AgentEvent::MaxTurns{max_turns} if *max_turns==rounds as usize)));
        assert_eq!(s.provider.requests.lock().unwrap().len(), rounds as usize);
    }
    let s = setup(vec![answer(true, StopReason::ToolUse)]);
    let rt = runtime(Limits {
        tools: 0,
        ..Default::default()
    });
    let events = collect(Controller::new(s.config).unwrap(), &rt);
    assert!(!events
        .iter()
        .any(|e| matches!(e, AgentEvent::MaxTurns { .. })));
}

#[test]
fn summary_and_main_share_provider_and_model_but_keep_explicit_options() {
    for skills_enabled in [false, true] {
        use sawyer_runtime_messages::{Message, TextContent, UserContent, UserMessage};
        let mut historical = answer(false, StopReason::Stop);
        historical.usage.input = 5000;
        let messages: Vec<_> = [
            Message::User(UserMessage {
                content: UserContent::Text("old ".repeat(4000)),
                timestamp: 123,
            }),
            Message::Assistant(historical),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, m)| sawyer_runtime_host::codec::encode(Id(format!("old:{i}")), &m).unwrap())
        .collect();
        let mut cp = Checkpoint::new(
            Id("entry".into()),
            "scope".into(),
            messages,
            Limits::default(),
        );
        cp.configure_context(vec![], 1).unwrap();
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        let mut summary = answer(false, StopReason::Stop);
        summary.content = vec![AssistantContent::Text(TextContent {
            text: "fixture summary".into(),
            text_signature: None,
        })];
        let mut s = setup(vec![summary, answer(false, StopReason::Stop)]);
        if skills_enabled {
            s.config.skills = Some(SkillConfiguration {
                catalog: skills::visible_catalog(),
                max_body_bytes: 4096,
            });
        }
        s.config.context.settings = Some(sawyer_runtime_host::compaction::CompactionSettings {
            enabled: true,
            threshold_percent: 50,
            reserve_tokens: 100,
            keep_recent_tokens: 1,
        });
        s.config.context.options.api_key = Some("summary key".into());
        s.config.model.options.base.api_key = Some("main key".into());
        let events = collect(Controller::new(s.config).unwrap(), &runtime);
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, AgentEvent::Compaction { .. }))
                .count(),
            1
        );
        let requests = s.provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert_eq!(
            serde_json::to_value(&requests[0].0).unwrap(),
            serde_json::to_value(&requests[1].0).unwrap()
        );
        assert_eq!(
            requests[0].1.system_prompt.as_deref(),
            Some("summary system")
        );
        if skills_enabled {
            assert!(requests[1]
                .1
                .system_prompt
                .as_ref()
                .unwrap()
                .starts_with("system\n\nThe following skills"));
            assert!(requests[1]
                .1
                .tools
                .as_ref()
                .unwrap()
                .iter()
                .any(|t| t.name == "open_skill"));
        } else {
            assert_eq!(requests[1].1.system_prompt, Some(with_guidance("system")));
        }
        assert!(requests[0].1.tools.as_ref().is_none_or(|t| t.is_empty()));
        assert_eq!(requests[0].2.base.max_tokens, Some(80));
        assert_eq!(requests[1].2.base.max_tokens, Some(23));
        assert_eq!(requests[0].2.base.api_key.as_deref(), Some("summary key"));
        assert_eq!(requests[1].2.base.api_key.as_deref(), Some("main key"));
    }
}

#[path = "support/controller_skills.rs"]
mod skills;

#[path = "support/controller_skills_allocation.rs"]
mod skills_allocation;
#[path = "../src/test_allocations.rs"]
mod test_allocations;

#[path = "support/control_cut.rs"]
mod control_cut;

#[path = "support/controller_round_rollback.rs"]
mod round_rollback;

#[path = "support/controller_branch_coverage.rs"]
mod branch_coverage;

#[path = "support/controller_tool_lists.rs"]
mod tool_lists;

#[test]
fn diagnostics_controller_construction_allocation_probe() {
    let mut rows = Vec::new();
    for body_bytes in [0, 1024, 1024 * 1024] {
        let mut s = setup(vec![answer(false, StopReason::Stop)]);
        s.config.model.system = Arc::from("x".repeat(body_bytes));
        let ((controller, memory), calls) = test_allocations::count(|| {
            test_allocations::memory(|| Controller::new(s.config).unwrap())
        });
        println!(
            "controller body={body_bytes} live={} peak={} calls={calls}",
            memory.live, memory.peak
        );
        rows.push((memory.live, memory.peak, calls));
        drop(controller);
    }
    // Construction shares the pre-existing system text; counter wiring must
    // not introduce a body-sized allocation. Absolute before/after rows are
    // retained in the component record, not inferred from this equality.
    assert!(rows.windows(2).all(|pair| pair[0] == pair[1]));
}

#[test]
fn public_diagnostics_are_per_run_read_only_and_retain_no_host_body() {
    let runtime = runtime(Limits::default());
    let mut retained_views = Vec::new();
    for (index, mismatch) in [true, false].into_iter().enumerate() {
        admit(&runtime, &format!("diagnostic-input-{index}"));
        let mut s = setup(vec![
            answer(true, StopReason::ToolUse),
            answer(false, StopReason::Stop),
        ]);
        s.config.authorization.verify = Arc::new(move |_| !mismatch);
        let body: Arc<str> = Arc::from("x".repeat(1024 * 1024));
        let weak_body = Arc::downgrade(&body);
        let weak_provider = Arc::downgrade(&s.provider);
        s.config.model.system = body;
        let controller = Controller::new(s.config).unwrap();
        let view = controller.diagnostics();
        assert_eq!(view.read(), DiagnosticSnapshot::default());
        let events = collect(controller, &runtime);
        assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
        assert_eq!(s.calls.lock().unwrap().len(), usize::from(!mismatch));
        assert_eq!(
            view.read(),
            DiagnosticSnapshot {
                dispatch_mismatches: usize::from(mismatch),
                ..Default::default()
            }
        );
        drop(events);
        drop(s.provider);
        drop(s.calls);
        drop(s.policy);
        assert!(weak_body.upgrade().is_none());
        assert!(weak_provider.upgrade().is_none());
        let ((first, second), memory) = test_allocations::memory(|| (view.read(), view.read()));
        assert_eq!(first, second);
        assert_eq!(memory.live, 0);
        assert_eq!(memory.peak, 0);
        retained_views.push(view);
    }
    assert_eq!(retained_views[0].read().dispatch_mismatches, 1);
    assert_eq!(retained_views[1].read().dispatch_mismatches, 0);
}
