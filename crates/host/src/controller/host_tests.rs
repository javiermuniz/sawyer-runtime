use super::*;
use crate::controller::model;
use crate::controller::{
    authorization::{Decision, Request},
    catalog::ToolCatalog,
    context_operation,
    model::TruncatedCalls,
};
use crate::AgentEvent;
use futures::{channel::oneshot, executor::block_on, FutureExt};
use sawyer_runtime::{
    protocol::*,
    store::{MemoryStore, Runtime},
};
use sawyer_runtime_interfaces::*;
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    Context, Model, ModelCost, StopReason, ToolCall,
};
use serde_json::{json, Value};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Mutex,
    },
};

struct Provider {
    api: String,
    replies: Mutex<VecDeque<Vec<AssistantMessageEvent>>>,
    requests: AtomicUsize,
    contexts: Mutex<Vec<Context>>,
    options: Mutex<Vec<SimpleStreamOptions>>,
}
impl ApiProvider for Provider {
    fn api(&self) -> &str {
        &self.api
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        panic!("simple only")
    }
    fn stream_simple(
        &self,
        _: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.requests.fetch_add(1, Ordering::Relaxed);
        self.contexts.lock().unwrap().push(context.clone());
        self.options.lock().unwrap().push(options);
        AssistantMessageEventStream::new(stream::iter(
            self.replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected request"),
        ))
    }
}
struct Policy {
    deny: Option<String>,
    seen: Mutex<Vec<String>>,
}
impl Authorizer for Policy {
    fn decide<'a>(&'a self, request: Request<'a>) -> BoxFuture<'a, Decision> {
        self.seen
            .lock()
            .unwrap()
            .push(request.identity.call.id.0.clone());
        futures::future::ready(
            if self.deny.as_deref() == Some(&request.identity.call.name) {
                Decision::Deny("fixture policy".into())
            } else {
                Decision::Allow {
                    effect: EffectClass::NonIdempotent,
                    parallel: true,
                    host: json!("checked"),
                }
            },
        )
        .boxed()
    }
}
#[derive(Default)]
struct Calls {
    active: AtomicUsize,
    peak: AtomicUsize,
    invoked: Mutex<Vec<ToolInvocation>>,
    waiting: Mutex<VecDeque<oneshot::Sender<()>>>,
}
struct Active(Arc<Calls>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Ordering::Relaxed);
    }
}
struct TestTool {
    name: String,
    calls: Arc<Calls>,
    wait: bool,
}
impl Tool for TestTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: self.name.clone(),
            label: self.name.clone(),
            description: String::new(),
            parameters: json!({"type":"object","properties":{"index":{"type":"integer"}},"required":["index"]}),
        }
    }
    fn execute(&self, input: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
        Box::pin(async_stream::stream! {
            self.calls.invoked.lock().unwrap().push(input);
            let count=self.calls.active.fetch_add(1,Ordering::Relaxed)+1;
            self.calls.peak.fetch_max(count,Ordering::Relaxed);
            let _active=Active(self.calls.clone());
            if self.wait {
                let (tx,rx)=oneshot::channel();self.calls.waiting.lock().unwrap().push_back(tx);
                rx.await.unwrap();
            }
            yield ToolEvent::Complete(ToolCompletion::Known{output:ToolOutput::text("executed local fixture"),error:false});
        })
    }
}
fn reply(calls: Vec<ToolCall>, reason: StopReason) -> AssistantMessage {
    AssistantMessage {
        api: "fixture".into(),
        model: "fixture".into(),
        provider: "fixture".into(),
        content: calls.into_iter().map(AssistantContent::ToolCall).collect(),
        stop_reason: reason,
        ..Default::default()
    }
}
fn done(message: AssistantMessage) -> Vec<AssistantMessageEvent> {
    vec![AssistantMessageEvent::Done {
        reason: message.stop_reason,
        message,
    }]
}
fn make_host(
    header: &AssistantMessage,
    replies: Vec<Vec<AssistantMessageEvent>>,
    tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>,
    deny: Option<String>,
    mode: ToolExecutionMode,
) -> (Arc<ControllerHost>, Arc<Provider>, Arc<Policy>) {
    make_host_with_classifier(header, replies, tools, deny, mode, |_| model::FailureKind {
        transient: false,
        overflow: false,
    })
}
fn make_host_with_classifier(
    header: &AssistantMessage,
    replies: Vec<Vec<AssistantMessageEvent>>,
    tools: Vec<(Arc<dyn Tool>, ToolExecutionMode)>,
    deny: Option<String>,
    mode: ToolExecutionMode,
    classify: fn(&AssistantMessage) -> model::FailureKind,
) -> (Arc<ControllerHost>, Arc<Provider>, Arc<Policy>) {
    let provider = Arc::new(Provider {
        api: header.api.clone(),
        replies: Mutex::new(replies.into()),
        requests: AtomicUsize::new(0),
        contexts: Mutex::new(vec![]),
        options: Mutex::new(vec![]),
    });
    let model = Arc::new(
        model::Inputs::new(
            provider.clone(),
            Model {
                id: header.model.clone(),
                name: "fixture".into(),
                api: header.api.clone(),
                provider: header.provider.clone(),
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
            Arc::from(""),
            SimpleStreamOptions::default(),
            TruncatedCalls::Allow,
            classify,
        )
        .unwrap(),
    );
    let prompts = Arc::new(pump::Prompts {
        system: Arc::from("summary"),
        summarize: Arc::from(""),
        update: Arc::from(""),
        retry: Arc::from("shorter"),
        omitted: Arc::from(""),
        summary_prefix: Arc::from("<summary>"),
        summary_suffix: Arc::from("</summary>"),
    });
    let context = Arc::new(
        context_operation::Inputs::new(
            model.clone(),
            None,
            Arc::default(),
            StreamOptions::default(),
            None,
            prompts,
            |_, _| {},
        )
        .unwrap(),
    );
    let policy = Arc::new(Policy {
        deny,
        seen: Mutex::new(vec![]),
    });
    let dispatch = Arc::new(dispatch::Inputs {
        lists: crate::controller::lists::Lists::bound(
            "initial",
            Arc::new(ToolCatalog::new(tools).unwrap()),
        ),
        mode,
        verify: Arc::new(|grant| grant.host == json!("checked")),
        signal: AbortSignal::new(),
        clock: Arc::new(|| 1700000000123),
        delay: Arc::new(|_| futures::future::ready(()).boxed()),
        job_timeout: None,
        sync_grace: std::time::Duration::ZERO,
        jobs: None,
        diagnostics: Arc::new(dispatch::Diagnostics::default()),
        families: Default::default(),
    });
    (
        Arc::new(ControllerHost {
            model,
            context,
            dispatch,
            authorizer: policy.clone(),
            delay: Arc::new(|_| futures::future::ready(()).boxed()),
        }),
        provider,
        policy,
    )
}
fn runtime() -> Runtime {
    Runtime::open(
        Checkpoint::new(
            Id("host".into()),
            "scope".into(),
            vec![],
            Limits {
                parallel: 8,
                ..Default::default()
            },
        ),
        Box::new(MemoryStore),
    )
    .unwrap()
}
fn drive(runtime: &Runtime, host: Arc<ControllerHost>, calls: &Calls) -> Vec<AgentEvent> {
    let (mut events, stats) = run_owned(runtime.claim().unwrap(), host.clone(), None);
    let mut out = vec![];
    loop {
        match events.next().now_or_never() {
            Some(Some(event)) => out.push(event),
            Some(None) => break,
            None => calls
                .waiting
                .lock()
                .unwrap()
                .pop_front()
                .expect("stalled without tool")
                .send(())
                .unwrap(),
        }
    }
    assert_eq!(stats.counts.rejected_frames.load(Ordering::Relaxed), 0);
    assert_eq!(host.dispatch.diagnostics.mismatches(), 0);
    assert!(!runtime.snapshot_shared().unwrap().owner_active);
    out
}
fn restriction_case(n: usize, restrict: Option<usize>, deny: bool, mode: ToolExecutionMode) {
    let calls = Arc::new(Calls::default());
    let header = reply(vec![], StopReason::Stop);
    let first = reply(
        (0..n)
            .map(|i| ToolCall {
                id: format!("call-{i}"),
                name: if restrict == Some(i) {
                    "restricted"
                } else {
                    "parallel"
                }
                .into(),
                arguments: json!({"index":i.to_string()}),
                thought_signature: None,
            })
            .collect(),
        StopReason::ToolUse,
    );
    let tools = [
        ("parallel", ToolExecutionMode::Parallel),
        ("restricted", ToolExecutionMode::Sequential),
    ]
    .into_iter()
    .map(|(name, mode)| {
        (
            Arc::new(TestTool {
                name: name.into(),
                calls: calls.clone(),
                wait: true,
            }) as Arc<dyn Tool>,
            mode,
        )
    })
    .collect();
    let (host, provider, policy) = make_host(
        &header,
        vec![done(first), done(header.clone())],
        tools,
        deny.then(|| "restricted".into()),
        mode,
    );
    let runtime = runtime();
    // Use the actual checkpoint revision in the fixture's trusted input.
    assert!(host
        .dispatch
        .lists
        .resolve(&runtime.snapshot_shared().unwrap().policy_revision)
        .is_some());
    let out = drive(&runtime, host, &calls);
    assert!(matches!(out.last(), Some(AgentEvent::AgentEnd { .. })));
    let expected = (0..n)
        .filter(|i| !(deny && restrict == Some(*i)))
        .collect::<Vec<_>>();
    let invoked = calls.invoked.lock().unwrap();
    assert_eq!(
        invoked
            .iter()
            .map(|i| i.arguments["index"].as_u64().unwrap() as usize)
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(policy.seen.lock().unwrap().len(), n);
    assert_eq!(provider.requests.load(Ordering::Relaxed), 2);
    assert_eq!(
        calls.peak.load(Ordering::Relaxed),
        if restrict.is_none() && mode == ToolExecutionMode::Parallel {
            n
        } else {
            1
        }
    );
    let cp = runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    assert!(
        cp.tools.is_empty(),
        "terminal owner release removes paired records"
    );
}
#[test]
fn full_host_suppressed_last_call_still_serializes_the_round() {
    restriction_case(3, Some(2), true, ToolExecutionMode::Parallel);
    restriction_case(3, None, false, ToolExecutionMode::Parallel);
}
#[test]
fn full_host_restricting_call_exhausts_five_sizes_and_every_position() {
    for n in 2..7 {
        for i in 0..n {
            for deny in [false, true] {
                restriction_case(n, Some(i), deny, ToolExecutionMode::Parallel);
            }
        }
        restriction_case(n, None, false, ToolExecutionMode::Parallel);
        restriction_case(n, None, false, ToolExecutionMode::Sequential);
    }
}

#[test]
fn full_host_length_allow_matches_native_wire_and_executes_validated_arguments() {
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/length_calls.json")).unwrap();
    for row in fixture["rows"].as_array().unwrap() {
        let final_message: AssistantMessage =
            serde_json::from_value(row["provider_final"].clone()).unwrap();
        let mut partial = final_message.clone();
        partial.content.clear();
        partial.stop_reason = StopReason::Stop;
        partial.usage.output = 0;
        partial.usage.total_tokens = partial.usage.input;
        let AssistantContent::ToolCall(call) = &final_message.content[0] else {
            panic!("call")
        };
        let frames = vec![
            AssistantMessageEvent::Start { partial },
            AssistantMessageEvent::ToolcallStart {
                content_index: 0,
                id: call.id.clone(),
                name: call.name.clone(),
            },
            AssistantMessageEvent::ToolcallDelta {
                content_index: 0,
                delta: row["raw_arguments"].as_str().unwrap().into(),
            },
            AssistantMessageEvent::ToolcallEnd {
                content_index: 0,
                tool_call: call.clone(),
            },
            AssistantMessageEvent::Done {
                reason: StopReason::Length,
                message: final_message.clone(),
            },
        ];
        let calls = Arc::new(Calls::default());
        let tools = vec![(
            Arc::new(TestTool {
                name: "fixture".into(),
                calls: calls.clone(),
                wait: false,
            }) as Arc<dyn Tool>,
            ToolExecutionMode::Sequential,
        )];
        let (host, _, _) = make_host(
            &final_message,
            vec![frames],
            tools,
            None,
            ToolExecutionMode::Sequential,
        );
        let runtime = Runtime::open(
            Checkpoint::new(
                Id("length".into()),
                "scope".into(),
                vec![],
                Limits {
                    rounds: 1,
                    ..Default::default()
                },
            ),
            Box::new(MemoryStore),
        )
        .unwrap();
        let (events, stats) = run_owned(runtime.claim().unwrap(), host.clone(), None);
        let events = block_on(events.collect::<Vec<_>>());
        let actual = events
            .iter()
            .map(|e| serde_json::to_value(e).unwrap())
            .collect::<Vec<_>>();
        if row["case"] == "cut_missing_required" {
            assert_skip_wire(&actual, row);
        } else {
            assert_eq!(actual, *row["wire"].as_array().unwrap(), "{}", row["case"]);
        }
        assert_eq!(
            json!(calls
                .invoked
                .lock()
                .unwrap()
                .iter()
                .map(|i| &i.arguments)
                .collect::<Vec<_>>()),
            row["executed_arguments"]
        );
        assert_eq!(stats.counts.rejected_frames.load(Ordering::Relaxed), 0);
        assert_eq!(host.dispatch.diagnostics.mismatches(), 0);
    }
}

#[test]
fn full_host_unpolled_drop_releases_owner_without_provider_or_policy() {
    let header = reply(vec![], StopReason::Stop);
    let (host, provider, policy) =
        make_host(&header, vec![], vec![], None, ToolExecutionMode::Parallel);
    let runtime = runtime();
    let (events, _) = run_owned(runtime.claim().unwrap(), host, None);
    assert!(runtime.snapshot_shared().unwrap().owner_active);
    drop(events);
    assert!(!runtime.snapshot_shared().unwrap().owner_active);
    assert_eq!(provider.requests.load(Ordering::Relaxed), 0);
    assert!(policy.seen.lock().unwrap().is_empty());
}

fn prompts() -> pump::Prompts {
    pump::Prompts {
        system: Arc::from("summary"),
        summarize: Arc::from("summarize"),
        update: Arc::from("update"),
        retry: Arc::from("shorter"),
        omitted: Arc::from("omitted"),
        summary_prefix: Arc::from("<summary>"),
        summary_suffix: Arc::from("</summary>"),
    }
}

// Issue #7 replaces the native start/end pair for an unreserved call with one skip.
// Keep the native captures intact. All other events retain the J176 comparison.
fn assert_skip_wire(actual: &[Value], row: &Value) {
    let pinned: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/skipped_refusals.json")).unwrap();
    let skip = &pinned[row["case"].as_str().unwrap()];
    let mut native = row["wire"].clone();
    approved_refusal_fields(&mut native);
    let events = native.as_array().unwrap();
    let i = events
        .iter()
        .position(|e| e["type"] == "tool_execution_start")
        .unwrap();
    let end = &events[i + 1];
    assert_eq!(end["type"], "tool_execution_end");
    assert_eq!(events[i]["toolCallId"], skip["toolCallId"]);
    assert_eq!(end["toolName"], skip["toolName"]);
    assert_eq!(end["result"]["content"][0]["text"], skip["reason"]);
    assert_eq!(&actual[..i], &events[..i]);
    assert_eq!(&actual[i], skip);
    assert_eq!(&actual[i + 1..], &events[i + 2..]);
}

fn approved_refusal_fields(value: &mut Value) {
    match value {
        Value::Object(object) => {
            if object.contains_key("toolCallId") && object.contains_key("timestamp") {
                object.insert("timestamp".into(), json!(0));
                object.remove("details");
            }
            for value in object.values_mut() {
                approved_refusal_fields(value);
            }
        }
        Value::Array(values) => {
            for value in values {
                approved_refusal_fields(value);
            }
        }
        _ => {}
    }
}

#[test]
fn j176_refusals_match_native_whole_wire_except_approved_result_fields() {
    struct Never;
    impl Tool for Never {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "known".into(),
                label: String::new(),
                description: String::new(),
                parameters: json!({"type":"object","properties":{"count":{"type":"integer"}},"required":["count"]}),
            }
        }
        fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
            panic!("refused tool executed")
        }
    }
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/refusal_runs.json")).unwrap();
    for row in fixture["rows"].as_array().unwrap() {
        let frames: Vec<AssistantMessageEvent> =
            serde_json::from_value(row["provider_frames"].clone()).unwrap();
        let AssistantMessageEvent::Done { message, .. } = frames.last().unwrap() else {
            panic!("final")
        };
        let (host, _, policy) = make_host(
            message,
            vec![frames.clone()],
            vec![(Arc::new(Never), ToolExecutionMode::Parallel)],
            None,
            ToolExecutionMode::Parallel,
        );
        let cp = Checkpoint::new(
            Id("refusal".into()),
            "scope".into(),
            vec![],
            Limits {
                rounds: 1,
                ..Default::default()
            },
        );
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        runtime
            .admit(AdmittedControl {
                id: Id("control".into()),
                lane: Id("refusal".into()),
                scope: "scope".into(),
                principal: "fixture".into(),
                kind: ControlKind::Steer(
                    crate::codec::encode(
                        Id("prompt".into()),
                        &serde_json::from_value(row["prompt"].clone()).unwrap(),
                    )
                    .unwrap()
                    .into(),
                ),
            })
            .unwrap();
        let (events, stats) = run_owned(runtime.claim().unwrap(), host, None);
        let wire = block_on(
            events
                .map(|e| serde_json::to_value(e).unwrap())
                .collect::<Vec<_>>(),
        );
        assert_skip_wire(&wire, row);
        assert!(policy.seen.lock().unwrap().is_empty());
        assert_eq!(stats.counts.rejected_frames.load(Ordering::Relaxed), 0);
        let cp = runtime.snapshot_shared().unwrap();
        assert_eq!(cp.dispatched, 0);
        assert!(!cp.owner_active);
    }
}
#[test]
fn full_host_context_uses_kernel_rule_j179_decided_compaction() {
    use sawyer_runtime_messages::{Message as TypedMessage, TextContent, UserContent, UserMessage};
    let mut historical = reply(vec![], StopReason::Stop);
    historical.usage.input = 5000;
    let messages: Vec<_> = [
        TypedMessage::User(UserMessage {
            content: UserContent::Text("old ".repeat(4000)),
            timestamp: 0,
        }),
        TypedMessage::Assistant(historical),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, m)| crate::codec::encode(Id(format!("old:{i}")), &m).unwrap())
    .collect();
    let mut cp = Checkpoint::new(
        Id("context-host".into()),
        "scope".into(),
        messages,
        Limits::default(),
    );
    cp.configure_context(vec![], 1).unwrap();
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    let header = reply(vec![], StopReason::Stop);
    let mut summary = header.clone();
    summary.content = vec![AssistantContent::Text(TextContent {
        text: "private summary".into(),
        text_signature: None,
    })];
    let (mut host, provider, _) = make_host(
        &header,
        vec![done(summary), done(header.clone())],
        vec![],
        None,
        ToolExecutionMode::Parallel,
    );
    let h = Arc::get_mut(&mut host).unwrap();
    h.model = Arc::new(
        model::Inputs::new(
            provider.clone(),
            h.model.model().clone(),
            Arc::from("main system"),
            SimpleStreamOptions {
                base: StreamOptions {
                    temperature: Some(0.75),
                    max_tokens: Some(91),
                    api_key: Some("main fixture key".into()),
                    session_id: Some("main session".into()),
                    ..Default::default()
                },
                ..Default::default()
            },
            TruncatedCalls::Allow,
            |_| model::FailureKind {
                transient: false,
                overflow: false,
            },
        )
        .unwrap(),
    );
    h.context = Arc::new(
        context_operation::Inputs::new(
            h.model.clone(),
            Some(crate::compaction::CompactionSettings {
                enabled: true,
                threshold_percent: 50,
                reserve_tokens: 100,
                keep_recent_tokens: 1,
            }),
            Arc::default(),
            StreamOptions {
                api_key: Some("summary fixture key".into()),
                session_id: Some("summary session".into()),
                ..Default::default()
            },
            None,
            Arc::new(prompts()),
            |_, _| {},
        )
        .unwrap(),
    );
    let (events, stats) = run_owned(runtime.claim().unwrap(), host, Some(Arc::new(prompts())));
    let events = block_on(events.collect::<Vec<_>>());
    assert_eq!(
        provider.requests.load(Ordering::Relaxed),
        2,
        "summary and model use real Host"
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::CompactionStart { overflow: false }))
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|e| matches!(e, AgentEvent::Compaction { .. }))
            .count(),
        1
    );
    let start_pos = events
        .iter()
        .position(|e| matches!(e, AgentEvent::CompactionStart { overflow: false }))
        .unwrap();
    let done_pos = events
        .iter()
        .position(|e| matches!(e, AgentEvent::Compaction { .. }))
        .unwrap();
    assert!(start_pos < done_pos);
    for event in &events {
        if let AgentEvent::MessageEnd { message } = event {
            assert!(
                !serde_json::to_string(message)
                    .unwrap()
                    .contains("private summary"),
                "summary is not speculative presentation"
            );
        }
    }
    assert!(matches!(events.last(),Some(AgentEvent::AgentEnd{messages}) if messages.len()==1));
    assert_eq!(stats.counts.rejected_frames.load(Ordering::Relaxed), 0);
    let contexts = provider.contexts.lock().unwrap();
    let options = provider.options.lock().unwrap();
    assert_eq!(contexts[0].system_prompt.as_deref(), Some("summary"));
    assert_eq!(contexts[1].system_prompt.as_deref(), Some("main system"));
    assert_eq!(options[0].base.temperature, None);
    assert_eq!(options[1].base.temperature, Some(0.75));
    assert_eq!(options[0].base.max_tokens, Some(80));
    assert_eq!(options[1].base.max_tokens, Some(91));
    assert_eq!(
        options[0].base.api_key.as_deref(),
        Some("summary fixture key")
    );
    assert_eq!(options[1].base.api_key.as_deref(), Some("main fixture key"));
    assert_eq!(
        options[0].base.session_id.as_deref(),
        Some("summary session")
    );
    assert_eq!(options[1].base.session_id.as_deref(), Some("main session"));
    assert!(contexts[1].messages.iter().any(|m| serde_json::to_string(m)
        .unwrap()
        .contains("private summary")));
    let cp = runtime.snapshot_shared().unwrap();
    cp.validate().unwrap();
    assert!(!cp.owner_active);
    assert!(cp.events.iter().any(|e| matches!(
        &e.kind,
        EventKind::ContextResult {
            answer: sawyer_runtime::context::ContextAnswer::Compacted { .. },
            ..
        }
    )));
}

#[test]
fn full_host_eof_uses_kernel_rule_j177_decided_eof() {
    let header = reply(vec![], StopReason::Stop);
    let (host, provider, _) = make_host(
        &header,
        vec![vec![]],
        vec![],
        None,
        ToolExecutionMode::Parallel,
    );
    let runtime = runtime();
    let (events, _) = run_owned(runtime.claim().unwrap(), host, None);
    let events = block_on(events.collect::<Vec<_>>());
    assert_eq!(provider.requests.load(Ordering::Relaxed), 1);
    assert!(events
        .iter()
        .any(|e| matches!(e, AgentEvent::RunError { .. })));
    assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
    assert!(matches!(
        runtime.snapshot_shared().unwrap().phase,
        sawyer_runtime::checkpoint::Phase::Terminal(Terminal::Failed(_))
    ));
    // This pins composition with the frozen kernel classification, not native
    // wire equality or approval of its user-facing EOF behavior.
}

#[test]
fn full_host_stopped_and_failed_next_requests_use_kernel_rule_j178_decided_partial_context() {
    use sawyer_runtime_messages::{Message as TypedMessage, TextContent, UserContent, UserMessage};
    fn input(runtime: &Runtime, id: &str) {
        let cp = runtime.snapshot_shared().unwrap();
        runtime
            .admit(AdmittedControl {
                id: Id(format!("control:{id}")),
                lane: cp.lane.clone(),
                scope: cp.scope.clone(),
                principal: "fixture".into(),
                kind: ControlKind::Steer(
                    crate::codec::encode(
                        Id(id.into()),
                        &TypedMessage::User(UserMessage {
                            content: UserContent::Text(id.into()),
                            timestamp: 123,
                        }),
                    )
                    .unwrap()
                    .into(),
                ),
            })
            .unwrap();
    }
    for stopped in [false, true] {
        let header = reply(vec![], StopReason::Stop);
        let mut first = vec![
            AssistantMessageEvent::Start {
                partial: header.clone(),
            },
            AssistantMessageEvent::TextStart { content_index: 0 },
            AssistantMessageEvent::TextDelta {
                content_index: 0,
                delta: "kept partial".into(),
            },
        ];
        if !stopped {
            let mut failure = header.clone();
            failure.stop_reason = StopReason::Error;
            failure.error_message = Some("fixture failure".into());
            failure.content = vec![AssistantContent::Text(TextContent {
                text: "kept partial".into(),
                text_signature: None,
            })];
            first.push(AssistantMessageEvent::Error {
                reason: StopReason::Error,
                error: failure,
            });
        }
        let (host, provider, _) = make_host(
            &header,
            vec![first, done(header.clone())],
            vec![],
            None,
            ToolExecutionMode::Parallel,
        );
        let runtime = runtime();
        input(&runtime, "first");
        let (mut events, _) = run_owned(runtime.claim().unwrap(), host.clone(), None);
        block_on(async {
            let mut cancelled = false;
            while let Some(event) = events.next().await {
                if stopped
                    && !cancelled
                    && matches!(
                        &event,
                        AgentEvent::MessageUpdate {
                            assistant_message_event, ..
                        } if matches!(assistant_message_event.as_ref(),AssistantMessageEvent::TextDelta{..})
                    )
                {
                    let cp = runtime.snapshot_shared().unwrap();
                    runtime
                        .admit(AdmittedControl {
                            id: Id("cancel".into()),
                            lane: cp.lane.clone(),
                            scope: cp.scope.clone(),
                            principal: "fixture".into(),
                            kind: ControlKind::Cancel,
                        })
                        .unwrap();
                    cancelled = true;
                }
            }
            assert_eq!(cancelled, stopped);
        });
        assert_eq!(provider.requests.load(Ordering::Relaxed), 1);
        input(&runtime, "next");
        let (events, _) = run_owned(runtime.claim().unwrap(), host, None);
        let events = block_on(events.collect::<Vec<_>>());
        assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
        let requests = provider.contexts.lock().unwrap();
        assert_eq!(requests.len(), 2);
        let kept = requests[1]
            .messages
            .iter()
            .find_map(|m| match m {
                TypedMessage::Assistant(a)
                    if a.content.iter().any(
                        |b| matches!(b,AssistantContent::Text(t) if t.text=="kept partial"),
                    ) =>
                {
                    Some(a)
                }
                _ => None,
            })
            .expect("kernel keeps visible interruption in next context");
        assert_eq!(kept.stop_reason, StopReason::Stop);
        assert!(kept
            .diagnostics
            .as_ref()
            .unwrap()
            .iter()
            .any(|d| d.kind == "runtime.interrupted"));
        assert!(matches!(
            requests[1].messages.last(),
            Some(TypedMessage::User(_))
        ));
        // Current kernel behavior only. Native drops the failed/aborted provider
        // message: J178 accepts this difference from the native loop.
    }
}

#[test]
fn full_host_failed_finals_and_retries_match_native_whole_wire() {
    use sawyer_runtime_messages::{Message as TypedMessage, TextContent, UserContent, UserMessage};
    for encoded in [
        include_str!("../../tests/fixtures/model_runs.json"),
        include_str!("../../tests/fixtures/model_retry_two.json"),
    ] {
        let fixture: Value = serde_json::from_str(encoded).unwrap();
        for row in fixture["rows"].as_array().unwrap() {
            let terminal: AssistantMessage =
                serde_json::from_value(row["provided_terminal"].clone()).unwrap();
            let header = AssistantMessage {
                api: terminal.api.clone(),
                provider: terminal.provider.clone(),
                model: terminal.model.clone(),
                timestamp: terminal.timestamp,
                ..Default::default()
            };
            let mut first = vec![];
            if row["case"] == "partial_terminal" {
                first.extend([
                    AssistantMessageEvent::Start {
                        partial: header.clone(),
                    },
                    AssistantMessageEvent::TextStart { content_index: 0 },
                    AssistantMessageEvent::TextDelta {
                        content_index: 0,
                        delta: "visible partial".into(),
                    },
                ]);
            }
            first.push(AssistantMessageEvent::Error {
                reason: StopReason::Error,
                error: terminal,
            });
            let retries = row["max_retries"].as_u64().unwrap();
            let mut replies = vec![first; retries.max(1) as usize];
            replies.push(done(AssistantMessage {
                content: vec![AssistantContent::Text(TextContent {
                    text: "answer".into(),
                    text_signature: None,
                })],
                ..header.clone()
            }));
            let (host, _, _) = make_host_with_classifier(
                &header,
                replies,
                vec![],
                None,
                ToolExecutionMode::Parallel,
                |m| model::FailureKind {
                    transient: m.failure.is_some(),
                    overflow: false,
                },
            );
            let mut cp = Checkpoint::new(
                Id("wire".into()),
                "scope".into(),
                vec![],
                Limits {
                    model_retries: retries as u32,
                    ..Default::default()
                },
            );
            let mut policy = sawyer_runtime::policy::ExecutionPolicy::default();
            policy.backoff.base_ms = 0;
            cp.configure_execution_policy(policy).unwrap();
            let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
            runtime
                .admit(AdmittedControl {
                    id: Id("control:fixture".into()),
                    lane: Id("wire".into()),
                    scope: "scope".into(),
                    principal: "fixture".into(),
                    kind: ControlKind::Steer(
                        crate::codec::encode(
                            Id("input:fixture".into()),
                            &TypedMessage::User(UserMessage {
                                content: UserContent::Text("fixture".into()),
                                timestamp: 1700000000123,
                            }),
                        )
                        .unwrap()
                        .into(),
                    ),
                })
                .unwrap();
            let (events, stats) = run_owned(runtime.claim().unwrap(), host, None);
            let wire = block_on(
                events
                    .map(|e| serde_json::to_value(e).unwrap())
                    .collect::<Vec<_>>(),
            );
            assert_eq!(
                wire,
                *row["wire"].as_array().unwrap(),
                "{} retries={retries}",
                row["case"]
            );
            assert_eq!(stats.counts.rejected_frames.load(Ordering::Relaxed), 0);
        }
    }
}

#[test]
fn full_host_steer_during_tools_matches_native_wire_and_next_request() {
    use sawyer_runtime_messages::{Message as TypedMessage, UserContent, UserMessage};
    use std::sync::atomic::AtomicBool;

    struct SteerTool {
        runtime: Runtime,
        admitted: AtomicBool,
        calls: AtomicUsize,
    }
    impl Tool for SteerTool {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "fixture".into(),
                label: "fixture".into(),
                description: String::new(),
                parameters: json!({"type":"object","properties":{"index":{"type":"integer"}},"required":["index"]}),
            }
        }
        fn execute(&self, input: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
            Box::pin(async_stream::stream! {
                let index = self.calls.fetch_add(1, Ordering::Relaxed);
                assert_eq!(input.arguments, json!({"index":index}));
                // Same real tool-execution boundary as the native capture. No
                // test Host intercepts an effect or supplies a kernel receipt.
                if !self.admitted.swap(true, Ordering::Relaxed) {
                    let cp = self.runtime.snapshot_shared().unwrap();
                    self.runtime.admit(AdmittedControl {
                        id: Id("control:steer".into()), lane: cp.lane.clone(),
                        scope: cp.scope.clone(), principal: "fixture".into(),
                        kind: ControlKind::Steer(crate::codec::encode(
                            Id("input:steer".into()),
                            &TypedMessage::User(UserMessage {content: UserContent::Text("next input".into()), timestamp:123}),
                        ).unwrap().into()),
                    }).unwrap();
                }
                yield ToolEvent::Complete(ToolCompletion::Known {output: ToolOutput::text("done"), error:false});
            })
        }
    }
    let fixture: Value =
        serde_json::from_str(include_str!("../../tests/fixtures/steer_tool_order.json")).unwrap();
    let first: AssistantMessage = serde_json::from_value(fixture["first"].clone()).unwrap();
    let last: AssistantMessage = serde_json::from_value(fixture["last"].clone()).unwrap();
    let runtime = runtime();
    let tool = Arc::new(SteerTool {
        runtime: runtime.clone(),
        admitted: AtomicBool::new(false),
        calls: AtomicUsize::new(0),
    });
    let (mut host, provider, _) = make_host(
        &first,
        vec![done(first.clone()), done(last)],
        vec![(tool.clone() as Arc<dyn Tool>, ToolExecutionMode::Parallel)],
        None,
        ToolExecutionMode::Parallel,
    );
    assert_eq!(fixture["tool_clocks"][0], fixture["tool_clocks"][1]);
    let clock = fixture["tool_clocks"][0].as_i64().unwrap();
    Arc::get_mut(&mut Arc::get_mut(&mut host).unwrap().dispatch)
        .unwrap()
        .clock = Arc::new(move || clock);
    let (events, stats) = run_owned(runtime.claim().unwrap(), host.clone(), None);
    let wire = block_on(
        events
            .map(|e| serde_json::to_value(e).unwrap())
            .collect::<Vec<_>>(),
    );
    assert_eq!(wire, *fixture["wire"].as_array().unwrap());
    assert_eq!(tool.calls.load(Ordering::Relaxed), 2);
    assert_eq!(stats.counts.rejected_frames.load(Ordering::Relaxed), 0);
    assert_eq!(host.dispatch.diagnostics.mismatches(), 0);
    let requests = provider.contexts.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].messages.is_empty());
    // The second request contains the exact committed first round and steer,
    // in the native oracle's order, before the final assistant answer.
    let expected = fixture["wire"].as_array().unwrap().last().unwrap()["messages"]
        .as_array()
        .unwrap();
    assert_eq!(
        serde_json::to_value(&requests[1].messages).unwrap(),
        json!(&expected[..4])
    );
    assert!(!runtime.snapshot_shared().unwrap().owner_active);
}

#[test]
fn tool_check_error_is_a_denial_with_exact_display_and_no_execution() {
    struct Refuse;
    impl Tool for Refuse {
        fn definition(&self) -> ToolDefinition {
            ToolDefinition {
                name: "checked".into(),
                label: String::new(),
                description: String::new(),
                parameters: json!({"type":"object"}),
            }
        }
        fn check(&self, _: &Value) -> Result<ToolCheck, ToolError> {
            Err(ToolError("fixture check failure".into()))
        }
        fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
            panic!("check refusal executed")
        }
    }
    let message = reply(
        vec![ToolCall {
            id: "call".into(),
            name: "checked".into(),
            arguments: json!({}),
            thought_signature: None,
        }],
        StopReason::ToolUse,
    );
    let (host, _, policy) = make_host(
        &message,
        vec![done(message.clone())],
        vec![(Arc::new(Refuse), ToolExecutionMode::Parallel)],
        None,
        ToolExecutionMode::Parallel,
    );
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("check".into()),
            "scope".into(),
            vec![],
            Limits {
                rounds: 1,
                ..Default::default()
            },
        ),
        Box::new(MemoryStore),
    )
    .unwrap();
    let (events, _) = run_owned(runtime.claim().unwrap(), host, None);
    let wire = block_on(
        events
            .map(|e| serde_json::to_value(e).unwrap())
            .collect::<Vec<_>>(),
    );
    let result = wire
        .iter()
        .find(|e| e["type"] == "message_end" && e["message"]["role"] == "toolResult")
        .unwrap();
    assert_eq!(
        result["message"],
        json!({"role":"toolResult","toolCallId":"call","toolName":"checked","content":[{"type":"text","text":"fixture check failure"}],"isError":true,"timestamp":0})
    );
    assert!(policy.seen.lock().unwrap().is_empty());
    assert_eq!(runtime.snapshot_shared().unwrap().dispatched, 0);
}

// A valid kernel suppresses Invalid before Authorize (controls::
// malformed_and_truncated_arguments_never_dispatch). Inject corruption at the
// Host boundary only, to exercise the private fault without weakening that rule.
struct InvalidAuthorize(Arc<ControllerHost>);
impl Host for InvalidAuthorize {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = BoxFuture<'static, ()>;
    fn model_progress(&self, op: &OperationId) -> Progress {
        self.0.model_progress(op)
    }
    fn delay(&self, n: u64) -> Self::Delay {
        self.0.delay(n)
    }
    fn perform(&self, mut effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        if let Effect::Authorize { call, .. } = &mut effect {
            call.arguments = Arguments::Invalid {
                raw: "bad".into(),
                reason: "injected internal fault".into(),
            };
        }
        self.0.perform(effect, cp)
    }
}
#[test]
fn invalid_authorization_fault_releases_pending_record_and_repeats_without_denial() {
    let calls = Arc::new(Calls::default());
    let message = reply(
        vec![ToolCall {
            id: "call".into(),
            name: "fixture".into(),
            arguments: json!({"index":1}),
            thought_signature: None,
        }],
        StopReason::ToolUse,
    );
    let (host, provider, policy) = make_host(
        &message,
        vec![done(message.clone())],
        vec![(
            Arc::new(TestTool {
                name: "fixture".into(),
                calls: calls.clone(),
                wait: false,
            }),
            ToolExecutionMode::Parallel,
        )],
        None,
        ToolExecutionMode::Parallel,
    );
    let runtime = runtime();
    for _ in 0..2 {
        let options = pump::Options {
            diagnostics: Arc::default(),
            lists: host.dispatch.lists.clone(),
            mode: ToolExecutionMode::Parallel,
            max_tokens: None,
            compaction: None,
        };
        let (events, _) = pump::run(
            runtime.claim().unwrap(),
            Arc::new(InvalidAuthorize(host.clone())),
            options,
        );
        let events = block_on(events.collect::<Vec<_>>());
        assert!(
            matches!(&events[events.len()-2],AgentEvent::RunError{error} if error=="incomplete typed replay call")
        );
        assert!(matches!(events.last(), Some(AgentEvent::AgentEnd { .. })));
        assert!(!events
            .iter()
            .any(|e| matches!(e, AgentEvent::ToolExecutionEnd { .. })));
        let cp = runtime.snapshot_shared().unwrap();
        assert!(!cp.owner_active);
        assert_eq!(cp.tools.len(), 1);
        assert_eq!(
            cp.tools[0].state,
            sawyer_runtime::checkpoint::ToolState::Pending
        );
        assert!(!cp.tools[0].paired);
        assert_eq!(cp.dispatched, 0);
        assert!(!cp.messages.iter().any(|m| m.role == Role::Tool));
        cp.validate().unwrap();
    }
    assert_eq!(provider.requests.load(Ordering::Relaxed), 1);
    assert!(policy.seen.lock().unwrap().is_empty());
    assert!(calls.invoked.lock().unwrap().is_empty());
}

#[test]
fn missing_tool_prompt_fills_one_placeholder_and_equals_native_text() {
    let template = include_str!("../../prompts/tool-not-found.md");
    assert_eq!(template.matches("{name}").count(), 1);
    for name in ["absent", "tool.with.dots", "unicode_工具"] {
        let filled = missing_tool(name);
        assert_eq!(filled, format!("Tool {name} not found"));
        assert!(!filled.contains("{name}"));
    }
    // The replacement is one pass; a caller-controlled name is not a template.
    assert_eq!(
        missing_tool("literal {name}"),
        "Tool literal {name} not found"
    );
}

#[test]
fn run_owned_clears_deferred_jobs_when_stream_ends() {
    use crate::controller::jobs::{JobDelivery, JobLimits, JobSupervisor, Spawner};
    let runtime = Runtime::open(
        Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default()),
        Box::new(MemoryStore),
    )
    .unwrap();
    let spawner: Spawner = Arc::new(|fut| {
        std::thread::spawn(move || block_on(fut));
    });
    let delay: crate::controller::api::Delay = Arc::new(|_| futures::future::pending().boxed());
    let jobs = JobSupervisor::new(
        runtime.clone(),
        runtime.continuations(),
        spawner,
        delay,
        JobLimits::default(),
    );
    // Start a job whose call_id is still open (running) in the kernel, finish it,
    // and trigger deliver_pending so JobSupervisor marks it deferred.
    runtime
        .admit(AdmittedControl {
            id: Id("u1".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "user".into(),
            kind: ControlKind::Steer(
                Message {
                    id: Id("m1".into()),
                    role: Role::User,
                    content: vec![Content::Text("go".into())],
                    metadata: MessageMetadata::default(),
                }
                .into(),
            ),
        })
        .unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("expected model effect");
    };
    let call = Call {
        id: Id("c-deferred".into()),
        name: "noop".into(),
        arguments: Arguments::Complete(json!({})),
        metadata: Default::default(),
    };
    runtime
        .transaction(|cp| {
            cp.model_result(
                &operation,
                ModelResult {
                    message: Message {
                        id: Id("a1".into()),
                        role: Role::Assistant,
                        content: vec![Content::ToolCall(call)],
                        metadata: MessageMetadata::default(),
                    },
                    truncated: false,
                    usage: Value::Null,
                },
            )
        })
        .unwrap();
    let Effect::Authorize {
        operation: auth,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = owner.advance().unwrap()
    else {
        panic!("expected authorize effect");
    };
    runtime
        .transaction(|cp| {
            cp.authorize(Grant {
                authorization: auth,
                run,
                round,
                epoch,
                scope,
                policy_revision,
                call,
                effect: EffectClass::ReadOnly,
                parallel: true,
                host: Value::Null,
            })
        })
        .unwrap();
    let Effect::Execute(_dispatch) = owner.advance().unwrap() else {
        panic!("expected execute effect");
    };
    let job_id = jobs.allocate_id();
    let _record = jobs
        .enqueue_background(
            job_id,
            "c-deferred".into(),
            "noop".into(),
            "noop".into(),
            1,
            JobDelivery::Immediate,
            Box::new(|_| {
                Box::pin(stream::once(async {
                    ToolEvent::Complete(ToolCompletion::Known {
                        output: ToolOutput::text("done"),
                        error: false,
                    })
                }))
            }),
        )
        .unwrap();
    for _ in 0..50 {
        if jobs.running_count() == 0 {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    let early = jobs.deliver_pending(true).unwrap();
    assert!(!early.woke);
    assert_eq!(jobs.deferred_count(), 1);

    // Attach `jobs` to a ControllerHost and run `run_owned` to completion;
    // the wrapper must clear deferred marks when the stream ends.
    drop(owner);
    let header = reply(vec![], StopReason::Stop);
    let (base, _, _) = make_host(&header, vec![], vec![], None, ToolExecutionMode::Parallel);
    let dispatch = Arc::new(dispatch::Inputs {
        lists: base.dispatch.lists.clone(),
        mode: base.dispatch.mode,
        verify: base.dispatch.verify.clone(),
        signal: base.dispatch.signal.clone(),
        clock: base.dispatch.clock.clone(),
        delay: base.dispatch.delay.clone(),
        job_timeout: None,
        sync_grace: std::time::Duration::ZERO,
        jobs: Some(jobs.clone()),
        diagnostics: base.dispatch.diagnostics.clone(),
        families: base.dispatch.families.clone(),
    });
    let wrapped = Arc::new(ControllerHost {
        model: base.model.clone(),
        context: base.context.clone(),
        dispatch,
        authorizer: base.authorizer.clone(),
        delay: base.delay.clone(),
    });
    let (stream, _) = run_owned(runtime.claim().unwrap(), wrapped, None);
    let _events: Vec<_> = block_on(stream.collect());
    assert_eq!(jobs.deferred_count(), 0);
}

#[path = "host_nested_tests.rs"]
mod nested;

#[path = "tool_lists_trace.rs"]
mod tool_lists_trace;
