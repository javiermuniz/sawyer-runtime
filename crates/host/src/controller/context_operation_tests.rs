use super::*;
use crate::controller::{catalog::ToolCatalog, frame::Progress};
use futures::{executor::block_on, stream, FutureExt, StreamExt};
use sawyer_runtime::{
    checkpoint::Effect,
    context::ContextAnswer,
    protocol::*,
    runner::{Host, Output},
    store::{MemoryStore, Runtime},
};
use sawyer_runtime_interfaces::ApiProvider;
use sawyer_runtime_messages::Message;
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, AssistantMessageEvent, AssistantMessageEventStream,
    Context, Model, ModelCost, StopReason, TextContent, Transport, UserContent, UserMessage,
};
use std::sync::Mutex;

#[derive(Clone, Copy)]
enum Response {
    Done,
    Error,
    Eof,
    Pending,
    LengthThenDone,
}
struct Request {
    model: Model,
    context: Context,
    options: SimpleStreamOptions,
}
struct Provider {
    requests: Mutex<Vec<Request>>,
    response: Mutex<Response>,
    drops: Arc<Mutex<Vec<bool>>>,
}
struct DropProbe {
    signal: AbortSignal,
    drops: Arc<Mutex<Vec<bool>>>,
}
impl Drop for DropProbe {
    fn drop(&mut self) {
        self.drops.lock().unwrap().push(self.signal.aborted());
    }
}
impl ApiProvider for Provider {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        panic!("simple path")
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        let guard = DropProbe {
            signal: options.base.signal.clone().expect("operation signal"),
            drops: self.drops.clone(),
        };
        self.requests.lock().unwrap().push(Request {
            model: model.clone(),
            context: context.clone(),
            options,
        });
        let response = {
            let mut slot = self.response.lock().unwrap();
            let current = *slot;
            if matches!(current, Response::LengthThenDone) {
                *slot = Response::Done;
            }
            current
        };
        AssistantMessageEventStream::new(async_stream::stream! {
            let _guard=guard;
            if matches!(response,Response::Pending) {futures::future::pending::<()>().await;}
            if matches!(response,Response::Eof) {return;}
            let mut message=reply();
            if matches!(response,Response::Error) {message.stop_reason=StopReason::Error;message.error_message=Some("summary failed".into());}
            if matches!(response,Response::LengthThenDone) {message.stop_reason=StopReason::Length;}
            yield AssistantMessageEvent::Done {reason:message.stop_reason,message};
        })
    }
}
fn reply() -> AssistantMessage {
    AssistantMessage {
        content: vec![AssistantContent::Text(TextContent {
            text: "short summary".into(),
            text_signature: None,
        })],
        stop_reason: StopReason::Stop,
        ..Default::default()
    }
}
fn provider() -> Arc<Provider> {
    Arc::new(Provider {
        requests: Mutex::new(vec![]),
        response: Mutex::new(Response::Done),
        drops: Arc::new(Mutex::new(vec![])),
    })
}
fn model_value(reasoning: bool, cap: u64) -> Model {
    Model {
        id: "fixture-model".into(),
        name: "fixture".into(),
        api: "fixture".into(),
        provider: "fixture".into(),
        base_url: String::new(),
        reasoning,
        thinking_level_map: None,
        input: vec![],
        cost: ModelCost::default(),
        context_window: 4096,
        max_tokens: cap,
        headers: None,
        compat: None,
    }
}
fn model_inputs(
    provider: Arc<Provider>,
    reasoning: bool,
    cap: u64,
    options: StreamOptions,
) -> Arc<model::Inputs> {
    Arc::new(
        model::Inputs::new(
            provider,
            model_value(reasoning, cap),
            Arc::from("main system"),
            SimpleStreamOptions::from_base(options),
            model::TruncatedCalls::Allow,
            |_| model::FailureKind {
                transient: false,
                overflow: false,
            },
        )
        .unwrap(),
    )
}
fn prompts() -> Arc<Prompts> {
    Arc::new(Prompts {
        system: Arc::from("summary system"),
        summarize: Arc::from("summarize"),
        update: Arc::from("update"),
        retry: Arc::from("under {words} words"),
        omitted: Arc::from("omitted"),
        summary_prefix: Arc::from("<summary>"),
        summary_suffix: Arc::from("</summary>"),
    })
}
fn configured(model: Arc<model::Inputs>, options: StreamOptions) -> Arc<Inputs> {
    Arc::new(
        Inputs::new(
            model,
            Some(CompactionSettings {
                enabled: true,
                threshold_percent: 50,
                reserve_tokens: 100,
                keep_recent_tokens: 1,
            }),
            Arc::default(),
            options,
            Some(ThinkingLevel::High),
            prompts(),
            |_, _| {},
        )
        .unwrap(),
    )
}
fn checkpoint(context: bool) -> Checkpoint {
    let mut historical = reply();
    historical.usage.input = 5000;
    let messages = [
        Message::User(UserMessage {
            content: UserContent::Text("old ".repeat(4000)),
            timestamp: 0,
        }),
        Message::Assistant(historical),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, m)| crate::codec::encode(Id(format!("old:{i}")), &m).unwrap())
    .collect::<Vec<_>>();
    let mut cp = Checkpoint::new(
        Id("summary".into()),
        "scope".into(),
        messages,
        Limits::default(),
    );
    if context {
        cp.configure_context(vec![], 1).unwrap();
    }
    cp
}
fn prepared_request() -> (Checkpoint, ContextRequest) {
    let mut cp = checkpoint(true);
    let owner = cp.claim_owner().unwrap();
    let Effect::PrepareContext(request) = cp.advance(&owner).unwrap() else {
        panic!("context")
    };
    (cp, request)
}
fn common_options() -> StreamOptions {
    StreamOptions {
        headers: Some([("subagent".into(), "yes".into())].into()),
        session_id: Some("session".into()),
        parent_session_id: Some("parent".into()),
        ..Default::default()
    }
}
fn run_summary(inputs: Arc<Inputs>) -> Vec<Frame<HostFrame>> {
    let (cp, request) = prepared_request();
    block_on(perform(inputs, Arc::new(cp), request, Arc::new(|| 123)).collect())
}

#[test]
fn three_consecutive_failures_disable_only_automatic_summaries() {
    let provider = provider();
    let inputs = configured(
        model_inputs(provider.clone(), false, 100, StreamOptions::default()),
        common_options(),
    );
    let run = |reply, small, overflow| {
        *provider.response.lock().unwrap() = reply;
        let (mut cp, mut request) = prepared_request();
        if small {
            request.frontier = 0;
        }
        request.overflow = overflow;
        cp.context.as_mut().unwrap().active = Some(request.clone());
        let frames = block_on(
            perform(inputs.clone(), Arc::new(cp), request, Arc::new(|| 123)).collect::<Vec<_>>(),
        );
        let Frame::Complete(c) = frames.into_iter().last().unwrap() else {
            panic!("missing completion")
        };
        let Completion::Context(answer) = *c else {
            panic!("missing context answer")
        };
        answer
    };
    for _ in 0..2 {
        assert!(run(Response::Error, false, false).is_err());
    }
    assert!(matches!(
        run(Response::Done, false, false),
        Ok(ContextAnswer::Compacted { .. })
    ));
    for failed in 1..=3 {
        assert!(matches!(
            run(Response::Done, true, false),
            Ok(ContextAnswer::Unchanged)
        ));
        let error = run(Response::Error, false, false).unwrap_err();
        assert_eq!(
            error.reason.contains("Automatic compaction disabled"),
            failed == 3
        );
        assert!(error.continue_on_failure);
    }
    assert!(matches!(
        run(Response::Done, false, false),
        Ok(ContextAnswer::Unchanged)
    ));
    let overflow = run(Response::Done, false, true).unwrap_err();
    assert!(!overflow.continue_on_failure);
    assert!(overflow.reason.contains("automatic compaction disabled"));
    assert_eq!(provider.requests.lock().unwrap().len(), 6);
}

#[test]
fn summary_request_oracle_separates_main_options_and_keeps_generated_budget() {
    for cap in [40, 1000] {
        for reasoning in [false, true] {
            for credential_in_summary in [false, true] {
                let provider = provider();
                let mut main = common_options();
                main.temperature = Some(0.75);
                main.max_tokens = Some(91);
                let mut summary = common_options();
                if credential_in_summary {
                    summary.api_key = Some("summary-key".into());
                    summary.transport = Some(Transport::Sse);
                } else {
                    main.api_key = Some("main-key".into());
                    main.transport = Some(Transport::Sse);
                }
                let model = model_inputs(provider.clone(), reasoning, cap, main);
                let frames = run_summary(configured(model.clone(), summary));
                assert!(matches!(
                    frames.as_slice(),
                    [
                        Frame::Output(HostFrame::CompactionStart { overflow: false, .. }),
                        Frame::Complete(c),
                    ] if matches!(&**c, Completion::Context(Ok(ContextAnswer::Compacted { .. })))
                ));
                let (cp, request) = prepared_request();
                block_on(
                    model::perform(
                        model,
                        Arc::new(ToolCatalog::new([]).unwrap()),
                        request.operation,
                        1,
                        Arc::new(cp),
                    )
                    .collect::<Vec<_>>(),
                );
                let requests = provider.requests.lock().unwrap();
                assert_eq!(requests.len(), 2);
                let summary = &requests[0];
                let main = &requests[1];
                assert_eq!(summary.model, main.model);
                assert_eq!(
                    summary.context.system_prompt.as_deref(),
                    Some("summary system")
                );
                assert_eq!(main.context.system_prompt.as_deref(), Some("main system"));
                assert_eq!(summary.options.base.temperature, None);
                assert_eq!(main.options.base.temperature, Some(0.75));
                assert_eq!(summary.options.base.max_tokens, Some(80.min(cap)));
                assert_eq!(main.options.base.max_tokens, Some(91));
                assert_eq!(
                    summary.options.reasoning,
                    reasoning.then_some(ThinkingLevel::High)
                );
                assert!(summary.options.thinking_budgets.is_none());
                for request in [summary, main] {
                    assert_eq!(request.options.base.headers, common_options().headers);
                    assert_eq!(request.options.base.session_id.as_deref(), Some("session"));
                    assert_eq!(
                        request.options.base.parent_session_id.as_deref(),
                        Some("parent")
                    );
                    assert!(!request.options.base.signal.as_ref().unwrap().aborted());
                }
                assert_eq!(
                    summary.options.base.api_key.as_deref(),
                    credential_in_summary.then_some("summary-key")
                );
                assert_eq!(
                    main.options.base.api_key.as_deref(),
                    (!credential_in_summary).then_some("main-key")
                );
                assert_eq!(
                    summary.options.base.transport,
                    credential_in_summary.then_some(Transport::Sse)
                );
                assert_eq!(
                    main.options.base.transport,
                    (!credential_in_summary).then_some(Transport::Sse)
                );
            }
        }
    }
}
#[test]
fn both_migrated_invalid_histories_support_next_turn_and_compaction() {
    for paired in [true, false] {
        let mut cp = crate::projection::detail_tests::reopened_v17(paired);
        let owner = cp.claim_owner().unwrap();
        let Effect::Model {
            operation, round, ..
        } = cp.advance(&owner).unwrap()
        else {
            panic!("next model turn")
        };
        let provider = provider();
        let model = model_inputs(provider.clone(), false, 1000, StreamOptions::default());
        let frames = block_on(
            model::perform(
                model.clone(),
                Arc::new(ToolCatalog::new([]).unwrap()),
                operation,
                round,
                Arc::new(cp.clone()),
            )
            .collect::<Vec<_>>(),
        );
        assert!(
            matches!(frames.last(),Some(Frame::Complete(c)) if matches!(&**c, Completion::Model(Ok(_))))
        );
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        let replay = &requests[0].context.messages[0];
        assert_eq!(
            serde_json::to_value(replay).unwrap()["content"][0]["arguments"],
            serde_json::json!({})
        );
        drop(requests);

        let mut compact_cp = checkpoint(false);
        for (i, message) in cp.messages.iter().enumerate() {
            compact_cp.messages.insert(i + 1, message.clone());
        }
        compact_cp.configure_context(vec![], 1).unwrap();
        let owner = compact_cp.claim_owner().unwrap();
        let Effect::PrepareContext(request) = compact_cp.advance(&owner).unwrap() else {
            panic!("compact")
        };
        let inputs = configured(model, StreamOptions::default());
        let answer = block_on(crate::context::prepare(
            &compact_cp,
            &request,
            inputs.borrowed(AbortSignal::new()),
            |ctx, _| async move {
                let summary_input = serde_json::to_string(&ctx.messages).unwrap();
                assert!(!summary_input.contains("{broken"));
                Ok(reply())
            },
            || 123,
        ))
        .unwrap();
        assert!(matches!(answer, ContextAnswer::Compacted { .. }));
        assert!(compact_cp.context_result(&request, answer).unwrap());
        crate::codec::validate_checkpoint(None, &compact_cp).unwrap();
    }
}

#[test]
fn generated_passthrough_fields_equal_explicit_inputs_before_merge() {
    let provider = provider();
    let model = model_inputs(provider, false, 1000, StreamOptions::default());
    let inputs = configured(model, common_options());
    let (cp, request) = prepared_request();
    let signal = AbortSignal::new();
    let explicit = inputs.options.clone();
    let result = block_on(crate::context::prepare(
        &cp,
        &request,
        inputs.borrowed(signal.clone()),
        |_, generated| {
            assert_eq!(generated.base.headers, explicit.headers);
            assert_eq!(generated.base.session_id, explicit.session_id);
            assert_eq!(generated.base.parent_session_id, explicit.parent_session_id);
            generated.base.signal.as_ref().unwrap().abort();
            assert!(
                signal.aborted(),
                "same operation signal through preparation"
            );
            std::future::ready(Ok(reply()))
        },
        || 123,
    ));
    assert!(
        matches!(result, Ok(ContextAnswer::Compacted { .. })),
        "{result:?}"
    );
}
#[test]
fn constructor_refuses_ignored_token_budget_and_foreign_signals() {
    let provider = provider();
    let model = model_inputs(provider.clone(), false, 1000, StreamOptions::default());
    for (options, error) in [
        (
            StreamOptions {
                max_tokens: Some(1),
                ..Default::default()
            },
            InputsError::MaxTokensOverride,
        ),
        (
            StreamOptions {
                signal: Some(AbortSignal::new()),
                ..Default::default()
            },
            InputsError::SignalOverride,
        ),
    ] {
        assert!(
            matches!(Inputs::new(model.clone(),None,Arc::default(),options,None,prompts(),|_,_|{}),Err(actual) if actual==error)
        );
    }
    assert!(matches!(
        model::Inputs::new(
            provider.clone(),
            model_value(false, 1000),
            Arc::from(""),
            SimpleStreamOptions::from_base(StreamOptions {
                signal: Some(AbortSignal::new()),
                ..Default::default()
            }),
            model::TruncatedCalls::Allow,
            |_| model::FailureKind {
                transient: false,
                overflow: false
            }
        ),
        Err(model::InputsError::SignalOverride)
    ));
    assert!(provider.requests.lock().unwrap().is_empty());
}
#[test]
fn unpolled_summary_makes_no_request_and_failed_summary_cannot_poison_next_operation() {
    for response in [Response::Error, Response::Eof] {
        let provider = provider();
        let model = model_inputs(provider.clone(), false, 1000, StreamOptions::default());
        let inputs = configured(model.clone(), StreamOptions::default());
        let (cp, request) = prepared_request();
        drop(perform(
            inputs.clone(),
            Arc::new(cp),
            request,
            Arc::new(|| 123),
        ));
        assert!(provider.requests.lock().unwrap().is_empty());
        *provider.response.lock().unwrap() = response;
        assert!(matches!(
            run_summary(inputs).as_slice(),
            [
                Frame::Output(HostFrame::CompactionStart { overflow: false, .. }),
                Frame::Complete(c),
            ] if matches!(&**c, Completion::Context(Err(_)))
        ));
        *provider.response.lock().unwrap() = Response::Done;
        let (cp, request) = prepared_request();
        block_on(
            model::perform(
                model,
                Arc::new(ToolCatalog::new([]).unwrap()),
                request.operation,
                1,
                Arc::new(cp),
            )
            .collect::<Vec<_>>(),
        );
        let requests = provider.requests.lock().unwrap();
        assert_eq!(requests.len(), 2);
        assert!(requests
            .iter()
            .all(|r| !r.options.base.signal.as_ref().unwrap().aborted()));
    }
}
struct HostFixture {
    model: Arc<model::Inputs>,
    context: Arc<Inputs>,
}
impl Host for HostFixture {
    type Event = HostFrame;
    type Progress = Progress;
    type Operation = BoxStream<'static, Frame<HostFrame>>;
    type Delay = futures::future::Ready<()>;
    fn model_progress(&self, operation: &OperationId) -> Progress {
        Progress::new(operation.clone())
    }
    fn delay(&self, _: u64) -> Self::Delay {
        futures::future::ready(())
    }
    fn perform(&self, effect: Effect, cp: Arc<Checkpoint>) -> Self::Operation {
        match effect {
            Effect::PrepareContext(request) => {
                perform(self.context.clone(), cp, request, Arc::new(|| 123))
            }
            Effect::Model {
                operation, round, ..
            } => model::perform(
                self.model.clone(),
                Arc::new(ToolCatalog::new([]).unwrap()),
                operation,
                round,
                cp,
            ),
            Effect::ResolveStream { resolution, .. } => {
                stream::iter([Frame::complete(model::resolve(resolution))]).boxed()
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}
#[test]
fn durable_cancel_notifies_external_provider_signal_before_model_or_summary_drop() {
    for summary in [false, true] {
        let provider = provider();
        *provider.response.lock().unwrap() = Response::Pending;
        let model = model_inputs(provider.clone(), false, 1000, StreamOptions::default());
        let runtime = Runtime::open(checkpoint(summary), Box::new(MemoryStore)).unwrap();
        let host = Arc::new(HostFixture {
            context: configured(model.clone(), StreamOptions::default()),
            model,
        });
        let stream = sawyer_runtime::runner::run_owned(runtime.claim().unwrap(), host);
        futures::pin_mut!(stream);
        while provider.requests.lock().unwrap().is_empty() {
            match stream.next().now_or_never() {
                Some(Some(_)) => {}
                None => assert!(!provider.requests.lock().unwrap().is_empty()),
                Some(None) => panic!("ended before provider"),
            }
        }
        // This clone represents a provider-owned request task outside its
        // returned stream. It must see the same abort, independently of Drop.
        let external = provider.requests.lock().unwrap()[0]
            .options
            .base
            .signal
            .clone()
            .unwrap();
        assert!(!external.aborted());
        assert_eq!(
            provider.requests.lock().unwrap()[0]
                .context
                .system_prompt
                .as_deref(),
            Some(if summary {
                "summary system"
            } else {
                "main system"
            }),
            "the intended operation reached the provider"
        );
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
        let outputs = block_on(stream.collect::<Vec<_>>());
        assert!(outputs.iter().any(|o| matches!(o, Output::Finished(_))));
        assert!(external.aborted());
        assert_eq!(*provider.drops.lock().unwrap(), [true]);
        assert_eq!(provider.requests.lock().unwrap().len(), 1);
    }
}

#[test]
fn compaction_start_emits_live_once_and_skips_unchanged_or_disabled_runs() {
    let provider = provider();
    let model = model_inputs(provider.clone(), false, 1000, StreamOptions::default());
    let inputs = configured(model.clone(), StreamOptions::default());

    // Live emission before a pending summary finishes, with overflow flag preserved.
    *provider.response.lock().unwrap() = Response::Pending;
    let (mut cp, mut request) = prepared_request();
    request.overflow = true;
    cp.context.as_mut().unwrap().active = Some(request.clone());
    let mut stream = perform(
        inputs.clone(),
        Arc::new(cp),
        request.clone(),
        Arc::new(|| 123),
    );
    let first = stream
        .next()
        .now_or_never()
        .flatten()
        .expect("compaction start emits before pending summary resolves");
    assert!(matches!(
        first,
        Frame::Output(HostFrame::CompactionStart {
            operation,
            overflow: true,
        }) if operation == request.operation
    ));
    assert!(stream.next().now_or_never().is_none());
    drop(stream);

    // Cutoff retry triggers two summary calls but emits only one CompactionStart.
    provider.requests.lock().unwrap().clear();
    *provider.response.lock().unwrap() = Response::LengthThenDone;
    let frames = run_summary(inputs.clone());
    assert_eq!(provider.requests.lock().unwrap().len(), 2);
    assert!(matches!(
        frames.as_slice(),
        [
            Frame::Output(HostFrame::CompactionStart { overflow: false, .. }),
            Frame::Complete(c),
        ] if matches!(&**c, Completion::Context(Ok(ContextAnswer::Compacted { .. })))
    ));

    // Unchanged run (no safe cut) emits no CompactionStart.
    let (mut cp, mut request) = prepared_request();
    request.frontier = 0;
    cp.context.as_mut().unwrap().active = Some(request.clone());
    let unchanged =
        block_on(perform(inputs, Arc::new(cp), request, Arc::new(|| 123)).collect::<Vec<_>>());
    assert!(matches!(
        unchanged.as_slice(),
        [Frame::Complete(c)] if matches!(&**c, Completion::Context(Ok(ContextAnswer::Unchanged)))
    ));

    // Disabled settings emit no CompactionStart.
    let disabled = Arc::new(
        Inputs::new(
            model,
            None,
            Arc::default(),
            StreamOptions::default(),
            None,
            prompts(),
            |_, _| {},
        )
        .unwrap(),
    );
    let skipped = run_summary(disabled);
    assert!(matches!(
        skipped.as_slice(),
        [Frame::Complete(c)] if matches!(&**c, Completion::Context(Ok(ContextAnswer::Unchanged)))
    ));
}
