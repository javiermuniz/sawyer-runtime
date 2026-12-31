#![allow(clippy::unwrap_used, clippy::expect_used)]
use futures::{executor::block_on, FutureExt, StreamExt};
use sawyer_runtime_interfaces::*;
use sawyer_runtime_messages::{self as messages, *};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::Mutex;

type CapturedCall = (Model, Context, StreamOptions, Option<ThinkingLevel>);
#[derive(Default)]
struct RecordingProvider(Mutex<Vec<CapturedCall>>);
impl ApiProvider for RecordingProvider {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(
        &self,
        model: &Model,
        context: &Context,
        options: StreamOptions,
    ) -> AssistantMessageEventStream {
        self.0
            .lock()
            .unwrap()
            .push((model.clone(), context.clone(), options, None));
        AssistantMessageEventStream::new(futures::stream::empty())
    }
    fn stream_simple(
        &self,
        model: &Model,
        context: &Context,
        options: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        self.0.lock().unwrap().push((
            model.clone(),
            context.clone(),
            options.base,
            options.reasoning,
        ));
        AssistantMessageEventStream::new(futures::stream::empty())
    }
}
#[test]
fn both_model_entry_points_receive_the_complete_ordered_history_and_identity() {
    let provider = RecordingProvider::default();
    let seam: &dyn ApiProvider = &provider;
    let model = Model {
        id: "model".into(),
        name: "fixture".into(),
        api: "fixture".into(),
        provider: "fixture".into(),
        base_url: "https://example.invalid".into(),
        reasoning: true,
        thinking_level_map: None,
        input: vec![Modality::Text, Modality::Image],
        cost: ModelCost::default(),
        context_window: 8192,
        max_tokens: 2048,
        headers: None,
        compat: None,
    };
    let repeated = Message::User(UserMessage {
        content: UserContent::Text("repeated".into()),
        timestamp: 7,
    });
    let history = vec![
        repeated.clone(),
        Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::Thinking(ThinkingContent {
                thinking: "".into(),
                thinking_signature: Some("opaque".into()),
                redacted: Some(true),
            })],
            responses_replay: Some(Box::new(ResponsesReplay {
                version: 1,
                endpoint: "responses".into(),
                items: vec![
                    json!({"type":"reasoning","encrypted_content":"opaque replay","unknown":{"n":42}}),
                ],
            })),
            ..Default::default()
        }),
        Message::User(UserMessage {
            content: UserContent::Blocks(vec![InputContent::Image(ImageContent {
                data: "AA==".into(),
                mime_type: "image/png".into(),
            })]),
            timestamp: 8,
        }),
        repeated,
    ];
    let context = Context {
        system_prompt: Some("fixture instructions".into()),
        messages: history,
        tools: Some(vec![messages::Tool {
            name: "tool".into(),
            description: "fixture".into(),
            parameters: json!({"type":"object"}),
        }]),
    };
    let signal = AbortSignal::new();
    let options = StreamOptions {
        signal: Some(signal.clone()),
        session_id: Some("same-session".into()),
        parent_session_id: Some("parent".into()),
        headers: Some(BTreeMap::from([(
            "fixture-header".into(),
            "fixture-value".into(),
        )])),
        ..Default::default()
    };
    drop(seam.stream(&model, &context, options.clone()));
    drop(seam.stream_simple(
        &model,
        &context,
        SimpleStreamOptions {
            base: options,
            reasoning: Some(ThinkingLevel::High),
            thinking_budgets: None,
        },
    ));
    signal.abort();
    let calls = provider.0.lock().unwrap();
    assert_eq!(calls.len(), 2);
    for (seen_model, seen_context, seen_options, _) in calls.iter() {
        assert_eq!(seen_model, &model);
        assert_eq!(seen_context, &context);
        assert_eq!(seen_options.session_id.as_deref(), Some("same-session"));
        assert_eq!(seen_options.parent_session_id.as_deref(), Some("parent"));
        assert_eq!(
            seen_options
                .headers
                .as_ref()
                .unwrap()
                .get("fixture-header")
                .map(String::as_str),
            Some("fixture-value")
        );
        assert!(seen_options.signal.as_ref().unwrap().aborted());
    }
    assert_eq!(calls[1].3, Some(ThinkingLevel::High));
}
struct FixtureTool;
impl sawyer_runtime_interfaces::Tool for FixtureTool {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "fixture".into(),
            label: "Fixture".into(),
            description: "fixture".into(),
            parameters: json!({"type":"object"}),
        }
    }
    fn execute(&self, invocation: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        let completion = if invocation.arguments["unknown"] == true {
            ToolCompletion::Uncertain {
                reason: "reply lost after dispatch".into(),
            }
        } else {
            // A cancellation request alone does not turn a known result unknown.
            let mut output = ToolOutput::image("AA==", "image/png").terminating();
            output.details = json!({"call":invocation.call_id,"cancel_requested":signal.aborted()});
            ToolCompletion::Known {
                output,
                error: true,
            }
        };
        futures::stream::iter(vec![
            ToolEvent::Progress(ToolOutput::text("progress")),
            ToolEvent::Complete(completion),
        ])
        .boxed()
    }
}
#[test]
fn tool_flags_and_uncertainty_survive_the_seam_without_becoming_authority() {
    let tool: &dyn sawyer_runtime_interfaces::Tool = &FixtureTool;
    assert_eq!(
        tool.check(&json!({})).unwrap().effect,
        ToolEffect::NonIdempotent
    );
    let signal = AbortSignal::new();
    signal.abort();
    let events = block_on(
        tool.execute(
            ToolInvocation {
                call_id: "call".into(),
                arguments: json!({}),
                job_id: None,
            },
            signal,
        )
        .collect::<Vec<_>>(),
    );
    assert!(matches!(&events[0], ToolEvent::Progress(_)));
    let ToolEvent::Complete(ToolCompletion::Known { output, error }) = &events[1] else {
        panic!("known completion")
    };
    assert!(*error && output.terminate);
    assert_eq!(
        output.details,
        json!({"call":"call","cancel_requested":true})
    );
    assert!(matches!(&output.content[0],InputContent::Image(image) if image.data=="AA=="));
    let events = block_on(
        tool.execute(
            ToolInvocation {
                call_id: "uncertain".into(),
                arguments: json!({"unknown":true}),
                job_id: None,
            },
            AbortSignal::new(),
        )
        .collect::<Vec<_>>(),
    );
    assert!(
        matches!(&events[1],ToolEvent::Complete(ToolCompletion::Uncertain{reason}) if reason=="reply lost after dispatch")
    );
}
struct MemorySkills(BTreeMap<SkillKey, SkillDocument>);
impl SkillSource for MemorySkills {
    fn load(
        &self,
        key: SkillKey,
        signal: AbortSignal,
    ) -> futures::future::BoxFuture<'_, Result<SkillDocument, SkillLoadError>> {
        async move {
            if signal.aborted() {
                return Err(SkillLoadError::Cancelled);
            }
            self.0
                .get(&key)
                .cloned()
                .ok_or(SkillLoadError::NotFound(key.0))
        }
        .boxed()
    }
}
#[test]
fn skills_are_verbatim_text_at_opaque_keys_with_typed_failures() {
    let first = SkillDocument {
        text: "---\nname: explicit\ndescription: fixture\n---\nbody é\n".into(),
        fallback_name: "fallback".into(),
        display_location: Some("memory:first".into()),
    };
    let second = SkillDocument {
        text: "second\r\n".into(),
        fallback_name: "second".into(),
        display_location: None,
    };
    let source = MemorySkills(BTreeMap::from([
        (SkillKey("one".into()), first.clone()),
        (SkillKey("two".into()), second.clone()),
    ]));
    let seam: &dyn SkillSource = &source;
    for (key, expected) in [("one", first), ("two", second)] {
        assert_eq!(
            block_on(seam.load(SkillKey(key.into()), AbortSignal::new())).unwrap(),
            expected
        );
    }
    assert!(matches!(
        block_on(seam.load(SkillKey("missing".into()), AbortSignal::new())),
        Err(SkillLoadError::NotFound(_))
    ));
    let signal = AbortSignal::new();
    signal.abort();
    assert_eq!(
        block_on(seam.load(SkillKey("one".into()), signal)),
        Err(SkillLoadError::Cancelled)
    );
}
