//! Same public controller/receipt path in both arms; not native read parity.
use super::*;
use sawyer_runtime_interfaces::skills::{SkillDocument, SkillKey, SkillLoadError, SkillSource};
use sawyer_runtime_skills::{Access, Catalog};
use std::sync::atomic::{AtomicBool, Ordering};

struct Source {
    body_bytes: usize,
    opened: AtomicBool,
    abort_after_read: bool,
    sample: Mutex<test_allocations::Memory>,
}
impl SkillSource for Source {
    fn load(
        &self,
        key: SkillKey,
        signal: AbortSignal,
    ) -> BoxFuture<'_, Result<SkillDocument, SkillLoadError>> {
        Box::pin(async move {
            let text = if self.opened.load(Ordering::SeqCst) {
                "x".repeat(self.body_bytes)
            } else {
                format!("---\nname: skill-{}\ndescription: fixture\n---\n", key.0)
            };
            if self.opened.load(Ordering::SeqCst) {
                *self.sample.lock().unwrap() = test_allocations::current_memory();
                if self.abort_after_read {
                    signal.abort();
                }
            }
            Ok(SkillDocument {
                text,
                fallback_name: key.0,
                display_location: None,
            })
        })
    }
}
fn catalog(source: Arc<Source>, n: usize) -> Arc<Catalog> {
    Arc::new(
        block_on(Catalog::load(
            source,
            (0..n).map(|i| SkillKey(i.to_string())),
            AbortSignal::new(),
        ))
        .unwrap()
        .0,
    )
}
struct Control {
    catalog: Arc<Catalog>,
    limit: usize,
}
impl Tool for Control {
    fn definition(&self) -> ToolDefinition {
        ToolDefinition {
            name: "open_skill".into(),
            label: "Open skill".into(),
            description: include_str!("../../prompts/skill-open-description.md")
                .trim_end()
                .into(),
            parameters: json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false}),
        }
    }
    fn execute(&self, _: ToolInvocation, signal: AbortSignal) -> ToolEventStream<'_> {
        Box::pin(stream::once(async move {
            let loaded = self
                .catalog
                .open(&SkillKey("0".into()), Access::Model, signal)
                .await;
            let (text, error) = match loaded {
                Ok(body) if body.text.len() <= self.limit => (body.text, false),
                Ok(body) => {
                    let bytes = body.text.len();
                    drop(body);
                    (
                        format!(
                            "Skill is {bytes} bytes, exceeding the {}-byte limit.",
                            self.limit
                        ),
                        true,
                    )
                }
                Err(SkillLoadError::Cancelled) => ("skill load cancelled".into(), true),
                Err(_) => panic!("fixture source"),
            };
            ToolEvent::Complete(ToolCompletion::Known {
                output: ToolOutput::text(text),
                error,
            })
        }))
    }
}
struct ProviderDrop {
    replies: Mutex<VecDeque<AssistantMessage>>,
}
impl ApiProvider for ProviderDrop {
    fn api(&self) -> &str {
        "fixture"
    }
    fn stream(&self, _: &Model, _: &Context, _: StreamOptions) -> AssistantMessageEventStream {
        panic!("simple only")
    }
    fn stream_simple(
        &self,
        _: &Model,
        _: &Context,
        _: SimpleStreamOptions,
    ) -> AssistantMessageEventStream {
        // Do not retain a transcript. It would add a body cache to the benchmark.
        let message = self.replies.lock().unwrap().pop_front().unwrap();
        AssistantMessageEventStream::new(stream::iter([AssistantMessageEvent::Done {
            reason: message.stop_reason,
            message,
        }]))
    }
}
#[derive(Debug)]
struct Row {
    peak: i64,
    live: i64,
    read_live: i64,
    final_live: i64,
    agent_end_live: i64,
}
fn run(bytes: usize, limit: usize, real: bool, abort: bool) -> Row {
    let source = Arc::new(Source {
        body_bytes: bytes,
        opened: AtomicBool::new(false),
        abort_after_read: abort,
        sample: Mutex::new(Default::default()),
    });
    let catalog = catalog(source.clone(), 1);
    source.opened.store(true, Ordering::SeqCst);
    let mut call = answer(false, StopReason::ToolUse);
    call.content = vec![AssistantContent::ToolCall(ToolCall {
        id: "call".into(),
        name: "open_skill".into(),
        arguments: json!({"name":"skill-0"}),
        thought_signature: None,
    })];
    let mut s = setup(vec![]);
    s.config.model.provider = Arc::new(ProviderDrop {
        replies: Mutex::new(vec![call, answer(false, StopReason::Stop)].into()),
    });
    if real {
        s.config.skills = Some(SkillConfiguration {
            catalog: catalog.clone(),
            max_body_bytes: limit,
        });
    } else {
        s.config.tools.lists = lists(vec![
            (Arc::new(Echo(s.calls.clone())), ToolExecutionMode::Parallel),
            (
                Arc::new(Control {
                    catalog: catalog.clone(),
                    limit,
                }),
                ToolExecutionMode::Parallel,
            ),
        ]);
    }
    let mut final_live = 0;
    let mut agent_end_live = 0;
    let ((rt, memory), _calls) = test_allocations::count(|| {
        test_allocations::memory(|| {
            let rt = runtime(Limits::default());
            let mut events = Controller::new(s.config)
                .unwrap()
                .run_owned(rt.claim().unwrap());
            while let Some(event) = block_on(events.next()) {
                let final_event = matches!(&event, AgentEvent::ToolExecutionEnd { .. });
                let end = matches!(&event, AgentEvent::AgentEnd { .. });
                if let AgentEvent::ToolExecutionEnd {
                    is_error, result, ..
                } = &event
                {
                    assert_eq!(*is_error, abort || bytes > limit);
                    let sawyer_runtime_messages::InputContent::Text(text) = &result.content[0]
                    else {
                        panic!("text")
                    };
                    if *is_error {
                        assert!(text.text.len() < 128);
                    } else {
                        assert_eq!(text.text.len(), bytes);
                    }
                }
                assert!(!matches!(&event, AgentEvent::RunError { .. }));
                drop(event);
                if final_event {
                    final_live = test_allocations::current_memory().live;
                }
                if end {
                    agent_end_live = test_allocations::current_memory().live;
                }
            }
            rt
        })
    });
    assert!(!rt.snapshot_shared().unwrap().owner_active);
    assert!(rt.snapshot_shared().unwrap().tools.is_empty());
    let checkpoint = serde_json::to_string(&*rt.snapshot_shared().unwrap()).unwrap();
    if abort || bytes > limit {
        assert!(!checkpoint.contains(&"x".repeat(256)));
    }
    let read_live = source.sample.lock().unwrap().live;
    Row {
        peak: memory.peak,
        live: memory.live,
        read_live,
        final_live,
        agent_end_live,
    }
}

#[test]
fn skills_body_allocation_has_no_cache_beyond_the_generic_tool_path() {
    for abort in [false, true] {
        for bytes in [
            50 * 1024 - 1,
            50 * 1024,
            1024 * 1024,
            10 * 1024 * 1024,
            64 * 1024 * 1024,
        ] {
            let control = run(bytes, 50 * 1024, false, abort);
            let skills = run(bytes, 50 * 1024, true, abort);
            println!(
                "skill_body bytes={bytes} abort={abort} control={control:?} skills={skills:?}"
            );
            // Fixed catalog prompt/adapter overhead, not a fraction of body size.
            for (a, b) in [
                (skills.peak, control.peak),
                (skills.live, control.live),
                (skills.read_live, control.read_live),
                (skills.final_live, control.final_live),
                (skills.agent_end_live, control.agent_end_live),
            ] {
                assert!(a <= b + 16 * 1024, "payload-sized adapter cost: {a} vs {b}");
            }
            if abort || bytes > 50 * 1024 {
                assert!(skills.live < 64 * 1024, "refused body retained");
            }
        }
    }
}

#[test]
fn skills_catalog_metadata_retains_descriptors_and_one_block_not_document_bodies() {
    for n in [0, 64, 512] {
        let source = Arc::new(Source {
            body_bytes: 0,
            opened: AtomicBool::new(false),
            abort_after_read: false,
            sample: Mutex::new(Default::default()),
        });
        let ((captured, controller, replacement), memory) = test_allocations::memory(|| {
            let captured = catalog(source.clone(), n);
            let mut s = setup(vec![]);
            s.config.skills = Some(SkillConfiguration {
                catalog: captured.clone(),
                max_body_bytes: 50 * 1024,
            });
            let controller = Controller::new(s.config).unwrap();
            let replacement = catalog(source.clone(), n);
            (captured, controller, replacement)
        });
        println!(
            "skill_metadata descriptors={n} live={} peak={}",
            memory.live, memory.peak
        );
        assert_eq!(captured.entries().len(), n);
        assert_eq!(replacement.entries().len(), n);
        assert_eq!(Arc::strong_count(&captured), if n == 0 { 1 } else { 2 });
        // Two catalog vectors plus one rendered list for these fixed metadata
        // fields. This is a new adapter fixture, not a membench budget increase.
        assert!(memory.live <= 16 * 1024 + n as i64 * 1024);
        drop(controller);
        assert_eq!(Arc::strong_count(&captured), 1);
    }
}
