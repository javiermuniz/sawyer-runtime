//! Skill integration uses the public facade and the real owned runner.
use super::*;
use futures::channel::oneshot;
use sawyer_runtime_interfaces::skills::{SkillDocument, SkillKey, SkillLoadError, SkillSource};
use sawyer_runtime_messages::InputContent;
use sawyer_runtime_skills::{Access, Catalog};
use std::{
    collections::BTreeMap,
    sync::atomic::{AtomicUsize, Ordering},
};

#[derive(Default)]
pub(super) struct Source {
    docs: Mutex<BTreeMap<SkillKey, SkillDocument>>,
    calls: Mutex<Vec<SkillKey>>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
    failure: Mutex<Option<SkillLoadError>>,
    active: Arc<AtomicUsize>,
}
struct Active(Arc<AtomicUsize>);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}
impl SkillSource for Source {
    fn load(
        &self,
        key: SkillKey,
        _: AbortSignal,
    ) -> BoxFuture<'_, Result<SkillDocument, SkillLoadError>> {
        Box::pin(async move {
            self.calls.lock().unwrap().push(key.clone());
            let doc = self.docs.lock().unwrap().get(&key).cloned();
            let gate = self.gate.lock().unwrap().take();
            self.active.fetch_add(1, Ordering::SeqCst);
            let _active = Active(self.active.clone());
            if let Some(gate) = gate {
                let _ = gate.await;
            }
            if let Some(error) = self.failure.lock().unwrap().take() {
                return Err(error);
            }
            doc.ok_or(SkillLoadError::NotFound(key.0))
        })
    }
}
pub(super) fn source(entries: &[(&str, bool)]) -> (Arc<Source>, Arc<Catalog>) {
    let source = Arc::new(Source::default());
    for (i, (name, hidden)) in entries.iter().enumerate() {
        source.docs.lock().unwrap().insert(SkillKey(format!("key-{i}")), SkillDocument {
            text: format!("---\nname: {name}\ndescription: 'use < & >'\ndisable-model-invocation: {hidden}\n---\nBODY {name}"),
            fallback_name: name.to_string(), display_location: Some("not-a-key<&>".into()),
        });
    }
    let keys = source
        .docs
        .lock()
        .unwrap()
        .keys()
        .cloned()
        .collect::<Vec<_>>();
    let (catalog, _) = block_on(Catalog::load(source.clone(), keys, AbortSignal::new())).unwrap();
    (source, Arc::new(catalog))
}
pub(super) fn enable(s: &mut Setup, catalog: Arc<Catalog>, limit: usize) {
    s.config.skills = Some(SkillConfiguration {
        catalog,
        max_body_bytes: limit,
    });
}
fn open(arguments: Value) -> AssistantMessage {
    let mut message = answer(false, StopReason::ToolUse);
    message.content = vec![AssistantContent::ToolCall(ToolCall {
        id: "reused-call".into(),
        name: "open_skill".into(),
        arguments,
        thought_signature: None,
    })];
    message
}
fn outputs(events: &[AgentEvent]) -> Vec<(String, bool)> {
    events
        .iter()
        .filter_map(|e| match e {
            AgentEvent::ToolExecutionEnd {
                result, is_error, ..
            } => {
                assert_eq!(result.details, Value::Null);
                assert!(!result.terminate);
                let [InputContent::Text(text)] = result.content.as_slice() else {
                    panic!("one text block")
                };
                Some((text.text.clone(), *is_error))
            }
            _ => None,
        })
        .collect()
}
fn poll_wait(stream: &mut sawyer_runtime_host::AgentEventStream) -> Vec<AgentEvent> {
    let mut events = vec![];
    loop {
        match stream.next().now_or_never() {
            None => break,
            Some(Some(event)) => events.push(event),
            Some(None) => panic!("expected a pending source/model"),
        }
    }
    events
}
fn stored(runtime: &Runtime) -> String {
    serde_json::to_string(&*runtime.snapshot_shared().unwrap()).unwrap()
}

#[test]
fn skills_off_empty_and_hidden_preserve_request_and_collision_is_reserved() {
    let mut baseline = setup(vec![answer(false, StopReason::Stop)]);
    baseline.config.model.system = Arc::from("base\n\nunchanged");
    collect(
        Controller::new(baseline.config).unwrap(),
        &runtime(Limits::default()),
    );
    let reference = serde_json::to_value(&baseline.provider.requests.lock().unwrap()[0].1).unwrap();
    for entries in [vec![], vec![("hidden", true)]] {
        let (src, catalog) = source(&entries);
        let count = src.calls.lock().unwrap().len();
        let mut s = setup(vec![answer(false, StopReason::Stop)]);
        s.config.model.system = Arc::from("base\n\nunchanged");
        enable(&mut s, catalog.clone(), 1000);
        let controller = Controller::new(s.config).unwrap();
        assert_eq!(src.calls.lock().unwrap().len(), count);
        collect(controller, &runtime(Limits::default()));
        assert_eq!(
            serde_json::to_value(&s.provider.requests.lock().unwrap()[0].1).unwrap(),
            reference
        );
        assert_eq!(src.calls.lock().unwrap().len(), count);
        struct Collision;
        impl Tool for Collision {
            fn definition(&self) -> ToolDefinition {
                ToolDefinition {
                    name: "open_skill".into(),
                    label: "x".into(),
                    description: "x".into(),
                    parameters: json!({"type":"object"}),
                }
            }
            fn execute(&self, _: ToolInvocation, _: AbortSignal) -> ToolEventStream<'_> {
                panic!("construction only")
            }
        }
        let mut s = setup(vec![]);
        s.config.tools.lists = lists(vec![
            (Arc::new(Echo(s.calls.clone())), ToolExecutionMode::Parallel),
            (Arc::new(Collision), ToolExecutionMode::Parallel),
        ]);
        enable(&mut s, catalog, 0);
        assert!(
            matches!(Controller::new(s.config), Err(ConfigurationError::Catalog(CatalogError::DuplicateName(name))) if name=="open_skill")
        );
        assert_eq!(src.calls.lock().unwrap().len(), count);
        let mut s = setup(vec![]);
        s.config.tools.lists = lists(vec![
            (Arc::new(Echo(s.calls.clone())), ToolExecutionMode::Parallel),
            (Arc::new(Collision), ToolExecutionMode::Parallel),
        ]);
        assert!(Controller::new(s.config).is_ok());
    }
}

#[test]
fn visible_skills_use_one_escaped_block_and_name_never_resolves_a_location() {
    let (src, catalog) = source(&[("visible", false), ("hidden", true)]);
    for base in ["", "base"] {
        let mut s = setup(vec![
            open(json!({"name":"visible"})),
            answer(false, StopReason::Stop),
        ]);
        s.config.model.system = Arc::from(base);
        enable(&mut s, catalog.clone(), 4096);
        let before = src.calls.lock().unwrap().len();
        let events = collect(
            Controller::new(s.config).unwrap(),
            &runtime(Limits::default()),
        );
        assert_eq!(
            outputs(&events),
            vec![(
                src.docs.lock().unwrap()[&SkillKey("key-0".into())]
                    .text
                    .clone(),
                false
            )]
        );
        assert_eq!(src.calls.lock().unwrap().len(), before + 1);
        for (_, context, _) in s.provider.requests.lock().unwrap().iter() {
            let prompt = context.system_prompt.as_deref().unwrap();
            assert_eq!(prompt.matches("<available_skills>").count(), 1);
            assert!(prompt.contains("use &lt; &amp; &gt;"));
            assert!(prompt.contains("not-a-key&lt;&amp;&gt;"));
            assert!(!prompt.contains("hidden"));
            assert!(prompt.starts_with(if base.is_empty() {
                "The following"
            } else {
                "base\n\nThe following"
            }));
            let tools = context.tools.as_ref().unwrap();
            assert_eq!(
                tools.iter().map(|t| t.name.as_str()).collect::<Vec<_>>(),
                ["echo", "open_skill"]
            );
            assert_eq!(
                tools[1].parameters,
                sawyer_runtime_messages::call_description::model_parameters(
                    json!({"type":"object","properties":{"name":{"type":"string"}},"required":["name"],"additionalProperties":false})
                )
            );
        }
    }
    for name in ["hidden", "not-a-key<&>", "key-0", "missing", "{name}"] {
        let before = src.calls.lock().unwrap().len();
        let mut s = setup(vec![
            open(json!({"name":name})),
            answer(false, StopReason::Stop),
        ]);
        enable(&mut s, catalog.clone(), 4096);
        let events = collect(
            Controller::new(s.config).unwrap(),
            &runtime(Limits::default()),
        );
        assert_eq!(
            outputs(&events),
            vec![(format!("unknown skill: {name}"), true)]
        );
        assert_eq!(src.calls.lock().unwrap().len(), before);
    }
    assert!(
        block_on(catalog.open(&SkillKey("key-1".into()), Access::Host, AbortSignal::new())).is_ok()
    );
}

#[test]
fn fresh_opens_and_next_controller_use_selected_catalog_with_reused_call_ids() {
    let (src, catalog) = source(&[("first", false)]);
    let (other, replacement) = source(&[("second", false)]);
    let mut selected = catalog;
    let mut s = setup(vec![
        open(json!({"name":"first"})),
        open(json!({"name":"first"})),
        answer(false, StopReason::Stop),
    ]);
    enable(&mut s, selected.clone(), 4096);
    let controller = Controller::new(s.config).unwrap();
    selected = replacement;
    let runtime = runtime(Limits::default());
    let mut stream = controller.run_owned(runtime.claim().unwrap());
    let mut events = vec![];
    while let Some(event) = block_on(stream.next()) {
        if matches!(&event, AgentEvent::ToolExecutionEnd { .. }) {
            src.docs
                .lock()
                .unwrap()
                .get_mut(&SkillKey("key-0".into()))
                .unwrap()
                .text = "changed body".into();
        }
        events.push(event);
    }
    let out = outputs(&events);
    assert!(out[0].0.contains("BODY first"));
    assert_eq!(out[1], ("changed body".into(), false));
    assert_eq!(src.calls.lock().unwrap().len(), 3);
    assert_eq!(other.calls.lock().unwrap().len(), 1);
    for (_, context, _) in s.provider.requests.lock().unwrap().iter() {
        assert!(context
            .system_prompt
            .as_ref()
            .unwrap()
            .contains("<name>first</name>"));
        assert!(!context
            .system_prompt
            .as_ref()
            .unwrap()
            .contains("<name>second</name>"));
    }
    admit(&runtime, "next");
    let mut s = setup(vec![
        open(json!({"name":"second"})),
        answer(false, StopReason::Stop),
    ]);
    enable(&mut s, selected, 4096);
    let events = collect(Controller::new(s.config).unwrap(), &runtime);
    assert!(outputs(&events)[0].0.contains("BODY second"));
    assert_eq!(other.calls.lock().unwrap().len(), 2);
}

#[test]
fn late_body_after_abort_is_discarded_but_known_receipt_can_commit() {
    let (src, catalog) = source(&[("first", false)]);
    src.docs
        .lock()
        .unwrap()
        .get_mut(&SkillKey("key-0".into()))
        .unwrap()
        .text = "LATE_BODY_MARKER".into();
    let (send, recv) = oneshot::channel();
    *src.gate.lock().unwrap() = Some(recv);
    let mut s = setup(vec![
        open(json!({"name":"first"})),
        answer(false, StopReason::Stop),
    ]);
    let signal = s.config.tools.signal.clone();
    enable(&mut s, catalog, 0); // cancellation wins even over the size refusal
    let runtime = runtime(Limits::default());
    let mut stream = Controller::new(s.config)
        .unwrap()
        .run_owned(runtime.claim().unwrap());
    let mut events = poll_wait(&mut stream);
    assert_eq!(src.active.load(Ordering::SeqCst), 1);
    signal.abort();
    send.send(()).unwrap();
    events.extend(block_on(stream.collect::<Vec<_>>()));
    assert_eq!(
        outputs(&events),
        vec![("skill load cancelled".into(), true)]
    );
    assert!(!stored(&runtime).contains("LATE_BODY_MARKER"));
    assert!(stored(&runtime).contains("skill load cancelled"));
    assert_eq!(src.active.load(Ordering::SeqCst), 0);
    assert!(!runtime.snapshot_shared().unwrap().owner_active);
}

#[test]
fn owner_drop_discards_waiting_source_and_new_run_cannot_take_old_answer() {
    let (src, catalog) = source(&[("first", false)]);
    let (send, recv) = oneshot::channel();
    *src.gate.lock().unwrap() = Some(recv);
    let mut s = setup(vec![open(json!({"name":"first"}))]);
    enable(&mut s, catalog.clone(), 4096);
    let runtime = runtime(Limits::default());
    let mut stream = Controller::new(s.config)
        .unwrap()
        .run_owned(runtime.claim().unwrap());
    let events = poll_wait(&mut stream);
    assert!(outputs(&events).is_empty());
    assert_eq!(src.active.load(Ordering::SeqCst), 1);
    drop(stream);
    assert_eq!(src.active.load(Ordering::SeqCst), 0);
    assert!(send.send(()).is_err());
    let stopped = runtime.snapshot_shared().unwrap();
    assert!(!stopped.owner_active);
    assert!(!serde_json::to_string(&*stopped)
        .unwrap()
        .contains("BODY first"));
    // Recovering a dispatched open keeps uncertainty, never reloads it.
    let mut recovered = (*stopped).clone();
    recovered.recover().unwrap();
    assert!(recovered.tools.iter().any(|r| matches!(
        r.state,
        sawyer_runtime::checkpoint::ToolState::Uncertain { .. }
    )));
    let runtime = Runtime::open((*stopped).clone(), Box::new(MemoryStore)).unwrap();
    drop(stopped);
    runtime
        .admit(AdmittedControl {
            id: Id("cancel".into()),
            lane: Id("entry".into()),
            scope: "scope".into(),
            principal: "fixture".into(),
            kind: ControlKind::Cancel,
        })
        .unwrap();
    let mut finish = setup(vec![]);
    enable(&mut finish, catalog.clone(), 4096);
    let blocked = collect(Controller::new(finish.config).unwrap(), &runtime);
    assert!(blocked
        .iter()
        .any(|e| matches!(e, AgentEvent::ToolRecoveryRequired { .. })));
    assert_eq!(src.calls.lock().unwrap().len(), 2);
    // The host must explicitly reconcile the uncertain read; a later claim
    // does not silently retry it or consume the cancelled source future.
    runtime
        .transaction(|cp| {
            let dispatch = match &cp.tools[0].state {
                sawyer_runtime::checkpoint::ToolState::Uncertain { dispatch, .. } => {
                    dispatch.clone()
                }
                _ => panic!("uncertain read"),
            };
            cp.reconcile(
                &dispatch,
                ToolOutcome::Completed {
                    value: json!({"toolCallId":"reused-call","toolName":"open_skill",
                "content":[{"type":"text","text":"read interrupted"}],
                "details":null,"isError":true,"timestamp":123}),
                    error: true,
                    terminate: false,
                },
            )
        })
        .unwrap();
    let mut finish = setup(vec![]);
    enable(&mut finish, catalog.clone(), 4096);
    collect(Controller::new(finish.config).unwrap(), &runtime);
    admit(&runtime, "new-run");
    let mut next = setup(vec![
        open(json!({"name":"first"})),
        answer(false, StopReason::Stop),
    ]);
    enable(&mut next, catalog, 4096);
    let events = collect(Controller::new(next.config).unwrap(), &runtime);
    assert!(
        outputs(&events)
            .iter()
            .any(|(text, error)| text.contains("BODY first") && !error),
        "events={}",
        serde_json::to_string(&events).unwrap()
    );
    assert_eq!(src.calls.lock().unwrap().len(), 3);
}

#[test]
fn body_bound_uses_bytes_and_source_failures_remain_known_errors() {
    let (src, catalog) = source(&[("first", false)]);
    for (body, limit, expected) in [
        ("é", 2, None),
        (
            "é",
            1,
            Some("Skill is 2 bytes, exceeding the 1-byte limit."),
        ),
        ("", 0, None),
        (
            "x",
            0,
            Some("Skill is 1 bytes, exceeding the 0-byte limit."),
        ),
    ] {
        src.docs
            .lock()
            .unwrap()
            .get_mut(&SkillKey("key-0".into()))
            .unwrap()
            .text = body.into();
        let mut s = setup(vec![
            open(json!({"name":"first"})),
            answer(false, StopReason::Stop),
        ]);
        enable(&mut s, catalog.clone(), limit);
        let events = collect(
            Controller::new(s.config).unwrap(),
            &runtime(Limits::default()),
        );
        assert_eq!(
            outputs(&events),
            vec![(expected.unwrap_or(body).into(), expected.is_some())]
        );
    }
    for (error, text) in [
        (
            SkillLoadError::NotFound("PRIVATE_KEY".into()),
            "unknown skill: first",
        ),
        (
            SkillLoadError::Source("reason {reason}".into()),
            "skill source failed: reason {reason}",
        ),
        (SkillLoadError::Cancelled, "skill load cancelled"),
    ] {
        *src.failure.lock().unwrap() = Some(error);
        let mut s = setup(vec![
            open(json!({"name":"first"})),
            answer(false, StopReason::Stop),
        ]);
        enable(&mut s, catalog.clone(), 4096);
        let events = collect(
            Controller::new(s.config).unwrap(),
            &runtime(Limits::default()),
        );
        assert_eq!(outputs(&events), vec![(text.into(), true)]);
    }
}

struct Deny;
impl Authorizer for Deny {
    fn decide<'a>(
        &'a self,
        request: AuthorizationRequest<'a>,
    ) -> BoxFuture<'a, AuthorizationDecision> {
        assert_eq!(request.check.effect, ToolEffect::NonIdempotent);
        futures::future::ready(AuthorizationDecision::Deny("policy refusal".into())).boxed()
    }
}
#[test]
fn ordinary_policy_and_schema_refusals_load_no_body() {
    let (src, catalog) = source(&[("first", false)]);
    for arguments in [
        json!({"name":"first"}),
        json!({}),
        json!({"name":"first","extra":true}),
    ] {
        let mut s = setup(vec![open(arguments), answer(false, StopReason::Stop)]);
        s.config.authorization.authorizer = Arc::new(Deny);
        enable(&mut s, catalog.clone(), 4096);
        let events = collect(
            Controller::new(s.config).unwrap(),
            &runtime(Limits::default()),
        );
        assert!(outputs(&events).is_empty());
        assert_eq!(
            events
                .iter()
                .filter(|e| matches!(e, AgentEvent::ToolExecutionSkipped { is_error: true, .. }))
                .count(),
            1
        );
        assert_eq!(src.calls.lock().unwrap().len(), 1);
    }
}

#[test]
fn failed_storage_accepts_no_skill_body() {
    struct Fault(
        Arc<std::sync::atomic::AtomicBool>,
        Arc<Mutex<Option<Checkpoint>>>,
    );
    impl sawyer_runtime::store::Store for Fault {
        fn durability(&self) -> Durability {
            Durability::RestartSafe
        }
        fn commit(&mut self, cp: &Checkpoint) -> Result<(), Error> {
            if self.0.load(Ordering::SeqCst) {
                Err(Error::Storage("skill receipt refused".into()))
            } else {
                cp.validate()?;
                *self.1.lock().unwrap() = Some(cp.clone());
                Ok(())
            }
        }
    }
    let (src, catalog) = source(&[("first", false)]);
    let (send, recv) = oneshot::channel();
    *src.gate.lock().unwrap() = Some(recv);
    let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let persisted = Arc::new(Mutex::new(None));
    let runtime = Runtime::open(
        Checkpoint::new(
            Id("entry".into()),
            "scope".into(),
            vec![],
            Limits::default(),
        ),
        Box::new(Fault(fail.clone(), persisted.clone())),
    )
    .unwrap();
    let mut s = setup(vec![open(json!({"name":"first"}))]);
    enable(&mut s, catalog, 4096);
    let mut stream = Controller::new(s.config)
        .unwrap()
        .run_owned(runtime.claim().unwrap());
    let mut events = poll_wait(&mut stream);
    assert_eq!(src.active.load(Ordering::SeqCst), 1);
    fail.store(true, Ordering::SeqCst);
    send.send(()).unwrap();
    events.extend(block_on(stream.collect::<Vec<_>>()));
    assert!(outputs(&events).is_empty());
    assert!(events
        .iter()
        .any(|e| matches!(e, AgentEvent::RunError { .. })));
    assert!(runtime.snapshot_shared().is_err());
    assert!(!serde_json::to_string(&*persisted.lock().unwrap())
        .unwrap()
        .contains("BODY first"));
}

struct WaitingProvider {
    inner: Arc<Provider>,
    gate: Mutex<Option<oneshot::Receiver<()>>>,
}
impl ApiProvider for WaitingProvider {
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
        let mut stream = self.inner.stream_simple(model, context, options);
        let gate = self.gate.lock().unwrap().take();
        AssistantMessageEventStream::new(async_stream::stream! {
            if let Some(gate)=gate { let _=gate.await; }
            while let Some(event)=stream.next().await {yield event;}
        })
    }
}
#[test]
fn replacement_during_model_and_open_wait_cannot_change_captured_source() {
    for during_open in [false, true] {
        let (old, catalog) = source(&[("same", false)]);
        let (new, replacement) = source(&[("same", false)]);
        old.docs
            .lock()
            .unwrap()
            .get_mut(&SkillKey("key-0".into()))
            .unwrap()
            .text = "old source body".into();
        new.docs
            .lock()
            .unwrap()
            .get_mut(&SkillKey("key-0".into()))
            .unwrap()
            .text = "new source body".into();
        let mut selected = catalog;
        let mut s = setup(vec![
            open(json!({"name":"same"})),
            answer(false, StopReason::Stop),
        ]);
        enable(&mut s, selected.clone(), 4096);
        let (send, recv) = oneshot::channel();
        if during_open {
            *old.gate.lock().unwrap() = Some(recv);
        } else {
            s.config.model.provider = Arc::new(WaitingProvider {
                inner: s.provider.clone(),
                gate: Mutex::new(Some(recv)),
            });
        }
        let rt = runtime(Limits::default());
        let mut stream = Controller::new(s.config)
            .unwrap()
            .run_owned(rt.claim().unwrap());
        let mut events = poll_wait(&mut stream);
        assert_eq!(
            old.calls.lock().unwrap().len(),
            if during_open { 2 } else { 1 }
        );
        selected = replacement;
        send.send(()).unwrap();
        events.extend(block_on(stream.collect::<Vec<_>>()));
        assert_eq!(outputs(&events), vec![("old source body".into(), false)]);
        assert_eq!(new.calls.lock().unwrap().len(), 1);
        let mut s = setup(vec![
            open(json!({"name":"same"})),
            answer(false, StopReason::Stop),
        ]);
        enable(&mut s, selected, 4096);
        let events = collect(
            Controller::new(s.config).unwrap(),
            &runtime(Limits::default()),
        );
        assert_eq!(outputs(&events), vec![("new source body".into(), false)]);
    }
}

pub(super) fn visible_catalog() -> Arc<Catalog> {
    source(&[("visible", false)]).1
}

proptest::proptest! {
    #[test]
    fn prop_catalog_visibility_and_body_limit_match_direct_source(
        hidden in proptest::collection::vec(proptest::bool::ANY,0..12),
        body in proptest::prelude::any::<String>(), limit in 0usize..128,
    ) {
        let names=(0..hidden.len()).map(|i|format!("skill-{i}")).collect::<Vec<_>>();
        let descriptors=names.iter().zip(&hidden).map(|(n,h)|(n.as_str(),*h)).collect::<Vec<_>>();
        let (src,catalog)=source(&descriptors);
        let visible=hidden.iter().position(|h|!*h);
        let replies=if let Some(i)=visible {
            src.docs.lock().unwrap().get_mut(&SkillKey(format!("key-{i}"))).unwrap().text=body.clone();
            vec![open(json!({"name":names[i]})),answer(false,StopReason::Stop)]
        } else {vec![answer(false,StopReason::Stop)]};
        let mut s=setup(replies);enable(&mut s,catalog.clone(),limit);
        let events=collect(Controller::new(s.config).unwrap(),&runtime(Limits::default()));
        for (_,context,_) in s.provider.requests.lock().unwrap().iter() {
            let tool_present=context.tools.as_ref().unwrap().iter().any(|t|t.name=="open_skill");
            proptest::prop_assert_eq!(tool_present,visible.is_some());
            let prompt=context.system_prompt.as_ref().unwrap();
            for (name,is_hidden) in names.iter().zip(&hidden) {
                proptest::prop_assert_eq!(prompt.contains(&format!("<name>{name}</name>")),!*is_hidden);
            }
        }
        if let Some(i)=visible {
            let direct=block_on(catalog.open(&SkillKey(format!("key-{i}")),Access::Model,AbortSignal::new())).unwrap();
            let expected=if direct.text.len()<=limit {(direct.text,false)} else {(format!("Skill is {} bytes, exceeding the {limit}-byte limit.",direct.text.len()),true)};
            proptest::prop_assert_eq!(outputs(&events),vec![expected]);
            proptest::prop_assert_eq!(src.calls.lock().unwrap().len(),hidden.len()+2);
        } else {proptest::prop_assert!(outputs(&events).is_empty());}
    }
}

#[test]
fn dropping_a_waiting_large_open_releases_its_only_loaded_body() {
    for bytes in [1024 * 1024, 10 * 1024 * 1024, 64 * 1024 * 1024] {
        let (src, catalog) = source(&[("first", false)]);
        src.docs
            .lock()
            .unwrap()
            .get_mut(&SkillKey("key-0".into()))
            .unwrap()
            .text = "x".repeat(bytes);
        let (send, recv) = oneshot::channel();
        *src.gate.lock().unwrap() = Some(recv);
        let mut s = setup(vec![open(json!({"name":"first"}))]);
        enable(&mut s, catalog, 50 * 1024);
        let rt = runtime(Limits::default());
        let ((loaded, after_drop), memory) = test_allocations::memory(|| {
            let mut stream = Controller::new(s.config)
                .unwrap()
                .run_owned(rt.claim().unwrap());
            drop(poll_wait(&mut stream));
            assert_eq!(src.active.load(Ordering::SeqCst), 1);
            let loaded = test_allocations::current_memory().live;
            drop(stream);
            (loaded, test_allocations::current_memory().live)
        });
        println!(
            "skill_drop bytes={bytes} loaded={loaded} after_drop={after_drop} peak={}",
            memory.peak
        );
        assert!(loaded - after_drop >= bytes as i64);
        assert!(after_drop < 64 * 1024);
        assert!(memory.peak < bytes as i64 + 128 * 1024);
        assert_eq!(src.active.load(Ordering::SeqCst), 0);
        assert!(send.send(()).is_err());
        assert!(!rt.snapshot_shared().unwrap().owner_active);
    }
}
