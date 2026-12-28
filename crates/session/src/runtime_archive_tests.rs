use super::*;
use crate::runtime_adapter::encode;
use proptest::prelude::*;
use sawyer_runtime::{
    checkpoint::Effect,
    conformance::calls,
    store::{MemoryStore, Runtime},
};
use serde_json::json;

fn message(id: &str, text: &str) -> Message {
    let original: sawyer_runtime_messages::Message = serde_json::from_value(json!({
        "role":"user", "timestamp":123, "content":text,
    }))
    .unwrap();
    encode(Id(id.into()), &original).unwrap()
}
fn assistant(id: &str, text: &str) -> Message {
    encode(
        Id(id.into()),
        &sawyer_runtime_messages::Message::Assistant(sawyer_runtime_messages::AssistantMessage {
            content: vec![sawyer_runtime_messages::AssistantContent::Text(
                sawyer_runtime_messages::TextContent {
                    text: text.into(),
                    text_signature: None,
                },
            )],
            api: "faux".into(),
            provider: "faux".into(),
            model: "faux-1".into(),
            stop_reason: sawyer_runtime_messages::StopReason::Stop,
            ..Default::default()
        }),
    )
    .unwrap()
}
fn initial(messages: Vec<Message>) -> Checkpoint {
    Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        messages,
        Limits::default(),
    )
}

#[test]
fn fork_rebind_shares_branch_payload_without_decoding_and_refuses_collision() {
    let mut cp = initial(vec![message("first", "archive text")]);
    let edit = prepare(&cp, "operator").unwrap();
    cp.edit(edit, Durability::Volatile).unwrap();
    let source_lane = cp.lane.clone();
    let old_key = index(&cp).unwrap().branches[0].namespace.clone();
    let old_record = cp.host.as_object().unwrap().records()[&old_key].clone();
    cp.lane = Id("destination".into());
    let target = namespace(&cp.lane, 0);
    let mut collision = cp.clone();
    *collision.host.inline_mut(&target).unwrap() = json!("must not overwrite");
    let before = serde_json::to_vec(&collision).unwrap();
    assert_eq!(
        rebind_for_fork(&mut collision, &source_lane),
        Err(ArchiveError::NamespaceCollision(target.clone()))
    );
    assert_eq!(serde_json::to_vec(&collision).unwrap(), before);
    BRANCH_DECODES.with(|n| n.set(0));
    rebind_for_fork(&mut cp, &source_lane).unwrap();
    BRANCH_DECODES.with(|n| assert_eq!(n.get(), 0));
    let record = &cp.host.as_object().unwrap().records()[&target];
    assert!(old_record.ptr_eq(record));
    assert_eq!(&old_record, record);
    assert!(!cp
        .host
        .as_object()
        .unwrap()
        .records()
        .contains_key(&old_key));
    validate_index(&cp).unwrap();
}
fn branch(cp: &Checkpoint) -> Branch {
    let edit = prepare(cp, "operator").unwrap();
    Branch::decode(
        &edit
            .host
            .read_text(&namespace(&cp.lane, cp.epoch))
            .unwrap()
            .unwrap(),
    )
    .unwrap()
}
fn clear(runtime: &Runtime) {
    runtime
        .transaction(|cp| {
            let request = prepare(cp, "operator")?;
            cp.edit(request, Durability::Volatile)
        })
        .unwrap();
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
fn custom(id: &str, parent: Option<&str>) -> SessionEntry {
    SessionEntry::Custom {
        id: id.into(),
        parent_id: parent.map(str::to_owned),
        timestamp: "original timestamp".into(),
        custom_type: "fixture".into(),
        data: Some(json!({"opaque":true})),
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_complete_wire_messages_survive(text in ".{0,256}", signature in ".{0,80}", role in 0u8..4, original in any::<bool>()) {
        let native = match role {
            0 => serde_json::json!({"role":"user","timestamp":0,"content":text}),
            1 => serde_json::json!({"role":"user","timestamp":0,"content":[{"type":"text","text":text,"textSignature":signature},{"type":"image","mimeType":"image/png","data":signature}]}),
            2 => {
                let a = sawyer_runtime_messages::AssistantMessage { content: vec![sawyer_runtime_messages::AssistantContent::Text(sawyer_runtime_messages::TextContent { text:text.clone(),text_signature:Some(signature.clone()) }),
                    sawyer_runtime_messages::AssistantContent::Thinking(sawyer_runtime_messages::ThinkingContent {thinking:text.clone(),thinking_signature:Some(signature.clone()),redacted:Some(true)}),
                    sawyer_runtime_messages::AssistantContent::ToolCall(sawyer_runtime_messages::ToolCall {id:"call".into(),name:"tool".into(),arguments:json!({"opaque":text}),thought_signature:Some(signature.clone())})],
                responses_replay:Some(Box::new(sawyer_runtime_messages::types::ResponsesReplay {version:1,endpoint:"responses".into(),items:vec![json!({"encrypted":signature,"nested":[null,{"extension":text}]})]})), ..Default::default() };
                serde_json::to_value(sawyer_runtime_messages::Message::Assistant(a)).unwrap()
            },
            _ => serde_json::json!({"role":"toolResult","toolCallId":"call","toolName":"tool","content":[{"type":"text","text":text}],"details":{"opaque":signature},"isError":true,"timestamp":0}),
        };
        let m = encode(Id("reused".into()), &serde_json::from_value(native).unwrap()).unwrap();
        let mut messages = vec![m.clone()];
        if original { messages.push(assistant("typed", &text)); }
        let cp = initial(messages.clone());
        let b = branch(&cp);
        prop_assert_eq!(&b.messages, &messages);
        let bytes = b.encode().unwrap();
        prop_assert_eq!(Branch::decode(&bytes).unwrap(), b.clone());
        prop_assert_eq!(bytes, b.encode().unwrap());
        let mut bad = b;
        bad.version += 1;
        prop_assert!(matches!(Branch::decode(&serde_json::to_string(&bad).unwrap()), Err(ArchiveError::UnsupportedVersion(_))));
    }

    #[test]
    fn prop_tree_is_one_interleaved_chain(count in 1usize..12, positions in prop::collection::vec(0usize..12,0..15)) {
        let messages: Records<_> = (0..count).map(|i| message("same", &i.to_string())).collect::<Vec<_>>().into();
        let mut positions: Vec<_> = positions.into_iter().map(|i| i % (count + 1)).collect();
        positions.sort();
        let tree = TreeMetadata { records:positions.iter().map(|p| PlacedEntry { parent: RecordParent::Source, before_message:*p, entry:custom("same",None) }).collect(), ..Default::default() };
        let nodes = project_tree(&messages, &tree, BranchIdentity::Active).unwrap();
        prop_assert_eq!(nodes.len(), count + positions.len());
        let mut expected = Vec::new();
        for i in 0..=count {
            expected.extend(positions.iter().filter(|p| **p == i).map(|_| false));
            if i < count { expected.push(true); }
        }
        for (ordinal, (node, is_message)) in nodes.iter().zip(expected).enumerate() {
            prop_assert_eq!(node.id.ordinal, ordinal);
            prop_assert_eq!(node.source_id, "same");
            prop_assert_eq!(matches!(node.entry, TreeEntry::Message(_)), is_message);
            if is_message && ordinal > 0 { prop_assert_eq!(&node.parent, &TreeParent::Chain(nodes[ordinal-1].id.clone())); }
            if !is_message { prop_assert_eq!(&node.parent, &TreeParent::Source(None)); }
        }
        prop_assert_eq!(nodes.last().unwrap().id.ordinal, count + positions.len() - 1);
    }

    #[test]
    fn prop_pending_membership_order_and_excluded_canaries(flags in prop::array::uniform8((any::<bool>(), any::<bool>()))) {
        let mut cp = initial(vec![message("applied", "required applied text")]);
        let mut expected = vec![];
        for (i, (applied, closed)) in flags.into_iter().enumerate() {
            let is_user = i < 2;
            let text = if is_user && !applied && !closed { "REQUIRED_PENDING" } else { "FORBIDDEN_CONTROL_BODY" };
            let kind = match i {
                0 => ControlKind::Steer(message("duplicate-message",text).into()),
                1 => ControlKind::FollowUp(message("duplicate-message",text).into()),
                2 => ControlKind::Observation(sawyer_runtime::input::external(Id("mail".into()),"agent".into(),text.into()).into()),
                3 => ControlKind::Retry(json!({"secret":"FORBIDDEN_RETRY"})),
                4 => ControlKind::Erased(ControlClass::Steer),
                5 => ControlKind::Pause, 6 => ControlKind::Resume, _ => ControlKind::Cancel,
            };
            let id = Id(format!("c{i}"));
            if is_user && !applied && !closed { expected.push((id.clone(),i as u64+1)); }
            cp.controls.push(ControlRecord { barrier_epoch: None, run_bound: false, id, sequence:i as u64+1, admission_run:0, run:0, applied, closed:closed || i==4, kind, principal:"operator".into(), scope:"scope".into() });
        }
        cp.next_control=8;
        let request=prepare(&cp,"operator").unwrap();
        let bytes=&request.host.read_text(&namespace(&cp.lane,cp.epoch)).unwrap().unwrap();
        prop_assert!(!bytes.contains("FORBIDDEN_"));
        let b=Branch::decode(bytes).unwrap();
        prop_assert_eq!(b.pending_inputs.iter().map(|p| (p.id.clone(),p.sequence)).collect::<Vec<_>>(),expected.clone());
        let EditKind::Clear { sealed_inputs, .. }=&request.kind else { unreachable!() };
        prop_assert_eq!(sealed_inputs,&expected.into_iter().map(|(id,_)| id).collect::<Vec<_>>());
        prop_assert_eq!(&b.messages,&cp.messages);
        prop_assert!(cp.edit(request,Durability::Volatile).is_ok());
    }

    #[test]
    fn prop_durable_context_ignores_request_cache(cut in 0usize..8, summary in ".{1,60}", pinned in ".{1,60}") {
        let mut cp = initial((0..8).map(|i| message(&i.to_string(),&format!("source-{i}"))).collect());
        cp.configure_context(vec![message("pinned",&pinned)],1).unwrap();
        let context=cp.context.as_mut().unwrap();
        context.frontier=8;
        context.durable.cut=cut;
        context.durable.summary=vec![message("summary",&summary)].into();
        context.view=context.durable.clone();
        context.view.cut=8;
        context.view.kind=sawyer_runtime::context::ViewKind::RequestOnly;
        context.model_request=vec![message("cache","FORBIDDEN_REQUEST_CACHE")].into();
        context.prepared=true;
        let mut expected=vec![message("pinned",&pinned),message("summary",&summary)];
        expected.extend((cut..8).map(|i| message(&i.to_string(),&format!("source-{i}"))));
        let b=branch(&cp);
        prop_assert_eq!(b.durable_context().unwrap().to_vec(),expected);
        prop_assert!(!b.encode().unwrap().contains("FORBIDDEN_REQUEST_CACHE"));
        prop_assert_eq!(&b.context.as_ref().unwrap().view,&cp.context.as_ref().unwrap().view);
    }

    #[test]
    fn prop_empty_clear_ignores_settings(model in ".{1,80}", thinking in prop::option::of(".{0,30}"), tools in prop::collection::vec(".{1,20}",0..8)) {
        let mut cp=initial(vec![]);
        *cp.host.inline_mut(SETTINGS).unwrap()=json!({"model":model,"thinking":thinking,"tools":tools});
        let request=prepare(&cp,"operator").unwrap();
        prop_assert_eq!(&request.host,&cp.host);
        prop_assert!(!cp.edit(request,Durability::Volatile).unwrap().changed);
        prop_assert!(index(&cp).unwrap().branches.is_empty());
    }

    #[test]
    fn prop_invalid_positions_and_input_boundaries_refuse(length in 1usize..20, extra in 0usize..20) {
        let cp=initial((0..length).map(|_|message("duplicate","text")).collect());
        let b=branch(&cp);
        let mut invalids=vec![];
        let mut bad=b.clone();bad.tree.parents.insert(length+extra,None);invalids.push(bad);
        let mut bad=b.clone();bad.tree.timestamps.insert(length+extra,"time".into());invalids.push(bad);
        let mut bad=b.clone();bad.tree.records.push(PlacedEntry { parent: RecordParent::Source, before_message:length+extra+1,entry:custom("r",None) });invalids.push(bad);
        let mut bad=b.clone();bad.input_turns=vec![length+extra];invalids.push(bad);
        let mut bad=b;bad.input_turns=vec![0,0];invalids.push(bad);
        for bad in invalids {
            prop_assert!(Branch::decode(&serde_json::to_string(&bad).unwrap()).is_err());
            prop_assert!(bad.encode().is_err());
        }
    }

    #[test]
    fn prop_real_kernel_sequences_at_rest_always_prepare_and_clear(actions in prop::collection::vec((0u8..5,any::<bool>()),0..8)) {
        use sawyer_runtime::policy::{ExecutionPolicy,SuccessorPolicy,UnknownOutcomePolicy};
        let mut cp=initial(vec![]);
        cp.configure_execution_policy(ExecutionPolicy {successor:SuccessorPolicy {fresh_budget:true,unknown_outcome:UnknownOutcomePolicy::RequireNewMessage},..Default::default()}).unwrap();
        let mut runtime=Runtime::open(cp,Box::new(MemoryStore)).unwrap();
        let mut sealed=0;
        for (i,(action,clear_now)) in actions.into_iter().enumerate() {
            runtime=run_generated_turn(runtime,i,action);
            let before=runtime.snapshot().unwrap();
            prop_assert!(!before.owner_active);
            prop_assert!(matches!(before.phase,sawyer_runtime::checkpoint::Phase::Terminal(_)));
            let request=prepare(&before,"operator").unwrap();
            let b=Branch::decode(&request.host.read_text(&namespace(&before.lane,before.epoch)).unwrap().unwrap()).unwrap();
            prop_assert_eq!(&b.messages,&before.messages);
            if clear_now {
                runtime.transaction(|cp|cp.edit(request,Durability::Volatile)).unwrap();
                sealed+=1;
                let after=runtime.snapshot().unwrap();
                prop_assert!(after.messages.is_empty());
                prop_assert_eq!(index(&after).unwrap().branches.len(),sealed);
            }
        }
        clear(&runtime);
    }

    #[test]
    fn prop_kept_prefix_is_immutable_across_appends_and_independent_decodes(count in 1usize..5, text in ".{0,128}") {
        let runtime=Runtime::open(initial(vec![]),Box::new(MemoryStore)).unwrap();
        for i in 0..count {
            runtime.admit(control(&format!("kept-{i}"),ControlKind::FollowUp(message("duplicate",&text).into()))).unwrap();clear(&runtime);
        }
        let before=runtime.snapshot().unwrap();
        runtime.admit(control("next",ControlKind::FollowUp(message("duplicate","next").into()))).unwrap();clear(&runtime);
        let after=runtime.snapshot().unwrap();
        prop_assert!(validate_commit(Some(&before),&after).is_ok());
        let independent:Checkpoint=serde_json::from_str(&serde_json::to_string(&after).unwrap()).unwrap();
        prop_assert!(validate_commit(Some(&before),&independent).is_ok());
        let key=index(&before).unwrap().branches[0].namespace.clone();
        let mut changed=independent.clone();*changed.host.inline_mut(&key).unwrap()=json!(format!("{}\n",&changed.host.read_text(&key).unwrap().unwrap()));
        prop_assert!(validate_commit(Some(&before),&changed).is_err());
        let mut removed=independent.clone();removed.host.as_object_mut().unwrap().remove(&key);
        let mut entries=index(&removed).unwrap();entries.branches.remove(0);*removed.host.inline_mut(INDEX).unwrap()=serde_json::to_value(entries).unwrap();
        prop_assert!(validate_commit(Some(&before),&removed).is_err());
        let mut changed_index=independent;let mut entries=index(&changed_index).unwrap();entries.branches[0].pending_inputs+=1;
        *changed_index.host.inline_mut(INDEX).unwrap()=serde_json::to_value(entries).unwrap();
        prop_assert!(validate_commit(Some(&before),&changed_index).is_err());
    }
}

fn run_generated_turn(mut runtime: Runtime, i: usize, action: u8) -> Runtime {
    runtime
        .admit(control(
            &format!("input-{i}"),
            ControlKind::FollowUp(message("duplicate", "prompt").into()),
        ))
        .unwrap();
    let mut owner = runtime.claim().unwrap();
    assert!(owner.start_successor().unwrap());
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    match action {
        0 | 1 => {
            if action == 1 {
                runtime
                    .admit(control(
                        &format!("steer-{i}"),
                        ControlKind::Steer(message("duplicate", "steer").into()),
                    ))
                    .unwrap();
            }
            let response = assistant("duplicate", "answer");
            runtime
                .transaction(|cp| {
                    cp.model_result(
                        &operation,
                        ModelResult {
                            message: response,
                            truncated: false,
                            usage: json!({}),
                        },
                    )
                })
                .unwrap();
        }
        2 => {
            let partial = assistant("duplicate", "partial");
            let effect = runtime
                .transaction(|cp| {
                    cp.model_failure(
                        &operation,
                        ModelFailure {
                            message: "failure".into(),
                            transient: true,
                            output_started: true,
                            partial: Some(partial),
                            reset_supported: false,
                            retry_after_ms: 0,
                        },
                    )
                })
                .unwrap();
            let Some(Effect::ResolveStream { operation, .. }) = effect else {
                panic!("keep")
            };
            runtime
                .transaction(|cp| cp.stream_resolved(&operation))
                .unwrap();
            runtime
                .admit(control(&format!("cancel-{i}"), ControlKind::Cancel))
                .unwrap();
        }
        _ => {
            let call = Call {
                id: Id(format!("call-{i}")),
                name: "write".into(),
                arguments: Arguments::Complete(json!({"value":i})),
                metadata: [("thought_signature".into(), Value::Null)].into(),
            };
            runtime
                .transaction(|cp| {
                    cp.model_result(
                        &operation,
                        ModelResult {
                            message: Message {
                                id: Id("duplicate".into()),
                                role: Role::Assistant,
                                content: vec![Content::ToolCall(call)],
                                metadata: Default::default(),
                            },
                            truncated: false,
                            usage: json!({}),
                        },
                    )
                })
                .unwrap();
            let dispatch = authorize(&owner, &runtime);
            if action == 3 {
                runtime
                    .transaction(|cp| {
                        cp.tool_result(
                            &dispatch,
                            ToolOutcome::Completed {
                                value: json!("saved"),
                                error: false,
                                terminate: false,
                            },
                        )
                    })
                    .unwrap();
            } else {
                // Actual recovery of an in-flight execution, not a hand-made
                // Uncertain record. The old owner cannot execute after reopen.
                drop(owner);
                let snapshot = runtime.snapshot().unwrap();
                drop(runtime);
                runtime = Runtime::open(snapshot, Box::new(MemoryStore)).unwrap();
                owner = runtime.claim().unwrap();
                runtime
                    .admit(control(&format!("cancel-{i}"), ControlKind::Cancel))
                    .unwrap();
            }
        }
    }
    // Finish genuine continuation effects, with a strict test bound. No state
    // fields are patched to manufacture an at-rest checkpoint.
    for _ in 0..4 {
        match owner.advance().unwrap() {
            Effect::Finished(_) => {
                drop(owner);
                return runtime;
            }
            Effect::Model { operation, .. } => {
                let response = assistant("duplicate", "done");
                runtime
                    .transaction(|cp| {
                        cp.model_result(
                            &operation,
                            ModelResult {
                                message: response,
                                truncated: false,
                                usage: json!({}),
                            },
                        )
                    })
                    .unwrap();
            }
            other => panic!("unexpected generated effect {other:?}"),
        }
    }
    panic!("generated fixture did not close");
}

#[test]
fn duplicate_source_ids_survive_real_run_clear_run() {
    let runtime = Runtime::open(initial(vec![]), Box::new(MemoryStore)).unwrap();
    for turn in 0..2 {
        runtime
            .admit(control(
                &format!("input-{turn}"),
                ControlKind::FollowUp(message("same", "prompt").into()),
            ))
            .unwrap();
        let mut owner = runtime.claim().unwrap();
        assert!(owner.start_successor().unwrap());
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("model")
        };
        let response = assistant("same", "answer");
        runtime
            .transaction(|cp| {
                cp.model_result(
                    &operation,
                    ModelResult {
                        message: response,
                        truncated: false,
                        usage: json!({}),
                    },
                )
            })
            .unwrap();
        assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
        drop(owner);
        let before = runtime.snapshot().unwrap();
        let active = project_tree(
            &before.messages,
            &TreeMetadata::default(),
            BranchIdentity::Active,
        )
        .unwrap()
        .into_iter()
        .map(|n| n.id)
        .collect::<Vec<_>>();
        assert_eq!(active.len(), 2);
        clear(&runtime);
        let after = runtime.snapshot().unwrap();
        let key = namespace(&before.lane, before.epoch);
        let archived = Branch::decode(&after.host.read_text(&key).unwrap().unwrap()).unwrap();
        assert_eq!(archived.messages, before.messages);
        let nodes = project_tree(
            &archived.messages,
            &archived.tree,
            BranchIdentity::Archive(key),
        )
        .unwrap();
        assert_eq!(
            nodes.iter().map(|n| n.source_id).collect::<Vec<_>>(),
            ["same", "same"]
        );
        assert_ne!(nodes[0].id, nodes[1].id);
        assert_eq!(nodes[1].parent, TreeParent::Chain(nodes[0].id.clone()));
        assert!(nodes.iter().all(|n| !active.contains(&n.id)));
    }
    let cp = runtime.snapshot().unwrap();
    let mut all = BTreeSet::new();
    for b in index(&cp).unwrap().branches {
        let archived = Branch::decode(&cp.host.read_text(&b.namespace).unwrap().unwrap()).unwrap();
        for node in project_tree(
            &archived.messages,
            &archived.tree,
            BranchIdentity::Archive(b.namespace),
        )
        .unwrap()
        {
            assert!(all.insert(node.id));
        }
    }
    assert_eq!(all.len(), 4);
}

#[test]
fn settings_records_empty_marker_and_absent_timestamp() {
    let mut cp = initial(vec![]);
    *cp.host.inline_mut(TREE).unwrap() = serde_json::to_value(TreeMetadata {
        records: vec![PlacedEntry {
            parent: RecordParent::Source,
            before_message: 0,
            entry: custom("record", None),
        }],
        ..Default::default()
    })
    .unwrap();
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    clear(&runtime);
    let once = runtime.snapshot().unwrap();
    assert_eq!(index(&once).unwrap().branches[0].leaf_ordinal, Some(0));
    clear(&runtime);
    assert_eq!(runtime.snapshot().unwrap(), once);
    let mut m = message("no-time", "text");
    m.metadata.clear();
    let messages = vec![m].into();
    let tree = TreeMetadata::default();
    let nodes = project_tree(&messages, &tree, BranchIdentity::Active).unwrap();
    assert_eq!(nodes[0].timestamp, None);
}

#[test]
fn malformed_metadata_and_collisions_refuse_without_mutation() {
    let original = initial(vec![message("m", "text")]);
    let mut bads = vec![];
    for tree in [
        TreeMetadata {
            timestamps: [(1, "bad".into())].into(),
            ..Default::default()
        },
        TreeMetadata {
            parents: [(1, None)].into(),
            ..Default::default()
        },
        TreeMetadata {
            records: vec![PlacedEntry {
                parent: RecordParent::Source,
                before_message: 2,
                entry: custom("r", None),
            }],
            ..Default::default()
        },
    ] {
        let mut cp = original.clone();
        *cp.host.inline_mut(TREE).unwrap() = serde_json::to_value(tree).unwrap();
        bads.push(cp);
    }
    let mut collision = original.clone();
    *collision
        .host
        .inline_mut(&namespace(&collision.lane, collision.epoch))
        .unwrap() = json!("collision");
    bads.push(collision);
    for cp in bads {
        let runtime = Runtime::open(cp.clone(), Box::new(MemoryStore)).unwrap();
        assert!(runtime
            .transaction(|state| {
                let edit = prepare(state, "operator")?;
                state.edit(edit, Durability::Volatile)
            })
            .is_err());
        assert_eq!(runtime.snapshot().unwrap(), cp);
    }
}

#[test]
fn real_interruption_preserves_raw_and_safe_output_including_invisible_partial() {
    for visible in [false, true] {
        let cp = Checkpoint::new(
            Id("lane".into()),
            "scope".into(),
            vec![message("input", "prompt")],
            Limits::default(),
        );
        let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
        let owner = runtime.claim().unwrap();
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("model")
        };
        let native = sawyer_runtime_messages::Message::Assistant(
            sawyer_runtime_messages::AssistantMessage {
                content: vec![
                    sawyer_runtime_messages::AssistantContent::Text(
                        sawyer_runtime_messages::TextContent {
                            text: if visible { "visible" } else { " \n" }.into(),
                            text_signature: None,
                        },
                    ),
                    sawyer_runtime_messages::AssistantContent::ToolCall(
                        sawyer_runtime_messages::ToolCall {
                            id: "unfinished".into(),
                            name: "write".into(),
                            arguments: json!({}),
                            thought_signature: None,
                        },
                    ),
                ],
                responses_replay: Some(Box::new(sawyer_runtime_messages::types::ResponsesReplay {
                    version: 1,
                    endpoint: "responses".into(),
                    items: vec![json!({"encrypted":"REQUIRED_REPLAY"})],
                })),
                stop_reason: sawyer_runtime_messages::StopReason::Aborted,
                ..Default::default()
            },
        );
        let mut raw = encode(Id("raw".into()), &native).unwrap();
        raw.metadata.insert(
            sawyer_runtime_host::codec::INTERRUPTED_TOOL_ARGUMENTS.into(),
            json!({"1":"{REQUIRED_RAW"}),
        );
        let effect = runtime
            .transaction(|cp| {
                cp.model_failure(
                    &operation,
                    ModelFailure {
                        message: "interrupted".into(),
                        transient: true,
                        output_started: true,
                        partial: Some(raw.clone()),
                        reset_supported: false,
                        retry_after_ms: 0,
                    },
                )
            })
            .unwrap();
        let Some(Effect::ResolveStream {
            operation: resolution,
            ..
        }) = effect
        else {
            panic!("keep")
        };
        runtime
            .transaction(|cp| cp.stream_resolved(&resolution))
            .unwrap();
        let pending = runtime.snapshot().unwrap();
        let b = branch(&pending);
        assert_eq!(b.interrupted[0].message, raw);
        assert_eq!(b.pending_interruption, pending.pending_interruption);
        assert_eq!(
            b.pending_interruption.as_ref().unwrap().message.is_some(),
            visible
        );
        let request = prepare(&pending, "operator").unwrap();
        assert!(matches!(
            runtime.transaction(|cp| cp.edit(request, Durability::Volatile)),
            Err(Error::Busy)
        ));
        runtime
            .admit(control(
                "steer",
                ControlKind::Steer(message("steer", "new direction").into()),
            ))
            .unwrap();
        let Effect::Model { operation, .. } = owner.advance().unwrap() else {
            panic!("next model")
        };
        let answer = assistant("answer", "done");
        runtime
            .transaction(|cp| {
                cp.model_result(
                    &operation,
                    ModelResult {
                        message: answer,
                        truncated: false,
                        usage: json!({}),
                    },
                )
            })
            .unwrap();
        assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
        drop(owner);
        let before = runtime.snapshot().unwrap();
        clear(&runtime);
        let after = runtime.snapshot().unwrap();
        let b = Branch::decode(
            &after
                .host
                .read_text(&namespace(&before.lane, before.epoch))
                .unwrap()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(b.messages, before.messages);
        assert_eq!(b.interrupted[0].message, raw);
        assert!(b.messages.iter().any(|m| m.id.0 == "steer"));
        assert_eq!(
            b.messages
                .iter()
                .any(sawyer_runtime::interrupted::is_interrupted),
            visible
        );
    }
}

fn authorize(owner: &sawyer_runtime::store::Owner, runtime: &Runtime) -> Dispatch {
    calls::run_with(&mut (runtime, owner), |effect| Grant {
        host: json!({"capability":"FORBIDDEN_AUTHORIZATION"}),
        ..calls::grant(effect, EffectClass::NonIdempotent, false)
    })
}

#[test]
fn a_sealed_branch_names_a_nested_call_with_an_unknown_result() {
    // edits.qnt: `PreservedExactly` from `initNestedUnknown`. The old rule is
    // the fault `edits_drop_nested_seal`.
    let cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    let script = Call {
        id: Id("script".into()),
        name: "run_code".into(),
        arguments: Arguments::Complete(json!({"code":"write"})),
        metadata: [("thought_signature".into(), json!("signature"))].into(),
    };
    let mut steps = (&runtime, &owner);
    calls::model_calls(&mut steps, &operation, "batch", [script.clone()]);
    let parent = authorize(&owner, &runtime);
    runtime
        .transaction(|cp| {
            cp.nest_call(
                &parent,
                "write".into(),
                Arguments::Complete(json!({"path":"NESTED_ARGUMENTS"})),
            )
        })
        .unwrap();
    let nested = authorize(&owner, &runtime);
    calls::lose_nested(&mut steps, &parent, &nested, "NESTED_UNKNOWN_REASON");
    runtime
        .admit(control("cancel", ControlKind::Cancel))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
    drop(owner);
    let closed = runtime.snapshot().unwrap();
    assert!(has_branch_data(&closed, &active_tree(&closed).unwrap()));
    // The branch names the call of the model, and then the nested call: the
    // call that had the effect.
    let b = branch(&closed);
    let named: Vec<_> = b
        .current_unknown
        .iter()
        .map(|unknown| (unknown.call.id.0.as_str(), unknown.reason.as_str()))
        .collect();
    assert_eq!(
        named,
        [
            (
                "script",
                "nested call script.1 has an unknown result: NESTED_UNKNOWN_REASON"
            ),
            ("script.1", "NESTED_UNKNOWN_REASON")
        ]
    );
    assert_eq!(b.current_unknown[1].operation, nested.operation);
    // The entry of the nested call names its parent call. The entry of a
    // call of the model has no such field in its stored form.
    assert_eq!(b.current_unknown[0].parent, None);
    assert_eq!(b.current_unknown[1].parent, Some(Id("script".into())));
    let stored = serde_json::to_value(&b.current_unknown).unwrap();
    assert!(stored[0].get("parent").is_none());
    assert_eq!(stored[1]["parent"], json!("script"));
}

#[test]
fn a_kept_branch_keeps_the_list_of_the_nested_calls_of_a_result() {
    // nested.qnt: `ResultListsEachCall` after `Edit`. The old rule is the
    // fault `nested_list_from_log`, and its counterexample is the run
    // `listEditTest`: a reader that makes the list from the records of the
    // calls gets no list after an edit. A clear removes each record and
    // each message of the active branch, and the kept branch has the list.
    let cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    let script = Call {
        id: Id("script".into()),
        name: "run_code".into(),
        arguments: Arguments::Complete(json!({"code":"read"})),
        metadata: [("thought_signature".into(), json!("signature"))].into(),
    };
    let mut steps = (&runtime, &owner);
    calls::model_calls(&mut steps, &operation, "batch", [script]);
    let parent = authorize(&owner, &runtime);
    runtime
        .transaction(|cp| {
            cp.nest_call(
                &parent,
                "read".into(),
                Arguments::Complete(json!({"path":"NESTED_ARGUMENTS"})),
            )
        })
        .unwrap();
    let nested = authorize(&owner, &runtime);
    assert!(calls::Steps::apply(&mut steps, |cp| cp
        .tool_result(&nested, calls::known(json!("nested result")))));
    assert!(calls::Steps::apply(&mut steps, |cp| cp
        .tool_result(&parent, calls::known(json!("script result")))));
    runtime
        .admit(control("cancel", ControlKind::Cancel))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
    drop(owner);
    let list = |messages: &Records<Message>| {
        let result = messages
            .iter()
            .find(|message| message.role == Role::Tool)
            .expect("the result message of the script");
        nested_calls(result).unwrap()
    };
    let closed = runtime.snapshot().unwrap();
    let before = list(&closed.messages);
    assert_eq!(before.len(), 1);
    assert_eq!(
        (before[0].call.id.0.as_str(), before[0].call.name.as_str()),
        ("script.1", "read")
    );
    assert_eq!(before[0].end, NestedEnd::Completed { error: false });

    clear(&runtime);
    let cleared = runtime.snapshot().unwrap();
    assert!(cleared.messages.is_empty());
    assert!(cleared.tools.is_empty() && cleared.nested.is_empty());
    let kept = index(&cleared).unwrap().branches;
    assert_eq!(kept.len(), 1);
    let old = read_branch(&cleared, &kept[0].namespace).unwrap();
    assert_eq!(list(&old.messages), before);
}

#[test]
fn real_unknown_operations_and_successor_projection_keep_data_without_capabilities() {
    use sawyer_runtime::policy::{ExecutionPolicy, SuccessorPolicy, UnknownOutcomePolicy};
    let mut cp = Checkpoint::new(Id("lane".into()), "scope".into(), vec![], Limits::default());
    cp.configure_execution_policy(ExecutionPolicy {
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    let owner = runtime.claim().unwrap();
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("model")
    };
    let calls: Vec<_> = (0..2)
        .map(|i| Call {
            id: Id(format!("call{i}")),
            name: "write".into(),
            arguments: Arguments::Complete(json!({"saved":i,"arguments":"REQUIRED_ARGUMENTS"})),
            metadata: [("thought_signature".into(), json!("REQUIRED_CALL_METADATA"))].into(),
        })
        .collect();
    runtime
        .transaction(|cp| {
            cp.model_result(
                &operation,
                ModelResult {
                    message: Message {
                        id: Id("batch".into()),
                        role: Role::Assistant,
                        content: calls.iter().cloned().map(Content::ToolCall).collect(),
                        metadata: Default::default(),
                    },
                    truncated: false,
                    usage: json!({}),
                },
            )
        })
        .unwrap();
    let done = authorize(&owner, &runtime);
    runtime
        .transaction(|cp| {
            cp.tool_result(
                &done,
                ToolOutcome::Completed {
                    value: json!("REQUIRED_TOOL_RESULT"),
                    error: false,
                    terminate: false,
                },
            )
        })
        .unwrap();
    let unknown = authorize(&owner, &runtime);
    runtime
        .transaction(|cp| {
            cp.tool_result(
                &unknown,
                ToolOutcome::Uncertain {
                    reason: "REQUIRED_UNKNOWN_REASON".into(),
                },
            )
        })
        .unwrap();
    runtime
        .admit(control("cancel", ControlKind::Cancel))
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
    drop(owner);
    let closed = runtime.snapshot().unwrap();
    let b = branch(&closed);
    assert_eq!(b.current_unknown.len(), 1);
    assert_eq!(b.current_unknown[0].call, calls[1]);
    assert_eq!(b.current_unknown[0].reason, "REQUIRED_UNKNOWN_REASON");
    // Invalid arguments cannot reach dispatch through the kernel. Exercise the
    // data-only codec separately, without claiming an executable transition.
    let mut raw_branch = b.clone();
    raw_branch.current_unknown[0].call.arguments = Arguments::Invalid {
        raw: "{truncated".into(),
        reason: "raw parse reason".into(),
    };
    assert_eq!(
        Branch::decode(&raw_branch.encode().unwrap()).unwrap(),
        raw_branch
    );

    assert!(!b.encode().unwrap().contains("FORBIDDEN_AUTHORIZATION"));
    runtime
        .admit(control(
            "new",
            ControlKind::FollowUp(message("new", "continue").into()),
        ))
        .unwrap();
    let mut owner = runtime.claim().unwrap();
    assert!(owner.start_successor().unwrap());
    let Effect::Model { operation, .. } = owner.advance().unwrap() else {
        panic!("successor model")
    };
    let answer = assistant("final", "done");
    runtime
        .transaction(|cp| {
            cp.model_result(
                &operation,
                ModelResult {
                    message: answer,
                    truncated: false,
                    usage: json!({}),
                },
            )
        })
        .unwrap();
    assert!(matches!(owner.advance().unwrap(), Effect::Finished(_)));
    drop(owner);
    let before = runtime.snapshot().unwrap();
    clear(&runtime);
    let after = runtime.snapshot().unwrap();
    let bytes = &after
        .host
        .read_text(&namespace(&before.lane, before.epoch))
        .unwrap()
        .unwrap();
    let b = Branch::decode(bytes).unwrap();
    assert_eq!(b.historical_unknown.len(), 1);
    assert!(b.current_unknown.is_empty());
    assert_eq!(b.historical_unknown[0].call, calls[1]);
    assert_eq!(b.messages, before.messages);
    for required in [
        "REQUIRED_ARGUMENTS",
        "REQUIRED_UNKNOWN_REASON",
        "REQUIRED_CALL_METADATA",
        "REQUIRED_TOOL_RESULT",
    ] {
        assert!(bytes.contains(required));
    }
    assert!(!bytes.contains("FORBIDDEN_AUTHORIZATION"));
    assert!(!runtime
        .transaction(|cp| cp.tool_result(
            &unknown,
            ToolOutcome::Completed {
                value: json!("late"),
                error: false,
                terminate: false
            }
        ))
        .unwrap());
    assert_eq!(runtime.snapshot().unwrap(), after);
}

#[test]
fn dismissal_and_budget_explanations_are_excluded_but_pending_mail_survives_live() {
    let runtime = Runtime::open(
        initial(vec![message("applied", "kept")]),
        Box::new(MemoryStore),
    )
    .unwrap();
    runtime
        .admit(control(
            "dismissed",
            ControlKind::FollowUp(message("dismissed", "FORBIDDEN_DISMISSED_TEXT").into()),
        ))
        .unwrap();
    runtime
        .dismiss_control(AdmittedDismissal {
            id: Id("dismiss".into()),
            lane: Id("lane".into()),
            scope: "scope".into(),
            principal: "operator".into(),
            control: Id("dismissed".into()),
            reason: "FORBIDDEN_DISMISSAL_REASON".into(),
        })
        .unwrap();
    let mail = sawyer_runtime::input::external(
        Id("mail-message".into()),
        "agent".into(),
        "FORBIDDEN_ARCHIVED_MAIL".into(),
    );
    runtime
        .admit(control(
            "mail",
            ControlKind::Observation(mail.clone().into()),
        ))
        .unwrap();
    runtime
        .transaction(|cp| {
            cp.next_event += 1;
            cp.events.push(Event {
                sequence: cp.next_event,
                run: cp.run,
                epoch: cp.epoch,
                kind: EventKind::BudgetRenewed(BudgetRenewal {
                    id: Id("renewal".into()),
                    principal: "operator".into(),
                    reason: "FORBIDDEN_RENEWAL_REASON".into(),
                    limits: Limits::default(),
                }),
            });
            Ok(())
        })
        .unwrap();
    let before = runtime.snapshot().unwrap();
    clear(&runtime);
    let after = runtime.snapshot().unwrap();
    let bytes = &after
        .host
        .read_text(&namespace(&before.lane, before.epoch))
        .unwrap()
        .unwrap();
    assert!(!bytes.contains("FORBIDDEN_"));
    let kept = after.controls.iter().find(|c| c.id.0 == "mail").unwrap();
    assert!(!kept.applied && !kept.closed);
    assert_eq!(kept.kind, ControlKind::Observation(mail.into()));
}

#[test]
fn every_nonmessage_entry_keeps_source_fields_and_inner_parent_override() {
    // Same source ID at every position; no presentation map may deduplicate it.
    let variants = [
        json!({"type":"model_change","modelId":"model","provider":"provider"}),
        json!({"type":"thinking_level_change","thinkingLevel":"high"}),
        json!({"type":"active_tools_change","activeToolNames":["read"]}),
        json!({"type":"compaction","summary":"summary","firstKeptEntryId":"source-cut","tokensBefore":123,"details":{"opaque":true},"fromHook":true}),
        json!({"type":"branch_summary","summary":"branch","fromId":"source-from","details":{"opaque":true},"fromHook":false}),
        json!({"type":"custom","customType":"extension","data":{"nested":[null,"é"]}}),
        json!({"type":"custom_message","customType":"extension","content":[{"type":"image","data":"raw"}],"display":true,"details":{"opaque":true}}),
        json!({"type":"label","targetId":"source-target","label":"label"}),
        json!({"type":"session_info","name":"session"}),
        json!({"type":"leaf","targetId":"source-leaf"}),
    ];
    let records: Vec<_> = variants
        .into_iter()
        .enumerate()
        .map(|(i, mut value)| {
            value["id"] = json!("duplicate");
            value["parentId"] = if i % 2 == 0 {
                json!("source-parent")
            } else {
                Value::Null
            };
            value["timestamp"] = json!(format!("original-{i}"));
            PlacedEntry {
                parent: RecordParent::Source,
                before_message: usize::from(i >= 5),
                entry: serde_json::from_value(value).unwrap(),
            }
        })
        .collect();
    let mut cp = initial(vec![message("duplicate", "message")]);
    let tree = TreeMetadata {
        records: records.clone(),
        parents: [(0, Some("explicit-message-parent".into()))].into(),
        timestamps: [(0, "original-message-time".into())].into(),
        legacy: None,
    };
    *cp.host.inline_mut(TREE).unwrap() = serde_json::to_value(&tree).unwrap();
    let b = branch(&cp);
    assert_eq!(b.tree, tree);
    let nodes = project_tree(&b.messages, &b.tree, BranchIdentity::Archive("kept".into())).unwrap();
    assert_eq!(nodes.len(), 11);
    let mut seen = 0;
    for node in &nodes {
        assert_eq!(node.source_id, "duplicate");
        match node.entry {
            TreeEntry::Record(entry) => {
                assert_eq!(entry, &records[seen].entry);
                assert_eq!(node.parent, TreeParent::Source(entry.parent_id()));
                assert_eq!(
                    node.timestamp,
                    Some(TreeTimestamp::Iso(format!("original-{seen}")))
                );
                seen += 1;
            }
            TreeEntry::Message(m) => {
                assert_eq!(m, &cp.messages[0]);
                assert_eq!(
                    node.parent,
                    TreeParent::Source(Some("explicit-message-parent"))
                );
                assert_eq!(
                    node.timestamp,
                    Some(TreeTimestamp::Iso("original-message-time".into()))
                );
            }
        }
    }
    assert!(
        matches!(nodes.last().unwrap().entry,TreeEntry::Record(SessionEntry::Leaf {target_id:Some(id),..}) if id=="source-leaf")
    );
}

#[test]
fn pinned_only_clear_archives_once_and_later_clear_is_empty() {
    let mut cp = initial(vec![]);
    cp.configure_context(vec![message("pinned", "retained pinned")], 1)
        .unwrap();
    let runtime = Runtime::open(cp, Box::new(MemoryStore)).unwrap();
    clear(&runtime);
    let once = runtime.snapshot().unwrap();
    let b = Branch::decode(
        &once
            .host
            .read_text(&namespace(&once.lane, 0))
            .unwrap()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        b.durable_context().unwrap().to_vec(),
        [message("pinned", "retained pinned")]
    );
    clear(&runtime);
    assert_eq!(runtime.snapshot().unwrap(), once);
}

#[test]
fn review42_present_empty_tree_clear_has_no_marker() {
    let mut cp = initial(vec![]);
    *cp.host.inline_mut(TREE).unwrap() = serde_json::to_value(TreeMetadata::default()).unwrap();
    let before = cp.clone();
    let request = prepare(&cp, "operator").unwrap();
    assert!(!cp.edit(request, Durability::Volatile).unwrap().changed);
    assert_eq!(cp, before);
}

#[test]
fn archive_v4_golden_pins_every_nested_kernel_shape() {
    // Changing the kernel schema requires explicitly reviewing this opaque
    // branch format; checkpoint migrations cannot see inside its JSON string.
    // Version 19 changed the tool record, the event kinds and the suppression
    // causes. A branch holds none of them. Its unknown operations are the
    // calls of the model and their nested calls, in the same shape.
    assert_eq!(
        SCHEMA_VERSION, 19,
        "review the archived kernel shapes before updating the golden"
    );
    assert!(matches!(
        Branch::decode(include_str!("fixtures/runtime_archive_v1.json")),
        Err(ArchiveError::UnsupportedVersion(1))
    ));
    assert!(matches!(
        Branch::decode(include_str!("fixtures/runtime_archive_v2.json")),
        Err(ArchiveError::UnsupportedVersion(2))
    ));
    assert!(matches!(
        Branch::decode(include_str!(
            "fixtures/runtime_archive_v2_runtime_keys.json"
        )),
        Err(ArchiveError::UnsupportedVersion(2))
    ));
    for raw in [
        include_str!("fixtures/runtime_archive_v3.json"),
        include_str!("fixtures/runtime_archive_v3_seed_text.json"),
        include_str!("fixtures/runtime_archive_v3_seed_summary.json"),
    ] {
        assert!(
            Branch::decode(raw).is_err(),
            "old archive form was accepted"
        );
    }
    let raw = include_str!("fixtures/runtime_archive_v4.json");
    let b = Branch::decode(raw).unwrap();
    let mut old_name = b.clone();
    let record = old_name.messages[0]
        .metadata
        .remove(crate::runtime_codec::REPLAY)
        .unwrap();
    old_name.messages[0]
        .metadata
        .insert("sawyer.replay.v2".into(), record);
    let error = Branch::decode(&serde_json::to_string(&old_name).unwrap()).unwrap_err();
    assert!(error.to_string().contains("sawyer.replay.v2"));
    assert_eq!(
        serde_json::to_value(&b).unwrap(),
        serde_json::from_str::<Value>(raw).unwrap()
    );
    assert_eq!(b.messages.len(), 4);
    assert_eq!(b.input_turns, [0]);
    assert!(matches!(
        b.current_unknown[0].call.arguments,
        Arguments::Invalid { .. }
    ));
    assert_eq!(b.pending_inputs.len(), 2);
    assert!(b.pending_interruption.is_some());
    assert_eq!(b.interrupted.len(), 1);
    assert_eq!(b.tree.records.len(), 2);
    // All codec-owned records reject unknown structural fields consistently.
    for pointer in [
        "",
        "/tree",
        "/tree/records/0",
        "/context",
        "/historical_unknown/0",
        "/current_unknown/0",
        "/pending_inputs/0",
    ] {
        let mut malformed: Value = serde_json::from_str(raw).unwrap();
        malformed.pointer_mut(pointer).unwrap()["unrecognized_field"] = json!(true);
        assert!(Branch::decode(&malformed.to_string()).is_err(), "{pointer}");
    }
}

#[test]
fn archive_v5_golden_names_the_parent_of_a_nested_call() {
    // Version 5 added `UnknownOperation::parent`. This code seals version 5,
    // and it reads versions 4 and 5: a session of an older release keeps its
    // version 4 branches.
    let cp = initial(vec![message("first", "archive text")]);
    assert_eq!(branch(&cp).version, 5);
    let old = include_str!("fixtures/runtime_archive_v4.json");
    assert_eq!(Branch::decode(old).unwrap().version, 4);

    let raw = include_str!("fixtures/runtime_archive_v5.json");
    let b = Branch::decode(raw).unwrap();
    assert_eq!(
        serde_json::to_value(&b).unwrap(),
        serde_json::from_str::<Value>(raw).unwrap()
    );
    assert_eq!(b.current_unknown[0].parent, None);
    assert_eq!(b.current_unknown[1].parent, Some(Id("call".into())));
    assert_eq!(b.historical_unknown[1].parent, Some(Id("call".into())));
    // The version 5 golden is the version 4 golden with two nested calls.
    let mut plain: Value = serde_json::from_str(raw).unwrap();
    for list in ["historical_unknown", "current_unknown"] {
        plain[list]
            .as_array_mut()
            .unwrap()
            .retain(|unknown| unknown.get("parent").is_none());
    }
    plain["version"] = json!(4);
    assert_eq!(plain, serde_json::from_str::<Value>(old).unwrap());

    // A version 4 branch cannot name a parent: its writer had no such field.
    let mut mixed: Value = serde_json::from_str(raw).unwrap();
    mixed["version"] = json!(4);
    let error = Branch::decode(&mixed.to_string()).unwrap_err();
    assert!(error.to_string().contains("version 4 branch"), "{error}");
    let mut next: Value = serde_json::from_str(raw).unwrap();
    next["version"] = json!(6);
    assert!(matches!(
        Branch::decode(&next.to_string()),
        Err(ArchiveError::UnsupportedVersion(6))
    ));
    for pointer in ["/historical_unknown/1", "/current_unknown/1"] {
        let mut malformed: Value = serde_json::from_str(raw).unwrap();
        malformed.pointer_mut(pointer).unwrap()["unrecognized_field"] = json!(true);
        assert!(Branch::decode(&malformed.to_string()).is_err(), "{pointer}");
    }
    // The index did not change, so an index of an older release still opens.
    assert_eq!(ArchiveIndex::default().version, 4);
}

#[test]
fn native_model_record_uses_the_presentation_chain_and_has_one_parent_fact() {
    let messages: Records<_> = vec![message("same", "before"), message("same", "after")].into();
    let mut tree = TreeMetadata {
        records: vec![PlacedEntry {
            before_message: 1,
            parent: RecordParent::Chain,
            entry: SessionEntry::ModelChange {
                id: "same".into(),
                parent_id: None,
                timestamp: "recorded".into(),
                provider: "test".into(),
                model_id: "model".into(),
            },
        }],
        ..Default::default()
    };
    let nodes = project_tree(&messages, &tree, BranchIdentity::Active).unwrap();
    assert_eq!(nodes.len(), 3);
    assert_eq!(nodes[1].parent, TreeParent::Chain(nodes[0].id.clone()));
    assert_eq!(nodes[2].parent, TreeParent::Chain(nodes[1].id.clone()));
    if let SessionEntry::ModelChange { parent_id, .. } = &mut tree.records[0].entry {
        *parent_id = Some("source-parent".into());
    }
    assert!(
        tree.validate(messages.len()).is_err(),
        "Chain must not have a second source-parent fact"
    );
}

#[test]
fn commit_validation_reuses_only_unchanged_in_bounds_tree_allocations() {
    let mut before = initial(vec![message("one", "one")]);
    *before.host.inline_mut(TREE).unwrap() = serde_json::to_value(TreeMetadata {
        timestamps: [(0, "imported".into())].into(),
        ..Default::default()
    })
    .unwrap();
    validate_active(&before).unwrap();
    let mut appended = before.clone();
    appended.messages.push(message("two", "two"));
    TREE_DECODES.with(|n| n.set(0));
    validate_commit(Some(&before), &appended).unwrap();
    TREE_DECODES.with(|n| assert_eq!(n.get(), 0, "unchanged append must not deserialize TREE"));
    let decoded: Checkpoint =
        serde_json::from_str(&serde_json::to_string(&appended).unwrap()).unwrap();
    validate_commit(Some(&appended), &decoded).unwrap();
    TREE_DECODES.with(|n| assert_eq!(n.get(), 1, "newly decoded allocation must be checked"));
    validate_commit(None, &decoded).unwrap();
    TREE_DECODES.with(|n| assert_eq!(n.get(), 2, "create/import have no prior proof"));
    let mut shrunk = appended.clone();
    shrunk.messages.clear();
    assert!(validate_commit(Some(&appended), &shrunk).is_err());
    TREE_DECODES.with(|n| {
        assert_eq!(
            n.get(),
            3,
            "unchanged TREE still needs bounds checking after shrink"
        )
    });
}

#[test]
fn kept_branch_validation_allows_equal_strings_at_new_allocations() {
    let runtime = Runtime::open(
        initial(vec![message("kept", "immutable payload")]),
        Box::new(MemoryStore),
    )
    .unwrap();
    clear(&runtime);
    let before = runtime.snapshot().unwrap();
    let decoded: Checkpoint =
        serde_json::from_str(&serde_json::to_string(&before).unwrap()).unwrap();
    let index = index(&before).unwrap();
    let key = &index.branches[0].namespace;
    assert!(!before.host.as_object().unwrap().records()[key]
        .ptr_eq(&decoded.host.as_object().unwrap().records()[key]));
    validate_commit(Some(&before), &decoded).unwrap();
    let mut replaced = decoded.clone();
    *replaced.host.inline_mut(key).unwrap() = json!("different");
    assert!(validate_commit(Some(&before), &replaced).is_err());
    let mut changed_index = decoded;
    let mut index = index;
    index.branches[0].pending_inputs += 1;
    *changed_index.host.inline_mut(INDEX).unwrap() = serde_json::to_value(index).unwrap();
    assert!(validate_commit(Some(&before), &changed_index).is_err());
}

#[test]
fn retract_keeps_the_old_branch_and_trims_only_the_dropped_tail() {
    use sawyer_runtime::protocol::ImportedHistory;
    let messages = vec![
        message("q1", "first"),
        assistant("a1", "one"),
        message("q2", "second"),
        assistant("a2", "old answer"),
    ];
    let mut cp = Checkpoint::new_closed(
        Id("lane".into()),
        "scope".into(),
        ImportedHistory::new(messages, vec![0, 2]).unwrap(),
        Limits::default(),
    );
    let place = |before_message, id| PlacedEntry {
        before_message,
        parent: RecordParent::Chain,
        entry: custom(id, None),
    };
    *cp.host.inline_mut(TREE).unwrap() = serde_json::to_value(TreeMetadata {
        records: vec![place(1, "kept"), place(3, "at cut"), place(4, "dropped")],
        timestamps: BTreeMap::from([(1, "t1".into()), (3, "t3".into())]),
        parents: BTreeMap::new(),
        legacy: None,
    })
    .unwrap();
    let before = cp.clone();
    let edit = prepare_retract(&cp, json!({"model":"m"}), "operator").unwrap();
    let edited = cp.edit(edit, Durability::Volatile).unwrap();
    assert!(edited.retry.is_some());
    assert_eq!(edited.retained, 3);
    assert_eq!(cp.messages.len(), 3);
    assert!(kept_branch_of(&before, &cp).unwrap());

    let tree = active_tree(&cp).unwrap();
    let ids: Vec<_> = tree.records.iter().map(|r| r.entry.id()).collect();
    assert_eq!(ids, ["kept", "at cut"]);
    assert_eq!(tree.timestamps.keys().collect::<Vec<_>>(), [&1]);

    let kept = index(&cp).unwrap().branches;
    assert_eq!(kept.len(), 1);
    let old = read_branch(&cp, &kept[0].namespace).unwrap();
    assert_eq!(old.messages.len(), 4);
    assert_eq!(old.tree.records.len(), 3);

    // A commit with no kept branch is not a lossless retract.
    let mut bare = before.clone();
    let mut edit = prepare_retract(&before, json!(null), "operator").unwrap();
    edit.host = before.host.clone();
    bare.edit(edit, Durability::Volatile).unwrap();
    assert!(!kept_branch_of(&before, &bare).unwrap());
}

#[test]
fn retract_waits_for_queued_input_and_needs_an_input() {
    let mut cp = initial(vec![message("q", "question"), assistant("a", "answer")]);
    cp.admit(
        control("later", ControlKind::FollowUp(message("f", "later").into())),
        Durability::Volatile,
    )
    .unwrap();
    assert_eq!(
        prepare_retract(&cp, json!(null), "operator").unwrap_err(),
        invalid("an input waits; send or remove it first")
    );
    let empty = initial(vec![]);
    assert_eq!(
        prepare_retract(&empty, json!(null), "operator").unwrap_err(),
        invalid("no input to answer again")
    );
}
