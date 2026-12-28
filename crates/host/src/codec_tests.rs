use super::*;
use crate::projection::decode as replay;
use proptest::prelude::*;
use serde_json::json;

fn call_metadata_fixture() -> rt::Message {
    encode(
        rt::Id("call-message".into()),
        &Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::ToolCall(ToolCall {
                id: "call".into(),
                name: "tool".into(),
                arguments: json!({}),
                thought_signature: None,
            })],
            stop_reason: StopReason::ToolUse,
            ..Default::default()
        }),
    )
    .unwrap()
}

#[test]
fn call_without_metadata_is_refused_with_or_without_replay() {
    for residual in [true, false] {
        let mut message = call_metadata_fixture();
        if !residual {
            message.metadata.clear();
        }
        let rt::Content::ToolCall(call) = &mut message.content[0] else {
            unreachable!()
        };
        call.metadata.clear();
        assert_eq!(
            validate(&message).unwrap_err(),
            "invalid call metadata keys"
        );
        assert!(replay(&message).is_err());
    }
}

#[test]
fn call_with_second_metadata_key_is_refused_with_or_without_replay() {
    for residual in [true, false] {
        let mut message = call_metadata_fixture();
        if !residual {
            message.metadata.clear();
        }
        let rt::Content::ToolCall(call) = &mut message.content[0] else {
            unreachable!()
        };
        call.metadata
            .insert("unknown.a".into(), json!("PRIVATE_VALUE_CANARY"));
        let error = validate(&message).unwrap_err();
        assert_eq!(error, "invalid call metadata keys");
        assert!(!error.contains("PRIVATE_VALUE_CANARY"));
        assert!(replay(&message).is_err());
    }
}

#[test]
fn generated_kernel_shapes_decode_with_closed_metadata() {
    use sawyer_runtime::{
        checkpoint::{Checkpoint, Effect},
        policy::{ExecutionPolicy, SuccessorPolicy, UnknownOutcomePolicy},
    };
    let external =
        sawyer_runtime::input::external(rt::Id("mail".into()), "sender".into(), "message".into());
    assert!(matches!(replay(&external).unwrap(), Message::User(_)));
    let response = |text: &str, call: bool| {
        let mut content = vec![AssistantContent::Text(TextContent {
            text: text.into(),
            text_signature: None,
        })];
        if call {
            content.push(AssistantContent::ToolCall(ToolCall {
                id: "call".into(),
                name: "write".into(),
                arguments: json!({}),
                thought_signature: None,
            }));
        }
        Message::Assistant(AssistantMessage {
            content,
            stop_reason: if call {
                StopReason::ToolUse
            } else {
                StopReason::Stop
            },
            ..Default::default()
        })
    };
    let raw = encode(rt::Id("partial".into()), &response("partial", true)).unwrap();
    let interrupted = sawyer_runtime::conformance::interrupted_context(raw).unwrap();
    for message in &interrupted.messages {
        replay(message).unwrap();
    }
    let paired = sawyer_runtime::conformance::steering(|round| {
        let mut native = response(round["text"].as_str().unwrap(), false);
        let Message::Assistant(a) = &mut native else {
            unreachable!()
        };
        for call in round["calls"].as_array().unwrap() {
            a.content.push(AssistantContent::ToolCall(ToolCall {
                id: call["id"].as_str().unwrap().into(),
                name: call["name"].as_str().unwrap().into(),
                arguments: call["arguments"].clone(),
                thought_signature: None,
            }));
        }
        encode(rt::Id("answer".into()), &native).map_err(|e| rt::Error::Operation(e.to_string()))
    })
    .unwrap();
    assert_eq!(
        paired
            .messages
            .iter()
            .filter(|m| m.role == rt::Role::Tool)
            .count(),
        2
    );
    for message in &paired.messages {
        replay(message).unwrap();
    }

    let mut cp = Checkpoint::new(
        rt::Id("unknown".into()),
        "scope".into(),
        vec![],
        rt::Limits::default(),
    );
    cp.configure_execution_policy(ExecutionPolicy {
        successor: SuccessorPolicy {
            fresh_budget: true,
            unknown_outcome: UnknownOutcomePolicy::RequireNewMessage,
        },
        ..Default::default()
    })
    .unwrap();
    let owner = cp.claim_owner().unwrap();
    let Effect::Model { operation, .. } = cp.advance(&owner).unwrap() else {
        panic!("model")
    };
    cp.model_result(
        &operation,
        rt::ModelResult {
            message: encode(rt::Id("call-message".into()), &response("work", true)).unwrap(),
            truncated: false,
            usage: json!({}),
        },
    )
    .unwrap();
    let Effect::Authorize {
        operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
    } = cp.advance(&owner).unwrap()
    else {
        panic!("authorize")
    };
    cp.authorize(rt::Grant {
        authorization: operation,
        policy_revision,
        run,
        round,
        epoch,
        scope,
        call,
        effect: rt::EffectClass::NonIdempotent,
        parallel: false,
        host: json!({}),
    })
    .unwrap();
    let Effect::Execute(dispatch) = cp.advance(&owner).unwrap() else {
        panic!("execute")
    };
    cp.tool_result(
        &dispatch,
        rt::ToolOutcome::Uncertain {
            reason: "lost receipt".into(),
        },
    )
    .unwrap();
    let control = |id: &str, kind| rt::AdmittedControl {
        id: rt::Id(id.into()),
        lane: rt::Id("unknown".into()),
        scope: "scope".into(),
        principal: "operator".into(),
        kind,
    };
    cp.admit(
        control("stop", rt::ControlKind::Cancel),
        rt::Durability::Volatile,
    )
    .unwrap();
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Finished(_)));
    cp.release_owner(&owner).unwrap();
    cp.admit(
        control(
            "next",
            rt::ControlKind::FollowUp(
                encode(
                    rt::Id("next-message".into()),
                    &Message::User(UserMessage {
                        content: UserContent::Text("continue".into()),
                        timestamp: 0,
                    }),
                )
                .unwrap()
                .into(),
            ),
        ),
        rt::Durability::Volatile,
    )
    .unwrap();
    let mut owner = cp.claim_owner().unwrap();
    assert!(cp.start_successor(&mut owner).unwrap());
    assert!(matches!(cp.advance(&owner).unwrap(), Effect::Model { .. }));
    assert_eq!(cp.unknown_archive.len(), 1);
    let result = cp
        .messages
        .iter()
        .find(|m| m.role == rt::Role::Tool)
        .unwrap();
    assert!(matches!(replay(result).unwrap(),Message::ToolResult(t) if t.is_error));
    for message in &cp.messages {
        replay(message).unwrap();
    }
}

#[test]
fn unknown_a_shrunk_cases_and_old_nested_names_are_refused() {
    let source = Message::Assistant(AssistantMessage {
        content: vec![AssistantContent::Text(TextContent {
            text: "PRIVATE_VALUE_CANARY".into(),
            text_signature: None,
        })],
        ..Default::default()
    });
    for key in ["unknown.a", "sawyer.replay.v2"] {
        let mut raw = encode(rt::Id("partial".into()), &source).unwrap();
        raw.metadata
            .insert(key.into(), json!("PRIVATE_VALUE_CANARY"));
        let state = sawyer_runtime::conformance::interrupted_context(raw).unwrap();
        let error = replay(&state.messages[1]).unwrap_err();
        assert!(error.contains(key));
        assert!(!error.contains("PRIVATE_VALUE_CANARY"));
    }
    for namespace in ["unknown.a", "sawyer.thinking.v1"] {
        let raw = rt::Message {
            id: rt::Id("partial".into()),
            role: rt::Role::Assistant,
            content: vec![rt::Content::Extension {
                namespace: namespace.into(),
                value: json!("PRIVATE_VALUE_CANARY"),
            }],
            metadata: Default::default(),
        };
        let error = validate(&raw).unwrap_err();
        assert!(error.contains(namespace));
        assert!(!error.contains("PRIVATE_VALUE_CANARY"));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    #[test]
    fn prop_unknown_metadata_keys_are_refused_without_values(suffix in "[a-z]{1,20}") {
        let key = format!("unknown.{suffix}");
        let message = rt::Message { id:rt::Id("input".into()), role:rt::Role::User,
            content:vec![rt::Content::Text("input".into())],
            metadata:rt::MessageMetadata::from([(key.clone(),json!("PRIVATE_VALUE_CANARY"))]) };
        let error = validate(&message).expect_err("unknown metadata reached the codec");
        prop_assert!(error.contains(&key));
        prop_assert!(!error.contains("PRIVATE_VALUE_CANARY"));
    }

    #[test]
    fn prop_unknown_extensions_are_refused_without_values(suffix in "[a-z]{1,20}") {
        let namespace = format!("unknown.{suffix}");
        let message = rt::Message { id:rt::Id("input".into()), role:rt::Role::User,
            content:vec![rt::Content::Extension {namespace:namespace.clone(),value:json!("PRIVATE_VALUE_CANARY")}],
            metadata:Default::default() };
        let error = validate(&message).expect_err("unknown extension reached the codec");
        prop_assert!(error.contains(&namespace));
        prop_assert!(!error.contains("PRIVATE_VALUE_CANARY"));
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]
    #[test]
    fn prop_typed_messages_have_one_payload_and_independent_projection(
        text in "(?s).{0,300}", signature in prop::option::of("(?s).{0,80}"),
        stamp in any::<i64>(), n in any::<i32>(), redacted in prop::option::of(any::<bool>()),
    ) {
        let assistant = Message::Assistant(AssistantMessage {
            content: vec![
                AssistantContent::Text(TextContent { text: text.clone(), text_signature: signature.clone() }),
                AssistantContent::Thinking(ThinkingContent { thinking: "private".into(), thinking_signature: signature.clone(), redacted }),
                AssistantContent::ToolCall(ToolCall { id: "call".into(), name: "echo".into(), arguments: json!({"n":n}), thought_signature: signature.clone() }),
            ],
            response_id: Some("response".into()),
            responses_replay: Some(Box::new(ResponsesReplay {version:1, endpoint:"responses".into(),items:vec![json!({"opaque":text,"future":[null,n]})]})),
            timestamp: stamp,
            ..Default::default()
        });
        let encoded = encode(rt::Id("assistant".into()), &assistant).unwrap();
        prop_assert_eq!(encoded.role, rt::Role::Assistant);
        prop_assert_eq!(&encoded.content[0], &rt::Content::Text(text.clone()));
        let rt::Content::Extension { namespace, value } = &encoded.content[1] else { prop_assert!(false); return Ok(()); };
        prop_assert_eq!(namespace, THINKING);
        prop_assert_eq!(value["thinking"].as_str(), Some("private"));
        prop_assert_eq!(&value["thinkingSignature"], &json!(signature));
        let rt::Content::ToolCall(call) = &encoded.content[2] else { prop_assert!(false); return Ok(()); };
        prop_assert_eq!(call.id.0.as_str(), "call");
        prop_assert_eq!(&call.arguments, &rt::Arguments::Complete(json!({"n":n})));
        prop_assert!(encoded.metadata[REPLAY].get("content").is_none());
        prop_assert_eq!(&encoded.metadata[REPLAY]["blocks"], &json!([{"text":if let Some(s)=&signature {json!({"textSignature":s})} else {json!({})}},"thinking","toolCall"]));
        prop_assert_eq!(replay(&encoded).unwrap(), assistant);
        let restored: rt::Message = serde_json::from_value(serde_json::to_value(&encoded).unwrap()).unwrap();
        prop_assert_eq!(replay(&restored).unwrap(), replay(&encoded).unwrap());
        for content in [UserContent::Text(text.clone()), UserContent::Blocks(vec![
            InputContent::Text(TextContent { text: text.clone(), text_signature: signature.clone() }),
            InputContent::Image(ImageContent { data:"image-canary".into(),mime_type:"image/png".into() }),
        ])] {
            let source = Message::User(UserMessage { content, timestamp: stamp });
            let encoded = encode(rt::Id("user".into()), &source).unwrap();
            prop_assert_eq!(&encoded.content[0], &rt::Content::Text(text.clone()));
            prop_assert_eq!(timestamp(&encoded), Some(stamp));
            prop_assert_eq!(replay(&encoded).unwrap(), source);
        }
        let source = Message::ToolResult(ToolResultMessage {
            tool_call_id:"call".into(), tool_name:"echo".into(),
            content:vec![InputContent::Text(TextContent {text:text.clone(),text_signature:signature})],
            details:Some(json!({"n":n})), is_error:n<0,timestamp:stamp,
        });
        let encoded = encode(rt::Id("result".into()), &source).unwrap();
        prop_assert!(encoded.metadata.is_empty());
        let [rt::Content::ToolResult {call,value,error}] = encoded.content.as_slice() else { prop_assert!(false); return Ok(()); };
        prop_assert_eq!(call.0.as_str(),"call");
        prop_assert_eq!(*error,n<0);
        prop_assert_eq!(value["content"][0]["text"].as_str(), Some(text.as_str()));
        prop_assert_eq!(timestamp(&encoded),Some(stamp));
        prop_assert_eq!(replay(&encoded).unwrap(),source);
    }
}

#[test]
fn imported_replay_checks_shape_and_preserves_rich_messages() {
    let result = Message::ToolResult(ToolResultMessage {
        tool_call_id: "call".into(),
        tool_name: "lookup".into(),
        content: vec![InputContent::Text(TextContent {
            text: "result".into(),
            text_signature: None,
        })],
        details: None,
        is_error: true,
        timestamp: i64::MAX,
    });
    let mut encoded = encode_import(rt::Id("r".into()), &result).unwrap();
    assert_eq!(timestamp(&encoded), Some(i64::MAX));
    assert_eq!(replay(&encoded).unwrap(), result);
    for index in [1, 3] {
        let mut wrong = encoded.clone();
        wrong.metadata.get_mut(compact::KEY).unwrap()[index] = if index == 1 {
            json!("other")
        } else {
            json!(false)
        };
        assert!(validate(&wrong).is_err());
        assert!(replay(&wrong).is_err());
    }
    encoded.metadata.insert(REPLAY.into(), json!({}));
    assert!(validate(&encoded).is_err());

    let mut detailed = result;
    let Message::ToolResult(fields) = &mut detailed else {
        unreachable!()
    };
    fields.details = Some(Value::Null);
    let id = rt::Id("details".into());
    let original = encode(id.clone(), &detailed).unwrap();
    assert_eq!(encode_import(id, &detailed).unwrap(), original);
    assert_eq!(replay(&original).unwrap(), detailed);
}

#[test]
fn imported_calls_preserve_argument_forms_and_reject_extra_fields() {
    for arguments in [
        json!({"x":1}),
        json!({"text":"a\nb"}),
        json!([null]),
        Value::Null,
    ] {
        let mut source = Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::ToolCall(ToolCall {
                id: "c".into(),
                name: "lookup".into(),
                arguments: arguments.clone(),
                thought_signature: None,
            })],
            timestamp: i64::MIN,
            api: "api".into(),
            provider: "provider".into(),
            model: "model".into(),
            stop_reason: StopReason::ToolUse,
            usage: Usage {
                input: 123,
                cache_write1h: Some(2),
                ..Default::default()
            },
            ..Default::default()
        });
        let id = rt::Id("a".into());
        let message = encode_import(id.clone(), &source).unwrap();
        let bytes = serde_json::to_vec(&message).unwrap();
        let mut restored: rt::Message = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(timestamp(&restored), Some(i64::MIN));
        assert_eq!(replay(&restored).unwrap(), source);
        let rt::Content::ToolCall(call) = &mut restored.content[0] else {
            unreachable!()
        };
        assert!(call.metadata.is_empty());
        assert_eq!(
            matches!(call.arguments, rt::Arguments::CompleteJson(_)),
            arguments == json!({"x":1})
        );
        call.metadata
            .insert("thought_signature".into(), Value::Null);
        assert!(validate(&restored).is_err());
        let mut extra = message.clone();
        extra
            .metadata
            .get_mut(compact::KEY)
            .unwrap()
            .as_array_mut()
            .unwrap()
            .push(Value::Null);
        assert!(validate(&extra).is_err());
        let mut wrong_shape = message;
        wrong_shape.content = vec![rt::Content::Text("wrong".into())];
        assert!(validate(&wrong_shape).is_err());
        let Message::Assistant(assistant) = &mut source else {
            unreachable!()
        };
        let AssistantContent::ToolCall(call) = &mut assistant.content[0] else {
            unreachable!()
        };
        call.thought_signature = Some("signed".into());
        assert_eq!(
            encode_import(id.clone(), &source).unwrap(),
            encode(id, &source).unwrap()
        );
    }
}

#[test]
fn malformed_residuals_and_old_full_message_cannot_fall_back() {
    let source = Message::User(UserMessage {
        content: UserContent::Text("payload".into()),
        timestamp: 12,
    });
    let encoded = encode(rt::Id("source".into()), &source).unwrap();
    for mutation in 0..5 {
        let mut candidate = encoded.clone();
        match mutation {
            0 => {
                candidate.metadata.insert(
                    "sawyer.message.v1".into(),
                    serde_json::to_value(&source).unwrap(),
                );
            }
            1 => {
                candidate.metadata.get_mut(REPLAY).unwrap()["extra"] = json!(true);
            }
            2 => {
                candidate.content.push(rt::Content::Text("extra".into()));
            }
            3 => {
                candidate.role = rt::Role::Assistant;
            }
            _ => {
                candidate.metadata.get_mut(REPLAY).unwrap()["shape"] = json!({"blocks":["image"]});
            }
        }
        assert!(replay(&candidate).is_err(), "mutation {mutation}");
    }
}

#[test]
fn sole_tool_result_payload_must_match_pairing_fields() {
    let mut encoded = encode(
        rt::Id("r".into()),
        &Message::ToolResult(ToolResultMessage {
            tool_call_id: "call".into(),
            tool_name: "echo".into(),
            content: vec![],
            details: None,
            is_error: false,
            timestamp: 0,
        }),
    )
    .unwrap();
    let rt::Content::ToolResult { error, .. } = &mut encoded.content[0] else {
        panic!("result")
    };
    *error = true;
    assert!(replay(&encoded).is_err());
}

#[test]
fn every_message_location_revalidates_changed_replay_records() {
    use sawyer_runtime::{
        checkpoint::{Checkpoint, Phase},
        context::ContextRequest,
        protocol::*,
    };
    let good = encode(
        Id("m".into()),
        &sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
            content: sawyer_runtime_messages::UserContent::Text("payload".into()),
            timestamp: 1,
        }),
    )
    .unwrap();
    let mut before = Checkpoint::new(
        Id("lane".into()),
        "scope".into(),
        vec![good.clone()],
        Limits::default(),
    );
    before.configure_context(vec![good.clone()], 1).unwrap();
    validate_checkpoint(Some(&before), &before).unwrap();
    let operation = OperationId {
        lane: before.lane.clone(),
        owner: 1,
        run: 1,
        sequence: 1,
    };
    for slot in 0..13 {
        let mut bad = good.clone();
        bad.content.clear();
        let mut after = before.clone();
        match slot {
            0 => after.messages[0] = bad,
            1..=3 => {
                let kind = match slot {
                    1 => ControlKind::Steer(bad.into()),
                    2 => ControlKind::FollowUp(bad.into()),
                    _ => ControlKind::Observation(bad.into()),
                };
                after.controls.push(ControlRecord {
                    barrier_epoch: None,
                    run_bound: false,
                    id: Id(format!("slot-{slot}")),
                    admission_run: 1,
                    closed: false,
                    run: 1,
                    sequence: 1,
                    principal: "host".into(),
                    scope: after.scope.clone(),
                    kind,
                    applied: false,
                });
            }
            4 => after.interrupted.push(InterruptedModel {
                operation: operation.clone(),
                message_count: 1,
                message: bad,
            }),
            5 => {
                after.pending_interruption = Some(
                    PendingInterruption {
                        operation: operation.clone(),
                        message: Some(bad),
                    }
                    .into(),
                )
            }
            6 => {
                after.phase = Phase::ModelFailed {
                    model: operation.clone(),
                    round: 1,
                    epoch: 0,
                    attempt: 0,
                    failure: ModelFailure {
                        message: "failure".into(),
                        transient: false,
                        output_started: true,
                        partial: Some(bad),
                        reset_supported: false,
                        retry_after_ms: 0,
                    }
                    .into(),
                    resolved: false,
                    chosen_resolution: None,
                    resolving: None,
                }
            }
            7 => after.context.as_mut().unwrap().pinned[0] = bad,
            8 => after.context.as_mut().unwrap().durable.summary.push(bad),
            9 => after.context.as_mut().unwrap().view.summary.push(bad),
            10 => after.context.as_mut().unwrap().model_request.push(bad),
            11 => {
                after.context.as_mut().unwrap().active = Some(ContextRequest {
                    operation: operation.clone(),
                    length: 1,
                    frontier: 1,
                    overflow: false,
                    finishing: false,
                    start: 0,
                    summary: vec![bad].into(),
                })
            }
            _ => after.messages.push(Message {
                id: Id("interrupted".into()),
                role: Role::Assistant,
                metadata: Default::default(),
                content: vec![Content::Extension {
                    namespace: sawyer_runtime::interrupted::NAMESPACE.into(),
                    value: serde_json::to_value(bad).unwrap(),
                }],
            }),
        }
        assert!(
            validate_checkpoint(Some(&before), &after).is_err(),
            "commit slot {slot}"
        );
        assert!(
            validate_checkpoint(None, &after).is_err(),
            "open slot {slot}"
        );
    }
}

#[test]
fn every_payload_kind_has_exactly_one_serialized_owner() {
    let text = "TEXT_CANARY_".repeat(200);
    let image = "IMAGE_CANARY_".repeat(200);
    let args = "ARGUMENT_CANARY_".repeat(200);
    let result = "RESULT_CANARY_".repeat(200);
    let opaque = "OPAQUE_CANARY_".repeat(200);
    let sources = [
        Message::User(UserMessage {
            timestamp: 1,
            content: UserContent::Blocks(vec![
                InputContent::Text(TextContent {
                    text: text.clone(),
                    text_signature: None,
                }),
                InputContent::Image(ImageContent {
                    data: image.clone(),
                    mime_type: "image/png".into(),
                }),
            ]),
        }),
        Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::ToolCall(ToolCall {
                id: "call".into(),
                name: "echo".into(),
                arguments: json!({"payload":args}),
                thought_signature: None,
            })],
            responses_replay: Some(Box::new(ResponsesReplay {
                version: 1,
                endpoint: "responses".into(),
                items: vec![json!({"opaque":opaque})],
            })),
            ..Default::default()
        }),
        Message::ToolResult(ToolResultMessage {
            tool_call_id: "call".into(),
            tool_name: "echo".into(),
            content: vec![InputContent::Text(TextContent {
                text: result.clone(),
                text_signature: None,
            })],
            details: None,
            is_error: false,
            timestamp: 1,
        }),
    ];
    let messages: Vec<_> = sources
        .iter()
        .enumerate()
        .map(|(i, s)| encode(rt::Id(i.to_string()), s).unwrap())
        .collect();
    for (message, source) in messages.iter().zip(&sources) {
        assert_eq!(&replay(message).unwrap(), source);
    }
    let serialized = serde_json::to_string(&messages).unwrap();
    for canary in [&text, &image, &args, &result, &opaque] {
        assert_eq!(
            serialized.matches(canary.as_str()).count(),
            1,
            "{}",
            &canary[..20]
        );
    }
}

fn preview_json() -> BoxedStrategy<Value> {
    prop_oneof![
        Just(Value::Null),
        any::<bool>().prop_map(Value::Bool),
        any::<i64>().prop_map(|n| json!(n)),
        any::<f64>().prop_map(|n| json!(n)),
        ".*".prop_map(Value::String),
    ]
    .prop_recursive(3, 32, 8, |inner| {
        prop_oneof![
            prop::collection::vec(inner.clone(), 0..8).prop_map(Value::Array),
            prop::collection::btree_map(".*", inner, 0..8)
                .prop_map(|map| Value::Object(map.into_iter().collect())),
        ]
    })
    .boxed()
}
fn preview_content() -> BoxedStrategy<rt::Content> {
    prop_oneof![
        ".*".prop_map(rt::Content::Text),
        (".*", preview_json()).prop_map(|(mime, source)| rt::Content::Image { mime, source }),
        (".*", ".*", preview_json()).prop_map(|(id, name, arguments)| {
            rt::Content::ToolCall(rt::Call {
                id: rt::Id(id),
                name,
                arguments: rt::Arguments::Complete(arguments),
                metadata: Default::default(),
            })
        }),
        (".*", preview_json(), any::<bool>()).prop_map(|(call, value, error)| {
            rt::Content::ToolResult {
                call: rt::Id(call),
                value,
                error,
            }
        }),
        (".*", preview_json())
            .prop_map(|(namespace, value)| { rt::Content::Extension { namespace, value } }),
    ]
    .boxed()
}
proptest! {
    #![proptest_config(ProptestConfig::with_cases(256))]
    #[test]
    fn prop_user_text_borrows_only_the_typed_text_form(text in ".*", stamp in any::<i64>()) {
        for content in [UserContent::Text(text.clone()), UserContent::Blocks(vec![
            InputContent::Text(TextContent { text:text.clone(), text_signature:None }),
        ])] {
            let expected = matches!(&content, UserContent::Text(_)).then_some(text.as_str());
            let message = encode(rt::Id("preview".into()), &Message::User(UserMessage {content,timestamp:stamp})).unwrap();
            let source = replay(&message).unwrap();
            let imported = encode_import(rt::Id("preview".into()), &source).unwrap();
            prop_assert_eq!(replay(&imported).unwrap(), source);
            for candidate in [&message, &imported] {
                prop_assert_eq!(timestamp(candidate), Some(stamp));
                prop_assert_eq!(user_text(candidate), expected);
                if let Some(borrowed) = user_text(candidate) {
                    let rt::Content::Text(canonical) = &candidate.content[0] else { unreachable!() };
                    prop_assert!(std::ptr::eq(borrowed.as_ptr(), canonical.as_ptr()));
                }
            }
        }
    }
    #[test]
    fn prop_user_text_handles_arbitrary_message_shapes(
        role in prop_oneof![Just(rt::Role::System),Just(rt::Role::User),Just(rt::Role::Assistant),Just(rt::Role::Tool)],
        residual in prop_oneof![preview_json(), any::<i64>().prop_map(|n| json!({"role":"user","timestamp":n,"shape":"text"}))],
        content in prop::collection::vec(preview_content(),0..5),
    ) {
        let message = rt::Message { id:rt::Id("arbitrary".into()),role,content,
            metadata:rt::MessageMetadata::from([(REPLAY.into(),residual.clone())]) };
        // Independent shape oracle, without the residual deserializer or encode.
        let valid = role == rt::Role::User && residual.as_object().is_some_and(|o|
            o.len()==3 && o.get("role")==Some(&json!("user")) && o.get("shape")==Some(&json!("text"))
            && o.get("timestamp").and_then(Value::as_i64).is_some());
        let expected = match message.content.as_slice() {
            [rt::Content::Text(text)] if valid => Some(text.as_str()),
            _ => None,
        };
        prop_assert_eq!(user_text(&message), expected);
    }
}

#[test]
fn user_text_observation_is_not_message_validation() {
    let mut message = encode(
        rt::Id("preview".into()),
        &Message::User(UserMessage {
            content: UserContent::Text("preview".into()),
            timestamp: 0,
        }),
    )
    .unwrap();
    message.metadata.insert("unknown".into(), json!("secret"));
    assert_eq!(user_text(&message), Some("preview"));
    assert!(validate(&message).is_err());
    message.metadata.get_mut(REPLAY).unwrap()["extra"] = json!(true);
    assert_eq!(user_text(&message), None);
}

#[test]
fn assistant_encoder_owns_only_one_copy_of_the_provider_payload() {
    const BYTES: usize = 512 * 1024;
    let source = Message::Assistant(AssistantMessage {
        api: "api".into(),
        provider: "provider".into(),
        model: "model".into(),
        response_model: Some("actual".into()),
        response_id: Some("id".into()),
        responses_replay: Some(Box::new(ResponsesReplay {
            version: 1,
            endpoint: "responses".into(),
            items: vec![json!({"opaque": "x".repeat(BYTES)})],
        })),
        diagnostics: Some(vec![AssistantMessageDiagnostic {
            kind: "test".into(),
            timestamp: 123,
            error: None,
            details: Some(json!({"key": "value"})),
        }]),
        error_message: Some("failure".into()),
        failure: Some(Box::new(ProviderFailure {
            class: FailureClass::Transport,
            status: None,
            retry_after_ms: None,
        })),
        stop_reason: StopReason::Error,
        ..Default::default()
    });
    let (encoded, memory) =
        crate::test_allocations::memory(|| encode(rt::Id("assistant".into()), &source).unwrap());
    assert!(memory.peak <= BYTES as i64 + 32 * 1024, "{memory:?}");
    let wire = &encoded.metadata[REPLAY];
    let owned = Residual::deserialize(wire).unwrap();
    assert_eq!(serde_json::to_value(owned).unwrap(), *wire);
    assert_eq!(replay(&encoded).unwrap(), source);
}

#[test]
fn result_validation_agrees_with_the_wire_decoder_for_every_field() {
    let typed = ToolResultMessage {
        tool_call_id: "id".into(),
        tool_name: "tool".into(),
        content: vec![
            InputContent::Text(TextContent {
                text: "body".into(),
                text_signature: Some("signature".into()),
            }),
            InputContent::Image(ImageContent {
                data: "bytes".into(),
                mime_type: "image/png".into(),
            }),
        ],
        details: Some(json!({"opaque": true})),
        is_error: false,
        timestamp: 7,
    };
    let wire = serde_json::to_value(&typed).unwrap();
    assert_eq!(wire[result_fields::CALL_ID], typed.tool_call_id);
    assert_eq!(wire[result_fields::CONTENT], json!(typed.content));
    assert_eq!(wire.get(result_fields::DETAILS), typed.details.as_ref());
    let mut masked = typed;
    masked.details = None;
    for block in &mut masked.content {
        match block {
            InputContent::Text(text) => {
                text.text.clear();
                text.text_signature = Some(String::new());
            }
            InputContent::Image(image) => image.data.clear(),
            _ => panic!("unexpected input content variant"),
        }
    }
    assert_eq!(validate_result(&wire).unwrap(), masked);
    for path in ["", "/content/0", "/content/1"] {
        for key in wire.pointer(path).unwrap().as_object().unwrap().keys() {
            for replacement in [
                None,
                Some(Value::Null),
                Some(json!(false)),
                Some(json!(42)),
                Some(json!("x")),
                Some(json!([])),
                Some(json!({})),
            ] {
                let mut candidate = wire.clone();
                let fields = candidate
                    .pointer_mut(path)
                    .unwrap()
                    .as_object_mut()
                    .unwrap();
                match replacement {
                    Some(value) => {
                        fields.insert(key.clone(), value);
                    }
                    None => {
                        fields.remove(key);
                    }
                }
                assert_eq!(
                    validate_result(&candidate).is_ok(),
                    ToolResultMessage::deserialize(&candidate).is_ok(),
                    "{path}/{key}: {candidate}"
                );
            }
        }
    }
}

#[test]
fn validate_large_result_preserves_typed_checks() {
    let mut value = json!({
        "toolCallId": "call", "toolName": "lookup", "timestamp": 1, "isError": false,
        "content":[
            {"type":"text", "text":"x".repeat(256 * 1024), "textSignature":"signature"},
            {"type":"image", "data":"z".repeat(128 * 1024), "mimeType":"image/png"},
            {"type":"text", "text":"y".repeat(256 * 1024)}
        ],
        "details": {"nested": [true, null]}
    });
    let (result, memory) = crate::test_allocations::memory(|| validate_result(&value).unwrap());
    assert!(memory.peak < 16 * 1024, "{memory:?}");
    assert_eq!(result.tool_call_id, "call");
    assert!(matches!(&result.content[..],
        [InputContent::Text(a), InputContent::Image(image), InputContent::Text(b)]
        if a.text.is_empty() && b.text.is_empty() && image.data.is_empty()));
    assert_eq!(
        value["content"][2]["text"].as_str().unwrap().len(),
        256 * 1024
    );
    for (path, invalid) in [
        ("/content/0/textSignature", json!(42)),
        ("/content/0/text", Value::Null),
        ("/content/0/type", json!("missing")),
        ("/content/1/data", json!({})),
        ("/content/1/mimeType", Value::Null),
        ("/content/2", json!(false)),
        ("/content/2/text", json!([])),
        ("/content/2/type", json!("image")),
        ("/content", json!("invalid")),
        ("/toolName", json!({})),
        ("/isError", json!(1)),
        ("/timestamp", json!(true)),
    ] {
        let saved = std::mem::replace(value.pointer_mut(path).unwrap(), invalid);
        assert!(validate_result(&value).is_err(), "accepted {path}");
        *value.pointer_mut(path).unwrap() = saved;
    }
}

#[test]
fn host_codec_writes_and_reads_not_run_ends_in_nested_metadata() {
    let cases = [
        (rt::NotRunCode::ListChanged, "list_changed"),
        (rt::NotRunCode::Interrupted, "interrupted"),
        (rt::NotRunCode::ParentEnded, "parent_ended"),
        (rt::NotRunCode::ParentSealed, "parent_sealed"),
        (rt::NotRunCode::Mismatch, "mismatch"),
    ];
    let summaries: Vec<rt::NestedSummary> = cases
        .iter()
        .enumerate()
        .map(|(index, (code, _))| rt::NestedSummary {
            call: rt::Call {
                id: rt::Id(format!("call.{}", index + 1)),
                name: "write".into(),
                arguments: rt::Arguments::Complete(json!({"path": "a.txt"})),
                metadata: Default::default(),
            },
            end: rt::NestedEnd::NotRun(*code),
        })
        .collect();
    let encoded_list = serde_json::to_value(&summaries).unwrap();
    for (index, (_, wire)) in cases.iter().enumerate() {
        assert_eq!(encoded_list[index]["end"], json!({"not_run": wire}));
    }
    let mut message = encode(
        rt::Id("tool-result".into()),
        &Message::ToolResult(ToolResultMessage {
            tool_call_id: "call".into(),
            tool_name: "script".into(),
            content: vec![InputContent::Text(TextContent {
                text: "done".into(),
                text_signature: None,
            })],
            details: Some(Value::Null),
            is_error: false,
            timestamp: 1,
        }),
    )
    .unwrap();
    message
        .metadata
        .insert(rt::NESTED_METADATA.into(), encoded_list);
    validate(&message).unwrap();
    let restored: rt::Message =
        serde_json::from_slice(&serde_json::to_vec(&message).unwrap()).unwrap();
    validate(&restored).unwrap();
    assert_eq!(rt::nested_calls(&restored).unwrap(), summaries);
    // An unknown not_run cause code is refused.
    let mut bad = message;
    bad.metadata.insert(
        rt::NESTED_METADATA.into(),
        json!([{"call": summaries[0].call, "end": {"not_run": "bogus"}}]),
    );
    assert!(validate(&bad).is_err());
}
