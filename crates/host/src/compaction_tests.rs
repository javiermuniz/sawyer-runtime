use super::*;
use sawyer_runtime_messages::{AssistantMessage, InputContent, TextContent, Usage};
const TEST_PREFIX: &str = "<test-summary>";
const TEST_SUFFIX: &str = "</test-summary>";
const PROMPTS: CompactionPrompts<'static> = CompactionPrompts {
    system: "test-system",
    summarize: "test-summarize",
    update: "test-update",
    retry: "Under {words} words.",
    omitted: "[... {count} messages omitted]",
    summary_prefix: TEST_PREFIX,
    summary_suffix: TEST_SUFFIX,
};
fn user(text: &str) -> Message {
    user_text_message(text.to_string(), 0)
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(128))]
    #[test]
    fn prop_stored_compaction_is_independent_of_message_payloads(
        summary in ".{0,1024}", kept in ".{0,1024}",
        summarized in 0usize..10000, count in 0usize..10000,
    ) {
        let info = CompactionInfo {
            summary, first_kept: user(&kept),
            messages_summarized: summarized, messages_kept: count,
            tokens_before: 100, tokens_after: 50,
            omission: InputOmission { omitted_messages: 2, truncated_items: 3 },
            read_files: vec!["read.rs".into()], modified_files: vec!["write.rs".into()],
        };
        let value = serde_json::to_value(StoredCompaction::from(&info)).unwrap();
        proptest::prop_assert_eq!(value, serde_json::json!({
            "tokens_before":100,"tokens_after":50,
            "omission":{"omitted_messages":2,"truncated_items":3},
            "read_files":["read.rs"],"modified_files":["write.rs"]
        }));
    }
}

#[test]
fn stored_compaction_refuses_old_duplicate_fields() {
    for (field, value) in [
        ("summary", serde_json::json!("old summary")),
        (
            "first_kept",
            serde_json::to_value(user("old message")).unwrap(),
        ),
        ("messages_summarized", serde_json::json!(2)),
        ("messages_kept", serde_json::json!(3)),
    ] {
        let mut stored = serde_json::json!({
            "tokens_before":100,"tokens_after":50,
            "omission":{"omitted_messages":0,"truncated_items":0},
            "read_files":[],"modified_files":[]
        });
        stored[field] = value;
        assert!(
            serde_json::from_value::<StoredCompaction>(stored).is_err(),
            "{field}"
        );
    }
}

fn assistant_with_usage(text: &str, total_tokens: u64) -> Message {
    Message::Assistant(AssistantMessage {
        content: vec![AssistantContent::Text(TextContent {
            text: text.to_string(),
            text_signature: None,
        })],
        usage: Usage {
            total_tokens,
            ..Default::default()
        },
        stop_reason: StopReason::Stop,
        ..Default::default()
    })
}

fn tool_call(id: &str) -> Message {
    Message::Assistant(AssistantMessage {
        content: vec![AssistantContent::ToolCall(
            sawyer_runtime_messages::ToolCall {
                id: id.to_string(),
                name: "echo".to_string(),
                arguments: serde_json::json!({}),
                thought_signature: None,
            },
        )],
        stop_reason: StopReason::ToolUse,
        ..Default::default()
    })
}

fn tool_result(id: &str, text: &str) -> Message {
    Message::ToolResult(sawyer_runtime_messages::ToolResultMessage {
        tool_call_id: id.to_string(),
        tool_name: "echo".to_string(),
        content: vec![InputContent::Text(TextContent {
            text: text.to_string(),
            text_signature: None,
        })],
        details: None,
        is_error: false,
        timestamp: 0,
    })
}

#[test]
fn should_compact_respects_threshold_and_enabled() {
    // At 100 percent, only the reserve cap sets the trigger point.
    let s = CompactionSettings {
        enabled: true,
        threshold_percent: 100,
        reserve_tokens: 100,
        keep_recent_tokens: 50,
    };
    assert!(should_compact(950, 1000, &s)); // 950 > 900
    assert!(!should_compact(900, 1000, &s)); // 900 !> 900
    let disabled = CompactionSettings {
        enabled: false,
        ..s
    };
    assert!(!should_compact(9999, 1000, &disabled));
    let disabled_at_default = CompactionSettings {
        enabled: false,
        ..Default::default()
    };
    assert!(!should_compact(199_999, 200_000, &disabled_at_default));
}

#[test]
fn default_settings_compact_above_half_the_window() {
    let s = CompactionSettings::default();
    assert_eq!(s.threshold_percent, 50);
    assert_eq!(compaction_trigger_tokens(200_000, &s), 100_000);
    assert!(!should_compact(99_999, 200_000, &s)); // below the point
    assert!(!should_compact(100_000, 200_000, &s)); // at the point
    assert!(should_compact(100_001, 200_000, &s)); // above the point
    assert_eq!(compaction_trigger_tokens(1_000_000, &s), 256_000);
}

#[test]
fn threshold_percent_moves_the_trigger_point() {
    let s = CompactionSettings {
        threshold_percent: 80,
        ..Default::default()
    };
    assert_eq!(compaction_trigger_tokens(200_000, &s), 160_000);
    assert!(!should_compact(160_000, 200_000, &s));
    assert!(should_compact(160_001, 200_000, &s));
    // The percent point rounds down.
    let one = CompactionSettings {
        threshold_percent: 1,
        reserve_tokens: 0,
        ..Default::default()
    };
    assert_eq!(compaction_trigger_tokens(199, &one), 1);
}

#[test]
fn reserve_tokens_caps_the_trigger_point() {
    // 100 percent gives the old limit: `context_window - reserve_tokens`.
    let s = CompactionSettings {
        threshold_percent: 100,
        ..Default::default()
    };
    assert_eq!(s.reserve_tokens, 16_384);
    assert_eq!(compaction_trigger_tokens(200_000, &s), 183_616);
    assert!(!should_compact(183_616, 200_000, &s));
    assert!(should_compact(183_617, 200_000, &s));
    // A value above 100 counts as 100.
    let above = CompactionSettings {
        threshold_percent: 255,
        ..s
    };
    assert_eq!(compaction_trigger_tokens(200_000, &above), 183_616);
}

#[test]
fn reserve_cap_wins_in_a_small_window() {
    // Half of the window is 12_000. The reserve leaves 24_000 - 16_384.
    let s = CompactionSettings::default();
    assert_eq!(compaction_trigger_tokens(24_000, &s), 7_616);
    assert!(!should_compact(7_616, 24_000, &s));
    assert!(should_compact(7_617, 24_000, &s));
    // A reserve larger than the window puts the point at zero.
    assert_eq!(compaction_trigger_tokens(10_000, &s), 0);
    assert!(should_compact(1, 10_000, &s));
    assert!(!should_compact(0, 10_000, &s));
}

#[test]
fn auto_keep_budget_stays_below_the_trigger_point() {
    // The default trigger point of a large window leaves the budget as set.
    let s = CompactionSettings::default();
    assert_eq!(s.keep_recent_tokens, 20_000);
    assert_eq!(auto_keep_recent_tokens(200_000, &s), 20_000);
    // A low percent puts the trigger point below `keep_recent_tokens`.
    let low = CompactionSettings {
        threshold_percent: 5,
        ..s
    };
    assert_eq!(compaction_trigger_tokens(200_000, &low), 10_000);
    assert_eq!(auto_keep_recent_tokens(200_000, &low), 5_000);
    // A small window does the same at the default percent.
    assert_eq!(compaction_trigger_tokens(32_768, &s), 16_384);
    assert_eq!(auto_keep_recent_tokens(32_768, &s), 8_192);
    // An unknown window keeps the budget as set.
    assert_eq!(auto_keep_recent_tokens(0, &s), 20_000);
}

#[test]
fn trigger_point_does_not_overflow() {
    let s = CompactionSettings {
        threshold_percent: 100,
        reserve_tokens: 0,
        ..Default::default()
    };
    assert_eq!(compaction_trigger_tokens(usize::MAX, &s), 256_000);
    let half = CompactionSettings {
        threshold_percent: 50,
        ..s
    };
    assert_eq!(compaction_trigger_tokens(usize::MAX, &half), 256_000);
}

#[test]
fn serialize_conversation_labels_roles() {
    let messages = vec![user("hello"), assistant_with_usage("hi there", 0)];
    let text = serialize_conversation(&messages);
    assert!(text.contains("[User]: hello"));
    assert!(text.contains("[Assistant]: hi there"));
}

#[test]
fn format_file_operations_is_empty_when_nothing_touched() {
    assert_eq!(format_file_operations(&[], &[]), "");
}

#[test]
fn no_cut_starts_inside_a_tool_call_unit() {
    // A user message (for example a steer) between a tool call and its
    // result is not a turn boundary.
    let messages = vec![
        user("task"),
        tool_call("a"),
        user("steer"),
        tool_result("a", "out"),
        assistant_with_usage("next", 0),
    ];
    assert_eq!(
        safe_cut_starts(&messages),
        vec![true, true, false, false, true]
    );
    assert_eq!(find_message_cut(&messages, 1, 1), 4);
    // With a larger budget the cut snaps back to the safe start of the unit.
    assert_eq!(find_message_cut(&messages, 3, 1), 1);
}

#[test]
fn tool_call_with_no_result_does_not_block_later_cuts() {
    let messages = vec![user("old"), tool_call("lost"), user("new")];
    assert_eq!(safe_cut_starts(&messages), vec![true, true, true]);
    assert_eq!(find_message_cut(&messages, 1, 1), 2);
}

#[test]
fn oversized_turn_falls_back_to_an_assistant_start() {
    let big = "x".repeat(4000);
    let messages = vec![
        user(&big),
        tool_call("a"),
        tool_result("a", &big),
        tool_call("b"),
        tool_result("b", &big),
    ];
    // No user boundary after index 0: cut before the last complete unit.
    assert_eq!(find_message_cut(&messages, 1, 1), 3);
    // A single message is never cut away from itself.
    assert_eq!(find_message_cut(&messages[..1], 1, 1), 0);
    // Only a tool result after the minimum: nothing safe.
    assert_eq!(find_message_cut(&messages[..3], 1, 2), 0);
}

#[test]
fn bounded_input_keeps_everything_when_it_fits() {
    let messages = vec![user("hello"), assistant_with_usage("hi", 0)];
    let (text, omission) = serialize_bounded(&messages, 1000, PROMPTS.omitted).expect("fits");
    assert_eq!(text, serialize_conversation(&messages));
    assert!(omission.is_empty());
}

#[test]
fn bounded_input_omits_middle_messages_and_marks_the_gap() {
    let mut messages = vec![user("THE TASK")];
    for i in 0..50 {
        messages.push(assistant_with_usage(
            &format!("step {i} {}", "z".repeat(100)),
            0,
        ));
    }
    let (text, omission) = serialize_bounded(&messages, 1200, PROMPTS.omitted).expect("bounded");
    assert!(text.len() <= 1200, "{}", text.len());
    assert!(text.starts_with("[User]: THE TASK"));
    assert!(text.contains("step 49"));
    assert!(omission.omitted_messages > 0);
    assert!(text.contains(&format!(
        "[... {} messages omitted",
        omission.omitted_messages
    )));
    assert!(!text.contains("{count}"));
}

#[test]
fn bounded_input_truncates_an_oversized_item_and_counts_it() {
    let messages = vec![user(&"q".repeat(100_000)), assistant_with_usage("ok", 0)];
    let (text, omission) = serialize_bounded(&messages, 20_000, PROMPTS.omitted).expect("bounded");
    assert!(text.len() <= 20_000);
    assert_eq!(omission.truncated_items, 1);
    assert_eq!(omission.omitted_messages, 0);
    assert!(text.contains("[Assistant]: ok"));
}

#[test]
fn bounded_input_counts_a_cut_even_when_the_marker_has_the_same_length() {
    let messages = [user(&"x".repeat(8036)), user(&"y".repeat(10_000))];
    let (text, omission) = serialize_bounded(&messages, 16_200, PROMPTS.omitted).unwrap();
    assert!(text.contains("\n\n[... 36 more characters truncated]"));
    assert_eq!(omission.truncated_items, 2);
    assert_eq!(omission.omitted_messages, 0);
}

#[test]
fn bounded_input_only_materializes_the_selected_text() {
    let messages = [user(&"🦀".repeat(250_000)), assistant_with_usage("ok", 0)];
    let (result, memory) =
        crate::test_allocations::memory(|| serialize_bounded(&messages, 40_000, PROMPTS.omitted));
    let (text, omission) = result.unwrap();
    assert_eq!(omission.truncated_items, 1);
    assert_eq!(
        text,
        format!(
            "[User]: {}\n\n[... 242000 more characters truncated]\n\n[Assistant]: ok",
            "🦀".repeat(8000)
        )
    );
    assert!(memory.peak < 200_000, "{memory:?}");
}

#[test]
fn bounded_input_preserves_groups_and_cuts_only_over_budget() {
    let Message::Assistant(mut assistant) = tool_call("id") else {
        panic!("assistant")
    };
    for text in ["é".repeat(8001), "second".into()] {
        assistant.content.push(AssistantContent::Text(TextContent {
            text,
            ..Default::default()
        }));
    }
    assistant.content.push(AssistantContent::Thinking(
        sawyer_runtime_messages::ThinkingContent {
            thinking: "plan".into(),
            ..Default::default()
        },
    ));
    let messages = [
        user(""),
        Message::Assistant(assistant),
        tool_result("id", &"a".repeat(2001)),
    ];
    let expected = format!("[Assistant thinking]: plan\n\n[Assistant]: {}\nsecond\n\n[Assistant tool calls]: echo({{}})\n\n[Tool result]: {}\n\n[... 1 more characters truncated]", "é".repeat(8001), "a".repeat(2000));
    assert_eq!(
        serialize_bounded(&messages, expected.len(), PROMPTS.omitted),
        Some((expected, InputOmission::default()))
    );
}

#[test]
fn bounded_input_is_none_when_nothing_fits() {
    let messages = vec![user(&"q".repeat(100_000))];
    assert!(serialize_bounded(&messages, 100, PROMPTS.omitted).is_none());
}

#[test]
fn summary_message_round_trips_its_file_lists() {
    let summary = format!(
        "S{}",
        format_file_operations(&["/r.rs".to_string()], &["/m.rs".to_string()])
    );
    let message = user_text_message(format!("{TEST_PREFIX}{summary}{TEST_SUFFIX}"), 0);
    let text = compaction_summary_text(&message, &PROMPTS).expect("a summary message");
    assert_eq!(text, summary);
    let mut ops = FileOperations::default();
    extract_file_ops_from_summary(text, &mut ops);
    assert_eq!(
        compute_file_lists(&ops),
        (vec!["/r.rs".to_string()], vec!["/m.rs".to_string()])
    );
    assert!(compaction_summary_text(&user("plain"), &PROMPTS).is_none());
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(128))]
    #[test]
    fn prop_bounded_cut_preserves_complete_units(groups in 1usize..8,keep in 1usize..2048,min_cut in 0usize..25,max_cut in 0usize..25) {
        let mut messages=Vec::new();
        for i in 0..groups {
            messages.push(user("request"));
            messages.push(tool_call(&i.to_string()));
            messages.push(tool_result(&i.to_string(),"answer"));
        }
        let cut=find_message_cut_before(&messages,keep,min_cut,max_cut);
        if cut>0 {
            proptest::prop_assert!(cut>=min_cut && cut<=max_cut && cut<messages.len());
            // The generated units are user, call, result. A result may not
            // be the start of the suffix, independently of the cut helper.
            proptest::prop_assert_ne!(cut%3,2);
        }
    }
}

fn model() -> Model {
    Model {
        id: "fixture".into(),
        name: "fixture".into(),
        api: "fixture".into(),
        provider: "fixture".into(),
        base_url: String::new(),
        reasoning: true,
        thinking_level_map: None,
        input: vec![],
        cost: Default::default(),
        context_window: 32_000,
        max_tokens: 100,
        headers: None,
        compat: None,
    }
}
fn response(text: &str) -> AssistantMessage {
    let Message::Assistant(message) = assistant_with_usage(text, 0) else {
        unreachable!()
    };
    message
}

#[test]
fn summary_call_receives_exact_prompt_budget_identity_and_signal() {
    use std::collections::BTreeMap;
    let signal = AbortSignal::new();
    signal.abort();
    for reasoning in [false, true] {
        let mut model = model();
        model.reasoning = reasoning;
        let headers = BTreeMap::from([("session-extra".into(), "value".into())]);
        let result = futures::executor::block_on(generate_summary(
            SummaryRequest {
                messages: &[user("source")],
                model: &model,
                reserve_tokens: 1000,
                previous_summary: Some("previous"),
                custom_instructions: Some("extra"),
                thinking_level: Some(ThinkingLevel::High),
                signal: Some(signal.clone()),
                headers: Some(headers.clone()),
                session_id: Some("session-id".into()),
                parent_session_id: Some("parent-id".into()),
                prompts: PROMPTS,
            },
            |context, options| {
                assert_eq!(context.system_prompt.as_deref(), Some("test-system"));
                assert_eq!(context.messages, vec![user("<conversation>\n[User]: source\n</conversation>\n\n<previous-summary>\nprevious\n</previous-summary>\n\ntest-update\n\nAdditional instructions:\nextra")]);
                assert!(context.tools.is_none());
                assert_eq!(options.base.max_tokens, Some(100));
                assert_eq!(options.reasoning, reasoning.then_some(ThinkingLevel::High));
                assert_eq!(options.base.headers.as_ref(), Some(&headers));
                assert_eq!(options.base.session_id.as_deref(), Some("session-id"));
                assert_eq!(options.base.parent_session_id.as_deref(), Some("parent-id"));
                assert!(options.base.signal.unwrap().aborted());
                std::future::ready(Ok(response("result")))
            },
        )).unwrap();
        assert_eq!(result.text, "result");
        assert!(result.omission.is_empty());
    }
}

#[test]
fn cutoff_retry_rebuilds_the_input_and_only_returns_complete_text() {
    use sawyer_runtime_messages::{FailureClass, ProviderFailure};
    for (model_cap, expected_cap) in [(0, 800), (700, 700), (2000, 1000)] {
        let model = Model {
            context_window: 2390,
            max_tokens: model_cap,
            ..model()
        };
        let messages = [
            user(&"a".repeat(580)),
            user(&"b".repeat(580)),
            user("latest"),
        ];
        for (class, attempts) in [(FailureClass::OutputLimit, 2), (FailureClass::Permanent, 1)] {
            let mut calls = 0;
            let result = futures::executor::block_on(generate_summary(
                SummaryRequest {
                    messages: &messages,
                    model: &model,
                    reserve_tokens: 1000,
                    previous_summary: Some("previous"),
                    custom_instructions: Some("custom"),
                    thinking_level: None,
                    signal: None,
                    headers: None,
                    session_id: Some("session".into()),
                    parent_session_id: None,
                    prompts: PROMPTS,
                },
                |context, options| {
                    calls += 1;
                    let sent = serde_json::to_string(&context.messages).unwrap();
                    for marker in ["latest", "previous", "custom"] {
                        assert!(sent.contains(marker));
                    }
                    assert_eq!(options.base.session_id.as_deref(), Some("session"));
                    let message = if calls == 1 {
                        assert!(!sent.contains("Under "));
                        assert!(sent.contains(&"b".repeat(580)));
                        assert_eq!(options.base.max_tokens, Some(800.min(expected_cap)));
                        AssistantMessage {
                            stop_reason: StopReason::Error,
                            failure: Some(Box::new(ProviderFailure {
                                class,
                                status: None,
                                retry_after_ms: None,
                            })),
                            error_message: Some("response.incomplete: max_output_tokens".into()),
                            ..response("discard")
                        }
                    } else {
                        assert!(sent.contains("Under "));
                        assert_eq!(options.base.max_tokens, Some(expected_cap));
                        assert_eq!(sent.contains(&"b".repeat(580)), expected_cap != 1000);
                        response("complete")
                    };
                    std::future::ready(Ok(message))
                },
            ));
            assert_eq!(calls, attempts);
            if attempts == 2 {
                let result = result.unwrap();
                assert_eq!(result.text, "complete");
                assert_eq!(
                    result.omission.omitted_messages,
                    usize::from(expected_cap == 1000)
                );
            } else {
                assert!(result.is_err());
            }
        }
    }
}

#[test]
fn cancelled_cutoff_does_not_retry() {
    let signal = AbortSignal::new();
    let mut calls = 0;
    let result = futures::executor::block_on(generate_summary(
        SummaryRequest {
            messages: &[user("history")],
            model: &model(),
            reserve_tokens: 1000,
            previous_summary: None,
            custom_instructions: None,
            thinking_level: None,
            signal: Some(signal.clone()),
            headers: None,
            session_id: None,
            parent_session_id: None,
            prompts: PROMPTS,
        },
        |_, _| {
            calls += 1;
            signal.abort();
            std::future::ready(Ok(AssistantMessage {
                stop_reason: StopReason::Length,
                ..response("partial")
            }))
        },
    ));
    assert!(result.unwrap_err().to_string().contains("aborted"));
    assert_eq!(calls, 1);
}

#[test]
fn preparation_and_no_cut_do_not_dispatch_or_sample_time() {
    use crate::context_preparation::{compact, Boundary, CompactionRequest};
    let tiny = Model {
        context_window: 1,
        ..model()
    };
    let error = futures::executor::block_on(generate_summary(
        SummaryRequest {
            messages: &[user("too large")],
            model: &tiny,
            reserve_tokens: 100,
            previous_summary: None,
            custom_instructions: None,
            thinking_level: None,
            signal: None,
            headers: None,
            session_id: None,
            parent_session_id: None,
            prompts: PROMPTS,
        },
        |_, _| async { panic!("dispatch before input validation") },
    ))
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "summary generation failed: the history to summarize does not fit the model window"
    );
    for settings in [
        CompactionSettings {
            enabled: false,
            ..Default::default()
        },
        CompactionSettings::default(),
    ] {
        let result = futures::executor::block_on(compact(
            CompactionRequest {
                messages: &[user("one")],
                settings: &settings,
                model: &model(),
                reasoning: None,
                headers: None,
                session_id: None,
                parent_session_id: None,
                signal: None,
                boundary: Boundary {
                    force: true,
                    ..Default::default()
                },
                prompts: PROMPTS,
                extract_file_ops: |_, _| panic!("extract without a cut"),
            },
            |_, _| async { panic!("dispatch without a cut") },
            || panic!("clock without summary"),
        ))
        .unwrap();
        assert!(result.is_none());
    }
}

#[test]
fn compact_samples_time_after_summary_and_preserves_the_retained_suffix() {
    use crate::context_preparation::{compact, Boundary, CompactionRequest};
    use std::cell::Cell;
    let completed = Cell::new(false);
    let messages = vec![
        user(&"old ".repeat(1000)),
        user("retained"),
        tool_call("tail"),
    ];
    let settings = CompactionSettings {
        reserve_tokens: 1000,
        keep_recent_tokens: 1,
        ..Default::default()
    };
    let (after, info) = futures::executor::block_on(compact(
        CompactionRequest {
            messages: &messages,
            settings: &settings,
            model: &model(),
            reasoning: None,
            headers: None,
            session_id: None,
            parent_session_id: None,
            signal: None,
            boundary: Boundary {
                min_cut: 1,
                max_cut: 1,
                force: true,
            },
            prompts: PROMPTS,
            extract_file_ops: |_, _| {},
        },
        |_, _| async {
            completed.set(true);
            Ok(response("brief"))
        },
        || {
            assert!(completed.get());
            54321
        },
    ))
    .unwrap()
    .unwrap();
    assert_eq!(&after[1..], &messages[1..]);
    assert_eq!(
        after[0],
        user_text_message("<test-summary>brief</test-summary>".into(), 54321)
    );
    assert_eq!(info.first_kept, messages[1]);
    assert_eq!((info.messages_summarized, info.messages_kept), (1, 2));
}

proptest::proptest! {
    #![proptest_config(proptest::test_runner::Config::with_cases(128))]
    #[test]
    fn prop_trigger_matches_integer_percent_and_reserve_cap(window in 0usize..1_000_000, reserve in 0usize..1_000_000, percent in 0u8..=255) {
        let settings = CompactionSettings { threshold_percent:percent, reserve_tokens:reserve, ..Default::default() };
        let expected = ((window / 100) * usize::from(percent.min(100)) + (window % 100) * usize::from(percent.min(100)) / 100).min(window.saturating_sub(reserve)).min(256_000);
        proptest::prop_assert_eq!(compaction_trigger_tokens(window, &settings), expected);
        proptest::prop_assert!(!should_compact(expected, window, &settings));
        proptest::prop_assert!(should_compact(expected+1, window, &settings));
    }
}

#[test]
fn compaction_uses_only_the_consumers_tool_schema() {
    use crate::context_preparation::{compact, Boundary, CompactionRequest};
    let call = |name: &str, arguments| {
        Message::Assistant(AssistantMessage {
            content: vec![AssistantContent::ToolCall(
                sawyer_runtime_messages::ToolCall {
                    id: name.into(),
                    name: name.into(),
                    arguments,
                    thought_signature: None,
                },
            )],
            ..Default::default()
        })
    };
    let messages = vec![
        user(&"history ".repeat(1000)),
        call(
            "inspect_resource",
            serde_json::json!({"locator":"custom-key"}),
        ),
        call("read", serde_json::json!({"path":"must-not-appear"})),
        user("retained"),
    ];
    let (_, info) = futures::executor::block_on(compact(
        CompactionRequest {
            messages: &messages,
            settings: &CompactionSettings::default(),
            model: &model(),
            reasoning: None,
            headers: None,
            session_id: None,
            parent_session_id: None,
            signal: None,
            boundary: Boundary {
                min_cut: 3,
                max_cut: 3,
                force: true,
            },
            prompts: PROMPTS,
            extract_file_ops: |message, ops| {
                if let Message::Assistant(assistant) = message {
                    for block in &assistant.content {
                        if let AssistantContent::ToolCall(call) = block {
                            if call.name == "inspect_resource" {
                                ops.read
                                    .insert(call.arguments["locator"].as_str().unwrap().into());
                            }
                        }
                    }
                }
            },
        },
        |_, _| async { Ok(response("brief")) },
        || 0,
    ))
    .unwrap()
    .unwrap();
    assert_eq!(info.read_files, ["custom-key"]);
    assert!(!info.summary.contains("must-not-appear"));
    assert_eq!(info.first_kept, messages[3]);
}

#[test]
fn unusable_summary_leaves_the_original_context_available() {
    use crate::context_preparation::{compact, Boundary, CompactionRequest};
    let source = vec![user(&"old ".repeat(300)), user("keep"), tool_call("tail")];
    let original = source.clone();
    let oversized = "expansion ".repeat(1000);
    for (text, stop, reason) in [
        (" \n", StopReason::Stop, "model returned an empty summary"),
        (
            "partial",
            StopReason::Length,
            "the summary was cut off at the output limit",
        ),
        (
            oversized.as_str(),
            StopReason::Stop,
            "the summary did not shrink the context",
        ),
    ] {
        let mut summary = response(text);
        summary.stop_reason = stop;
        let rejected = futures::executor::block_on(compact(
            CompactionRequest {
                messages: &source,
                settings: &CompactionSettings {
                    keep_recent_tokens: 1,
                    reserve_tokens: 1000,
                    ..Default::default()
                },
                model: &model(),
                reasoning: None,
                headers: None,
                session_id: None,
                parent_session_id: None,
                signal: None,
                boundary: Boundary {
                    min_cut: 1,
                    max_cut: 1,
                    force: true,
                },
                prompts: PROMPTS,
                extract_file_ops: |_, _| {},
            },
            |_, _| std::future::ready(Ok(summary.clone())),
            || 1,
        ))
        .unwrap_err();
        assert!(rejected.contains(reason), "{rejected}");
        assert_eq!(source, original);
    }
}
