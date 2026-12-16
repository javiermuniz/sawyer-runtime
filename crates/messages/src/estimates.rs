//! Pure conservative token estimates and provider-usage accounting.
use crate::{AssistantContent, Message, StopReason, Usage, UserContent};
const ESTIMATED_IMAGE_CHARS: usize = 4800;

fn ceil_div(n: usize, d: usize) -> usize {
    n.div_ceil(d)
}

fn user_content_chars(content: &UserContent) -> usize {
    match content {
        UserContent::Text(text) => text.len(),
        UserContent::Blocks(blocks) => blocks
            .iter()
            .map(|b| match b {
                crate::InputContent::Text(t) => t.text.len(),
                crate::InputContent::Image(_) => ESTIMATED_IMAGE_CHARS,
            })
            .sum(),
    }
}

fn input_content_chars(content: &[crate::InputContent]) -> usize {
    content
        .iter()
        .map(|b| match b {
            crate::InputContent::Text(t) => t.text.len(),
            crate::InputContent::Image(_) => ESTIMATED_IMAGE_CHARS,
        })
        .sum()
}

/// Estimate one message's token count with a conservative `chars / 4` heuristic.
pub fn estimate_tokens(message: &Message) -> usize {
    match message {
        Message::User(u) => ceil_div(user_content_chars(&u.content), 4),
        Message::Assistant(a) => {
            let mut chars = 0;
            for block in &a.content {
                match block {
                    AssistantContent::Text(t) => chars += t.text.len(),
                    AssistantContent::Thinking(t) => chars += t.thinking.len(),
                    AssistantContent::ToolCall(tc) => {
                        chars += tc.name.len()
                            + serde_json::to_string(&tc.arguments)
                                .map(|s| s.len())
                                .unwrap_or(0);
                    }
                }
            }
            ceil_div(chars, 4)
        }
        Message::ToolResult(tr) => ceil_div(input_content_chars(&tr.content), 4),
    }
}

/// Total context tokens from provider usage (`totalTokens`, else the sum).
pub fn calculate_context_tokens(usage: &Usage) -> usize {
    let total = usage.total_tokens;
    let total = if total > 0 {
        total
    } else {
        usage.input + usage.output + usage.cache_read + usage.cache_write
    };
    total as usize
}

fn assistant_usage(message: &Message) -> Option<&Usage> {
    match message {
        Message::Assistant(a)
            if !matches!(a.stop_reason, StopReason::Aborted | StopReason::Error) =>
        {
            Some(&a.usage)
        }
        _ => None,
    }
}

/// Estimated context tokens for a message list: prefer the most recent
/// assistant `usage` (authoritative) plus an estimate of everything after it.
pub fn estimate_context_tokens(messages: &[Message]) -> usize {
    let last_usage = messages
        .iter()
        .enumerate()
        .rev()
        .find_map(|(i, m)| assistant_usage(m).map(|u| (i, u)));

    match last_usage {
        None => messages.iter().map(estimate_tokens).sum(),
        Some((index, usage)) => {
            let trailing: usize = messages[index + 1..].iter().map(estimate_tokens).sum();
            calculate_context_tokens(usage) + trailing
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AssistantMessage, TextContent, UserMessage};
    fn user(text: &str) -> Message {
        Message::User(UserMessage {
            content: UserContent::Text(text.to_string()),
            timestamp: 0,
        })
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

    #[test]
    fn estimate_tokens_is_chars_over_four() {
        // 8 chars -> 2 tokens.
        assert_eq!(estimate_tokens(&user("abcdefgh")), 2);
        // 9 chars -> ceil(9/4) = 3.
        assert_eq!(estimate_tokens(&user("abcdefghi")), 3);
    }

    #[test]
    fn context_tokens_prefer_provider_usage_plus_trailing() {
        let messages = vec![
            user("old message"),
            assistant_with_usage("reply", 1000),
            user("aaaaaaaa"), // 8 chars -> 2 tokens trailing
        ];
        // 1000 (usage) + 2 (trailing user) = 1002.
        assert_eq!(estimate_context_tokens(&messages), 1002);
    }

    #[test]
    fn context_tokens_fall_back_to_estimate_without_usage() {
        let messages = vec![user("abcdefgh"), user("abcdefgh")]; // 2 + 2
        assert_eq!(estimate_context_tokens(&messages), 4);
    }

    proptest::proptest! {
        #![proptest_config(proptest::test_runner::Config::with_cases(128))]
        #[test]
        fn prop_latest_successful_usage_overrides_earlier_history(
            prefix in ".{0,512}", total in 1u64..1_000_000,
            tail in proptest::collection::vec(".{0,128}", 0..8), failed in proptest::bool::ANY,
        ) {
            let mut messages = vec![user(&prefix), assistant_with_usage("reply", total)];
            let mut expected = total as usize;
            for text in tail {
                // Count UTF-8 bytes independently in groups of four.
                let bytes = text.into_bytes();
                expected += bytes.chunks(4).count();
                messages.push(user(std::str::from_utf8(&bytes).unwrap()));
            }
            if failed {
                let Message::Assistant(mut interrupted) = assistant_with_usage("bad", u64::MAX) else { unreachable!() };
                interrupted.stop_reason = StopReason::Error;
                messages.push(Message::Assistant(interrupted));
                expected += 1;
            }
            proptest::prop_assert_eq!(estimate_context_tokens(&messages), expected);
        }
    }
}
