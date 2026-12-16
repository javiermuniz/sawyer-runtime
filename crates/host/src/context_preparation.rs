//! Context compaction with explicit protected boundaries and consumer inputs.
use crate::compaction::*;
use sawyer_runtime_interfaces::{AbortSignal, SimpleStreamOptions};
use sawyer_runtime_messages::{AssistantMessage, Context, Message, Model, ThinkingLevel};

pub struct Boundary {
    pub min_cut: usize,
    pub max_cut: usize,
    pub force: bool,
}
impl Default for Boundary {
    fn default() -> Self {
        Self {
            min_cut: 1,
            max_cut: usize::MAX,
            force: false,
        }
    }
}

/// All consumer policy and request data for one compaction attempt.
pub struct CompactionRequest<'a> {
    pub messages: &'a [Message],
    pub settings: &'a CompactionSettings,
    pub model: &'a Model,
    pub reasoning: Option<ThinkingLevel>,
    pub headers: Option<std::collections::BTreeMap<String, String>>,
    pub session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub signal: Option<AbortSignal>,
    pub boundary: Boundary,
    pub prompts: CompactionPrompts<'a>,
    /// Tool names and argument schemas belong to the consumer.
    pub extract_file_ops: fn(&Message, &mut FileOperations),
}

/// Auto-compaction before a turn. None means no safe cut or under threshold.
/// A successful result keeps the retained suffix unchanged. An error leaves
/// the caller's original messages untouched.
pub async fn compact<F, Fut, Clock>(
    request: CompactionRequest<'_>,
    complete: F,
    now_ms: Clock,
) -> Result<Option<(Vec<Message>, CompactionInfo)>, String>
where
    F: FnOnce(Context, SimpleStreamOptions) -> Fut,
    Fut: std::future::Future<Output = Result<AssistantMessage, String>>,
    Clock: FnOnce() -> i64,
{
    let CompactionRequest {
        messages,
        settings,
        model,
        reasoning,
        headers,
        session_id,
        parent_session_id,
        signal,
        boundary,
        prompts,
        extract_file_ops,
    } = request;
    let tokens_before = estimate_context_tokens(messages);
    if !settings.enabled
        || (!boundary.force
            && !should_compact(tokens_before, model.context_window as usize, settings))
    {
        return Ok(None);
    }
    // An earlier summary at the front is folded in as the previous summary, so
    // the cut must leave at least one real message to summarize after it.
    let previous_summary = messages
        .first()
        .and_then(|message| compaction_summary_text(message, &prompts));
    let first = usize::from(previous_summary.is_some());
    // The recent budget stays below the trigger point. Else this compaction
    // leaves the context above the point, and the next turn compacts again.
    let cut = find_message_cut_before(
        messages,
        auto_keep_recent_tokens(model.context_window as usize, settings),
        boundary.min_cut.max(first + 1),
        boundary.max_cut,
    );
    if cut == 0 {
        return Ok(None);
    }

    let mut file_ops = FileOperations::default();
    if let Some(previous) = previous_summary {
        extract_file_ops_from_summary(previous, &mut file_ops);
    }
    for message in &messages[first..cut] {
        extract_file_ops(message, &mut file_ops);
    }
    let generated = generate_summary(
        SummaryRequest {
            messages: &messages[first..cut],
            model,
            reserve_tokens: settings.reserve_tokens,
            previous_summary,
            custom_instructions: None,
            thinking_level: reasoning,
            signal,
            headers,
            session_id,
            parent_session_id,
            prompts,
        },
        complete,
    )
    .await
    .map_err(|e| e.to_string())?;

    let (read_files, modified_files) = compute_file_lists(&file_ops);
    let mut summary = generated.text;
    summary.push_str(&format_file_operations(&read_files, &modified_files));
    let summary_message = user_text_message(
        format!(
            "{}{summary}{}",
            prompts.summary_prefix, prompts.summary_suffix
        ),
        now_ms(),
    );
    // Compare estimates of what the summary replaces. The provider usage on a
    // kept assistant message still counts the replaced history.
    let replaced: usize = messages[..cut].iter().map(estimate_tokens).sum();
    let added = estimate_tokens(&summary_message);
    if added >= replaced {
        return Err(format!(
            "the summary did not shrink the context ({replaced} -> {added} tokens)"
        ));
    }
    let tokens_after = tokens_before.saturating_sub(replaced - added);
    let mut compacted = vec![summary_message];
    compacted.extend_from_slice(&messages[cut..]);
    let info = CompactionInfo {
        summary,
        tokens_before,
        tokens_after,
        messages_summarized: cut,
        messages_kept: messages.len() - cut,
        first_kept: messages[cut].clone(),
        omission: generated.omission,
        read_files,
        modified_files,
    };
    Ok(Some((compacted, info)))
}
