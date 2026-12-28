//! Message-only compaction; prompts, dispatch and timestamps belong to the consumer.
use sawyer_runtime_interfaces::{AbortSignal, SimpleStreamOptions, StreamOptions};
pub use sawyer_runtime_messages::estimates::{
    calculate_context_tokens, estimate_context_tokens, estimate_tokens,
};
use sawyer_runtime_messages::{
    AssistantContent, AssistantMessage, Context as LlmContext, InputContent, Message, Model,
    StopReason, ThinkingLevel, UserContent, UserMessage,
};
use serde::{Deserialize, Serialize};
use std::{borrow::Cow, collections::BTreeSet, sync::Arc};

/// Consumer-owned prompt text and summary wrapping, borrowed unchanged.
#[derive(Clone, Copy)]
pub struct CompactionPrompts<'a> {
    pub system: &'a str,
    pub summarize: &'a str,
    pub update: &'a str,
    /// Additional instructions after a cutoff. `{words}` is the shorter target.
    pub retry: &'a str,
    pub omitted: &'a str,
    pub summary_prefix: &'a str,
    pub summary_suffix: &'a str,
}

#[derive(Debug, thiserror::Error)]
#[error("summary generation failed: {0}")]
pub struct SummaryError(pub String);

const TOOL_RESULT_MAX_CHARS: usize = 2000;
/// The cap of one user, assistant, or tool-call item when the summary input
/// does not fit the model window as is.
const ITEM_MAX_CHARS: usize = 8000;
/// Characters per token for the summary input bound. Lower than the `chars / 4`
/// estimate, so dense text (code, JSON) still fits the window.
const SUMMARY_INPUT_CHARS_PER_TOKEN: usize = 3;
/// Tokens kept free in the summary request for the wrapper text and estimate
/// error.
const SUMMARY_INPUT_MARGIN_TOKENS: usize = 1024;

/// What the bounded summary input left out (see [`generate_summary`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputOmission {
    /// Whole messages left out of the summary input.
    pub omitted_messages: usize,
    /// Items (texts, tool calls, tool results) cut to a shorter length.
    pub truncated_items: usize,
}

impl InputOmission {
    /// Whether the summary input carried the full serialized history.
    pub fn is_empty(&self) -> bool {
        self.omitted_messages == 0 && self.truncated_items == 0
    }
}

/// A generated summary and what its input left out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GeneratedSummary {
    pub text: String,
    pub omission: InputOmission,
}

/// Information about an auto-compaction that fired inside the agent loop, handed
/// to the consumer callback so the caller can
/// persist a matching session compaction entry (the loop only shrinks its
/// in-memory context — persistence is the caller's concern).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CompactionInfo {
    /// Summary text (already including any `<read-files>`/`<modified-files>`
    /// sections), unwrapped — the caller applies its own prefix/suffix.
    pub summary: String,
    /// Estimated context tokens before compaction.
    pub tokens_before: usize,
    /// Estimated context tokens after compaction.
    pub tokens_after: usize,
    /// Number of in-context messages folded into the summary.
    pub messages_summarized: usize,
    /// Number of in-context messages kept after the summary.
    pub messages_kept: usize,
    /// The first kept message, so the caller can find the matching session
    /// entry in its session projection.
    pub first_kept: Message,
    /// What the summary input left out.
    pub omission: InputOmission,
    /// Files read (and not modified) in the compacted range, sorted.
    pub read_files: Vec<String>,
    /// Files written/edited in the compacted range, sorted.
    pub modified_files: Vec<String>,
}

/// Facts not already owned by the committed summary and retained messages.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StoredCompaction {
    pub tokens_before: usize,
    pub tokens_after: usize,
    pub omission: InputOmission,
    pub read_files: Vec<String>,
    pub modified_files: Vec<String>,
}

impl From<&CompactionInfo> for StoredCompaction {
    fn from(info: &CompactionInfo) -> Self {
        let CompactionInfo {
            summary: _,
            tokens_before,
            tokens_after,
            messages_summarized: _,
            messages_kept: _,
            first_kept: _,
            omission,
            read_files,
            modified_files,
        } = info;
        Self {
            tokens_before: *tokens_before,
            tokens_after: *tokens_after,
            omission: *omission,
            read_files: read_files.clone(),
            modified_files: modified_files.clone(),
        }
    }
}

/// Sink invoked when in-loop auto-compaction fires (see [`CompactionInfo`]). An
/// `Arc<dyn Fn>` so consumers can clone the sink.
pub type CompactionHook = Arc<dyn Fn(CompactionInfo) + Send + Sync>;

/// File-operation details persisted on generated compaction entries, so a later
/// compaction can carry the lists forward.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionDetails {
    /// Files read (and not modified) in the compacted history.
    #[serde(default)]
    pub read_files: Vec<String>,
    /// Files written/edited in the compacted history.
    #[serde(default)]
    pub modified_files: Vec<String>,
}

/// File paths touched across a compacted range.
/// Sets use `BTreeSet` so the derived lists stay deterministic.
#[derive(Clone, Debug, Default)]
pub struct FileOperations {
    pub read: BTreeSet<String>,
    pub written: BTreeSet<String>,
    pub edited: BTreeSet<String>,
}

/// Compute sorted read-only and modified file lists from accumulated operations.
/// A file that was written or edited appears in the modified list only.
pub fn compute_file_lists(ops: &FileOperations) -> (Vec<String>, Vec<String>) {
    let modified: BTreeSet<&String> = ops.edited.iter().chain(ops.written.iter()).collect();
    let read_files: Vec<String> = ops
        .read
        .iter()
        .filter(|f| !modified.contains(*f))
        .cloned()
        .collect();
    let modified_files: Vec<String> = modified.into_iter().cloned().collect();
    (read_files, modified_files)
}

/// Format file lists as `<read-files>` and `<modified-files>` sections appended to a summary.
/// Returns an empty string when no files were touched.
pub fn format_file_operations(read_files: &[String], modified_files: &[String]) -> String {
    let mut sections: Vec<String> = Vec::new();
    if !read_files.is_empty() {
        sections.push(format!(
            "<read-files>\n{}\n</read-files>",
            read_files.join("\n")
        ));
    }
    if !modified_files.is_empty() {
        sections.push(format!(
            "<modified-files>\n{}\n</modified-files>",
            modified_files.join("\n")
        ));
    }
    if sections.is_empty() {
        String::new()
    } else {
        format!("\n\n{}", sections.join("\n\n"))
    }
}

/// The default of [`CompactionSettings::threshold_percent`].
pub const DEFAULT_THRESHOLD_PERCENT: u8 = 50;

/// Settings for the auto-compaction trigger and retained recent context.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CompactionSettings {
    /// Enable automatic compaction decisions (see [`should_compact`]).
    pub enabled: bool,
    /// The percent of the model's context window above which auto-compaction
    /// starts. A value above 100 counts as 100. `reserve_tokens` caps the
    /// trigger point, so 100 means "only the cap applies". A manual
    /// compaction in the consumer does not read this field.
    pub threshold_percent: u8,
    /// Tokens reserved for the summary prompt + output. This is the budget of
    /// the summary call. It is also the hard cap of the auto-compaction
    /// trigger: the trigger point is never above
    /// `context_window - reserve_tokens`.
    pub reserve_tokens: usize,
    /// Approximate recent-context tokens to keep after compaction. An
    /// auto-compaction keeps at most half of its trigger point
    /// ([`auto_keep_recent_tokens`]).
    pub keep_recent_tokens: usize,
}

impl Default for CompactionSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            threshold_percent: DEFAULT_THRESHOLD_PERCENT,
            reserve_tokens: 16_384,
            keep_recent_tokens: 20_000,
        }
    }
}

/// Leave 16,000 tokens below the 272,000-token pricing tier for estimation error and request overhead.
const AUTO_COMPACT_CAP: usize = 256_000;

/// Use the lowest of the percentage threshold, the available window, and the spend cap.
pub fn compaction_trigger_tokens(context_window: usize, settings: &CompactionSettings) -> usize {
    // The percent is at most 100, so the product fits in `u128` and the
    // quotient is at most `context_window`.
    let percent = u128::from(settings.threshold_percent.min(100));
    let percent_point = (context_window as u128 * percent / 100) as usize;
    percent_point
        .min(context_window.saturating_sub(settings.reserve_tokens))
        .min(AUTO_COMPACT_CAP)
}

/// The recent-context budget of an auto-compaction: `keep_recent_tokens`, but
/// at most half of the trigger point ([`compaction_trigger_tokens`]). With no
/// limit, a trigger point below `keep_recent_tokens` (a low
/// `threshold_percent`, or a small window) leaves the context above the
/// trigger point after each compaction, so each later turn compacts again.
/// The other half of the trigger point is room for the summary. A
/// `context_window` of 0 is an unknown window, so the budget stays as set.
pub fn auto_keep_recent_tokens(context_window: usize, settings: &CompactionSettings) -> usize {
    if context_window == 0 {
        return settings.keep_recent_tokens;
    }
    settings
        .keep_recent_tokens
        .min(compaction_trigger_tokens(context_window, settings) / 2)
}

/// Whether auto-compaction must run: the settings enable it, and
/// `context_tokens` is above the trigger point
/// ([`compaction_trigger_tokens`]). The comparison is strict.
pub fn should_compact(
    context_tokens: usize,
    context_window: usize,
    settings: &CompactionSettings,
) -> bool {
    settings.enabled && context_tokens > compaction_trigger_tokens(context_window, settings)
}

/// A synthetic `user` message carrying summary/custom text.
pub fn user_text_message(text: String, timestamp: i64) -> Message {
    Message::User(UserMessage {
        content: UserContent::Text(text),
        timestamp,
    })
}

/// For each message index, whether the retained history may start there. A
/// start is safe when it is not a tool result and no tool call before it has
/// its result at or after it. A tool call with no result anywhere (an aborted
/// turn) does not block later starts.
pub fn safe_cut_starts(messages: &[Message]) -> Vec<bool> {
    let mut safe: Vec<bool> = messages
        .iter()
        .map(|m| !matches!(m, Message::ToolResult(_)))
        .collect();
    let mut call_index: std::collections::HashMap<&str, usize> = Default::default();
    for (i, message) in messages.iter().enumerate() {
        match message {
            Message::Assistant(assistant) => {
                for block in &assistant.content {
                    if let AssistantContent::ToolCall(call) = block {
                        call_index.insert(call.id.as_str(), i);
                    }
                }
            }
            Message::ToolResult(result) => {
                if let Some(&call) = call_index.get(result.tool_call_id.as_str()) {
                    for slot in &mut safe[call + 1..=i] {
                        *slot = false;
                    }
                }
            }
            Message::User(_) => {}
            _ => safe[i] = false,
        }
    }
    safe
}

/// Message-level cut for compaction: the index of the first retained message,
/// keeping roughly `keep_recent_tokens`. `0` means there is nothing to
/// summarize. Every candidate is a safe start ([`safe_cut_starts`]) at or after
/// `min_cut`.
///
/// The cut prefers the nearest `user` message at or before the point where the
/// recent budget is reached. If no such turn boundary exists (one turn is
/// larger than the budget), it uses the nearest assistant message there, which
/// splits the turn between complete units. If neither exists, it uses the
/// first boundary after that point, with the same preference.
pub fn find_message_cut(messages: &[Message], keep_recent_tokens: usize, min_cut: usize) -> usize {
    find_message_cut_before(messages, keep_recent_tokens, min_cut, usize::MAX)
}

pub fn find_message_cut_before(
    messages: &[Message],
    keep_recent_tokens: usize,
    min_cut: usize,
    max_cut: usize,
) -> usize {
    let min_cut = min_cut.max(1);
    let max_cut = max_cut.min(messages.len().saturating_sub(1));
    if max_cut < min_cut {
        return 0;
    }
    let safe = safe_cut_starts(messages);
    let is_user = |i: usize| safe[i] && matches!(messages[i], Message::User(_));
    let is_unit = |i: usize| safe[i] && matches!(messages[i], Message::Assistant(_));

    let mut accumulated = 0usize;
    let mut recent_start = messages.len() - 1;
    for i in (0..messages.len()).rev() {
        accumulated += estimate_tokens(&messages[i]);
        recent_start = i;
        if accumulated >= keep_recent_tokens {
            break;
        }
    }
    let upper = recent_start.max(min_cut).min(max_cut);
    let before = || (min_cut..=upper).rev();
    let after = || upper + 1..=max_cut;
    before()
        .find(|&i| is_user(i))
        .or_else(|| before().find(|&i| is_unit(i)))
        .or_else(|| after().find(|&i| is_user(i)))
        .or_else(|| after().find(|&i| is_unit(i)))
        .unwrap_or(0)
}

/// The text of a compaction summary message (a `user` message wrapped in
/// the consumer's summary prefix and suffix), else `None`.
pub fn compaction_summary_text<'a>(
    message: &'a Message,
    prompts: &CompactionPrompts<'_>,
) -> Option<&'a str> {
    let Message::User(UserMessage {
        content: UserContent::Text(text),
        ..
    }) = message
    else {
        return None;
    };
    text.strip_prefix(prompts.summary_prefix)?
        .strip_suffix(prompts.summary_suffix)
}

/// Add the `<read-files>` / `<modified-files>` lists of an earlier summary
/// (written by [`format_file_operations`]) to `ops`, so a later compaction
/// carries them forward.
pub fn extract_file_ops_from_summary(summary: &str, ops: &mut FileOperations) {
    let section = |tag: &str| -> Vec<String> {
        let open = format!("<{tag}>\n");
        let close = format!("\n</{tag}>");
        let Some(start) = summary.rfind(&open) else {
            return Vec::new();
        };
        let body = &summary[start + open.len()..];
        let Some(end) = body.find(&close) else {
            return Vec::new();
        };
        body[..end]
            .lines()
            .filter(|l| !l.is_empty())
            .map(str::to_string)
            .collect()
    };
    ops.read.extend(section("read-files"));
    ops.edited.extend(section("modified-files"));
}

/// Serialize messages to plain text for the summarization prompt.
pub fn serialize_conversation(messages: &[Message]) -> String {
    render(&summary_items(messages))
}

fn block_text(blocks: &[InputContent]) -> Cow<'_, str> {
    let mut texts = blocks.iter().filter_map(|block| match block {
        InputContent::Text(t) => Some(t.text.as_str()),
        _ => None,
    });
    let mut text = Cow::Borrowed(texts.next().unwrap_or_default());
    for next in texts {
        text.to_mut().push_str(next);
    }
    text
}

// Each prefix includes its label or separator. Keep the item boundaries until
// the byte budget determines whether to cut items and whole messages.
type Items<'a> = Vec<(&'static str, Cow<'a, str>)>;

fn group<'a>(
    items: &mut Items<'a>,
    label: &'static str,
    separator: &'static str,
    mut parts: impl Iterator<Item = Cow<'a, str>>,
) {
    if let Some(first) = parts.next() {
        if !items.is_empty() {
            items.push(("\n\n", Cow::Borrowed("")));
        }
        items.push((label, first));
        items.extend(parts.map(|text| (separator, text)));
    }
}

fn summary_items(messages: &[Message]) -> Vec<Items<'_>> {
    let mut result = Vec::with_capacity(messages.len());
    for message in messages {
        let mut items = Vec::new();
        match message {
            Message::User(u) => {
                let text = match &u.content {
                    UserContent::Text(t) => Cow::Borrowed(t.as_str()),
                    UserContent::Blocks(blocks) => block_text(blocks),
                };
                if !text.is_empty() {
                    items.push(("[User]: ", text));
                }
            }
            Message::Assistant(a) => {
                group(
                    &mut items,
                    "[Assistant thinking]: ",
                    "\n",
                    a.content.iter().filter_map(|block| match block {
                        AssistantContent::Thinking(t) => Some(Cow::Borrowed(t.thinking.as_str())),
                        _ => None,
                    }),
                );
                group(
                    &mut items,
                    "[Assistant]: ",
                    "\n",
                    a.content.iter().filter_map(|block| match block {
                        AssistantContent::Text(t) => Some(Cow::Borrowed(t.text.as_str())),
                        _ => None,
                    }),
                );
                group(
                    &mut items,
                    "[Assistant tool calls]: ",
                    "; ",
                    a.content.iter().filter_map(|block| match block {
                        AssistantContent::ToolCall(tc) => {
                            Some(Cow::Owned(format!("{}({})", tc.name, tc.arguments)))
                        }
                        _ => None,
                    }),
                );
            }
            Message::ToolResult(tr) => {
                let text = block_text(&tr.content);
                if !text.is_empty() {
                    let text = truncate(&text, TOOL_RESULT_MAX_CHARS)
                        .map(Cow::Owned)
                        .unwrap_or(text);
                    items.push(("[Tool result]: ", text));
                }
            }
            _ => items.push(("[Unknown message]", Cow::Borrowed(""))),
        }
        if !items.is_empty() {
            result.push(items);
        }
    }
    result
}

fn message_len(items: &Items<'_>) -> usize {
    items
        .iter()
        .map(|(prefix, text)| prefix.len() + text.len())
        .sum()
}

fn rendered_len(messages: &[Items<'_>]) -> usize {
    messages.iter().map(message_len).sum::<usize>() + messages.len().saturating_sub(1) * 2
}

fn render(messages: &[Items<'_>]) -> String {
    let mut out = String::with_capacity(rendered_len(messages));
    for (i, items) in messages.iter().enumerate() {
        if i != 0 {
            out.push_str("\n\n");
        }
        for (prefix, text) in items {
            out.push_str(prefix);
            out.push_str(text);
        }
    }
    out
}

/// Serialize `messages` in at most `max_len` bytes. If the full text
/// does not fit, long items are cut ([`ITEM_MAX_CHARS`]). If it still does not
/// fit, messages are omitted from the middle: the first message (usually the
/// task) and as many recent messages as fit stay, with the supplied omitted marker in
/// the gap. `None` when not even one message fits.
pub fn serialize_bounded(
    messages: &[Message],
    max_len: usize,
    omitted_marker: &str,
) -> Option<(String, InputOmission)> {
    let mut messages = summary_items(messages);
    let mut omission = InputOmission::default();
    if rendered_len(&messages) <= max_len {
        return Some((render(&messages), omission));
    }

    for items in &mut messages {
        for (_, text) in items.iter_mut() {
            if let Some(cut) = truncate(text, ITEM_MAX_CHARS) {
                *text = Cow::Owned(cut);
                omission.truncated_items += 1;
            }
        }
        // A message with many tool calls is still bounded as a whole.
        if message_len(items) > 2 * ITEM_MAX_CHARS {
            let message = render(std::slice::from_ref(items));
            if let Some(cut) = truncate(&message, 2 * ITEM_MAX_CHARS) {
                items.clear();
                items.push(("", Cow::Owned(cut)));
                omission.truncated_items += 1;
            }
        }
    }
    if rendered_len(&messages) <= max_len {
        return Some((render(&messages), omission));
    }

    // Keep the first part and fill from the newest. Mark the gap.
    let sep = 2;
    let marker = |count: usize| omitted_marker.replace("{count}", &count.to_string());
    let mut used = marker(messages.len()).len() + 2 * sep;
    let mut floor = 0;
    if messages.len() > 1 && message_len(&messages[0]) + used <= max_len {
        used += message_len(&messages[0]);
        floor = 1;
    }
    let mut tail_start = messages.len();
    while tail_start > floor {
        let cost = message_len(&messages[tail_start - 1]) + sep;
        if used + cost > max_len {
            break;
        }
        tail_start -= 1;
        used += cost;
    }
    if tail_start == messages.len() {
        return None;
    }
    omission.omitted_messages = tail_start - floor;
    if omission.omitted_messages > 0 {
        let gap = vec![("", Cow::Owned(marker(omission.omitted_messages)))];
        messages.splice(floor..tail_start, [gap]);
    }
    Some((render(&messages), omission))
}

fn truncate(text: &str, max_chars: usize) -> Option<String> {
    if text.len() <= max_chars {
        return None;
    }
    let (end, _) = text.char_indices().nth(max_chars)?;
    let dropped = text[end..].chars().count();
    let kept = &text[..end];
    Some(format!(
        "{kept}\n\n[... {dropped} more characters truncated]"
    ))
}

/// Inputs for one compaction summary request.
pub struct SummaryRequest<'a> {
    pub messages: &'a [Message],
    pub model: &'a Model,
    pub reserve_tokens: usize,
    pub previous_summary: Option<&'a str>,
    pub custom_instructions: Option<&'a str>,
    pub thinking_level: Option<ThinkingLevel>,
    pub signal: Option<AbortSignal>,
    pub headers: Option<std::collections::BTreeMap<String, String>>,
    pub session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub prompts: CompactionPrompts<'a>,
}

/// First summary output budget, after the model cap.
pub fn summary_output_budget(model: &Model, reserve_tokens: usize) -> u64 {
    let reserve = reserve_tokens as u64;
    let budget = (reserve - reserve.div_ceil(5)).max(1);
    if model.max_tokens == 0 {
        budget
    } else {
        budget.min(model.max_tokens)
    }
}

/// Generate or update a conversation summary with the model.
///
/// The output budget is clamped to `model.max_tokens`.
/// If the model supports reasoning, `thinking_level` is forwarded.
/// The serialized conversation is bounded by [`serialize_bounded`] to fit the context window.
/// [`GeneratedSummary::omission`] records any omitted messages or truncated items.
/// Retry one output cutoff with a shorter target. Never return incomplete text.
pub async fn generate_summary<F, Fut>(
    request: SummaryRequest<'_>,
    mut complete: F,
) -> Result<GeneratedSummary, SummaryError>
where
    F: FnMut(LlmContext, SimpleStreamOptions) -> Fut,
    Fut: std::future::Future<Output = Result<AssistantMessage, String>>,
{
    let reserve = (request.reserve_tokens as u64).max(1);
    let first = summary_output_budget(request.model, request.reserve_tokens);
    let retry_cap = match request.model.max_tokens {
        0 => first,
        cap => reserve.min(cap),
    };
    let mut retry = false;
    loop {
        let (context, omission, max_tokens) = if retry {
            let target = (first / 4).clamp(1, 250).to_string();
            let instruction = request.prompts.retry.replace("{words}", &target);
            summary_input(&request, retry_cap, &instruction).or_else(|| {
                (retry_cap > first)
                    .then(|| summary_input(&request, first, &instruction))
                    .flatten()
            })
        } else {
            summary_input(&request, first, "")
        }
        .ok_or_else(|| {
            SummaryError("the history to summarize does not fit the model window".into())
        })?;
        let options = SimpleStreamOptions {
            base: StreamOptions {
                max_tokens: Some(max_tokens),
                signal: request.signal.clone(),
                headers: request.headers.clone(),
                session_id: request.session_id.clone(),
                parent_session_id: request.parent_session_id.clone(),
                ..Default::default()
            },
            reasoning: request.thinking_level.filter(|_| request.model.reasoning),
            thinking_budgets: None,
        };
        let message = complete(context, options).await.map_err(SummaryError)?;
        let cutoff = message.stop_reason == StopReason::Length
            || (message.stop_reason == StopReason::Error
                && message.failure.as_ref().is_some_and(|f| {
                    f.class == sawyer_runtime_messages::FailureClass::OutputLimit
                }));
        if cutoff {
            if request.signal.as_ref().is_some_and(AbortSignal::aborted) {
                return Err(SummaryError("summary request aborted".into()));
            }
            if retry {
                return Err(SummaryError(
                    "the summary was cut off at the output limit after one retry".into(),
                ));
            }
            retry = true;
            continue;
        }
        if message.stop_reason != StopReason::Stop {
            return Err(SummaryError(
                message
                    .error_message
                    .unwrap_or_else(|| "model did not complete the summary".into()),
            ));
        }
        let text: String = message
            .content
            .iter()
            .filter_map(|c| match c {
                AssistantContent::Text(t) => Some(t.text.as_str()),
                _ => None,
            })
            .collect();
        if text.trim().is_empty() {
            return Err(SummaryError("model returned an empty summary".into()));
        }
        return Ok(GeneratedSummary { text, omission });
    }
}

fn summary_input(
    request: &SummaryRequest<'_>,
    max_tokens: u64,
    retry_instruction: &str,
) -> Option<(LlmContext, InputOmission, u64)> {
    let SummaryRequest {
        model,
        previous_summary,
        custom_instructions,
        prompts,
        messages,
        ..
    } = request;
    let base_prompt = if previous_summary.is_some() {
        prompts.update
    } else {
        prompts.summarize
    };

    // Bound the conversation so the whole request fits the window.
    let fixed_chars = prompts.system.len()
        + base_prompt.len()
        + previous_summary.map_or(0, str::len)
        + custom_instructions.map_or(0, str::len)
        + retry_instruction.len()
        + 128;
    let max_len = if model.context_window == 0 {
        usize::MAX
    } else {
        (model.context_window as usize)
            .checked_sub(usize::try_from(max_tokens).ok()?)?
            .checked_sub(SUMMARY_INPUT_MARGIN_TOKENS)?
            .saturating_mul(SUMMARY_INPUT_CHARS_PER_TOKEN)
            .checked_sub(fixed_chars)?
    };
    let (conversation, omission) = serialize_bounded(messages, max_len, prompts.omitted)?;

    let mut prompt = format!("<conversation>\n{conversation}\n</conversation>\n\n");
    if let Some(prev) = previous_summary {
        prompt.push_str(&format!(
            "<previous-summary>\n{prev}\n</previous-summary>\n\n"
        ));
    }
    prompt.push_str(base_prompt);
    if let Some(extra) = custom_instructions {
        if !extra.trim().is_empty() {
            prompt.push_str(&format!("\n\nAdditional instructions:\n{extra}"));
        }
    }

    if !retry_instruction.is_empty() {
        prompt.push_str("\n\n");
        prompt.push_str(retry_instruction);
    }
    let context = LlmContext {
        system_prompt: Some(prompts.system.to_string()),
        messages: vec![user_text_message(prompt, 0)],
        tools: None,
    };
    Some((context, omission, max_tokens))
}

#[cfg(test)]
#[path = "compaction_tests.rs"]
mod tests;
