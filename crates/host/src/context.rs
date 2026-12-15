//! Context effects and projections of committed compaction events.
use crate::{
    codec::COMPACTION,
    compaction::{
        CompactionInfo, CompactionPrompts, CompactionSettings, FileOperations, StoredCompaction,
    },
    context_preparation::{compact, Boundary, CompactionRequest},
    projection::{decode, encode},
};
use sawyer_runtime::{
    checkpoint::Checkpoint,
    context::{ContextAnswer, ContextRequest},
    protocol::{Event, EventKind, Id},
};
use sawyer_runtime_interfaces::{AbortSignal, SimpleStreamOptions};
use sawyer_runtime_messages::{AssistantMessage, Context, Message, Model, ThinkingLevel};

/// Consumer policy and effects. Bounds and history come from the kernel request.
pub struct Inputs<'a> {
    pub settings: Option<&'a CompactionSettings>,
    pub model: &'a Model,
    pub reasoning: Option<ThinkingLevel>,
    pub headers: Option<std::collections::BTreeMap<String, String>>,
    pub session_id: Option<String>,
    pub parent_session_id: Option<String>,
    pub signal: Option<AbortSignal>,
    pub prompts: CompactionPrompts<'a>,
    pub extract_file_ops: fn(&Message, &mut FileOperations),
}

pub async fn prepare<F, Fut, Clock>(
    snapshot: &Checkpoint,
    request: &ContextRequest,
    inputs: Inputs<'_>,
    complete: F,
    now_ms: Clock,
) -> Result<ContextAnswer, String>
where
    F: FnOnce(Context, SimpleStreamOptions) -> Fut,
    Fut: std::future::Future<Output = Result<AssistantMessage, String>>,
    Clock: FnOnce() -> i64,
{
    let Inputs {
        settings,
        model,
        reasoning,
        headers,
        session_id,
        parent_session_id,
        signal,
        prompts,
        extract_file_ops,
    } = inputs;
    let Some(settings) = settings.filter(|s| s.enabled) else {
        return if request.overflow {
            Err("context overflow with automatic compaction disabled".into())
        } else {
            Ok(ContextAnswer::Unchanged)
        };
    };
    if request.start > request.frontier
        || request.frontier > request.length
        || request.length != snapshot.messages.len()
    {
        return Err("invalid context preparation bounds".into());
    }
    let mut messages = request
        .summary
        .iter()
        .map(decode)
        .collect::<Result<Vec<_>, _>>()?;
    messages.extend(
        (request.start..request.length)
            .map(|index| crate::projection::provider_message(&snapshot.messages, index))
            .collect::<Result<Vec<_>, _>>()?,
    );
    let prior = request.summary.len();
    let boundary = Boundary {
        min_cut: prior + 1,
        max_cut: prior + request.frontier - request.start,
        force: request.overflow,
    };
    let Some((compacted, info)) = compact(
        CompactionRequest {
            messages: &messages,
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
        },
        complete,
        now_ms,
    )
    .await?
    else {
        return if request.overflow {
            Err("context overflow has no safe shrinking prefix".into())
        } else {
            Ok(ContextAnswer::Unchanged)
        };
    };
    let local_cut = messages.len() - info.messages_kept;
    let cut = request.start + local_cut - prior;
    if !snapshot.context_cut_allowed(cut) {
        return Err("summary cut would split an incomplete tool group".into());
    }
    let mut summary = encode(
        Id(format!(
            "{}:{}:summary",
            request.operation.run, request.operation.sequence
        )),
        &compacted[0],
    )
    .map_err(|e| e.to_string())?;
    summary.metadata.insert(
        COMPACTION.into(),
        serde_json::to_value(StoredCompaction::from(&info)).map_err(|e| e.to_string())?,
    );
    Ok(ContextAnswer::Compacted {
        start: request.start,
        cut,
        summary: vec![summary],
    })
}

/// Presentation/session projection from an already committed kernel event.
/// The caller records its event cursor with its own idempotent session write.
pub fn committed_compaction(
    event: &Event,
    checkpoint: &Checkpoint,
    prompts: &CompactionPrompts<'_>,
) -> Result<Option<CompactionInfo>, String> {
    let EventKind::ContextResult {
        request,
        answer:
            ContextAnswer::Compacted {
                start,
                cut,
                summary,
            },
    } = &event.kind
    else {
        return Ok(None);
    };
    let index = checkpoint
        .events
        .records()
        .binary_search_by_key(&event.sequence, |e| e.sequence)
        .map_err(|_| "compaction event is absent from checkpoint")?;
    if !std::ptr::eq(&checkpoint.events[index], event) && &checkpoint.events[index] != event {
        return Err("compaction event differs from checkpoint".into());
    }
    if *start != request.start
        || start >= cut
        || *cut > request.frontier
        || request.frontier > request.length
        || request.length > checkpoint.messages.len()
        || *cut >= request.length
    {
        return Err("invalid committed compaction bounds".into());
    }
    let [message] = summary.as_slice() else {
        return Err("committed compaction needs one summary message".into());
    };
    let stored: StoredCompaction = serde_json::from_value(
        message
            .metadata
            .get(COMPACTION)
            .ok_or("committed compaction metadata is absent")?
            .clone(),
    )
    .map_err(|e| e.to_string())?;
    let sawyer_runtime_messages::Message::User(sawyer_runtime_messages::UserMessage {
        content: sawyer_runtime_messages::UserContent::Text(text),
        timestamp: _,
    }) = decode(message)?
    else {
        return Err("committed compaction summary is not user text".into());
    };
    let text = text
        .strip_prefix(prompts.summary_prefix)
        .and_then(|text| text.strip_suffix(prompts.summary_suffix))
        .ok_or("committed compaction summary has invalid wrapping")?;
    let messages_summarized = (cut - start)
        .checked_add(request.summary.len())
        .ok_or("committed compaction count overflow")?;
    Ok(Some(CompactionInfo {
        summary: text.into(),
        tokens_before: stored.tokens_before,
        tokens_after: stored.tokens_after,
        omission: stored.omission,
        read_files: stored.read_files,
        modified_files: stored.modified_files,
        messages_summarized,
        messages_kept: request.length - cut,
        first_kept: crate::projection::display(&checkpoint.messages[*cut])?,
    }))
}
