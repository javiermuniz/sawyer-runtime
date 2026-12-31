//! Trace projection only: effects/scheduling retain logical calls after the
//! store collects their physical slots. Current messages/events supply the
//! facts; commit history is a loss oracle, never evidence that a call exists.
use crate::{
    checkpoint::{Checkpoint, ToolRecord, ToolState},
    protocol::*,
};
use anyhow::{anyhow, ensure, Result};

pub fn observe<'a>(
    cp: &Checkpoint,
    history: impl IntoIterator<Item = &'a Checkpoint>,
    ids: &[&str],
) -> Result<Vec<ToolRecord>> {
    let history: Vec<_> = history.into_iter().filter(|s| s.run == cp.run).collect();
    let mut out = Vec::new();
    for id in ids {
        if let Some(record) = cp.tools.iter().find(|t| t.call.id.0 == *id) {
            out.push(record.clone());
            continue;
        }
        let previous = history
            .iter()
            .rev()
            .find_map(|s| s.tools.iter().find(|t| t.call.id.0 == *id).map(|t| (*s, t)));
        let calls: Vec<_> = cp
            .messages
            .iter()
            .filter(|m| m.role == Role::Assistant)
            .flat_map(|m| &m.content)
            .filter_map(|c| match c {
                Content::ToolCall(call) if call.id.0 == *id => Some(call),
                _ => None,
            })
            .collect();
        let results: Vec<_> = cp
            .messages
            .iter()
            .filter_map(|m| {
                let rest = m.id.0.strip_prefix(&format!("{}:", cp.run))?;
                let round = rest
                    .strip_suffix(&format!(":{id}:result"))?
                    .parse::<u64>()
                    .ok()?;
                Some((round, m))
            })
            .collect();
        if calls.is_empty() && results.is_empty() {
            ensure!(previous.is_none(), "logical call {id} lost both messages");
            continue;
        }
        ensure!(
            calls.len() == 1 && results.len() == 1,
            "logical call {id} lost or duplicated call/result"
        );
        let call = calls[0];
        let (round, result) = results[0];
        ensure!(result.role == Role::Tool, "logical result role");
        let [Content::ToolResult {
            call: result_call,
            value,
            error,
        }] = result.content.as_slice()
        else {
            return Err(anyhow!("logical result shape"));
        };
        ensure!(result_call == &call.id, "logical result call identity");
        // These two drivers emit non-string Completed values, and strings only
        // for Suppressed. Unknown results are not eligible for collection.
        let state = if let Some(reason) = value.as_str() {
            let cause = cp
                .events
                .iter()
                .find_map(|event| match &event.kind {
                    EventKind::Suppressed {
                        call: suppressed,
                        reason,
                        ..
                    } if event.run == cp.run && suppressed == &call.id => Some(reason),
                    _ => None,
                })
                .ok_or_else(|| anyhow!("logical call lost its suppression event"))?;
            let (_, text, expected_error) = cause.projection();
            ensure!(
                reason == text && *error == expected_error,
                "suppression result differs from its event"
            );
            ToolState::Suppressed(cause.clone())
        } else if let Some((_, old)) = previous {
            match &old.state {
                ToolState::Done(ToolOutcome::NotRun {
                    value: old_value,
                    code,
                }) if *error && old_value == value => ToolState::Done(ToolOutcome::NotRun {
                    value: value.clone(),
                    code: *code,
                }),
                ToolState::Done(ToolOutcome::Backgrounded {
                    job,
                    value: old_value,
                }) if !*error && old_value == value => ToolState::Done(ToolOutcome::Backgrounded {
                    job: job.clone(),
                    value: value.clone(),
                }),
                _ => ToolState::Done(ToolOutcome::Completed {
                    value: value.clone(),
                    error: *error,
                    terminate: false,
                }),
            }
        } else {
            ToolState::Done(ToolOutcome::Completed {
                value: value.clone(),
                error: *error,
                terminate: false,
            })
        };
        let execution_event = cp.events.iter().find(|e| e.run == cp.run && matches!(&e.kind, EventKind::ToolIntent { round: r, call: c, .. } if *r == round && c == &call.id));
        let execution = execution_event.and_then(|e| match &e.kind {
            EventKind::ToolIntent { operation, .. } => Some(operation.clone()),
            _ => None,
        });
        if matches!(state, ToolState::Done(_)) {
            ensure!(
                execution.is_some(),
                "completed logical call lost execution event"
            );
        }
        let model = cp
            .events
            .iter()
            .find_map(|e| match &e.kind {
                EventKind::ModelResult {
                    operation,
                    round: r,
                    ..
                } if e.run == cp.run && *r == round => Some(operation),
                _ => None,
            })
            .ok_or_else(|| anyhow!("logical call lost model result"))?;
        let epoch = cp
            .events
            .iter()
            .find_map(|e| match &e.kind {
                EventKind::ModelIntent { operation, .. }
                | EventKind::ModelRetry { operation, .. }
                    if operation == model =>
                {
                    Some(e.epoch)
                }
                _ => None,
            })
            .ok_or_else(|| anyhow!("logical call lost model intent"))?;

        // Loss assertions only. Never restore a missing/unpaired/unknown call
        // from history, even if the model would otherwise expect it.
        let (old_cp, old) =
            previous.ok_or_else(|| anyhow!("logical pair has no committed predecessor"))?;
        ensure!(
            old.paired && old.round == round,
            "removed call was unpaired or changed round"
        );
        ensure!(
            old_cp
                .tools
                .iter()
                .filter(|t| t.round == round)
                .all(|t| t.paired
                    && matches!(
                        t.state,
                        ToolState::Done(
                            ToolOutcome::Completed { .. }
                                | ToolOutcome::Backgrounded { .. }
                                | ToolOutcome::NotRun { .. }
                        ) | ToolState::Suppressed(_)
                    )),
            "removed round had unsettled records"
        );
        ensure!(
            &old.call == call && old.state == state,
            "logical call/result differs from committed record"
        );
        ensure!(
            old_cp.messages.iter().any(|m| m == result),
            "paired result bytes changed"
        );
        ensure!(
            old.execution == execution && old.epoch == epoch,
            "logical call event identity changed"
        );
        let authorization = if let Some(executed) = execution_event {
            let auth = cp.events.iter().rev().find_map(|e| match &e.kind {
                EventKind::AuthorizationIntent {
                    operation, call: c, ..
                } if e.run == cp.run && e.sequence < executed.sequence && c == &call.id => {
                    Some(operation.clone())
                }
                _ => None,
            });
            ensure!(
                auth.is_some() && auth == old.authorization,
                "logical call lost authorization intent"
            );
            auth
        } else {
            // Suppressed/no-dispatch only: historical authorization is a ghost.
            // WaitCurrent/DenyCurrent may select a no-op offer with it. No
            // state-changing action reads paired authorization. If that changes
            // in the model this ghost is no longer a valid mapping.
            ensure!(
                matches!(state, ToolState::Suppressed(_)),
                "authorization ghost requires suppression"
            );
            old.authorization.clone()
        };
        out.push(ToolRecord {
            round,
            epoch,
            call: call.clone(),
            state,
            authorization,
            execution,
            paired: true,
            held: None,
        });
    }
    Ok(out)
}
