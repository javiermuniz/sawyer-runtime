# Control admission and tool dispatch

The commit that reserves an `Execute` operation is the boundary. The first host poll is not the boundary. Admission and reservation use the same checkpoint transaction order.

| Control | Model request in progress | Call without a dispatch reservation | Reserved call |
| --- | --- | --- | --- |
| `Steer` | Let the stream finish. Keep the accepted reply. | Skip stale calls. Apply steering before the next model request. | Keep the reservation. |
| `Cancel` | Interrupt the stream. Use the existing partial output resolution. | Skip stale calls. Do not start a new model request. | Keep the reservation. Resolve or record its outcome. |
| `Pause` | Keep the stream. | Block new reservations. Keep live authorizations and grants. | Keep the reservation. |
| `Resume` | Keep the stream. | Release the pause gate. | Keep the reservation. |
| `FollowUp`, `Observation` | Keep the stream. | Use normal delivery rules. Do not invalidate the call. | Keep the reservation. |

An accepted current-run `Steer` or `Cancel` increments the epoch. A duplicate admission returns its existing receipt. A control for a successor does not invalidate work in the current run.

`Pending`, `Authorizing`, `WaitingApproval`, and `Prepared` have no dispatch reservation. For stale work, the first invalidating control determines the cause. A subsequent control cannot change that cause. A policy change retires obsolete authorizations. It does not give permission to execute. A late answer cannot grant permission for a replacement operation.

For a completed response, reject missing or duplicate call IDs before pairing. For pairable calls, truncation takes precedence over invalid arguments. Both take precedence over a control skip. Check the budget after authorization and before dispatch. This contract does not select a provider truncation policy.

## Transcript and events

Pair each settled call with one `Role::Tool` result in call order. If an earlier outcome is unknown, retain the existing recovery and successor rules. Never infer execution success or failure from a missing receipt. In particular, an interrupted stream fragment is not a committed call.

For each newly observed skip, emit `tool_execution_skipped` with `toolCallId`, `toolName`, `cause`, `reason`, and `isError`. Follow it with the normal tool result message events. Do not emit execution start, update, or end events for that call. The skip event has no arguments field or control ID. A control skip never includes prompt text. Other causes can include the host's validation or policy message.

| Public cause | `isError` | Meaning |
| --- | --- | --- |
| `control_steer`, `control_cancel` | `false` | Control admission invalidated the call. No execution was attempted. |
| `budget` | `true` | The dispatch budget was exhausted. |
| `truncated`, `invalid_arguments` | `true` | The model response or call arguments were incomplete or invalid. |
| `policy_denied` | `true` | The authorizer denied the call. |
| `preflight_unknown_tool`, `preflight_arguments`, `preflight_check` | `true` | The host could not find or validate the tool. |
| `tool_withheld` | `true` | The host knows the tool, and the tool list of the call does not have it. The reason is the text that the host gave for that tool. See [the tool list of a live run](live-tool-list.md). |
| `authorization_unavailable` | `true` | A live authorization stream ended without a decision. |
| `legacy` | `true` | An old checkpoint does not identify the cause. |

A nested call can have four more causes. `nested_in_nested`: a nested call tried to make a call. `parent_ended`: the call did not start before its parent call ended. `nested_unknown`: an earlier nested call of the same parent has an unknown result. `exclusive_nested`: the call got an exclusive grant, and its parent call held a parallel grant. Only a session of a release before v0.4.0 has this cause: a later kernel makes such a call wait. A nested call gets no skip event and no tool result message. See [nested tool calls](nested-tool-calls.md).

New paired skips record their public code in `runtime.skip_cause` metadata. The checkpoint and host use the same public text and error flag. An authorization that goes stale is not a denial. For reserved calls, use normal execution and recovery events. Progress from a reserved call need not wait for a later call to receive a reservation.

## Stored history

Version 18 stores typed causes and control provenance. The repository reads version 17 snapshots and their contiguous deltas. Do not infer causes from stored text. Keep already paired results unchanged. For an unpaired historical skip without provenance, use neutral public text and keep its error flag set.

Version 19 adds nested tool calls. The repository reads versions 17 and 18. A version 18 record needs no change.

The first durable update replaces the old image. It does not append a delta of the current version to a snapshot of an older version. Reading a session does not require an eager file rewrite. A reader of an older version cannot open an upgraded image. Consumers of host events must handle `tool_execution_skipped` independently of execution starts and ends.
