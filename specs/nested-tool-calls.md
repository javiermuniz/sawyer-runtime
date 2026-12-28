# Nested tool calls

A tool that runs can make calls to other tools. Each of these calls is a nested call. The call that makes them is the parent call.

A nested call is a kernel call. It goes through the same path as a call of the model:

1. The kernel commits the call record.
2. The kernel reserves an `Authorize` operation. The host finds the tool, validates the arguments against the schema, calls `Tool::check`, and asks its `Authorizer`.
3. The kernel commits the grant.
4. The kernel reserves an `Execute` operation. The host verifies the grant and executes the tool.
5. The kernel commits the receipt.

The handle that a tool gets gives no authority. A nested call that the policy denies does not run.

The `Authorizer` request tells a policy that a call is nested. `Identity::parent` holds the identity of the parent call, and `Identity::is_nested()` is true. For a call of the model, `parent` is `None`. The controller reads the parent from the committed record of the call. A policy must not read it from the shape of a call identity, because a provider can give a model call any identity.

## Interfaces

| Level | Interface |
| --- | --- |
| Tool | `Tool::execute_nested(invocation, signal, calls)`. The default calls `Tool::execute`. `NestedCalls::call(name, arguments)` gives a `NestedOutcome`. `NestedCalls::begin(name, arguments)` gives the same call in two steps: `started()` and `outcome()`. |
| Tool | `NestedCalls::seal_starts()` blocks new tool entries for one parent. See [The start gate](#the-start-gate). |
| Tool | `NestedCalls::close()` ends the calls of a tool that still runs, and gives the list of the calls with the end of each one. See "A close while the tool runs". |
| Runner | `Frame::Nested(request)`, `Frame::CloseNested(sender)`, and `Frame::CloseNestedList(sender)`. Only the operation of an `Execute` effect can send them. |
| Kernel | `Checkpoint::nest_call(parent, name, arguments)`, `Checkpoint::close_nested(parent)`, and `Checkpoint::closed_nested(parent)`. |

`NestedOutcome` has four cases:

- `Completed`: the called tool ran and returned a known result.
- `NotRun`: the call received a dispatch reservation, and the host did not enter the tool. The code is a stable cause code (`list_changed`, `interrupted`, `parent_ended`, `parent_sealed`, or `mismatch`).
- `Skipped`: the called tool did not run because the call ended before dispatch. The code is a public skip cause, for example `policy_denied`, `control_cancel`, `nested_unknown`, or `budget`.
- `Unknown`: the result is not known. The call can have an effect.

`started()` reports dispatch, not tool entry. It returns `true` when the kernel commits dispatch. It returns `false` if the call ends without dispatch. The controller decides entry at the first poll. The host can refuse entry even after dispatch. `outcome()` reports the end of the call.

Before dispatch, a call can wait for authorization, a pause, an earlier call, or exclusive access. A tool can exclude that wait from its time limit.

The shared controller makes this connection for each tool. A host that implements `Host` itself gets no nested call, unless it sends the new frames.

## Records

The checkpoint has a list `nested`. It holds one `NestedRecord` for each nested call, in the order of the calls. The list of the model's calls, `tools`, keeps its shape. Thus record retention and presentation see no change. Result pairing reads `nested` for one purpose: it writes the list of the nested calls into the result message. See [The list in the result message](#the-list-in-the-result-message).

- A nested record names its parent with the dispatch identity of the parent call.
- A nested call has the round and the epoch of its parent.
- A nested call has no nested calls of its own. The kernel refuses a call that a nested call makes, with the cause `NestedInNested`.
- A nested call gets no model message. The model sees only the result of the parent call.
- The identity of a nested call is `<parent call id>.<number>`. The numbers start at 1. The kernel uses the next free number if a different call has the same identity.
- A nested record has its own state type, `NestedState`. A completed call has the state `Completed { error, value: NotKept }`. A call that received a dispatch reservation and did not enter its tool has the state `NotRun(NotRunCode)`. The record has no value field, so a reader cannot take a missing value for a null result. The runner gives the value to the parent tool after the receipt commits.
- A nested record stays as long as the round of its parent stays in `tools`. Both leave the checkpoint at the release of the owner, at a reopen, and at the start of a successor.

A change of one nested call writes one record. The record of the model's call does not change when the call makes a nested call.

The events of a nested call are the events of a model call, with the identity of the nested call: `AuthorizationIntent`, `AuthorizationAnswered`, `ApprovalWaiting`, `ToolIntent`, `ToolResult`, and `Suppressed`. One new event, `NestedCall { parent, call }`, records the call.

Six events have a field `parent`: `AuthorizationIntent`, `ApprovalWaiting`, `ToolIntent`, `ToolResult`, `Suppressed`, and `RecoveryRequired`. For a nested call, the field holds the identity of the parent call. For a call of the model, the event has no such field. Thus a reader of the events can tell the two kinds of call apart with no lookup.

### The list in the result message

The nested records and the events of a round do not stay. The records leave the checkpoint with the round of their parent. An edit of the history, Retract or Clear, removes the records and the events. Thus the kernel writes the list of the nested calls of a call into the result message of that call.

- The list is the metadata key `runtime.nested_calls` (`NESTED_METADATA`) of the tool message. `protocol::nested_calls` reads it.
- Each entry is a `NestedSummary`: the call, with the identity that the kernel made, its name and its arguments, and the end of the call. The end is `completed` with its error flag, `not_run` with the public cause code, `skipped` with the public code of the cause, or `unknown`.
- The entries are in the order of the calls. The list has no result value of a nested call.
- The kernel writes the list in the commit that writes the message, `Checkpoint::append_results`: when the round pairs, at a cancel, and when a successor gives a call with an unknown result its message. Thus a result and an error both have the list, and the list is written one time.
- A message of a call with no nested call has no such key.
- The list has the life of the message. It stays after the retention of the round, after a reopen, and after an edit that keeps the message. A host shows the calls of a stored session from this list.

## Rules

| Condition | Effect on a nested call |
| --- | --- |
| The parent call does not run | The kernel refuses the call with the cause `ParentEnded`, and it records nothing. No nested call starts. |
| `Pause` | No authorization and no dispatch starts. A live authorization and a grant stay. |
| `Cancel` or `Steer` | The epoch changes. A pending approval is not live from that commit. The scheduler suppresses each nested call with no dispatch reservation, with the cause of that control. The kernel refuses a call that the tool makes later with the same cause, and it records nothing. |
| Policy change | An authorization and a grant of the old policy are retired. The call returns to authorization. |
| The parent call ends | Each nested call with no dispatch reservation is suppressed with the cause `ParentEnded`. |
| The parent call has `Limits::nested` nested records | The kernel refuses the call with the cause `Budget`, and it records nothing. The default limit is 1000. |
| The grant is exclusive | The nested call waits until it can run alone. See "An exclusive call runs alone". The kernel does not suppress it because of the mode of its parent. |
| An exclusive nested call runs or has an unknown result | No call starts: no nested call of a parent, and no call of the model. The hold ends when the call completes or the host reconciles it. |
| A nested call of the same parent has an unknown result | Each nested call with no dispatch reservation is suppressed with the cause `NestedUnknown`. The kernel refuses a call that the tool makes later with the same cause, and it records nothing. A nested call that runs continues. |
| A different call of the model has an unknown result | No effect. The parent call runs, so its nested calls still get their authorization and their dispatch. |
| A nested call runs when the parent tool ends | A known result of the parent cannot commit. The tool sends `Frame::CloseNested` and waits. The runner answers when each nested call has a known end. A known completion with no close frame is a close too: the runner holds it, and commits it after the receipt of each nested call. |
| Dispatch budget | Each nested dispatch counts in `Limits::tools`. |

The order rule applies between the nested calls of one parent. It is the order rule of the model's calls: an earlier call blocks a later one until it has an end, and two calls run together only if neither is exclusive.

`Limits::parallel` is the capacity of the round for nested calls that run, for all parent calls together. Each parent call keeps its own place among the calls of the model.

### An exclusive call runs alone

A nested call is exclusive only if its own tool is exclusive. The mode of the parent call does not change the mode of a nested call. Thus a parallel tool can make exclusive nested calls, and the parallel nested calls of an exclusive tool run together.

An exclusive call of the model runs alone among the calls of the model, as before. The rules for an exclusive nested call X of the parent P are:

1. X starts only when no nested call of a different parent runs, and no exclusive nested call of a different parent has an unknown result.
2. X starts only when each other call of the model that runs waits. A call of the model waits when one of its nested calls has an exclusive grant and no dispatch.
3. While X runs or has an unknown result, no call starts: no nested call of a parent, and no call of the model. The nested calls of P are in this rule too, by the order rule and by `UnknownEndsNested`.
4. The order rule between the nested calls of one parent, the capacity of the round, and each suppression rule do not change.

The calls beside X are thus its ancestor P, and the other calls of the model that wait for an exclusive nested call of their own.

**Why a call that waits does not count.** The strict rule is "X waits for the end of each other call of the model". Two parallel parents can each make an exclusive nested call. With the strict rule, each nested call waits for the end of the other parent, and each parent waits for its nested call. The model has the strict rule as the fault `WAIT_EXCLUSIVE`, and the model checker finds the deadlock. A parent that waits for its own exclusive nested call makes no call and gets no result, so the exception is safe for a tool that keeps the contract below.

**The grant is necessary.** A call of the model waits only from the grant of its exclusive nested call. Before the grant, the kernel does not know the mode of the call, and the host can deny the call. The tool then continues. The model has the weaker rule as the fault `WAITS_UNGRANTED`.

**The order.** The scheduler takes the first record that has an effect. The order of the records is the order in which the kernel recorded the calls. Thus, when two parents each have an exclusive nested call with a grant, the call with the earlier record starts first. The invariant `ScheduleOrder` states this, and the trace test compares it on the real kernel.

**The guarantee holds at the dispatch.** Rule 2 is a condition of the dispatch of X. The wait of a different parent can end while X runs: a `Cancel` or a `Steer` suppresses the nested call that it waits for, or a policy change returns that call to authorization and the host then denies it. The dispatch budget ends a wait in the same way: when the run has no dispatch left (`Limits::tools`), the scheduler suppresses each call that has a grant and no dispatch, with the cause `Budget`. The model has no dispatch budget, so no model run reaches this state. The tool of that parent then continues beside X. Rule 3 still holds, so the kernel starts no nested call of that parent until X ends. Only an effect that the tool makes by itself can then run beside X. The kernel cannot see such an effect. Thus the contract for a tool is:

> A tool that makes nested calls must make each effect through a nested call. It must make no effect of its own.

The kernel and the controller cannot check this contract. The documentation comment of `Tool::execute_nested` states it. A script engine with no access to a file, the network, or a process keeps it.

**An approval.** P0 has the exclusive nested call X, and X waits for an approval. P1 has the exclusive nested call Y with a grant. P0 does not wait in the sense of rule 2, because X has no grant. Thus Y does not start.

- The approval comes: X gets its grant. Both parents wait. The call with the earlier record starts first.
- The host denies X: P0 continues. Y waits for the end of P0, or for the next exclusive nested call of P0 with a grant.
- A cancel request comes: the scheduler suppresses X and Y with the cause of the control.

**Progress.** The model checks two properties.

- No deadlock (`NestedNotStuck`): a nested call that waits for the scheduler has a next step. The scheduler has an effect, or a nested call runs, or a call of the same parent waits for the host, or a different call of the model runs and does not wait.
- A bounded number of starts (`BoundedWait`): while a nested call has an exclusive grant and waits, the other calls get at most `Limits::nested` dispatch reservations for each other parent, and one for each other call of the model. In the model the bound is 3, for two calls of the model and a limit of 2.

The kernel gives no bound on the time. An exclusive nested call waits while a different call of the model works, and that call can make parallel nested calls up to `Limits::nested`. After X ends, its parent P works again, so the exclusive nested call of a different parent waits until P ends or P makes its next exclusive nested call. [Issue #18](https://github.com/javiermuniz/sawyer-runtime/issues/18) has a better rule for a tool that declares that it makes each effect through a nested call. The wait ends at the end of that call of the model at the latest. Thus a host must give each tool that makes nested calls a limit on its calls or on its time. The clock of such a tool runs during this wait. `NestedPending::started` tells the tool when the wait ended.

**An unknown result.** An exclusive nested call with an unknown result holds each later start until the host reconciles it. No nested call of a different parent starts, and no call of the model starts. An example: the parallel parents A and B run, and the exclusive nested call X of A runs. X gets an unknown result. A still runs. A prepared call of the model waits. When A ends, its result is unknown too, and a waiting nested call of B still waits until the host reconciles X. Because a host reconciles a nested call only after the end of its parent, B stays held until reconciliation, a cancel of the run, or its own limit. `Checkpoint::reconcile` releases the hold when it gives X a known outcome. A cancel suppresses the held call of B and releases B while X stays unknown. This rule changes no stored form: an older kernel that takes over a live run applies the weaker rule and holds only while X runs. The fixed runs `unknownExclusiveModelTest`, `unknownExclusiveWriterTest`, and `unknownExclusiveCancelTest`, the invariant `NoStartWithUnknownExclusive`, the fault `START_BESIDE_UNKNOWN`, and the kernel tests `an_unknown_result_of_an_exclusive_nested_call_holds_later_starts`, `a_cancel_releases_a_nested_call_held_by_an_unknown_exclusive_call`, and `an_unknown_exclusive_nested_call_holds_a_parallel_nested_call_until_reconcile` check this rule.

**A change of the tool list.** A change of the list is a new policy revision. An exclusive nested call that has a grant and waits returns to authorization at that commit, as each call with no dispatch does. The change gives it no end. Its parent does not wait from that commit, because the call has no grant. At the second authorization, the controller refuses a call to a tool that the new list withholds, with the cause `tool_withheld`. A call to a tool that the new list has gets a grant of the new list, and it waits again. The composed model `specs/kernel/tool_list.qnt` has both cases as the fixed runs `waitingWithheldTest` and `waitingSwappedTest`, and the trace test of that model takes them on the real controller.

**The close of the parent.** `NestedCalls::close()` and the end of the parent tool suppress each nested call with no dispatch. An exclusive nested call that has a grant and waits is such a call: the close suppresses it with the cause `ParentEnded`. The answer of the close does not wait for it. The answer has the call with the end "skipped" and the code `parent_ended`, and the result message has the same list. The parent does not wait from that commit, so the exclusive nested call of a different parent does not start beside it until the parent ends. The model has the fixed runs `closeListWaitingTest` and `closeListWritersTest`, and the trace test takes them on the real kernel.

**A session of an older version.** Each release before v0.4.0 suppressed an exclusive nested call of a parallel parent with the cause `ExclusiveNested`. This kernel reads that cause and does not write it. The public code `exclusive_nested` and its text stay for those sessions. The stored form does not change: an exclusive nested call that waits is a nested record with a grant, which an older kernel reads. A kernel of such a release that takes over the session recovers it in the usual way. The compatibility job `check-v0.2.1-exclusive.sh` checks both directions with real files and the kernel of v0.2.1. The releases v0.3.0 and v0.3.1 have the same rule and the same stored form of a nested record.

### The limit for one parent

`Limits::tools` counts dispatch reservations. A tool that repeats a call that the policy denies makes no dispatch, so that limit does not bound its records. `Limits::nested` bounds the nested records of one parent call.

### The end of the parent tool

The tool of a parent call can end while one of its nested calls runs. A script that reaches its time limit is an example. The result of the parent waits for the receipt of each nested call that runs. So that this wait needs no cancel of the run, the controller sends an abort request to each of those nested calls:

- Each nested call has an abort signal of its own. The signal of the run sets it, and the end of the parent tool sets it.
- The end of the parent tool is its result, the end of its stream with no result, or the drop of its operation.
- An abort request does not change the receipt rules. The nested tool gives its own receipt, as a tool does at a cancel of the run. A tool that stops in the middle of an effect gives no outcome, and its receipt is then an unknown result. The controller does not invent a receipt.
- A tool that ended makes no more nested calls. The controller takes no call from it.
- The order is: the close commits, and then the controller sends the abort requests. The commit suppresses each call with no dispatch, so no call of that tool starts after it. The controller runs a nested tool only while the tool of its parent executes. A nested dispatch with no live parent tool gets the receipt of a call that did not run.

The controller gives a nested call a parallel grant only if the tool of the nested call is parallel, and the caller did not make each call sequential. The round of the parent does not change it.

### The start gate

A parent can stop new starts without an abort. For example, a script can wait for a running tool within its remaining time.

1. Call `NestedCalls::seal_starts()`. The shared controller supports this operation on a parent handle.
2. If the result is `false`, call `close()` immediately. The host has no gate, so do not wait first.
3. If the result is `true`, the parent can wait for running tools. Keep the time limit and cancellation active.
4. Call `close()` to end outstanding calls and get the list. Parent exit still closes calls implicitly.

The seal takes effect synchronously on all clones. A repeat returns `true`. There is no unseal. A later `begin()` gets a local skip with code `parent_ended`. The controller uses the parent dispatch, not a display ID, to find the gate.

An earlier request can still reach the kernel. An approval can stay open until an answer or close. The kernel can still reserve a dispatch. Thus `started()` can return `true` even if the tool does not run.

The controller checks the gate immediately before tool entry. This atomic read orders entry and seal. A tool that passed the check can finish. Otherwise, the controller gives a known `NotRun` outcome without invoking the tool. The text is "The parent stopped new calls before this tool started." The receipt is `ToolOutcome::NotRun { code: NotRunCode::ParentSealed, .. }`, the nested state is `NestedState::NotRun(NotRunCode::ParentSealed)`, and the list end is `NestedEnd::NotRun(NotRunCode::ParentSealed)` (`parent_sealed`).

A seal requires no session write and adds no list to the checkpoint. A pause preserves the live gate. A restart discards it. Recovery suppresses unreserved calls and marks interrupted dispatches as unknown. It replays no call.

### A close while the tool runs

A tool can need the end of each nested call before it gives its own result. A script that failed is an example: its result tells the model which calls ended, and how. The tool has only the answers that it waited for. It has no answer for a call that runs when the script stops.

`NestedCalls::close()` gives the tool the list of the kernel. The list has each nested call of the tool that the kernel recorded, in the order of the records, with its identity, its name, its arguments, and its end: `Completed`, `NotRun` with the cause code, `Skipped` with the cause code, or `Unknown`. The list has no result value. A call that the kernel refused has no record, so it is not in the list: the tool got a skipped outcome for it. A refusal at tool entry after dispatch has the end `NotRun` with its stable cause code (`list_changed`, `interrupted`, `parent_ended`, `parent_sealed`, or `mismatch`).

- The close is the same close as at the end of the tool. The kernel suppresses each call with no dispatch. The controller then sends an abort request to each call that runs.
- The answer comes when each call has an end. It is the list of `Checkpoint::closed_nested`, which reads the records with the function that writes the list of the result message. The kernel stores nothing for a close.
- The result message of the tool keeps the same calls in the same order. An end is different in one case only: a host reconciles a call with an unknown result before the kernel writes the message. The message then has the known end.
- A close is final. The runner refuses a later call of the tool with the cause `parent_ended`, and the kernel records nothing for it.
- A second close gives the list again.
- A call with an unknown result has the end `Unknown` in the list. The rules for an unknown result do not change: the result of the tool is then not known.
- A called tool that does not obey its abort request holds the answer, as it holds the result of the tool today. The wait is not in the path of the tool: the controller gives the tool its turns while the answer is pending. A tool with a limit of its own waits for the answer and for its abort signal together, and it then ends with no list.
- A cancel of the run does not lose the answer. The runner does not drop a tool that executes, and the answer still comes after the receipt of each call that runs.
- `close()` gives `None` when the host has no close (a handle of `NestedCalls::channel()` or `NestedCalls::unavailable()`), when the runner stopped, and when the call of the tool does not run at the moment of the answer.
- A tool that does not call `close()` sees no change. The controller closes the calls of each tool at its result.

## Unknown results and recovery

A nested call can have an unknown result while the tool of its parent still executes. The kernel then keeps the parent in the running state, because a call with an unknown result has no tool that executes. From that commit:

- The parent makes no more nested calls. See the rules above.
- The parent call ends only with its own result. If that result is a known result, the kernel records an unknown result for the parent in its place. The reason is `nested call <id> has an unknown result: <reason>`. The record of the parent holds the known result that its tool gave, in `ToolRecord::held`.

The existing rules for an unknown result then apply to the parent: the recovery event, reconciliation, the successor block, and the archive.

A parent call can also get an unknown result while a nested call still runs. The run then waits for the receipt of that nested call. `Checkpoint::reconcile` refuses the parent until then.

`Checkpoint::reconcile` takes the dispatch of a nested call too, and gives it a known receipt. It refuses a nested call while the parent of that call runs: an unknown nested result stays an unknown result until the tool of the parent ends. For the parent, it uses the held result of the tool, if the record holds one: the host invents no value. The outcome that the host gives is for a call whose tool gave no result, for example after a restart. It refuses a parent call while one of its nested calls has an unknown result: the host reconciles the nested call first. Thus a nested call with an unknown result always has a parent with no known result. The round of that parent stays in the checkpoint, a successor archives both calls, and an edit audits both.

Each unknown result of a nested call has a `RecoveryRequired` event with the identity of the call and of its parent: at the receipt, and at a restart. Thus a reader of the events sees the end of each call that it saw start.

A nested call with an unknown result is an external effect that nobody confirmed. Its identity stays in the checkpoint, in the archive, or in an audit, after each edit, each retention, each seal, and each successor:

| Step | Where the identity is after it |
| --- | --- |
| Retention of a round (release of the owner, reopen) | The record stays. The parent has no known result, so the round is not removed. |
| Successor | `unknown_archive` has the dispatch of the parent, and then the dispatch of the nested call. The record of the nested call names its parent in `UnknownRecord::parent`. |
| Retract | The archive keeps both records. A nested call has no result message, so the result message of its parent call stands for it in the check of the kept prefix. |
| Clear with Preserve (seal) | The sealed branch lists the parent, and then the nested call, in `current_unknown`. The entry of the nested call names its parent in `UnknownOperation::parent`. |
| Clear with Erase | `erased_unknown` has an audit entry for each one. |
| Delete of the session | The delete audit names each nested call that runs or has an unknown result. |

`Checkpoint::recover` replays no nested call:

| State before the restart | State after the restart |
| --- | --- |
| Parent runs | Parent has an unknown result. |
| Nested call has a dispatch but no end | Nested call has an unknown result. |
| Nested call has no dispatch reservation | Nested call is suppressed with the cause `ParentEnded`. |

After a restart, the checkpoint shows which nested calls reached dispatch. It cannot prove tool entry.

## Stored format

`Limits` has one new field, `nested`. A checkpoint with no such field gets the default, 1000.

`ToolRecord` has one new optional field, `held`. `UnknownRecord` has one new optional field, `parent`. A record with no such field reads as before.

Nested calls need checkpoint version 19. The repository reads versions 17 and 18. A version 18 checkpoint is a valid version 19 checkpoint with no nested record, so the reader changes only the version label. The first durable update replaces the old image.

A tool message can have one new metadata key, `runtime.nested_calls`. The checkpoint version stays 19: a message with no such key reads as before, and the key is absent if the call made no nested call. The host codec of `v0.2.0` has a fixed list of metadata keys, so a `v0.2.0` host refuses a message with the new key (`unknown message metadata key`). Thus a `v0.2.0` host cannot read a session in which a tool made a nested call with a later version.

`tests/compat/check-v0.2.0-reader.sh` runs the reader of tag `v0.2.0` on two checkpoints. A real run of the controller of this revision makes each one:

| Checkpoint of this revision | The v0.2.0 reader |
| --- | --- |
| A run with no nested call | Reads the checkpoint |
| A run in which a tool made a nested call | `unknown message metadata key: runtime.nested_calls` |

A call that received a dispatch reservation and did not enter its tool has a new variant: `ToolOutcome::NotRun` in `tools`, `NestedState::NotRun` in `nested`, and `NestedEnd::NotRun` (`{"not_run": "<code>"}`) in `runtime.nested_calls`. The checkpoint version stays 19. A session with no such call reads as before in `v0.5.1`. A session with one is refused by `v0.5.1`. The stronger unknown-exclusive hold needs no stored form change: an older kernel that takes over a live run applies the weaker rule.

`tests/compat/check-v0.5.1-reader.sh` runs the reader of tag `v0.5.1` on checkpoints and messages of this revision:

| Artifact of this revision | The v0.5.1 reader |
| --- | --- |
| A run with completed model and nested calls and no `NotRun` call | Reads the checkpoint and its messages |
| A live checkpoint with `ToolOutcome::NotRun` in `tools` | ``unknown variant `NotRun`, expected `Completed` or `Uncertain` `` |
| A live checkpoint with `NestedState::NotRun` in `nested` | ``unknown variant `NotRun`, expected one of `Pending`, `Authorizing`, `WaitingApproval`, `Prepared`, `Running`, `Completed`, `Suppressed`, `Uncertain` `` |
| A result message with `not_run` in `runtime.nested_calls` | ``stale or invalid operation: invalid nested call list: unknown variant `not_run`, expected one of `completed`, `skipped`, `unknown` `` |

The session file has one new section, `nested`. It holds the nested records as rows, one row for each record.

- In a snapshot, the section follows the section `tools`. A snapshot has the section only if the checkpoint holds a nested record.
- In an appended frame, the section holds one row for each nested record that changed.

A reader of version 18 cannot open a version 19 file. `tests/compat/check-v18-reader.sh` runs the reader of tag `v0.1.2` on version 19 files:

| Version 19 file | Error of the v0.1.2 reader |
| --- | --- |
| The snapshot holds no nested record | `unsupported checkpoint schema 19` |
| The snapshot holds nested records | A JSON error that names the unknown section: ``unknown variant `nested` `` |

The v0.1.2 reader parses the section list of a snapshot before it checks the checkpoint version. Thus the second case does not give the version error.

A branch archive is a JSON text inside the checkpoint, and it has its own version. A checkpoint migration does not read it. Version 5 of a branch added the field `parent` to an unknown operation: the call that made a nested call. The runtime seals version 5, and it reads versions 4 and 5. A version 4 branch with the field `parent` is not valid. The version of the branch index stays 4.

The same script gives a version 5 branch to the reader of tag `v0.1.2`, which knows branch version 4:

| Version 5 branch | Error of the v0.1.2 reader |
| --- | --- |
| No unknown operation has a parent | `unsupported version 5` |
| An unknown operation has a parent | A JSON error that names the unknown field: ``unknown field `parent` `` |

## Write cost

A checkpoint delta replaces a whole record. A nested call is a record of its own, so the bytes that a script appends to the session file grow with the number of its calls, and not with the square.

Measured with the real file codec, for one script whose calls each have 2 KB of arguments:

| Nested calls | Appended bytes | For each call |
| --- | --- | --- |
| 10 | 199,508 | 19,950 |
| 100 | 2,000,351 | 20,003 |
| 200 | 4,004,376 | 20,021 |

One call has five commits. The grant and the dispatch of a call hold the call arguments too, so three of the commits write the arguments twice. The test `the_bytes_that_nested_calls_append_grow_linearly` checks this growth.

The end of the script writes the result message with the list of the calls. That commit writes the arguments of each call one more time. The message does not change after that commit, so this part grows with the number of the calls too. The same test checks it.

## Model

In the kernel rules, a start means dispatch. The controller checks entry separately. A seal can prevent entry without preventing dispatch.

`specs/kernel/nested.qnt` is the model. It does not describe the round on its own. It imports `specs/kernel/scheduling.qnt` as an instance: the two calls of the model, the epoch, pause, cancel, steer, the policy revision, the owner, restart, and the order rule. The model adds only the nested records and their rules.

- Each of the two model calls can be a parent, and each can end with an unknown result. Thus the model has two parents that run at the same time, and a parent beside a model call with an unknown result.
- `Nest` has no bound of its own. Only the limit of the kernel refuses a call.
- The actions `Authorize` and `Reserve` are the kernel transitions for one nested call. The action `Schedule` is one step of the production scheduler.
- `specs/kernel/unknown_successor.qnt` has a nested call with an unknown result in its batch. The successor must archive its dispatch. The result message of the parent call must name the nested call, with the end `unknown`.
- `specs/kernel/edits.qnt` has a nested call with an unknown result, in two initial states: `initNestedUnknown` (the unknown tail) and `initRetainedNestedUnknown` (after a successor archived both calls). Clear must keep its audit, Preserve must seal it, and Retract must work with it in the archive. The model has no action that makes an unknown call, so the edit driver makes each state with real calls (`EditDriver::nested_unknown`), and the first state of each trace compares the real state with the model state. `tests/quint_edits.rs` replays 256 random traces from each one. That test uses a neutral host, which seals a branch with test code. Thus it checks Retract and Clear, and not the seal. The real seal, `runtime_archive::prepare`, has three checks. The unit test `a_sealed_branch_names_a_nested_call_with_an_unknown_result` in `crates/session` checks one case. The crate `crates/session-traces` replays the same model with the real seal, from the same two states: a seal that leaves out the nested calls makes `quint_session_edits_nested_unknown` fail. That crate has tests only, and it is not published. It exists because `tests/session_boundary.rs` refuses the trace feature of the runtime on the test edge of the session crate. See `crates/session-traces/tests/quint_archive_edits.rs` for an example of replay with session archive records.

`bash specs/check.sh nested` runs `specs/kernel/check-nested.sh`:

1. Each fixed run, and one seed test for each of 11 seed states. A seed test shows that real actions reach the seed.
2. A simulation of `Safe` from `init` and from each seed.
3. A TLC search of the correct model: each state at most 10 steps from `init`, and each state at most 8 steps from each seed. TLC must find no violation.
4. For each old rule: a fixed run that states the broken invariant, and a TLC search that must find a counterexample.

Apalache is too slow for this model. `specs/kernel/nested_gen.py` writes the seed states and one small model file for each TLC search.

`specs/kernel/nested.qnt` has the protocol module and the module `nested_fixed` with the correct rules. The module for each old rule is in `specs/kernel/nested_faults.qnt`, which `nested_gen.py` writes. The Quint tool sends each module of a model file, and of each file that the model imports, to the checker, and that text has a size limit. Thus a model of a different repository that imports `nested.qnt` gets only the protocol and the correct rules. `specs/kernel/edits.qnt` and `specs/kernel/edits_faults.qnt` have the same split.

`tests/quint_nested.rs` replays the model on the real checkpoint. Its driver is `src/conformance/nested.rs`. That driver holds the driver of the scheduling trace test, `src/conformance/scheduling.rs`, for the round, in the same way as the model imports `scheduling.qnt`. The driver of the tool list model, in the host crate, holds the driver of this model in the same way. For the step `CloseAnswer`, the driver reads `Checkpoint::closed_nested`, and the replay compares that list with the list of the model. The test has a second fixed corpus for the exclusive rule, with the step `exclusiveStep` of `nested_trace.qnt`: that step takes two parents to an exclusive nested call more often, and the corpus has minima for a start beside a parent that waits, for a wait, and for the refusal of a model call.

| Invariant | Meaning |
| --- | --- |
| `GrantBeforeStart` | A nested call starts only with the committed grant of its current authorization and of the current policy. |
| `DeniedNeverStarts` | A denied nested call never starts. |
| `NoStartBehindBarrier`, `NoStartWhilePaused` | No nested call starts after a cancel request or a steer barrier, or during a pause. |
| `NoStartAfterParentEnd`, `NoNestAfterParentEnd` | No nested call is made or starts after the end of its parent. |
| `NoNestBehindBarrier` | The kernel records no call that the tool makes behind a barrier. |
| `NestBound` | One parent has a bounded number of nested records. The invariant counts the records and the history of the recorded calls. |
| `DismissedAtBarrier` | No answer changes a call that is not current. Thus a cancel request and the end of the parent dismiss each pending approval. |
| `LiveNeedsParent` | A nested call that can start needs a parent that runs. A nested call that runs needs a parent with no known end. |
| `UnknownPropagates` | A parent that saw an unknown nested result at some time never ends with a known result of its tool, also after a reconciliation of that nested call. It reads the history of the results. |
| `NoKnownEndWhileNestedRuns` | No receipt of a nested call comes for a parent that has a known result. It reads the history of the receipts. |
| `ParentRunsUntilItsEnd` | While the tool of a model call executes, the call runs. `executing` is history: a dispatch, no result of the tool, and no restart since. An unknown nested result does not end the call. |
| `NoStartWithoutFamily` | No nested call starts for a parent whose family of abort signals is gone. The controller ends the family after the close commits. |
| `UnknownEndsNested` | After an unknown nested result, the parent has no nested call that can start, no nested call starts, and the kernel records no new nested call. |
| `ExclusiveAlone` | An exclusive call of the model runs alone in the round. While an exclusive nested call runs, no other nested call runs. If no barrier and no policy change came after its dispatch, each other call of the model that runs asked for an exclusive nested call of its own, or its tool ended. It is a state invariant, and it does not read the guard of a dispatch. The model has no dispatch budget, so this row has no exception for a wait that the budget ends. |
| `ExclusiveAtDispatch` | The exclusive rule at each dispatch, on the history of the dispatch reservations. An exclusive nested call starts only when no nested call of a different parent runs, and each other call of the model that runs waits with a grant. It has no exception for a wait that ended later, so it is the stronger statement of rules 1 and 2. |
| `GrantModeIsToolMode` | The grant of a nested call has the mode of the tool of that call. |
| `NoModeRefusal` | The kernel suppresses no nested call because of the mode of its grant. |
| `ScheduleOrder` | The scheduler starts no call while an earlier record has an effect. |
| `BoundedWait` | Progress, with a number. See "An exclusive call runs alone". |
| `Capacity` | The nested calls that run are within the capacity of the round, for all parents. |
| `NoCrossingUnresolved`, `ExclusiveWaitsForEarlier` | The order rule between the nested calls of one parent. |
| `NestedNotStuck` | Progress, as enabledness. A nested call that waits for the scheduler is not stuck: the scheduler has an effect, or a nested call runs, or an earlier call of the same parent waits for the host, or the call waits behind an exclusive grant for a different call of the model that runs and does not wait, or the call has a grant and waits while an exclusive nested call of a different parent has an unknown result. |
| `NoStartWithUnknownExclusive` | No call starts while an exclusive nested call of a different parent has an unknown result: no nested call of another parent, and no call of the model. |
| `NotRunHasOwnEnd` | A call that did not run after dispatch has the known end `not_run`, never the end `done` of a tool that ran. |
| `EndedParentAborts` | Progress, as enabledness. Each nested call that runs for a parent whose tool ended has an abort request. |
| `UnknownHasUnknownParent` | A nested call with an unknown result has a parent that runs or has an unknown result. |
| `NoUnknownDropped` | No record of a nested call with an unknown result leaves the checkpoint with the retention of a round. |
| `KnownResultHeld` | The known result that the tool of a parent gave is not lost when a nested call has an unknown result. The kernel holds it, and the reconciliation of the parent uses it. |
| `UnknownIsAnnounced` | Each unknown result of a nested call has a recovery event, also after a restart. |
| `LostStaysUnknown` | The receipt of a nested call is the outcome that its tool gave, also after an abort request. |
| `ResultListsEachCall` | The result message of a call shows each nested call of that call, in the order of the calls, with its end. It reads the history of the recorded calls and of the dispatch reservations. It holds while the message exists: after a reopen, and after an edit that keeps the message (the action `Edit`). |
| `ListIsReadyAtPair` | Progress, as enabledness. When the round can pair, each nested call has its end. Thus the commit that writes the result messages writes each list in full, and it waits for no receipt. |
| `CloseListIsResultList` | The list that a tool got from a close has each nested call of the tool, in the order of the calls, each with an end. The records agree with it, and the result message of the tool agrees with it while the message exists. It reads the history: the model keeps the answer that the tool got. Two lists agree if they have the same calls in the same order, and an end is different only where the answer has "unknown" and a host reconciled that call later. |
| `SealDoesNotAbort` | A seal sends no abort request. Only a close or parent exit does so. The fault `ABORT_ON_SEAL` breaks this rule. |
| `CloseAnswerComes` | Progress, as enabledness. After a close of a tool that executes, each nested call of the tool has an end, or it runs with an abort request. Thus the answer of the close waits only for a receipt that the host must give. |

Two old rules break `ResultListsEachCall`. With `LIST_BY_TOOL`, the tool of the parent gives the list in its own result: a cancelled tool, and a tool with no known result, give no list. With `LIST_FROM_LOG`, the message has no list, and a reader makes it from the nested records and the events: the retention of a reopen and an edit remove them. The old rule `KEEP_UNSTARTED` breaks `ListIsReadyAtPair`.

One old rule breaks `CloseListIsResultList`. With `LIST_AT_CLOSE`, the tool gets the list at the commit of the close, before the receipt of a call that runs. That call has no end in the list, and the message then has a different end.

`sealedExclusiveTest` keeps the exclusive rule active after a seal. An exclusive call waits for the other parent. Its known `not_run` end then releases the reservation. The [tool list model](live-tool-list.md) checks actual entry after reservation.

The exclusive rule and the `not_run` end have these fault modules. Each one is a rule that the kernel does not have.

| Fault | The wrong rule | Broken invariant |
| --- | --- | --- |
| `REFUSE_EXCLUSIVE` | The rule before v0.4.0: the kernel suppresses an exclusive nested call of a parallel parent. | `NoModeRefusal` |
| `INHERIT_MODE` | The rule before v0.4.0: a nested call of an exclusive parent is exclusive. | `GrantModeIsToolMode` |
| `WAIT_EXCLUSIVE` | The strict rule: a call of the model that waits counts too. | `NestedNotStuck` |
| `WAITS_UNGRANTED` | A call of the model waits before the grant of its exclusive nested call. | `ExclusiveAtDispatch`, at the dispatch. `ExclusiveAlone` breaks only after a later denial. |
| `BESIDE_MODEL` | An exclusive nested call starts beside a different call of the model that works. | `ExclusiveAtDispatch` and `ExclusiveAlone` |
| `BESIDE_CLOSED` | An exclusive nested call starts beside a call of the model that closed its nested calls and still runs. | `ExclusiveAtDispatch`. `ExclusiveAlone` holds, because it leaves out a call whose tool closed. |
| `BESIDE_NESTED` | An exclusive nested call starts beside a nested call of a different parent. | `ExclusiveAlone` |
| `START_NESTED_BESIDE` | A nested call of a different parent starts while an exclusive nested call runs. | `ExclusiveAlone` |
| `START_MODEL_BESIDE` | A call of the model starts while an exclusive nested call runs. | `ExclusiveAlone` |
| `START_BESIDE_UNKNOWN` | A call starts while an exclusive nested call of a different parent has an unknown result. | `NoStartWithUnknownExclusive` |
| `NOT_RUN_AS_ERROR` | A call that did not run after dispatch gets the end `done` of a tool error. | `NotRunHasOwnEnd` |
| `LATER_FIRST` | The scheduler takes the last record with an effect. | `ScheduleOrder` |

The kernel has one place that writes a result message, `Checkpoint::append_results`, and three callers. The model has each one:

| Caller | The write | Model |
| --- | --- | --- |
| `pair_tools` | The round pairs: each call has a result or a suppression. | `Pair` in `nested.qnt` |
| `advance`, for a cancelled run | No call runs, and no call has an unknown result. | `Pair` in `nested.qnt`, after `Cancel` (`listCancelTest`) |
| `start_successor` | A closed run has a call with an unknown result. The successor gives each call its message. A nested call with an unknown result has the end `unknown` in the list. | `Successor` in `unknown_successor.qnt` |

`unknown_successor.qnt` has the invariant `ResultListsNested`: the result message of a call names each nested call of that call, with its end. The old rule `DROP_LIST` wrote the list only in the commit of a pair, so the message of a successor had no list. Its fault module is `unknown_successor_drop_list` in `unknown_successor_faults.qnt`. The fixed run `nestedListTest` states the broken invariant, and TLC finds a counterexample. The replay `tests/quint_unknown_successor.rs` reads the list of each result message of the real kernel in each state, and the plain test `the_successor_writes_the_list_of_the_nested_calls` follows the fixed run.

A host can put a tool message into an imported history. The kernel recorded no nested call for it, so it has no list.

The replay does not take the action `Edit`. The kernel test `retract_works_after_a_successor_archived_a_nested_call_with_an_unknown_result` does a real Retract: the records and the events go, and the list stays in the message.

`EndedParentAborts` and `LostStaysUnknown` are about the controller. The checkpoint does not hold an abort request, so the replay on the checkpoint does not read these parts of the model. The controller tests in `crates/host/src/controller/host_nested_tests.rs` check them on the real controller.
