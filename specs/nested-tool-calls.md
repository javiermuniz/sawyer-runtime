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
| Runner | `Frame::Nested(request)` and `Frame::CloseNested(sender)`. Only the operation of an `Execute` effect can send them. |
| Kernel | `Checkpoint::nest_call(parent, name, arguments)` and `Checkpoint::close_nested(parent)`. |

`NestedOutcome` has three cases:

- `Completed`: the called tool ran. The value is its result.
- `Skipped`: the called tool did not run. The code is a public skip cause, for example `policy_denied`, `control_cancel`, `nested_unknown`, `exclusive_nested`, or `budget`.
- `Unknown`: the called tool started, and its result is not known.

`started()` resolves when the kernel commits the dispatch of the nested call. It gives `true`. It gives `false` when the call ends with no dispatch: a denial, a refusal, or a suppression. The time before that point holds the wait for an authorization decision, a pause of the run, and the wait for an earlier nested call. A tool with a time limit of its own can leave that time out of the limit.

The shared controller makes this connection for each tool. A host that implements `Host` itself gets no nested call, unless it sends the new frames.

## Records

The checkpoint has a list `nested`. It holds one `NestedRecord` for each nested call, in the order of the calls. The list of the model's calls, `tools`, keeps its shape. Thus record retention and presentation see no change. Result pairing reads `nested` for one purpose: it writes the list of the nested calls into the result message. See [The list in the result message](#the-list-in-the-result-message).

- A nested record names its parent with the dispatch identity of the parent call.
- A nested call has the round and the epoch of its parent.
- A nested call has no nested calls of its own. The kernel refuses a call that a nested call makes, with the cause `NestedInNested`.
- A nested call gets no model message. The model sees only the result of the parent call.
- The identity of a nested call is `<parent call id>.<number>`. The numbers start at 1. The kernel uses the next free number if a different call has the same identity.
- A nested record has its own state type, `NestedState`. A completed call has the state `Completed { error, value: NotKept }`. The record has no value field, so a reader cannot take a missing value for a null result. The runner gives the value to the parent tool after the receipt commits.
- A nested record stays as long as the round of its parent stays in `tools`. Both leave the checkpoint at the release of the owner, at a reopen, and at the start of a successor.

A change of one nested call writes one record. The record of the model's call does not change when the call makes a nested call.

The events of a nested call are the events of a model call, with the identity of the nested call: `AuthorizationIntent`, `AuthorizationAnswered`, `ApprovalWaiting`, `ToolIntent`, `ToolResult`, and `Suppressed`. One new event, `NestedCall { parent, call }`, records the call.

Six events have a field `parent`: `AuthorizationIntent`, `ApprovalWaiting`, `ToolIntent`, `ToolResult`, `Suppressed`, and `RecoveryRequired`. For a nested call, the field holds the identity of the parent call. For a call of the model, the event has no such field. Thus a reader of the events can tell the two kinds of call apart with no lookup.

### The list in the result message

The nested records and the events of a round do not stay. The records leave the checkpoint with the round of their parent. An edit of the history, Retract or Clear, removes the records and the events. Thus the kernel writes the list of the nested calls of a call into the result message of that call.

- The list is the metadata key `runtime.nested_calls` (`NESTED_METADATA`) of the tool message. `protocol::nested_calls` reads it.
- Each entry is a `NestedSummary`: the call, with the identity that the kernel made, its name and its arguments, and the end of the call. The end is `completed` with its error flag, `skipped` with the public code of the cause, or `unknown`.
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
| The grant is exclusive, and the parent call holds a parallel grant | The nested call is suppressed with the cause `ExclusiveNested`. It does not wait. |
| A nested call of the same parent has an unknown result | Each nested call with no dispatch reservation is suppressed with the cause `NestedUnknown`. The kernel refuses a call that the tool makes later with the same cause, and it records nothing. A nested call that runs continues. |
| A different call of the model has an unknown result | No effect. The parent call runs, so its nested calls still get their authorization and their dispatch. |
| A nested call runs when the parent tool ends | A known result of the parent cannot commit. The tool sends `Frame::CloseNested` and waits. The runner answers when each nested call has a known end. A known completion with no close frame is a close too: the runner holds it, and commits it after the receipt of each nested call. |
| Dispatch budget | Each nested dispatch counts in `Limits::tools`. |

The order rule applies between the nested calls of one parent. It is the order rule of the model's calls: an earlier call blocks a later one until it has an end, and two calls run together only if neither is exclusive.

`Limits::parallel` is the capacity of the round for nested calls that run, for all parent calls together. Each parent call keeps its own place among the calls of the model.

### An exclusive call runs alone

An exclusive call runs alone in the round. The only calls beside it are its own parent, or its own nested calls.

- A parent with an exclusive grant runs alone among the calls of the model. Thus its exclusive nested call excludes each call of the round.
- A parent with a parallel grant gives no such guarantee: a different call of the model can run beside it. The kernel suppresses an exclusive nested call of such a parent with the cause `ExclusiveNested`.

The kernel does not make the exclusive nested call wait for the other calls. Two parallel parents can each make an exclusive nested call. Each nested call then waits for the end of the other parent, and each parent waits for its nested call. The model has this rule as the fault `WAIT_EXCLUSIVE`, and the model checker finds the deadlock.

Thus a tool that makes exclusive nested calls must be exclusive itself. In the controller, a sequential tool gets an exclusive grant, and a round with a sequential tool is a sequential round.

### The limit for one parent

`Limits::tools` counts dispatch reservations. A tool that repeats a call that the policy denies makes no dispatch, so that limit does not bound its records. `Limits::nested` bounds the nested records of one parent call.

### The end of the parent tool

The tool of a parent call can end while one of its nested calls runs. A script that reaches its time limit is an example. The result of the parent waits for the receipt of each nested call that runs. So that this wait needs no cancel of the run, the controller sends an abort request to each of those nested calls:

- Each nested call has an abort signal of its own. The signal of the run sets it, and the end of the parent tool sets it.
- The end of the parent tool is its result, the end of its stream with no result, or the drop of its operation.
- An abort request does not change the receipt rules. The nested tool gives its own receipt, as a tool does at a cancel of the run. A tool that stops in the middle of an effect gives no outcome, and its receipt is then an unknown result. The controller does not invent a receipt.
- A tool that ended makes no more nested calls. The controller takes no call from it.
- The order is: the close commits, and then the controller sends the abort requests. The commit suppresses each call with no dispatch, so no call of that tool starts after it. The controller runs a nested tool only while the tool of its parent executes. A nested dispatch with no live parent tool gets the receipt of a call that did not run.

The controller gives a nested call a parallel grant only if the round of the parent is parallel and the tool of the nested call is parallel.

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
| Nested call runs | Nested call has an unknown result. |
| Nested call has no dispatch reservation | Nested call is suppressed with the cause `ParentEnded`. |

After a restart, the checkpoint shows which nested calls ran.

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

`specs/kernel/nested.qnt` is the model. It does not describe the round on its own. It imports `specs/kernel/scheduling.qnt` as an instance: the two calls of the model, the epoch, pause, cancel, steer, the policy revision, the owner, restart, and the order rule. The model adds only the nested records and their rules.

- Each of the two model calls can be a parent, and each can end with an unknown result. Thus the model has two parents that run at the same time, and a parent beside a model call with an unknown result.
- `Nest` has no bound of its own. Only the limit of the kernel refuses a call.
- The actions `Authorize` and `Reserve` are the kernel transitions for one nested call. The action `Schedule` is one step of the production scheduler.
- `specs/kernel/unknown_successor.qnt` has a nested call with an unknown result in its batch. The successor must archive its dispatch. The result message of the parent call must name the nested call, with the end `unknown`.
- `specs/kernel/edits.qnt` has a nested call with an unknown result, in two initial states: `initNestedUnknown` (the unknown tail) and `initRetainedNestedUnknown` (after a successor archived both calls). Clear must keep its audit, Preserve must seal it, and Retract must work with it in the archive. The model has no action that makes an unknown call, so the edit driver makes each state with real calls (`EditDriver::nested_unknown`), and the first state of each trace compares the real state with the model state. `tests/quint_edits.rs` replays 256 random traces from each one. That test uses a neutral host, which seals a branch with test code. Thus it checks Retract and Clear, and not the seal. The real seal, `runtime_archive::prepare`, has three checks. The unit test `a_sealed_branch_names_a_nested_call_with_an_unknown_result` in `crates/session` checks one case. The crate `crates/session-traces` replays the same model with the real seal, from the same two states: a seal that leaves out the nested calls makes `quint_session_edits_nested_unknown` fail. That crate has tests only, and it is not published. It exists because `tests/session_boundary.rs` refuses the trace feature of the runtime on the test edge of the session crate. A consumer replays the model with its own archive records: Sawyer does that in `crates/agent/tests/quint_archive_edits.rs`.

`bash specs/check.sh nested` runs `specs/kernel/check-nested.sh`:

1. Each fixed run, and one seed test for each of 8 seed states. A seed test shows that real actions reach the seed.
2. A simulation of `Safe` from `init` and from each seed.
3. A TLC search of the correct model: each state at most 10 steps from `init`, and each state at most 8 steps from each seed. TLC must find no violation.
4. For each old rule: a fixed run that states the broken invariant, and a TLC search that must find a counterexample.

Apalache is too slow for this model. `specs/kernel/nested_gen.py` writes the seed states and one small model file for each TLC search.

`specs/kernel/nested.qnt` has the protocol module and the module `nested_fixed` with the correct rules. The module for each old rule is in `specs/kernel/nested_faults.qnt`, which `nested_gen.py` writes. The Quint tool sends each module of a model file, and of each file that the model imports, to the checker, and that text has a size limit. Thus a model of a different repository that imports `nested.qnt` gets only the protocol and the correct rules. `specs/kernel/edits.qnt` and `specs/kernel/edits_faults.qnt` have the same split.

`tests/quint_nested.rs` replays the model on the real checkpoint. It uses the driver of the scheduling trace test for the round, in the same way as the model imports `scheduling.qnt`.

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
| `ExclusiveAlone` | An exclusive call runs alone in the round, for the calls of the model and the nested calls of all parents. |
| `Capacity` | The nested calls that run are within the capacity of the round, for all parents. |
| `NoCrossingUnresolved`, `ExclusiveWaitsForEarlier` | The order rule between the nested calls of one parent. |
| `NestedNotStuck` | Progress, as enabledness. A nested call that waits for the scheduler is not stuck: the scheduler has an effect, or a nested call runs, or an earlier call of the same parent waits for the host. |
| `EndedParentAborts` | Progress, as enabledness. Each nested call that runs for a parent whose tool ended has an abort request. |
| `UnknownHasUnknownParent` | A nested call with an unknown result has a parent that runs or has an unknown result. |
| `NoUnknownDropped` | No record of a nested call with an unknown result leaves the checkpoint with the retention of a round. |
| `KnownResultHeld` | The known result that the tool of a parent gave is not lost when a nested call has an unknown result. The kernel holds it, and the reconciliation of the parent uses it. |
| `UnknownIsAnnounced` | Each unknown result of a nested call has a recovery event, also after a restart. |
| `LostStaysUnknown` | The receipt of a nested call is the outcome that its tool gave, also after an abort request. |
| `ResultListsEachCall` | The result message of a call shows each nested call of that call, in the order of the calls, with its end. It reads the history of the recorded calls and of the dispatch reservations. It holds while the message exists: after a reopen, and after an edit that keeps the message (the action `Edit`). |
| `ListIsReadyAtPair` | Progress, as enabledness. When the round can pair, each nested call has its end. Thus the commit that writes the result messages writes each list in full, and it waits for no receipt. |

Two old rules break `ResultListsEachCall`. With `LIST_BY_TOOL`, the tool of the parent gives the list in its own result: a cancelled tool, and a tool with no known result, give no list. With `LIST_FROM_LOG`, the message has no list, and a reader makes it from the nested records and the events: the retention of a reopen and an edit remove them. The old rule `KEEP_UNSTARTED` breaks `ListIsReadyAtPair`.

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
