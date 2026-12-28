# Formal models

This directory has the Quint models of the protocols of `sawyer-runtime`, the gate scripts that check them, and the contract documents of the protocols. This document says what the models establish, with which method, and what they do not establish.

## Contract documents

A contract document specifies a protocol in prose: the interfaces, the records, the rules, and the stored forms.

- [Control admission and tool dispatch](control-suppression.md): skip causes, host events, result pairing, and version 17 compatibility.
- [Applied inputs](applied-inputs.md): the payload of a control in `lane`, and its receipt after recovery.
- [Nested tool calls](nested-tool-calls.md): the calls that a running tool makes, their records, recovery, and checkpoint version 19.
- [The tool list of a live run](live-tool-list.md): the change of the tools of a live run, the stored form of the policy revision, and the skip cause `tool_withheld`.
- [Large message rows](message-rows.md): how the readers and the history extractor preserve message contents when they use row buffers again.
- [Tool bodies in session transactions](tool-frame-bodies.md): the compact wire form, its replay rules, and the allocation test for the store.
- [The control cut](control-cut/README.md), [host presentation](host/README.md), [the MCP client](mcp/README.md), and [the Responses WebSocket transport](responses-ws/README.md).

## Models

Each model has a gate: `bash specs/check.sh <model>`. With no argument, `specs/check.sh` runs each gate.

| Model | Files | Modeled code | Gate command | Rust replay tests |
|---|---|---|---|---|
| `control` | `kernel/control.qnt` | The barrier of a steer before a tool dispatch in `Checkpoint` | `bash specs/check.sh control` | `tests/quint_control.rs` |
| `lane` | `kernel/lane.qnt` | `Runtime` and `Owner` with a store that can fail: admission, owner fence, close, successor, wake | `bash specs/check.sh lane` (also runs the `control` gate) | `tests/quint_lane.rs` |
| `scheduling` | `kernel/scheduling.qnt`, `kernel/scheduling_trace.qnt` | One round of two tool calls in `Checkpoint`: authorization, reservation, completion, pairing, controls | `bash specs/check.sh scheduling` | `tests/quint_scheduling.rs` |
| `nested` | `kernel/nested.qnt`, `kernel/nested_faults.qnt`, `kernel/nested_trace.qnt` | The calls that a running tool makes, on the kernel checkpoint | `bash specs/check.sh nested` | `tests/quint_nested.rs` |
| `tool_list` | `kernel/tool_list.qnt`, `kernel/tool_list_faults.qnt`, `kernel/tool_list_trace.qnt` | The tool lists of the host controller and a change of the list in a live run | `bash specs/check.sh tool_list` | `crates/host/src/controller/tool_lists_trace.rs` |
| `effects` | `kernel/effects.qnt`, `kernel/effects_trace.qnt` | Model requests, stream resolution, one tool execution, and restart in `Runtime` | `bash specs/check.sh effects` | `tests/quint_effects.rs`, `tests/quint_composed.rs` |
| `context` | `kernel/context.qnt`, `kernel/context_trace.qnt` | Context preparation in `Checkpoint`: cut, summary, fallback, overflow | `bash specs/check.sh context` | `tests/quint_context.rs` |
| `delivery` | `kernel/delivery.qnt` | The writer of `sawyer_runtime::delivery` that copies events to a host log | `bash specs/check.sh delivery` | `tests/quint_delivery.rs` |
| `unknown_successor` | `kernel/unknown_successor.qnt`, `kernel/unknown_successor_faults.qnt` | The successor run after a batch with an unknown result | `bash specs/check.sh unknown_successor` | `tests/quint_unknown_successor.rs` |
| `edits` | `kernel/edits.qnt`, `kernel/edits_faults.qnt` | `Checkpoint::edit` on a closed lane: clear, preserve, retract | `bash specs/check.sh edits` | `tests/quint_edits.rs`, `crates/session-traces/tests/quint_archive_edits.rs` |
| `store` | `kernel/store_protocol.qnt`, `kernel/store_fixed.qnt`, `kernel/store_faults.qnt` | The repository store: import, append, flush, snapshot, cleanup, lease | `bash specs/check.sh store` | `tests/quint_store.rs` |
| `cancellation` | `cancellation.qnt` | `AbortSignal` and `AbortWait` of `crates/interfaces` | `bash specs/check.sh cancellation` | `crates/interfaces/tests/quint_cancellation.rs` |
| `mcp` | `mcp/lifecycle.qnt`, `mcp/catalog.qnt` | The MCP HTTP client: call lifecycle in `crates/mcp/src/http/state.rs`, catalog refresh in `crates/mcp/src/http/catalog.rs` | `bash specs/check.sh mcp` | `crates/mcp/src/http/lifecycle_trace.rs`, `crates/mcp/src/http/catalog_trace.rs` |
| `host` | `host/presentation.qnt`, `host/presentation_trace.qnt` | `PresentationState` in `crates/host/src/controller/presentation.rs` | `bash specs/check.sh host` | `crates/host/src/controller/presentation/trace.rs`, `fixed_entries.rs`, `round_trace.rs` |
| `tool_retention` | `kernel/tool_retention.qnt` | The removal of settled tool records at `Checkpoint::release_owner` and at a reopen | `bash specs/check.sh tool_retention` | `tests/quint_tool_retention.rs` |
| `control_cut` | `control-cut/cut.qnt`, `control-cut/retirement.qnt`, and three trace models | The suppression of tool calls by a steer or a cancel in the host controller | `bash specs/check.sh control_cut` | `tests/control_cut_matrix.rs`, `crates/host/tests/support/control_cut.rs`, `crates/host/tests/support/control_cut_cases.rs` |
| `responses_ws` | `responses-ws/continuation.qnt` | `Continuation` in `crates/providers/src/openai_responses/continuation.rs` | `bash specs/check.sh responses_ws` | `crates/providers/src/openai_responses/quint_trace.rs` |

The file paths in the second column are relative to `specs/`.

## Methods

Each model has an invariant `Safe`: a conjunction of named predicates on one state. This document uses these terms for the methods that examine an invariant:

- **Bounded check.** Apalache examines each state that is at most N steps from one initial state (`bounded_verify` in `check-lib.sh`). It says nothing about a state that is more than N steps away. A bounded check has a deadline of 1200 seconds. One check has 3600 seconds, because its measured time is above 1200 seconds: `mcp_lifecycle_fixed` for 8 steps from `init`.
- **Exhaustive search.** TLC visits each state that it can reach (`tlc_search` in `check-lib.sh`, `host/tlc_verify.py`). For a model with a finite state space, the search visits the full reachable state space. For `nested` and `tool_list`, a step counter in the model file limits the search to the states that are at most N steps from the initial state. Each section gives the bound. A search has a deadline of 900 seconds. `TLC_DEADLINE` gives a different deadline in seconds, for a machine with few cores.
- **Random simulation.** `quint run` takes a number of random runs (samples) with a maximum number of steps, from a seed. It finds a violation only if a sampled run has one.
- **Fixed run.** `quint test` executes a `run` of the model: one fixed sequence of actions with an expected result.
- **Fault module.** An instance of a model with one rule broken. The gate fails if the method of the row does not find a violation in it. A fault module shows that a predicate can detect a defect. A predicate with no fault module can be true by definition, and the gate cannot tell.

A **seed** is an initial state that is not `init`. A check from a seed examines states that are too many steps from `init` for a bounded check. A **seed test** is a fixed run that reaches the seed from `init` with the actions of the model and compares the state. A seed with no seed test is an assumption.

The gates also do these checks:

- `quint test` with a name filter exits with 0 if no run matches. Each such command goes through `require_quint_tests`, which fails if no run passed.
- A bounded check must have exit code 0 and the report of Apalache with no violation. A check that exceeds its deadline fails the gate with exit code 124.
- `python3 specs/check_gate_test.py` tests these gate functions with replacement tools.

## What each model establishes
### `control`

`specs/kernel/control.qnt` has the module `control` with the constant `OLD`. The gate uses `control_fixed` (`OLD = false`). The model has one lane, one tool call, and one steer. It describes the barrier that a steer puts before a tool dispatch in `Checkpoint`.

`Safe`:

- `NoStaleDispatch`: no dispatch is reserved after an accepted steer changed the epoch.
- `NoBlindReplay`: the tool has one dispatch at most, also after a crash.
- `ClosedControlHasOwner`: when the run is closed, an accepted control was applied or has the successor run as its target.

Checks of `Safe`:

- Bounded check: 8 steps from `init`.
- Random simulation: 10000 samples, 40 steps, seed `0x51a7`, from `init`.
- Fixed run: none. The model has no `run`.

Fault modules:

- `control_old` (`OLD = true`) must break `NoStaleDispatch` in a random simulation of 2000 samples and 20 steps, seed `0x51a7`.
- No fault module breaks `NoBlindReplay` or `ClosedControlHasOwner`.
- Two more simulations of `control_fixed` must break `NoCompletion` and `NoSuccessor`. They are not faults. They show that the run can close and that a late control can get the successor as its target.

Limits:

- `accepted` is one boolean, so the model has no second control. The epoch increases one time at most.
- Each action is one committed transition. The model has no failed commit and no lost answer. `Restart` changes no variable.
- `Crash` is possible only while the tool runs. `Reconcile` always gives a known outcome.

Replay: `quint_control` in `tests/quint_control.rs` replays 64 samples of 20 steps from `init` on a real `Checkpoint`. It compares `phase`, `epoch`, `accepted`, `applied`, `target`, `effects`, and `badDispatch` after each step. It has no coverage minima.
### `lane`

`specs/kernel/lane.qnt` has the module `lane_protocol`. The gate uses three instances. `lane_bounded` and `lane_fixed` have the strict policy: a budget close needs a renewal, and an unknown outcome stops the successor. `lane_bounded` has two control IDs, and `lane_fixed` has three. `lane_child` has the policy of a host with child delivery. The model is `Runtime` and `Owner` with a store that can fail: the durable image, the copy in memory, the owner claims, the fence, the admission of controls, the receipts, the close of a run, the successor run, and the race of a worker that reads, registers, and sleeps.

`Safe`:

- `ReleaseOwnedBySuccessor`: each follow-up that the successor owner holds for release is a follow-up of an earlier run, and the process holds an owner cookie.
- `AtomicCommitBeforeObservation`:
  - `AmbiguousCommitFences`: after a store call returned an error, the runtime handle has a fence.
  - `ReceiptIsDurable`: each receipt that a caller read has a control with the same meaning on the disk.
  - `OneMeaningPerId`: each control on the disk keeps the id, kind, payload, sequence, and admission run of its first saved value, and no two controls share a sequence.
  - `PublishedIntentWasCommitted`: each model request that the caller published has a saved model intent.
  - `OneLiveOwner`: a held owner cookie is the active owner on the disk of a live process with no fence, and such a process holds the active owner.
- `DurableContinuation`:
  - `ClosedControlHasOwner`: when the run on the disk is closed, each pending control is a context input with the next run as its target.
  - `WakeFromDurableState`: a live worker with no fence does not sleep with no notification while the disk has work for it.
  - `FencedWaiterNotStranded`: a worker that sleeps on a handle with a fence has a notification.
  - `ClosedReceiptStaysClosed`: each receipt with the disposition `closed` has a control on the disk with the same meaning and the disposition `closed`.
- `AppliedOnceInContext`: each context input on the disk has one application if it is applied and none if not, and the application has a saved model intent.
- `SuspensionNeverTransfers`: each pause, resume, and cancel has its admission run as its target.
- `StaleOwnerRejected`: each saved write that needs an owner had the active owner and the current run of the disk.
- `NoSuccessorWithUncertain`: no successor run starts while the disk has an outcome that is not resolved. A policy switch permits it with an authorized late message.
- `NoModelWithUncertain`: the disk does not have the phase `model` and an outcome that is not resolved together.
- `RenewalBeforeSuccessor`: with the strict policy, each model intent of a run after a budget close has a budget renewal for that run.
- `BudgetMessageFundsOnce`: with the policy `FRESH_BUDGET`, each successor after a budget close had a pending authorized input that was admitted in the closed run.
- `SuccessorRequiresAuthorizedInput`: each successor run started with a pending steer or follow-up on the disk. An observation counts only with a policy switch or with a child receipt.
- `ObservationCannotStartRun`: `OBSERVATION_AS_MESSAGE or SuccessorRequiresAuthorizedInput`. In each gate module it is equal to the predicate before it.
- `ObservationDoesNotSteer`: each saved admission of an observation left the epoch unchanged.

Checks of `Safe`:

- Bounded check: `lane_bounded`, 4 steps from each of `init`, `initBudgetPending`, `initClosedReceipt`, and `initUnknownClosed`.
- Random simulation: `lane_fixed`, 10000 samples, 40 steps, seed `0x51a7`, from `init` and from each of `initBudgetPending`, `initClosedReceipt`, `initUnknownClosed`, `initModelIntent`, `initPublished`, and `initLateFollowUp`.
- Fixed run: each run of `lane_fixed`, and the runs `child*Test` of `lane_child`.

Fault modules. Each one has fixed runs only, and each run states the broken predicate:

| Fault module | Fixed runs | Broken predicate |
|---|---|---|
| `lane_observation_epoch` | `observationEpochTest` | `ObservationDoesNotSteer` |
| `lane_strict_observation_leak` | `strictObservationSuccessorLeakTest`, `strictObservationBudgetLeakTest`, `strictObservationUnknownLeakTest` | `SuccessorRequiresAuthorizedInput`, `BudgetMessageFundsOnce`, `NoSuccessorWithUncertain` |
| `lane_early_ack` | `earlyAckTest` | `ReceiptIsDurable` |
| `lane_lost_wake` | `lostWakeTest` | `WakeFromDurableState` |
| `lane_stale_owner` | `staleOwnerTest`, `oldCookieBeforeClaimTest` | `StaleOwnerRejected` |
| `lane_old_budget` | `budgetTest` | `RenewalBeforeSuccessor` |
| `lane_old_late` | `pendingSuspensionCloseTest`, `closedControlTest` | `SuspensionNeverTransfers` |
| `lane_no_fence` | `noFenceTest` | `OneMeaningPerId` |
| `lane_silent_fence` | `failedCommitWakeTest`, `ambiguousCommitWakeTest` | `FencedWaiterNotStranded` |

No fault module breaks `ReleaseOwnedBySuccessor`, `AmbiguousCommitFences`, `PublishedIntentWasCommitted`, `OneLiveOwner`, `ClosedControlHasOwner`, `ClosedReceiptStaysClosed`, `AppliedOnceInContext`, or `NoModelWithUncertain`. No module sets the fault constants `REUSE_BUDGET_MESSAGE` and `ALLOW_OLD_MESSAGE`.

Limits:

- Three control IDs (two in the bounded check), four model requests, three claims, and two runs with the strict policy.
- One store commit is one atomic step with four outcomes: a failure before the write, a success, a write with an error, and a success with a lost answer.
- One live store handle is an assumption. Two processes on one store are not in the model. The model has one worker.
- Tool calls are not in the model. `Uncertain` and `Reconcile` are summaries of the unknown outcome of a tool. A model failure with partial output is not in the model.
- `WakeFromDurableState` is a predicate on one state. It is not a liveness property.
- The policy of a host with child delivery has fixed runs only: no bounded check and no random simulation.
- With the strict policy, `BudgetMessageFundsOnce` is true by definition in the bounded check and in the simulation.
- The bounded check has 4 steps, and `Successor` is 5 steps from `init`. Only the checks from the three seeds reach a successor run.
- Six seeds have a prefix test that reaches the seed with real actions and compares the full state: `budgetPrefixTest`, `closedPrefixTest`, `unknownPrefixTest`, `modelIntentPrefixTest`, `publishedPrefixTest`, and `lateFollowUpPrefixTest`. The prefix tests run in `lane_fixed`, and the bounded check uses `lane_bounded`.
- `initModelIntent`, `initPublished`, and `initLateFollowUp` have no bounded check. `SuccessorWithReleased` is 7 steps from `init`, and no bounded check has it. The simulations, the fixed runs, and the replay have it.
- No gate run reaches the seed `initBudgetTransferred` with the constants of `lane_fixed`, and three fixed runs start from it.

Replay: `quint_lane` in `tests/quint_lane.rs` replays `lane_fixed` on a real `Runtime` and `Owner`, with a store that has the four outcomes of the model. The fixed corpora have seed 1 and 40 steps: 256 samples from `init` with the step `traceStep`, and 128 samples with the weighted step `ownerStep` from each of `initModelIntent`, `initPublished`, `initLateFollowUp`, `initBudgetPending`, and `initClosedReceipt`. Each step of `ownerStep` is also a step of `traceStep`. Real calls make each seed. The test compares `disk`, `memory`, `v`, and `g` after each step. `disk` is the image that the store saved, and `g` comes from each pair of saved images. The driver does not compare `epoch` and `closeSequence` of the two images. Coverage minima, in the sum of the six corpora: 10 for each of the 20 actions of `traceStep`, and 10 for each of 12 counts of steps that wrote a new image. Each seed corpus also has a minimum of 10 for the rare actions of its seed. `traceStep` does not have `Uncertain` or `Reconcile`, so the replay does not take them. The replay does not replay a fixed run.
### `scheduling`

`specs/kernel/scheduling.qnt` has the module `scheduling_protocol`. `specs/kernel/scheduling_trace.qnt` has the module `scheduling_trace`, which adds the record of the action and weights for the replay. The gate uses `scheduling_fixed` and `scheduling_trace`. The model has one round of two tool calls in `Checkpoint`: the authorization offer, the answer of the host, the dispatch reservation, the completion, the pairing, and the next model request. It also has steer, follow-up, pause, resume, cancel, one policy change, and restart.

`Safe`:

- `CurrentReservationAuthority`:
  - `NoStaleReservation`: each dispatch reservation used a grant of the epoch at that commit.
  - `GrantBindsOperation`: each reservation used a grant for the current authorization, owner, and policy of that call.
  - `OldAuthorizationIsNoOp`: each answer that the kernel accepted was for the current authorization and the current policy.
  - `SuspensionStopsReservation`: no dispatch is reserved while a pause is accepted or a cancel is requested.
- `CallOrder`:
  - `ReservationsInCallOrder`: the reservations are in the order of the calls.
  - `ExclusiveAlone`: an exclusive call that runs is the only call that runs.
  - `ExclusiveWaitsForEarlier`: an exclusive call is reserved only after each earlier call has an end.
  - `NoCrossingUnresolved`: at each reservation, each earlier call runs or has an end.
- `PauseKeepsEpoch`: the admission of a pause does not change the epoch.
- `SuspensionStopsReservation`: `Safe` names this predicate a second time.
- `CompletedWorkKept`: each call that completed keeps the status `done`.
- `SuppressedIsPaired`: at each model request after the first, each call of the round is absent or paired.
- `SteerBeforeFollowUp`: no model request uses the follow-up while the steer is pending.
- `SteeringNotStuck`: with a pending steer and no wait for a host or an outcome, a step is enabled. This is enabledness in one state.

Checks of `Safe`:

- Bounded check: `scheduling_fixed`, 8 steps from `init`.
- Random simulation: `scheduling_fixed`, 10000 samples, 40 steps, seed `0x51a7`, from `init`.
- Random simulation: `scheduling_trace`, 20000 samples, 40 steps, seed `0x51a7`, from `traceInit` with the step `traceStep`.
- Fixed run: each run of `scheduling_fixed`, and each run `refine_*Test` of `scheduling_trace`.

Fault modules. Each one has fixed runs only, and each run states the broken predicate:

| Fault module | Fixed runs | Broken predicate |
|---|---|---|
| `scheduling_old_barrier` | `barrierTest` | `NoStaleReservation` |
| `scheduling_old_order` | `orderTest`, `unresolvedDeniedTest` | `ReservationsInCallOrder`, `NoCrossingUnresolved` |
| `scheduling_old_auth` | `oldAuthorizationTest`, `deniedReplayTest`, `waitingReplayTest` | `OldAuthorizationIsNoOp` |
| `scheduling_old_policy` | `policyTest` | `GrantBindsOperation` |
| `scheduling_old_fifo` | `fifoBoundaryTest`, `fifoProgressTest` | `SteerBeforeFollowUp`, `SteeringNotStuck` |
| `scheduling_old_pause` | `pauseHoldTest` | `PauseKeepsEpoch` |
| `scheduling_late_pause` | `latePauseTest` | `SuspensionStopsReservation` |

No fault module breaks `ExclusiveAlone`, `ExclusiveWaitsForEarlier`, `CompletedWorkKept`, or `SuppressedIsPaired`.

Limits:

- Two calls, one batch of calls in one run, one steer, one follow-up, one pause, one cancel, one policy change, and two restarts. `OPERATION_LIMIT` is 12.
- Each action is one atomic commit. A failed store write is in `lane`, not in this model.
- The effect of a tool is not in the model. `Lose` gives an unknown outcome, and `Reconcile` always gives `done`.
- The bounded check has 8 steps. A pairing after two completed calls needs 10 steps, so the bounded check does not have it. The simulations and the fixed runs have it.

Replay: `quint_scheduling` in `tests/quint_scheduling.rs` replays `scheduling_trace` on a real `Runtime` with a store that does not fail. The fixed corpus has 256 samples of 40 steps with seed 1. The test also replays 10 fixed runs. It compares each field of the model state `s` after each step. The values come from the snapshot and from each pair of consecutive commits. Coverage minima on the fixed corpus: 10 for `Reserve`, `Complete`, `Reconcile`, `RetryModel`, `ResponseFalse`, `CurrentAnswer1`, `CurrentAnswer2`, and `traces_waiting`, and 5 for `traces_parallel` and `traces_uncertain`. Each of 19 actions has a minimum of 1 in the fixed corpus plus the fixed runs.
### `nested`

`specs/kernel/nested.qnt` has the module `nested_protocol`. It imports `scheduling_protocol` as the instance `top`, for the round of the two calls of the model. `specs/kernel/nested_faults.qnt` has the fault modules, and `specs/kernel/nested_trace.qnt` has `nested_trace`, for the replay. `specs/kernel/nested_gen.py` writes the seeds, the fault modules, `nested_cases.tsv`, and the small model files of the TLC searches. The model has the calls that a running tool makes, on the kernel checkpoint. [nested-tool-calls.md](nested-tool-calls.md) is the contract.

`Safe` is `top::Safe and NestedSafe`. `top::Safe` is the `Safe` of `scheduling`: see that section. `NestedSafe`:

- `SealDoesNotAbort`: a nested call has an abort request only if the tool of its parent closed its calls or ended.
- `CloseListIsResultList`: the list in the answer of a close agrees with the records and with the result message of that call.
- `CloseAnswerComes`: after a close, each nested call of that parent has an end, or it runs with an abort request.
- `EndedParentAborts`: each nested call that runs has an abort request if the tool of its parent closed or ended.
- `LostStaysUnknown`: a nested call whose tool gave no known outcome has the status `uncertain` until a reconciliation.
- `UnknownIsAnnounced`: each nested call with an unknown result has a recovery event.
- `UnknownHasUnknownParent`: a nested call with an unknown result has a parent that runs or has an unknown result.
- `KnownResultHeld`: the kernel holds the known result of a parent while the parent is `uncertain`, and each reconciliation of that parent had the held result.
- `NoStartWithoutFamily`: no nested call is reserved after the controller ended the abort family of its parent.
- `ResultListsEachCall`: the result message of a call shows each recorded nested call of that call, in order, with its end.
- `ListIsReadyAtPair`: when the round can pair, each nested call is absent, `done`, or `suppressed`.
- `NoUnknownDropped`: no record of a nested call with an unknown result leaves the checkpoint at a reopen.
- `GrantBeforeStart`: each reservation of a nested call has the grant of its current authorization, owner, and policy.
- `DeniedNeverStarts`: a denied nested call is never reserved, and its status is `suppressed`.
- `NoStartBehindBarrier`: no nested call is reserved behind a steer or with a cancel request.
- `NoStartWhilePaused`: no nested call is reserved while the run is paused.
- `NoStartAfterParentEnd`: each reservation of a nested call commits while its parent runs.
- `NoNestAfterParentEnd`: the kernel records a nested call only while its parent runs.
- `NoNestBehindBarrier`: the kernel records no nested call for a parent of an old epoch.
- `NestBound`: each parent has two nested records at most (`NEST_LIMIT`).
- `LiveNeedsParent`: a nested call with no reservation and no end has a parent that runs, and a nested call that runs has no parent with the status `done`.
- `UnknownPropagates`: the result of a parent never commits as known after an unknown result of one of its nested calls.
- `NoKnownEndWhileNestedRuns`: no receipt of a nested call comes for a parent with the status `done`.
- `ParentRunsUntilItsEnd`: a call of the model with a dispatch, no tool result, and no restart has the status `running`.
- `UnknownEndsNested`: after an unknown nested result, the parent starts and records no more nested calls.
- `DismissedAtBarrier`: each answer that the kernel took was for the current authorization, policy, and epoch, while the parent ran.
- `CallOrder`:
  - `ExclusiveAlone`: an exclusive call of the model runs with its own nested calls only, and an exclusive nested call is the only nested call that runs.
  - `ExclusiveAtDispatch`: at the dispatch of an exclusive nested call, no nested call of a different parent ran, and each other running call of the model waited with a grant.
  - `Capacity`: two nested calls at most run at one time (`PARALLEL`).
  - `NoCrossingUnresolved`: a nested call is reserved only when each earlier call of the same parent runs or has an end.
  - `ExclusiveWaitsForEarlier`: an exclusive nested call is reserved only after each earlier call of the same parent has an end.
- `NestedNotStuck`: a nested call that waits for the scheduler has an enabled step. This is enabledness in one state.
- `GrantModeIsToolMode`: the grant of a nested call has the mode of the tool of that call, not the mode of the parent.
- `NoModeRefusal`: the kernel suppresses no nested call because of the mode of its grant.
- `ScheduleOrder`: the scheduler never reserves a nested call while an earlier record had an effect.
- `BoundedWait`: while a nested call with an exclusive grant waits, the other calls get three reservations at most (`WAIT_BOUND`).
- `NoStartWithUnknownExclusive`: no nested call of another parent and no call of the model starts while an exclusive nested call has an unknown result.
- `NotRunHasOwnEnd`: a call that did not run after dispatch has the known end `not_run`, never `done`.

Checks of `Safe`. The gate has no bounded check, because Apalache is too slow for this model:

- Exhaustive search: `nested_bounded`, each state that is at most 10 steps from `init`, and each state that is at most 8 steps from each of the 11 seeds. A step counter in the model file makes the bound. The search does not visit the full reachable state space.
- Random simulation: `nested_fixed`, 10000 samples, 40 steps, seed `0x51a7`, from `init` and from each of the 11 seeds.
- Random simulation: `nested_trace`, 20000 samples, 40 steps, seed `0x51a7`, from `traceInit`, one time with the step `traceStep` and one time with the step `exclusiveStep`.
- Fixed run: each run of `nested_fixed` (also the 11 seed tests), and each run `refine_*Test` of `nested_trace`.

The seeds are `initParents`, `initRunning`, `initSibling`, `initWaiting`, `initExclusive`, `initDetached`, `initClosing`, `initNestedUnknown`, `initAlone`, `initBeside`, and `initApproval`. Each one has a seed test `seed<Name>Test` that reaches it with real actions and compares the state.

Fault modules. `specs/kernel/nested_cases.tsv` has one row for each of the 40 fault constants. Each row has fixed runs that state the broken predicate, and an exhaustive search of 8 steps from a seed (10 steps from `init` for `nested_inherit_mode`) that must find a violation of the predicate of the row:

- A search breaks each of these: `SealDoesNotAbort`, `CloseListIsResultList`, `EndedParentAborts`, `LostStaysUnknown`, `UnknownIsAnnounced`, `UnknownHasUnknownParent`, `KnownResultHeld`, `NoStartWithoutFamily`, `ResultListsEachCall`, `GrantBeforeStart`, `DeniedNeverStarts`, `NoStartWhilePaused`, `NoNestAfterParentEnd`, `NoNestBehindBarrier`, `NestBound`, `LiveNeedsParent`, `UnknownPropagates`, `NoKnownEndWhileNestedRuns`, `ParentRunsUntilItsEnd`, `UnknownEndsNested`, `DismissedAtBarrier`, `CallOrder`, `ExclusiveAlone`, `ExclusiveAtDispatch`, `NestedNotStuck`, `GrantModeIsToolMode`, `NoModeRefusal`, `ScheduleOrder`, `NoStartWithUnknownExclusive`, and `NotRunHasOwnEnd`.
- Only a fixed run breaks each of these: `CloseAnswerComes`, `ListIsReadyAtPair`, `NoUnknownDropped`, `NoStartBehindBarrier`, and `Capacity`.
- No fault module breaks `NoStartAfterParentEnd`, `BoundedWait`, or a predicate of `top::Safe`. `NoCrossingUnresolved` and `ExclusiveWaitsForEarlier` of `CallOrder` are broken only as the full `CallOrder`.

Limits:

- Two calls of the model, five slots for nested calls, two nested calls for each parent, two restarts, one steer, one follow-up, one pause, one cancel, and one policy change.
- `sealed`, `closing`, `aborted`, `ending`, `orphaned`, and `sequential` are facts of the controller, and `lost` is a ghost. The checkpoint does not hold them.
- The model has no tool code, no transport of the abort signal, and no time. `EndedParentAborts` says that an abort request exists. It does not say that a tool obeys it.
- A nested call has no result value. Each action is atomic.
- The seeds are states of the correct rules. A fault search from a seed starts in such a state.

Replay: `quint_nested` in `tests/quint_nested.rs` replays `nested_trace` on a real `Runtime`. The fixed corpus has 512 samples of 60 steps, in two commands with the seeds 1 and 2. One more corpus has 256 samples with the step `exclusiveStep`. The test also replays the 39 `refine_` runs. It compares the state of the round (`top::s`) and 26 fields of the nested state `n` after each step. It does not compare `sealed`, `closing`, `aborted`, `lost`, `ending`, `orphaned`, `log`, or `sequential`. Thus the replay has no observation on real code for `SealDoesNotAbort`, `EndedParentAborts`, `LostStaysUnknown`, or `NoStartWithoutFamily`. Coverage minima: 10 for each of 25 kernel transitions and refusals, 3 for two rare kinds of trace, 1 for each of 31 actions, and 10 for three facts of the exclusive corpus.

### `tool_list`

`specs/kernel/tool_list.qnt` has the module `tool_list_protocol`. It imports `nested_protocol` as the instance `rt`. `specs/kernel/tool_list_faults.qnt` has the fault modules, and `specs/kernel/tool_list_trace.qnt` has `tool_list_trace`, for the replay. `specs/kernel/tool_list_gen.py` writes the seeds, the fault modules, `tool_list_cases.tsv`, and the model files of the TLC searches. The model has the tool lists of the host controller, and a change of the list while a run is live. [live-tool-list.md](live-tool-list.md) is the contract.

`Safe` is `ListSafe and rt::Safe`. `rt::Safe` is the `Safe` of `nested`: see that section. `ListSafe`:

- `NoStartAfterSeal`: a nested call that comes to its tool with a valid grant while its parent is sealed does not start.
- `SealIsLocal`: a nested call that comes to its tool with a valid grant while its parent is not sealed starts.
- `DispatchInCurrentList`: each reservation is for a tool of the list of the host at that commit, and the implementation of that list checked the call.
- `GrantOfCurrentList`: each reservation has a grant of the policy revision of the list of the host at that commit.
- `StartedAsChecked`: the implementation that starts is the implementation that checked the call for its grant.
- `OneStartPerDispatch`: a call starts one time at most.
- `StartWhileGrantBinds`: a tool starts only when the policy revision and the epoch of its grant are those of the session.
- `UnrunGetsEnd`: a call that the controller did not start, and that has the status `running`, can get the result "not run". This is enabledness in one state.
- `UnrunHasOwnEnd`: a call that the controller did not start gets the known end `not_run`, never `done`.
- `RequestShowsItsList`: each model request has the tool declarations of the list of the host at its commit.
- `RequestIsOneList`: each model request has the system text of the list of its declarations.
- `RefusedOnlyIfAbsent`: the controller refuses a call only if the list of its offer has no tool with that name.
- `CauseTellsWithheld`: a refusal has the cause `withheld` exactly when the list of the offer withholds the tool.
- `GrantedOnlyIfPresent`: each grant that the kernel took is for a tool that the list of its offer has.
- `OfferedGetsAnswer`: the controller has an answer for each current offer of a call with the status `authorizing`. This is enabledness in one state.

Checks of `Safe`. The gate has no bounded check, because Apalache is too slow for this model:

- Exhaustive search: each state that is at most 8 steps from `init`, and each state that is at most 6 steps from each of the 5 seeds. A step counter makes the bound. The search does not visit the full reachable state space.
- Random simulation: `tool_list_fixed`, 10000 samples, 40 steps, seed `0x51a7`, from `init` and from each of the 5 seeds.
- Random simulation: `tool_list_trace`, 5000 samples, 40 steps, seed `0x51a7`, from `traceInit` with the step `traceStep`.
- Fixed run: each run of `tool_list_fixed` (also the 5 seed tests), and each run `refine_*Test` of `tool_list_trace`.

The seeds are `initQueued`, `initScript`, `initReduced`, `initLimited`, and `initPaired`. Each one has a seed test `seed<Name>Test` that reaches it with real actions and compares the state.

Fault modules. `specs/kernel/tool_list_cases.tsv` has one row for each of the 17 faults. Each row has fixed runs, and an exhaustive search of 6 steps from a seed that must find a violation of the predicate of the row:

- A search breaks each of these: `NoStartAfterSeal`, `DispatchInCurrentList`, `GrantOfCurrentList`, `StartedAsChecked`, `OneStartPerDispatch`, `StartWhileGrantBinds`, `UnrunGetsEnd`, `UnrunHasOwnEnd`, `RequestShowsItsList`, `RequestIsOneList`, `RefusedOnlyIfAbsent`, `CauseTellsWithheld`, and `OfferedGetsAnswer`.
- No fault module breaks `SealIsLocal`, `GrantedOnlyIfPresent`, or a predicate of `rt::Safe`.

Limits:

- Each bound of `nested`, with two policy changes and two changes of the list in one run.
- Two lists only: the complete list and the reduced list. The second change always returns to a list that is equal to the first one.
- Four tool names. An implementation is a number. The model has no tool arguments and no tool output. The policy decision is a free input.
- `tool_list_protocol` has no action `CloseAnswer`. Thus `CloseListIsResultList` of `rt::Safe` is true by definition in this model.
- The search from `init` has 8 steps, and the start of a nested tool needs 10 steps. Only the searches from `initScript`, `initReduced`, and `initLimited` reach the start of a nested tool.

Replay: `quint_tool_list` in `crates/host/src/controller/tool_lists_trace.rs` replays `tool_list_trace` on the real kernel, the real `ToolLists`, and `ControllerHost::perform`. The policy, the tools, and the provider are fixtures. The fixed corpus has 256 samples of 60 steps, in eight commands with the seeds 1 to 8. The test also replays the 17 `refine_` runs. It compares the state of the round, the nested state, and 16 fields of the list state `l` after each step. It does not compare `text`, `beganAt`, `gates`, `early`, or `checks`. Coverage minima: 10 for each of 7 actions and answers, 3 for each of 4 rare facts, and 1 for each of 30 actions.

### `tool_retention`

`specs/kernel/tool_retention.qnt` has the module `tool_retention_protocol` and its fault modules. The gate uses `tool_retention_fixed`. The model has the removal of settled tool records from the checkpoint, at the release of the owner and at a reopen.

`Safe`. Each predicate but the last reads `removal`, the record of the last write that removed records or of the last reopen:

- `ReopenWritesExactlyWhenNeeded`: a reopen writes the store exactly when the stored image has an active owner, a model request with no answer, or a round whose records are all paired and settled.
- `RemovedOnlyAtSafeBoundary`: records leave the checkpoint only at a release of the current owner or at a reopen that writes.
- `UnpairedRetained`: each removed record was paired.
- `UnsettledRetained`: each removed record had the status `done` or `suppressed`.
- `WholeRounds`: a removal takes each retained record of a round or none of them.
- `EligibleGroupsCollected`: after a saved release of the current owner, or a reopen that writes, no record stays whose round was all paired and settled.
- `PairedMessagesRetained`: a removal of records removes no message.
- `StoreAgreement`: while the process is alive and has no fence, the image in memory is equal to the image in the store.

Checks of `Safe`:

- Exhaustive search: the full reachable state space from `init`, and from `initStructural`. The state space is finite: three record slots, seven starting images, and one claim after the first owner.
- Bounded check: 8 steps from `init`, and 4 steps from each of `initClosed`, `initUnpaired`, `initMixed`, and `initStructural`.
- Random simulation: 20000 samples, 40 steps, seed `0x51a7`, from each of the five initial states.
- Fixed run: each run `*Test` of `tool_retention_fixed`.

Fault modules. Each one has a fixed run `<fault>Witness` and a random simulation of 20000 samples and 40 steps, seed `0x51a7`, that must find a violation:

| Fault module | Initial state | Broken predicate |
|---|---|---|
| `tool_retention_early` | `init` | `RemovedOnlyAtSafeBoundary` (also an exhaustive search) |
| `tool_retention_unpaired` | `initUnpaired` | `UnpairedRetained` |
| `tool_retention_uncertain` | `initStructural` | `UnsettledRetained` |
| `tool_retention_partial` | `initStructural` | `WholeRounds` |
| `tool_retention_owner` | `initClosed` | `RemovedOnlyAtSafeBoundary` |
| `tool_retention_legacy_rule` | `init` | `EligibleGroupsCollected` |
| `tool_retention_message_loss` | `initClosed` | `PairedMessagesRetained` |
| `tool_retention_reopen_skip` | `init` | `EligibleGroupsCollected` |
| `tool_retention_clean_write` | `initClosed` | `ReopenWritesExactlyWhenNeeded` |
| `tool_retention_skip_write` | `initClosed` | `ReopenWritesExactlyWhenNeeded` |

No fault module breaks `StoreAgreement`.

Limits:

- A record is a status, a round number, a paired flag, and a message flag. The model has no payload.
- No action makes a record, starts a tool, or pairs a round. The starting images give these facts. `effects` and `scheduling` have the dispatch and the settlement.
- The predicates read only the last `removal`. A removal that a later write replaces is examined only in the state after its own step.
- `closedPrefixTest`, `unpairedPrefixTest`, and `mixedPrefixTest` reach `initClosed`, `initUnpaired`, and `initMixed` with real actions. No run reaches `initStructural`: the model says that the real code cannot make these images. The faults `uncertain` and `partial` are shown only from that state.

Replay: `quint_tool_retention` in `tests/quint_tool_retention.rs` replays 256 samples of 40 steps from `init` on a real `Runtime` with a store that can fail before the write or lose the answer. Real model and tool calls make each starting image. The test compares `disk`, `memory`, `alive`, `fenced`, `observation`, and `removal` after each step. It has no coverage minima and replays no fixed run.
### `effects`

`specs/kernel/effects.qnt` has the module `effects_protocol`. `specs/kernel/effects_trace.qnt` has `effects_trace`, for the replay. The gate uses `effects_fixed` and `effects_trace`. The model has the kernel commits for model requests, the resolution of a failed stream, one tool execution, cancel, pause, steer, observation, and restart. The variable `w` is a script of the outside world: the wire, the visible partial output, and the tool execution.

`Safe`:

- `IntentBeforeDispatch`: each model request on the wire, each tool dispatch, and each stream resolution of the host has a recorded intent with the same ticket.
- `KnownOrUncertainOutcome`:
  - `AtMostOneDispatch`: the outside world gets one dispatch of the tool at most.
  - `UncertainUntilReconciled`: an interrupted tool becomes `done` only through `Reconcile`.
  - `NoInventedOutcome`: a known outcome says "wrote" only if the world completed the execution, and "did not write" only if the world did not start it.
  - `NoModelWithUncertain`: no model request is active while the tool outcome is uncertain.
- `StaleAttemptRejected`: each accepted model answer, model failure, and stream resolution has the ticket of the active operation.
- `RetryAddsNoTools`: the model attempt that made the tool call is not a failed attempt.
- `RetryNeedsResolution`: when a new model request starts after a failure, no partial output of a failed attempt is visible in the host.
- `ObservationProjectionFollowsPolicy`: an observation is applied over a kept partial only with pending steering or with the policy `OBSERVATION_PROJECTS`.
- `ObservationCannotProjectPartial`: `OBSERVATION_PROJECTS or ObservationProjectionFollowsPolicy`. Each gate module has `OBSERVATION_PROJECTS = false`, so it is equal to the predicate before it.
- `NoInterruptedPrefill`: no model request has a kept interrupted partial as the last message of its context.
- `SteeringReadsKept`: each kept partial that was pending when steering was applied is in the context of that request.
- `BoundedAttempts`: a run starts two model attempts at most between two accepted model answers.
- `StableResolutionChoice`: each resolution intent for one failed attempt has the same mode, `reset` or `keep`.
- `ControlKeepsVisible`: each failure with visible output, while a cancel or steering was pending, has a resolution intent with the mode `keep`.
- `InterruptedContentKept`: each partial in the model context is still visible in the host, and the host preserved it.
- `CancelWithUncertain`: if the run is cancelled, not closed, and the tool is uncertain, then `CloseCancelled` is enabled. This is enabledness in one state.

Checks of `Safe`:

- Bounded check: `effects_fixed`, 6 steps from `init`, and 4 steps from each of `initInterruptedResolution`, `initUncertain`, `initLiveUncertain`, and `initKeptObservation`.
- Random simulation: `effects_fixed`, 10000 samples, 40 steps, seed `0x51a7`, from `init`. One more of 20000 samples from `initKeptObservation`.
- Random simulation: `effects_trace`, invariant `traceSafe` (equal to `Safe`), 20000 samples, 40 steps, seed `0x51a7`, from `traceInit` with the step `traceStep`.
- Fixed run: each run of `effects_fixed`, and each run `refine_*Test` of `effects_trace`.

Fault modules. Each one has fixed runs only:

| Fault module | Fixed runs | Broken predicate |
|---|---|---|
| `effects_accept_unknown_answer` | `liveUnknownLateAnswerTest` | `UncertainUntilReconciled` |
| `effects_old_replay` | `replayTest` | `AtMostOneDispatch` |
| `effects_old_attempt` | `staleAttemptTest`, `staleResolutionTest` | `StaleAttemptRejected` |
| `effects_old_reset` | `resetTest`, `keepRetryTest` | `RetryNeedsResolution` |
| `effects_old_cancel` | `cancelUncertainTest` | `CancelWithUncertain` |
| `effects_guess_absent` | `guessAbsentTest` | `NoInventedOutcome` |
| `effects_model_unknown` | `modelUnknownTest` | `NoModelWithUncertain` |
| `effects_old_steered_partial` | `steeredResetTest` | `RetryNeedsResolution` |
| `effects_rechoose_mode` | `lateResolutionModeTest` | `InterruptedContentKept`, `StableResolutionChoice` |
| `effects_reset_steer` | `steerResetCapableTest`, `steerKeepCrashTest` | `ControlKeepsVisible` |
| `effects_restart_renews` | `restartBudgetTest` | `BoundedAttempts` |
| `effects_retry_projects` | `keepRetryTest` | `NoInterruptedPrefill` |
| `effects_drop_slot` | `pausedSteerTest` | `SteeringReadsKept` |
| `effects_strict_observation_projects` | `strictObservationProjectionLeakTest` | `ObservationProjectionFollowsPolicy` |
| `effects_transfer_partial` | `steeredPartialTest` | None. The run states a difference of behavior, not a predicate of `Safe`. |
| `effects_reset_cancel` | `cancelResetPartialTest` | None. The run states a difference of behavior, not a predicate of `Safe`. |

No fault module breaks `IntentBeforeDispatch` or `RetryAddsNoTools`. No module sets the fault constant `DROP_OBSERVATION_TAIL`.

Limits:

- One tool call in the model. No second tool, no parallel tools, and no nested call.
- Bounds: `k.operation < 8`, two restarts, two model attempts for each answer, and one transient retry.
- `Reserve` is the authorization and the reservation of `scheduling` in one step. `Crash` is the recovery of `lane`. The model has no store failure, and each kernel action is atomic.
- `MailSuccessor` needs `OBSERVATION_PROJECTS = true`. No gate module has this value, so no gate check has a successor run for mail.
- Each seed has a fixed run that reaches it with real actions and compares the full state: `resolutionPrefixTest`, `uncertainPrefixTest`, `liveUncertainPrefixTest`, and `keptObservationPrefixTest`.
- `initInterruptedResolution`, `initUncertain`, and `initLiveUncertain` have a bounded check and no random simulation.
- The seed after a resolution, `initInterruptedResolution`, is cancelled. Thus no bounded check has a retry or a steered model request after a resolution. The fixed runs and the simulations have them.

Replay: `quint_effects` in `tests/quint_effects.rs` replays `effects_trace` on a real `Runtime` and `Owner` with a store that does not fail. The fixed corpus has 512 samples of 40 steps with seed 1. The test also replays 17 of the 18 `refine_` runs. It compares `k`, `w`, and `g` after each step. `k` comes from the snapshot. `g` comes from the journal of the commits. `w` is a record of the driver. The test has its own minima: 10 steps for each of 11 actions in the fixed corpus, and 1 step for each of 23 actions with the fixed runs. `MailSuccessor` is not in these lists. `tests/quint_composed.rs` replays the run `refine_composedCycleTest`: one real call of `Owner::complete_and_advance` is two steps of the model with one store commit.

### `context`

`specs/kernel/context.qnt` has the module `context_protocol`. `specs/kernel/context_trace.qnt` has `context_trace`, for the replay. The gate uses `context_fixed` and `context_trace`. The model has context preparation in `Checkpoint`: the cut of the transcript prefix, the summary, the request-only fallback, the bound on preparations, and the recovery from an overflow.

`Safe`:

- `CurrentContextAnswer`: each context answer or failure that the kernel accepted was for the active request and for the current transcript length.
- `ControlConservation`: an applied control is in the transcript one time and was in a model context. A control that is not applied is not in the transcript.
- `ProtectedFrontier`: no accepted cut is after the part of the transcript that the model has read.
- `CompleteToolGroups`: no accepted cut separates a tool call from its result.
- `MonotoneCuts`: an accepted cut is not before the cut of the view before it.
- `TranscriptAppendOnly`: each change of the transcript keeps the old transcript as a prefix.
- `OverflowBound`: one logical round has one overflow preparation at most. A crash does not start a new round.
- `PreparationBound`: one logical round has three preparations at most.
- `FallbackExpires`: a request-only view does not stay after a model request, a model answer, an overflow, a crash, or a preparation failure.
- `PersistedSummaryCommitted`: each summary that the host persisted is a committed summary.
- `NoSummaryGap`: each transcript position before the durable cut is in the range of a committed summary.

Checks of `Safe`:

- Bounded check: `context_fixed`, 6 steps from `init`.
- Random simulation: `context_fixed`, 20000 samples, 40 steps, seed `0x51a7`, from `init`.
- Random simulation: `context_trace`, invariant `traceSafe` (equal to `Safe`), 20000 samples, 40 steps, seed `0x51a7`, from `traceInit` with the step `traceStep`.
- Fixed run: each run of `context_fixed`, and each run `refine_*Test` of `context_trace`.

Fault modules. Each one has fixed runs only:

| Fault module | Fixed runs | Broken predicate |
|---|---|---|
| `context_old_answer` | `staleAnswerTest`, `oldFailureTest` | `CurrentContextAnswer` |
| `context_cut_unread` | `unreadCutTest` | `ProtectedFrontier` |
| `context_cut_pair` | `pairCutTest` | `CompleteToolGroups` |
| `context_renew_overflow` | `overflowRestartTest` | `OverflowBound` |
| `context_keep_fallback` | `fallbackOneRequestTest` | `FallbackExpires` |
| `context_summary_gap` | `summaryGapTest` | `NoSummaryGap` |
| `context_drop_control` | `droppedControlTest` | `ControlConservation` |
| `context_renew_preparation` | `preparationRestartTest` | `PreparationBound` |

No fault module breaks `MonotoneCuts`, `TranscriptAppendOnly`, or `PersistedSummaryCommitted`.

Limits:

- One run, one steer, one cancel, five preparations and model requests in sum, and three crashes.
- The transcript is a list of kind numbers. Message content, token counts, and the quality of a summary are not in the model.
- `Persist` is a duty of the host. No kernel code does it.
- Each action is one atomic commit. `Crash` keeps the durable view and the counters.
- The bounded check has 6 steps. A fourth preparation and a second overflow preparation need 7 steps. Thus `PreparationBound` and `OverflowBound` cannot fail in the bounded check. The simulations and the fixed runs reach these states.

Replay: `quint_context` in `tests/quint_context.rs` replays `context_trace` on a real `Runtime` with a store that does not fail. The fixed corpus has 256 samples of 40 steps with seed 1. The test also replays the 19 `refine_` runs. It compares `k` and `g` after each step. `k` comes from the snapshot. `g` comes from each pair of saved checkpoints. `TPersist` calls no real code. The test has its own minima: 20 steps for each of 9 actions, and 1 step for each of 13 actions.

### `delivery`

`specs/kernel/delivery.qnt` has the module `delivery_protocol`. The gate uses `delivery_fixed`. The model is the writer of `sawyer_runtime::delivery`. One writer copies the committed kernel events, in order, to a host log that can lose the part that is not synced.

`Safe`:

- `OrderedPrefix`: the log is a prefix of the committed events, in the same order.
- `CommittedOnly`: each record of the log is equal to a committed event.
- `OneMeaning`: two accepted records with the same ID have the same payload.
- `CompleteWhenCaughtUp`: when an open writer with no fence has the plan "caught up", the log is equal to the committed events.
- `FenceBeforeMoreWrites`: no write is attempted while a reopen is necessary or the log has a partial tail.

Checks of `Safe`:

- Bounded check: 8 steps from `init`.
- Random simulation: 10000 samples, 40 steps, seed `0x51a7`, from `init`.
- Fixed run: each run of `delivery_fixed`.

Fault modules. Each one has a fixed run only:

| Fault module | Fixed run | Broken predicate |
|---|---|---|
| `delivery_cursor` | `cursorLossTest` | `CompleteWhenCaughtUp` |
| `delivery_duplicate` | `unknownWriteTest` | `OrderedPrefix` |
| `delivery_unfenced` | `fenceTest` | `FenceBeforeMoreWrites` |
| `delivery_conflict` | `conflictTest` | `OneMeaning`, `CommittedOnly` |

Each predicate of `Safe` has a fault module.

Limits:

- Three committed events at most, payload 0 or 1, and two reopens or crashes.
- One writer and one lane. A second writer exists only as a replay with an old owner number.
- The source of events never fails. `Recover` always succeeds and keeps each complete record.
- The parent link and the time of a host record are not in the model.
- The bounded check has 8 steps. Three delivered events with the plan "caught up" need 10 steps. The simulation and the fixed run `fullPrefixTest` reach that state.

Replay: `quint_delivery` in `tests/quint_delivery.rs` replays 256 samples of 40 steps from `init` on a real `Runtime` and a real `delivery::Writer`. The log is a test log of real JSON lines with the four append results of the model. The test compares `k` and `g` after each step. It has no coverage minima.
### `unknown_successor`

`specs/kernel/unknown_successor.qnt` has the module `unknown_successor_protocol`. `specs/kernel/unknown_successor_faults.qnt` has one more fault module. The gate uses `unknown_successor_fixed`. The model has the successor run after a closed batch of three calls: one call is done, one has an unknown result with a nested call, and one did not run. It has the projection of the results into the transcript, the archive of the unknown dispatches, and the first reservation of the next round.

`Safe`:

- `ProjectionMatchesBatch`: after the successor, the transcript has exactly one result for each call of the batch: real, unknown, and not run.
- `NoProjectionWithoutSuccessor`: run 1 has no result of the batch in its transcript.
- `ArchiveExactOnce`: the archive has the unknown call and its unknown nested call one time each, after the earlier record.
- `ResultsBeforeMessages`: each new message in the transcript comes after the three results.
- `FreshAdmissionBeforeSuccessor`: each successor started with a message that was admitted after the close.
- `NeverRedispatchUnknown`: each archived dispatch is issued one time. The reservation of the next round gets a new dispatch.
- `ReceiptSurvives`: each control with a receipt is on the disk.
- `ResultListsNested`: the result message of a call names each nested call of that call, with its end.

Checks of `Safe`:

- Bounded check: 5 steps from each of `init`, `initSucceeded`, `initAnswered`, and `initPrepared`.
- Random simulation: 20000 samples, 40 steps, seed `0x51a7`, from each of the four initial states.
- Fixed run: each run of `unknown_successor_fixed`.

`ReserveNext` is 7 steps from `init`. The seeds put the reservation, the crash, and the reopen inside a bounded check. `succeededSeedTest`, `answeredSeedTest`, and `preparedSeedTest` reach the seeds from `init` with real actions and compare the full state.

Fault modules:

| Fault module | Method | Broken predicate |
|---|---|---|
| `unknown_successor_only_unknown` | fixed run `mixedBatchTest` | `ProjectionMatchesBatch` |
| `unknown_successor_done_archive` | fixed run `archiveUnknownTest` | `ArchiveExactOnce` |
| `unknown_successor_twice` | fixed run `lostAnswerTest` | `ArchiveExactOnce`, `ProjectionMatchesBatch` |
| `unknown_successor_replay` | fixed run `replayTest` | `NeverRedispatchUnknown` |
| `unknown_successor_old_message` | fixed run `oldMessageTest` | `FreshAdmissionBeforeSuccessor` |
| `unknown_successor_early_projection` | fixed run `earlyProjectionTest` | `NoProjectionWithoutSuccessor` |
| `unknown_successor_drop_nested` | fixed run `nestedArchiveTest` | `ArchiveExactOnce` |
| `unknown_successor_drop_list` | fixed run `nestedListTest`, and an exhaustive search from `init` with no step bound, which must find a violation | `ResultListsNested` |

No fault module breaks `ResultsBeforeMessages` or `ReceiptSurvives`.

Limits:

- One fixed batch, one earlier archive record, two message IDs, three reopens, and three runs at most.
- A store commit is one atomic step with three outcomes: no write, success, and a write with a lost answer.
- The model has no tool execution. `lane` has the admission, the owner fence, and the wake. `effects` has the retry rules.
- The seeds are states of the correct rules.

Replay: `quint_unknown_successor` in `tests/quint_unknown_successor.rs` replays four fixed corpora of 256 samples and 40 steps, seed 1, from `init` and from the three seeds. The driver runs a real `Runtime` and `Owner` with a store that has the three outcomes of the model. Real calls make each seed. The test compares `k` and `g` after each step. Coverage minimum: 10 for each of the 13 actions that `unknown_successor_fixed` can take, in the sum of the four corpora.

### `edits`

`specs/kernel/edits.qnt` has the module `edit_protocol`. `specs/kernel/edits_faults.qnt` has the fault modules. The gate uses `edits_fixed`. The model has the edits of a closed lane (`Clear`, `Preserve`, `Retract`), the admission of one mail and one user input, the claim, the successor, the model request, and the restart.

`Safe`:

- `NestedUnknownStaysUnknown`: if the start state has a nested call with an unknown result, the record of its identity stays.
- `NestedArchiveKeepsRetract`: the guard of a tail retract has the same value with and with no nested call in the audit.
- `InputConserved`: an admitted user prompt and an admitted mail are each in storage or have an erasure record.
- `PreservedExactly`: each `Preserve` of a branch with payload archives the exact branch of the state before the edit.
- `PreserveEmptiesActive`: after each such `Preserve`, the active branch has no payload.
- `ArchiveSequence`: the archive list changes only by one append for each `Preserve` with payload and by the reset of `Clear`.
- `NoArchivedContext`: no model request has an archived input in its context.
- `EditsAtRest`: each accepted edit occurs while the lane is closed and has no owner.
- `EditsMatchSnapshot`: each accepted edit names the current stamp of the lane as its target.
- `NoErasedPayload`: no erased payload is in the active state or in an archive.
- `NoErasedContext`: no model request has payload in its context that was erased before the request.
- `MonotonicCounters`: the run, epoch, owner, control, event, and operation counters do not decrease.
- `UniqueOperations`: each issued model ticket is different.
- `UniqueControls`: each issued control sequence number is different.
- `NoLateAnswer`: each accepted model answer has the active ticket, while the lane has an owner and is in the phase `model`.
- `RetryOnce`: each retry control starts one successor run at most.
- `MailOnce`: a model request applies the mail one time at most.
- `PendingMailSurvives`: an edit keeps a pending mail pending, but a `Preserve` that seals a linked observation erases it.
- `UnknownStaysUnknown`: if the history had an unknown operation, its audit stays.
- `NoInventedUser`: a tail retract does not change the set of user messages in the history.
- `RestrictionsSurvive`: the `restricted` flag of the host stays true.
- `RetractionHasInput`: each tail retract occurs with no unknown tail and keeps a prefix that is not empty.
- `PendingRetractUnchanged`: a retract with a pending user input or a pending retry changes nothing.
- `ClearRemovesTailBlock`: after each `Clear` or `Preserve`, the unknown tail flag is false.
- `AnswerClearsRequest`: in the phase `finishing`, the saved request is empty.
- `UserOnce`: a model request applies the user prompt one time at most.
- `ReopenDropsOwnership`: after each reopen, the lane has no owner.
- `RetainedPrefixUnchanged`: each tail retract keeps exactly the messages up to the last trusted input, and does not change the unknown payload.
- `UnknownNeedsFreshInput`: each successor that starts over an unknown tail has an input that came after the run closed.

Checks of `Safe`:

- Bounded check, 4 steps from each of: `init`, `initUnknown`, `initNestedUnknown`, `initCompacted`, `initSafeCompacted`, `initConsumedMail`, `initAfterRetry`, `initPreserved`, `initRegistered`, `initPendingOnly`, `initPreservedPending`.
- Bounded check, 3 steps from each of: `initImported`, `initPendingUser`, `initPendingRetry`, `initMidReplyMail`, `initMailOnly`, `initClosedOwned`, `initUnknownPendingMail`.
- Bounded check, 2 steps from each of: `initRetainedNestedUnknown`, `initMailUnknown`, `initMailRetainedUnknown`, `initMailLookalike`, `initFrozen`, `initBeforeAnswer`, `initRetainedUnknown`, `initImportedAttachments`, `initReplayOnly`, `initMetadataOnly`, `initEmpty`.
- Random simulation: 20000 samples, 40 steps, seed `0x51a7`, from `init` and from each of `initUnknown`, `initNestedUnknown`, `initRetainedNestedUnknown`, `initCompacted`, `initSafeCompacted`, `initPreserved`, `initRegistered`, `initMetadataOnly`, `initEmpty`, `initPendingOnly`, `initPreservedPending`.
- Fixed run: each run of `edits_fixed`.

Fault modules. Each of the 31 fault constants has a module in `edits_faults.qnt` and a random simulation of 2000 samples and 35 steps, seed `0x51a7`, that must find a violation. The table of the rows is in `specs/check.sh` (`EDIT_CASES`). Seven modules also have a fixed run that states the broken predicate: `edits_stale_archive`, `edits_archive_as_active`, `edits_drop_pending_archive`, `edits_drop_mail_dedup`, `edits_drop_nested_audit`, `edits_drop_nested_seal`, and `edits_retract_needs_nested_result`.

- A simulation breaks each of these: `NestedUnknownStaysUnknown`, `NestedArchiveKeepsRetract`, `InputConserved`, `PreservedExactly`, `NoArchivedContext`, `EditsAtRest`, `EditsMatchSnapshot`, `NoErasedPayload`, `MonotonicCounters`, `UniqueControls`, `NoLateAnswer`, `RetryOnce`, `PendingMailSurvives`, `UnknownStaysUnknown`, `RestrictionsSurvive`, `RetractionHasInput`, `PendingRetractUnchanged`, `ClearRemovesTailBlock`, `AnswerClearsRequest`, `ReopenDropsOwnership`, `RetainedPrefixUnchanged`, and `UnknownNeedsFreshInput`.
- No fault module breaks `PreserveEmptiesActive`, `ArchiveSequence`, `NoErasedContext`, `UniqueOperations`, `MailOnce`, `NoInventedUser`, or `UserOnce`.

Limits:

- One mail identity, one pending user identity, one linked observation record, two archives with payload at most, and bounds on claims, successors, and model requests.
- Messages, summaries, and payload are integers. The model has no compaction action and no action that makes an unknown tool result or a nested call. These states exist only as initial states.
- A run has model requests and answers only. `lane` has the recovery of an active run and the store failures. Each accepted edit is one atomic transaction.
- Ten seeds have a seed test that reaches the seed with actions of the model: `initPendingUser`, `initPendingRetry`, `initConsumedMail`, `initMailOnly`, `initMidReplyMail`, `initAfterRetry`, `initClosedOwned`, `initPreserved`, `initPendingOnly`, and `initPreservedPending`. Each seed test compares `k` only, not the history `g`.
- The replay driver makes four seeds with real calls: `initNestedUnknown`, `initRetainedNestedUnknown`, `initImported`, and `initImportedAttachments`.
- These seeds are assumptions, with no run and no real construction: `initUnknown`, `initCompacted`, `initSafeCompacted`, `initMailUnknown`, `initMailRetainedUnknown`, `initMailLookalike`, `initFrozen`, `initBeforeAnswer`, `initRetainedUnknown`, `initUnknownPendingMail`, `initReplayOnly`, `initMetadataOnly`, `initEmpty`, and `initRegistered`.
- 17 seeds have a bounded check of 2 to 4 steps and no random simulation.

Replay: each test replays `edits_fixed` with the step `traceStep` and 40 steps on a real `Runtime` with a store in memory. `quint_edits` and `quint_edits_imported_attachments` in `tests/quint_edits.rs` have 128 samples each, from `initImported` and `initImportedAttachments`, and no coverage minima. `quint_edits_nested_unknown` and `quint_edits_retained_nested_unknown` have a fixed corpus of 256 samples with seed 1, and a minimum of 10 for `Preserve` and `Clear` (and for `Retract` in the second test). `crates/session-traces/tests/quint_archive_edits.rs` has the same two corpora with the archive code of the session crate. The replay compares `alive` and `k` after each step. It does not compare `g`. The driver has no compacted state.
### `store`

`specs/kernel/store_protocol.qnt` has the module `store_protocol`. `specs/kernel/store_fixed.qnt` has `store_fixed` and one fault module. `specs/kernel/store_faults.qnt` has `store_import_once` and 30 fault modules. The model is the store with one authority: the import of an old source file, the framed append, the flush and its acknowledgment, the replacement of a snapshot, the cleanup, and the fence. A kernel image is opaque in this model.

The model has three policy switches. `store_fixed` has `RETRY_SOURCE_CLEANUP=true` and `ALLOW_ERASE=true`. `store_import_once` has `false` for both. No module has `COMPACTION_CADENCE=true`.

`Safe`:

- `NoCreateOverExistingImage`: each installed image with the origin `create` replaced an absent image.
- `RetainedSourcesUnchanged`: each source file that exists has its initial payload.
- `SourcePresenceMatchesPayload`: a source file exists if and only if it has payload.
- `ImportCleanupOnce`: one import call makes one attempt at most to remove the source.
- `SourceProjection`: the two legacy fields of the state are the payload of the selected source.
- `SourceRemovalMatchesImport`: each source removal has the source of its import call as target.
- `SourceRemovalInCall`: each source removal occurs in an open import call with a complete, checked, equal source, after the call installed a durable live image with the payload of the source.
- `UnboundSourcesIntact`: a source that no import staged has its initial state.
- `PreserveInstalledWhole`: each installed preserve image has all the payload of the image before, and no active context.
- `ActivePayloadExists`: the active context of the visible image and of the durable image is in its payload.
- `SnapshotImageCorrect`: each replacement of a snapshot installs the staged image.
- `PrefixReadCorrect`: each open and each successful reload reads the image of the valid frame prefix of the visible file.
- `ErasedBytesGone`: after each acknowledged clear or delete, the file has no payload bytes.
- `BoundedTailChoice`: each write that the store chose to append had a tail of two frames or fewer.
- `PhysicalImagesAgree`: the visible image and the durable image are the scans of the visible file and of the durable file.
- `AvailableIsDurable`: when the store accepts a new operation, the visible file and the durable file are equal.
- `NoFirstWriteOverLegacy`: no first write to an absent store occurs while the legacy source has payload.
- `NoImageForAbsentErase`: no clear or delete installs an image from the mode `absent`.
- `OneLease`: one process at most has the lease.
- `CleanupHasAuthority`: each source removal occurs while the durable image is live or deleted.
- `CheckedImport`: each installed import had a valid source, an equal render, the payload of the source, and an absent image before.
- `NoWriteAfterFailure`: no write is staged after a failure and before a new acquire or a successful reload, and no write goes through a revoked handle.
- `NoEraseBeforeCleanup`: each recorded erase occurs while the legacy source and the temporary file have no bytes.
- `NoResurrection`: after an acknowledged delete, the visible image is deleted and no old image comes back.
- `AckIsCommitted`: each acknowledged image was installed, and the durable revision is not less than its revision.

With `RETRY_SOURCE_CLEANUP=true`, five predicates are true by definition: `RetainedSourcesUnchanged`, `ImportCleanupOnce`, `SourceRemovalMatchesImport`, `SourceRemovalInCall`, and `UnboundSourcesIntact`. Thus the checks of `store_fixed` do not examine the cleanup rules of an import call. Only `store_import_once` examines them.

Checks of `Safe` for `store_fixed`:

- Bounded check: 6 steps from each of `init`, `initLiveDirty`, `initDeletedDirty`, `initCorrupt`, `initInvalidLegacy`, `initUnequalImport`, `initAbsent`, and `initPreserved`.
- Bounded check: 4 steps from each of `initWritten`, `initSynced`, `initTailLarge`, `initInteriorDamage`, `initGap`, and `initInvalidFinal`.
- Random simulation: 20000 samples, 40 steps, seed `0x51a7`, from each of the 14 initial states.
- Fixed run: each run of `store_fixed`.

Checks of `Safe` for `store_import_once`:

- Random simulation: 20000 samples, 40 steps, seed `0x51a7`, from each of `init`, `initSources`, `initPrefixSource`, `initImageLaterSource`, `initCorruptLaterSource`, `initSourceLeftover`, and `initUncertainSource`.
- It has no bounded check, no fixed run of its own in the gate, and no replay.

Fault modules. Each of the 31 fault constants has a module, fixed runs that state the broken predicate, and a random simulation of 20000 samples and 40 steps, seed `0x51a7`, that must find a violation from the initial state of the row. `store_create_over_image` is in `store_fixed.qnt`. The other rows are in `specs/kernel/store_cases.tsv`, and each fault module `store_<name>` has the fault constant with the same name in uppercase:

| Broken predicate | Fault modules (initial state) |
|---|---|
| `NoCreateOverExistingImage` | `store_create_over_image` (`initLiveDirty`) |
| `CleanupHasAuthority` | `store_early_cleanup` (`init`) |
| `NoResurrection` | `store_fallback_legacy` (`initDeletedDirty`), `store_drop_tombstone` (`initPreserved`) |
| `NoWriteAfterFailure` | `store_continue_failed` (`initLiveDirty`), `store_old_slot_writes` (`initLiveDirty`) |
| `NoEraseBeforeCleanup` | `store_erase_dirty` (`initLiveDirty`), `store_volatile_cleanup` (`initLiveDirty`), `store_empty_delete_dirty` (`initDeletedDirty`), `store_ack_broken_early` (`initInvalidLegacy`) |
| `OneLease` | `store_double_lease` (`init`) |
| `CheckedImport` | `store_skip_import_check` (`initInvalidLegacy`) |
| `AckIsCommitted` | `store_ack_before_durable` (`initLiveDirty`), `store_append_ack_early` (`initWritten`) |
| `NoFirstWriteOverLegacy` | `store_write_over_legacy` (`init`) |
| `NoImageForAbsentErase` | `store_erase_absent` (`initAbsent`) |
| `AvailableIsDurable` | `store_reload_unsynced` (`initLiveDirty`) |
| `PrefixReadCorrect` | `store_reject_torn` (`initLiveDirty`), `store_skip_damaged` (`initInteriorDamage`) |
| `SnapshotImageCorrect` | `store_stale_snapshot` (`initLiveDirty`) |
| `ErasedBytesGone` | `store_append_erase` (`initPreserved`) |
| `BoundedTailChoice` | `store_unbounded_tail` (`initTailLarge`) |
| `PreserveInstalledWhole` | `store_preserve_as_erase` (`initLiveDirty`) |
| `SourceRemovalInCall` | `store_retry_selected_source` (`initSourceLeftover`), `store_keep_return_permit`, `store_keep_reload_permit`, `store_keep_error_permit` (`initSources`), `store_clean_prefix` (`initPrefixSource`) |
| `SourceRemovalMatchesImport` | `store_wrong_source` (`initSources`) |
| `ImportCleanupOnce` | `store_repeat_import_cleanup` (`initSources`) |
| `RetainedSourcesUnchanged` | `store_empty_replace_failed_unlink` (`initSources`) |

The last four rows have the switches of `store_import_once`. Each fault constant has a fault module: no fault is without a control. No fault module is required to break `SourcePresenceMatchesPayload`, `SourceProjection`, `UnboundSourcesIntact`, `ActivePayloadExists`, or `PhysicalImagesAgree`.

Limits:

- Bounds: three crashes, image revisions below 5, three handles for each lease, two actors, two sources, and a tail limit of two frames. Reload, cleanup, and import retry have no bound, so the history has no bound.
- An image is a kind, a revision, an integer payload, and an active context. A frame has a `shape` that stands for the checksum and length cases of the bytes. The byte codec is not in the model.
- Damage of the media to a flushed prefix is outside the assumptions of the model.
- `Commit` is one atomic step with three outcomes. The write, the flush, and the acknowledgment of an append are separate steps.
- One process acts at a time. A second process can only try to acquire the lease.
- The eight initial states of the 6-step checks are disk contents at the start of a process. They are assumptions.
- `writtenSeedReachableTest`, `syncedSeedReachableTest`, and `largeTailSeedReachableTest` reach `initWritten`, `initSynced`, and `initTailLarge` with real actions. They compare the files only, not the full state.
- `initInteriorDamage`, `initGap`, and `initInvalidFinal` are damaged files, and no run reaches them. No run reaches the six source seeds of `store_import_once`.
- The fault modules and `store_import_once` are in a file apart from `store_fixed.qnt`, because the Quint tool has a size limit for one model file. `specs/one_main.py` gives each check a copy of the file with one module.

Replay: 14 tests in `tests/quint_store.rs` replay `store_fixed`, one for each initial state of the gate, with 128 samples of 40 steps each. The driver runs the real repository state, the real lease on a lock file, the real slots, and the real file codec. It injects only the outcomes of a physical write and of a crash. The tests compare each field of `k` after each step. They do not compare the history `g`. They have no coverage minima and replay no fixed run.
### `cancellation`

`specs/cancellation.qnt` has the module `cancellation_protocol`. The gate uses `cancellation_fixed`. The model is `AbortSignal` and `AbortWait` of `crates/interfaces`: a signal, one clone, two waits, the poll of a wait, the abort, and the drops.

`Safe`:

- `StickyCancellation`: after an explicit abort, the flag of the first handle is true and stays true.
- `ClonesAgree`: after the clone, the two handles have the same flag.
- `RegisteredWaitersNotified`: after an explicit abort, each wait in the phase `pending` has a wake for its current waker.
- `LatePollReady`: no poll after an explicit abort returns "pending".
- `DropsDoNotCancel`: with no explicit abort, no flag is true. The drop of a wait or of a handle does not cancel.

Checks of `Safe`:

- Bounded check: 10 steps from `init`.
- Random simulation: 20000 samples, 40 steps, seed `0x51a7`, from `init`.
- Fixed run: each run of `cancellation_fixed`.

Fault modules. Each row has the fixed run `counterexampleTest` and a random simulation of 20000 samples and 40 steps, seed `0x51a7`, that must find a violation:

| Fault module | Broken predicate |
|---|---|
| `cancellation_last_waiter` | `RegisteredWaitersNotified` |
| `cancellation_reset` | `StickyCancellation`. The fixed run `latePollCounterexampleTest` also breaks `LatePollReady`. |
| `cancellation_isolated` | `ClonesAgree` |
| `cancellation_drop` | `DropsDoNotCancel` |

Each predicate of `Safe` has a fault module. `LatePollReady` has a fixed run only.

Limits:

- Two handles, one clone, two wait slots, and two wakers for each slot. A slot is used one time.
- `Abort` is one atomic step. An abort that overlaps a poll is not in the model.
- The model has no clock, no fairness, no memory order, and no synchronization inside the futures.
- The model is finite, and the gate has no exhaustive search for it.

Replay: `quint_cancellation` in `crates/interfaces/tests/quint_cancellation.rs` replays 256 samples of 40 steps from `init` on a real `AbortSignal` and real polls of `AbortWait`. Nine more tests replay one fixed run each from `crates/interfaces/tests/support/cancellation_trace.qnt`. No gate script reads that file. The replay compares the handles, the flags of the live handles, and the phase of each wait after each step. Each wake of the model must be in the real set of wakes. The real code can wake more tasks. The replay has no coverage minima.

### `host`

`specs/host/presentation.qnt` has two protocol modules. `host_presentation_protocol` has the output order of one tool round of three calls for an observer. The observer can drop, bind again, and see a successor run. `host_presentation_round_protocol` has the round cursor of the observer when the kernel reserves, fails, and rolls back a model round. The modeled code is `PresentationState` in `crates/host/src/controller/presentation.rs`. [host/README.md](host/README.md) has the contract for execution and suppression events.

The gate uses these instances:

- `host_presentation_fixed`: `KEEP_LIST=true`, `RECORD_OFFERS=true`. It keeps the output list and the record of the offers.
- `host_presentation_bounded`: `KEEP_LIST=false`, `RECORD_OFFERS=true`.
- `host_presentation_projected`: `KEEP_LIST=false`, `RECORD_OFFERS=false`.
- `host_presentation_round_fixed`: the round model.

`Safe` of `host_presentation_protocol`:

- `OfferedMatchesState`: the recorded offer is equal to the offer function on the current world and observer. It is true by definition with `RECORD_OFFERS=false`.
- `OffersMatchGuards`: the offer function offers a start, a final, a progress, an error, or an end exactly when the guard of that action is true. It is true by definition with `RECORD_OFFERS=false`.
- `FinalHasCommit`: the observer emits the result message of a call only after the kernel committed the call as done or suppressed.
- `FailedCommitInvisible`: the observer emits no result message for a call whose commit failed.
- `OldResultsStayOld`: an observer does not publish a result that was settled before its bind.
- `ToolOrder`: a start in sequential mode, and a final in each mode, comes after the finals of each earlier settled call.
- `ParallelStartsBeforeProgress`: in parallel mode, a progress is emitted only when each call that can start has its start.
- `AgentEndWasPresented`: the observer ends only after it published the final of each settled call that it can present.
- `FinalOnce`: one observer generation emits one result message at most for each call.
- `TerminalOnce`: one observer generation emits one `agent_end` at most.
- `MessagesIncrease`: in one generation, the result messages have call indexes that increase.
- `StartsIncrease`: in one generation, the starts have call indexes that increase.
- `StartsReserved`: the observer has a start only for a call that the kernel reserved.
- `FinalsHaveEarlierStart`: an end record has an earlier start of the same call, a skip record has none, and a message has an earlier start or skip.
- `FailureEndOrdered`: in a generation that saw a failed commit, `agent_end` comes after `run_error`.
- `NoStartAfterParallelProgress`: in parallel mode, a call that was reserved and not started at the time of a progress gets no start later from the same observer.
- `NoRunOutputUnlessBegan`: an observer that was bound to a terminal run emits no record other than `run_error`.
- `NoUncertainStart`: the observer emits no start for a call that the kernel marked uncertain.
- `NoProgressAfterTerminal`: the observer emits no progress after the round is terminal.
- `NoUnsettledStartAfterTerminal`: after the round is terminal, the observer emits a start only for a call that is done or suppressed.
- `MonitorEqualsList`: each of eight monitor flags has the same value as an independent predicate on the kept output list. It is true by definition with `KEEP_LIST=false`.

`Safe` of `host_presentation_round_protocol`:

- `LegitimateRoundObservation`: the cursor accepts each snapshot that the kernel committed, also after a rollback of a model round.
- `StaleHistoryRefused`: the cursor refuses each earlier snapshot that has fewer events than the cursor saw.
- `RollbackPreservesToolPresentation`: when the cursor observes a lower round, its record of presented tools does not change.
- `StructuralRollbackRefused`: the cursor refuses each rollback snapshot that is not valid: with no speculative cursor, by two rounds, with a model phase, or with a changed tool count.
- `SpeculativeHasNoToolPresentation`: a speculative cursor has no record of presented tools.

Checks of `Safe` of `host_presentation_protocol`:

- Exhaustive search: `host_presentation_bounded`, the full reachable state space from `init`. The state space is finite: three calls, two runs, two observer generations, and no output list.
- Exhaustive search: `host_presentation_projected`, the full reachable state space from `init`.
- Bounded check: `host_presentation_projected`, 8 steps from `init`.
- Random simulation: `host_presentation_fixed`, 100000 samples, 40 steps, seed `0x51a7`, from each of `init`, `initParallel`, `initSequential`, `initResume`, and `initUnpaired`. Each of seven witnesses must have a total that is not zero in the five simulations: `WSequentialEnd`, `WParallelEnd`, `WUncertainFlush`, `WFailedFlush`, `WActiveResumeEnd`, `WSuccessorEnd`, and `WNoWork`.
- Random simulation: `host_presentation_fixed`, 5000 samples, 40 steps, seed `0x51a7`, from `init` with the step `completionStep`. `WSequentialEnd` and `WParallelEnd` must not be zero.
- Fixed run: each run of `host_presentation_fixed`.

Only the fixed runs and the random simulations examine `MonitorEqualsList`. The bounded check and one of the two exhaustive searches do not examine `OfferedMatchesState` and `OffersMatchGuards`.

Checks of `Safe` of the round model (`specs/host/check-rounds.sh`):

- Exhaustive search: the full reachable state space from `init`. The model has two rounds and one rollback for each round.
- Random simulation: 5000 samples, 40 steps, seed `0x51a7`, from `init`.
- Fixed run: each run of `host_presentation_round_fixed`.

Fault modules:

- `specs/host/faults.tsv` has 16 rows for `host_presentation_protocol`. Each row has fixed runs, a random simulation of 5000 samples and 40 steps that must find a violation of the predicate of the row, and a random simulation that must find no violation of `MonitorEqualsList and OfferedMatchesState`.
- A simulation breaks each of these: `StartsReserved`, `FinalHasCommit`, `FailedCommitInvisible`, `FinalOnce`, `ParallelStartsBeforeProgress`, `ToolOrder`, `OldResultsStayOld`, `AgentEndWasPresented`, `TerminalOnce`, `FailureEndOrdered`, `NoRunOutputUnlessBegan`, `NoUncertainStart`, `NoProgressAfterTerminal`, `NoUnsettledStartAfterTerminal`, and `OffersMatchGuards`.
- `host_presentation_tlc_negative` must break `NoUncertainStart` in an exhaustive search.
- Only a fixed run breaks each of these: `FinalsHaveEarlierStart`, `NoStartAfterParallelProgress`, `StartsIncrease`, and `MessagesIncrease`.
- No fault module breaks `OfferedMatchesState` or `MonitorEqualsList`.
- The round model has six fault modules. Each one has a fixed run, a random simulation, and an exhaustive search, and each of the three must find the violation. They break `LegitimateRoundObservation`, `StaleHistoryRefused`, and `StructuralRollbackRefused`. No fault module breaks `RollbackPreservesToolPresentation` or `SpeculativeHasNoToolPresentation`.

Limits:

- One tool round with three calls. The second run has no calls. An observer cannot bind after a failed commit.
- The world `k` has the kernel commits as sets of call indexes. The model assumes that the kernel scheduling is correct.
- A record has a kind and a call index only. The content of an event is not in the model. An uncertain call has no end record.
- The bounded check has 8 steps, and a complete round of three calls needs 17 steps or more. The exhaustive search has the complete round.
- `parallelSeedTest`, `sequentialSeedTest`, `resumeSeedTest`, and `unpairedSeedTest` reach the four seeds with real actions.
- The gate does a typecheck of `specs/host/presentation_trace.qnt` and does not run its 24 `refine_` runs. Only the replay runs them.

Replay, in `crates/host/src/controller/presentation/`:

- Five tests in `trace.rs` replay 500 samples of 40 steps of `host_presentation_fixed`, from `init` and from each seed. `quint_host_presentation_complete_rounds` replays 500 samples with the step `completionStep`.
- The kernel facts are a test fixture, not a real checkpoint. Each output decision is a call of the real `PresentationState`.
- The tests compare the output list `g.output` and the offers `offered` after each step. They do not compare `k`, `o`, or the monitor flags.
- 24 tests in `fixed_entries.rs` replay the fixed runs through `presentation_trace.qnt`. `quint_host_presentation_wrong_probe` is a negative control: a wrong offer must fail the comparison.
- `quint_host_presentation_round_order` in `round_trace.rs` replays 500 samples of 40 steps of the round model on a real `Checkpoint` and a real `PresentationState`.
- These tests have no coverage minima.

### `control_cut`

`specs/control-cut/cut.qnt` has `cut_protocol`, and `specs/control-cut/retirement.qnt` has `retirement_protocol`. The gate uses the instances `control_cut` and `retirement`. `cut.qnt` has two tool calls of one model answer in the host controller. A steer or a cancel suppresses each call that is not reserved. `retirement.qnt` has one pending host future, an authorization or a model request, that a control makes stale. [control-cut/README.md](control-cut/README.md) and [control-suppression.md](control-suppression.md) have the contract.

`Safe` of `cut_protocol`:

- `NoLate`: a call that was not reserved at the first steer or cancel is never reserved after that.
- `NoFake`: a call has one start at most, a start only if it was reserved, and a skip only if it is suppressed and was never reserved.
- `Once`: a call has one skip at most, and a rendered suppressed call has one skip.
- `Ordered`: the next model request comes after the controls were applied, and call 1 is rendered after call 0.
- `InputOrder`: the next request comes after the application of an admitted observation, and a follow-up is applied only after a release or at the last request.
- `Typed`: a rendered call shows its suppression cause, and its error flag is true only for an error cause.
- `reservationCount<=d.unknownLimit` (a conjunct with no name): after a call settles as uncertain, the number of reserved calls does not increase.

`Safe` of `retirement_protocol`:

- `Pruned`: after a refresh, a stale authorization is retired, and a stale model request has a cancel signal.
- `NoDenial`: a decision exists only for an authorization that the host answered. A retirement makes no denial.
- `Accounting`: a future that was polled is dropped one time when its slot is not open, and a future that was not polled has no drop.
- `CancelWinsPoll`: a poll that sees the cancel signal retires the slot and does not enter the future.

Checks of `Safe`:

- Bounded check: `control_cut`, 6 steps from `init` and 5 steps from `initSettled`.
- Bounded check: `retirement`, 6 steps from `init`.
- Random simulation: `control_cut`, 2000 samples, 24 steps, seed `0x51a7`, from `init`. `retirement` has no random simulation.
- Fixed run: each run of `control_cut` and of `retirement`.

Fault modules. Each one has the fixed run `badTest` only:

| Fault module | Broken predicate |
|---|---|
| `late_cut` | `NoLate` |
| `fake_cut` | `NoFake` |
| `duplicate_cut`, `lost_cut` | `Once` |
| `ordered_cut` | `Ordered` |
| `error_cut` | `Typed` |
| `retirement_leak` | `Pruned` |
| `retirement_deny` | `NoDenial` |
| `retirement_ignore` | `CancelWinsPoll` |

No fault module breaks `InputOrder`, the conjunct with no name, or `Accounting`.

Limits:

- Two calls, three admissions at most, one model answer, and one next request. Only the first steer or cancel is the barrier.
- Each action is atomic. `retirement` has one slot.
- The bounded checks have 6 and 5 steps. `StopAnswer`, `FollowRequest`, and a step after an uncertain call need more steps. The simulation and the fixed runs reach them.
- The fixed run `mixedTest` reaches the seed `initSettled` with real actions.

Replay. No replay uses `control_cut` or `retirement`, so no trace links their `Safe` to the code. The replays use three trace models with no invariant: `trace.qnt`, `cases.qnt`, and `matrix.qnt`. They share the function `cuts` with `cut.qnt`. They are scripts of the expected observations:

- `quint_control_cut_stage_matrix` (`tests/control_cut_matrix.rs`) replays one run with 84 cases of control, tool phase, and sibling on a real `Checkpoint`.
- `quint_control_cut_replay` and `quint_control_cut_cases` (`crates/host/tests/support/`) replay 3 and 15 fixed runs on a real host `Controller` with a fixture provider.
- The gate of this model also runs these replays and six tests of `tests/runner.rs` with `cargo test`.

### `responses_ws`

`specs/responses-ws/continuation.qnt` has the module `continuation` with the constants `STRICT` and `RETRY_ONCE`. The gate uses `fixed`. The model has one session of the Responses WebSocket transport on one connection: the client `Continuation` of `crates/providers/src/openai_responses/continuation.rs`, and a server that holds the context of its latest response only. [responses-ws/README.md](responses-ws/README.md) has the contract.

`safe` (the invariant has a lowercase name in this model):

- `deltaSound`: the context that the server builds from a frame is equal to the history of the client.
- `toolsOnce`: the tools of one response run one time at most.
- `usageOnce`: the usage of one response counts one time at most. In this model it is the same condition as `toolsOnce`.
- `oneTerminal`: one request accepts one terminal event at most. No module of this model can break it.
- `acceptedIsOwn`: a request accepts only the completion of its own response.
- `sendsBounded`: one request is sent two times at most.
- `noBaselineInFlight`: while a request is in flight, the client holds no baseline.
- `baselineMatchesServer`: if the baseline names the response that the server holds, the server context is equal to the baseline input.

Checks of `safe`:

- Bounded check: 8 steps from `init`.
- Random simulation: 20000 samples, 30 steps, seed `0x51a7`, from `init`.
- Fixed run: none. The model has no `run`.
- Three more simulations of `fixed` must break `neverContinues`, `neverRecovers`, and `neverReadsTwoResponses`. They are not faults. They show that the model can continue, recover, and complete two responses.

Fault modules. Each one must break its predicate in a random simulation of 20000 samples and 30 steps, seed `0x51a7`:

| Fault module | Broken predicate |
|---|---|
| `oldReuse` (`STRICT = false`) | `acceptedIsOwn`, `toolsOnce` |
| `oldRetry` (`RETRY_ONCE = false`) | `sendsBounded` |

No fault module breaks `deltaSound`, `usageOnce`, `oneTerminal`, `noBaselineInFlight`, or `baselineMatchesServer`.

Limits:

- Four history items, four requests, and four server answers at most. These bounds are not production values.
- One session and one connection. The server loses its state and the process restarts only while the connection is idle.
- The content of a frame is a list of integers. The server ignores the settings.
- Each action is atomic.

Replay: `quint_responses_ws_continuation` in `crates/providers/src/openai_responses/quint_trace.rs` replays 300 samples of 30 steps on a real `Continuation`. It compares the baseline length, the flag for a request in flight, the retry flag, and the plan of the last request after each step. It does not compare the server state or the variables that the predicates read. It runs no socket. It has no coverage minima.
### `mcp`

`specs/mcp/lifecycle.qnt` has `mcp_lifecycle_protocol`, and `specs/mcp/catalog.qnt` has `mcp_catalog_protocol`. The lifecycle model has the local decision state of MCP HTTP tool calls in `crates/mcp/src/http/state.rs`: the outcome of a call, the cleanup sends, the retirement of a session, and the close of an owner or of the client. The catalog model has the refresh of a tool list in `crates/mcp/src/http/catalog.rs`. [mcp/README.md](mcp/README.md) has the contract.

The gate uses `mcp_lifecycle_fixed` (two call slots), `mcp_lifecycle_three` (three call slots, fixed runs and one simulation), and `mcp_catalog_fixed`.

`Safe` of the lifecycle model:

- `OneTerminal`: each call delivers one terminal result at most, and its selected outcome does not change after the first selection.
- `NoNotRunAfterPossibleSend`: a call that got permission to send never gets the outcome `not_submitted`.
- `NoAutomaticResend`: each call has one POST at most.
- `NoCrossConnection`: a response or a progress whose owner and id do not match the call gives no known result and no progress.
- `NoPermissionAfterStop`: a call gets permission to send only while its owner is open.
- `RetirementChangesOnlyPhase`: the retirement of a session changes the phase of the owner only, and no call.
- `LocalClosePreservesOtherOwner`: the close of an owner changes no call of a different owner.
- `ClosedOwnerSettled`: each used call of a closed owner has a selected outcome.
- `SelectedTerminalEnabled`: a live call with a selected outcome and no delivery can emit its terminal result. A pending cancel or reply send does not block it.
- `DroppedSurfaceReleased`: a call whose surface was dropped holds no network request, no retained final, and no progress.
- `BoundedRetainedOutput`: a call retains one progress at most, and after delivery it retains no final and no progress.
- `CleanupOwned`: a closed owner has no active delete, cancel, or reply send.
- `SingleShutdownDeadline`: after the deadline of the client close, no delete, cancel, or reply send is active.
- `AbortIsLocal`: an aborted call has a selected outcome immediately. The abort does not wait for the network.
- `SelectedRequestReleased`: a call with a selected outcome holds no network request.
- `CancelRequiresSubmission`: a cancel send is active only for a call that had permission and started its POST.
- `OneDeletePerOwner`: each owner registers one session delete at most.

`Safe` of the catalog model:

- `NoPartialCatalog`: each complete catalog has all its pages.
- `OldSelectionStable`: a handle keeps the catalog generation from which it was selected.
- `RefreshDoesNotBlockCall`: a selected handle on an open connection can call while a refresh loads.

With no fault, `NoCrossConnection`, `NoPermissionAfterStop`, `SelectedTerminalEnabled`, and `RefreshDoesNotBlockCall` are true by definition. Only the fault modules and the replay give them content.

Checks of `Safe`:

- Bounded check: `mcp_lifecycle_fixed`, 8 steps from `init`, 6 steps from `initSubmitted`, and 4 steps from each of `initSelected` and `initMixed`. The check from `init` has a deadline of 3600 seconds.
- Bounded check: `mcp_catalog_fixed`, 10 steps from `init` and 4 steps from `initPublished`.
- Random simulation: 20000 samples, 40 steps, seed `0x51a7`, for `mcp_lifecycle_fixed` from each of its four initial states and for `mcp_catalog_fixed` from each of its two initial states. Each one runs one time with the step `step` and one time with the step `traceStep`.
- Random simulation: `mcp_lifecycle_three`, 20000 samples, 40 steps, seed `0x51a7`, from `init` with the step `traceStep`.
- Fixed run: each run of `mcp_lifecycle_fixed`, `mcp_lifecycle_three`, and `mcp_catalog_fixed`.

Fault modules. `specs/mcp/faults.tsv` has 19 rows for the lifecycle model and 3 rows for the catalog model. Each row has the fixed run `counterexampleTest` and a random simulation of 20000 samples and 40 steps, seed `0x51a7`, that must find a violation from the initial state of the row. Each predicate of the two `Safe` invariants has a fault module that breaks it.

Limits:

- The lifecycle model has local decision state only. It has no HTTP message, no clock, no deadline value, and no fairness.
- Two owners, and two call slots in the bounded checks and the simulations. An owner connects one time.
- The end of a send is also the expiry of its local timer. The model assumes no answer of the peer.
- Each action is atomic. For example, the close of the client stops each call and registers each delete in one step.
- The catalog model has two refresh jobs, two handles, and two pages. The cause of a refused candidate is not in the model.
- `submittedSeedTest`, `mixedSeedTest`, `selectedSeedTest`, and `publishedSeedTest` reach the four seeds with real actions.
- The bounded check from `init` has 8 steps. Two owners that each have a started request need 8 steps, and no seed has the second owner open. Thus no bounded check has a step after that state.
- `traceStep` is a weighted step for the replay. With `step`, the close of the client or of the catalog is always possible, and one half of the runs from `init` end in two steps. Each run of `traceStep` is a run of `step`.

Replay, with seed 1 and 40 steps:

- `quint_mcp_lifecycle` in `crates/mcp/src/http/lifecycle_trace.rs` replays 8 corpora of 300 samples of `mcp_lifecycle_fixed`: each of the four initial states with `step` and with `traceStep`. `quint_mcp_lifecycle_three` replays 2 corpora of 300 samples of `mcp_lifecycle_three` from `init`.
- The driver runs the real `Connection`, `Request`, and `Shutdown`. The network request is a future that stays pending. No HTTP runs.
- `quint_mcp_catalog` in `crates/mcp/src/http/catalog_trace.rs` replays 4 corpora of 300 samples of `mcp_catalog_fixed`: each of the two initial states with `step` and with `traceStep`. The driver runs the real `Candidate` and a real `Connection`.
- The tests compare each field of `k` after each step.
- Coverage minima: 100 for each of the 23 actions of `mcp_lifecycle_fixed` in the sum of its 8 corpora, 30 for each of them in the sum of the 2 corpora of `mcp_lifecycle_three`, and 100 for each of the 7 actions of the catalog model in the sum of its 4 corpora.
- The replays do not replay the fixed runs of the models.
## What is not established

- **No liveness.** No model has a `temporal` property, and no gate checks one. Each predicate is a predicate on one state or on a recorded history. The gates do not show that a run ends, that a control is applied in the end, or that a worker wakes in the end. Predicates such as `SteeringNotStuck`, `NestedNotStuck`, `UnrunGetsEnd`, and `CancelWithUncertain` say that a step is enabled in one state. They do not say that the step occurs. No model has fairness or a clock.
- **Depth.** A bounded check is not a result for the full state space. It examines the states within its step count from its initial states. Only these invariants have an exhaustive search of the full reachable state space: `Safe` of `tool_retention`, and both `Safe` invariants of `host`. The exhaustive searches of `nested` and `tool_list` have a step bound. Each other model has bounded checks, random simulations, and fixed runs only.
- **Sampling.** A random simulation with no violation shows only that the sampled runs have none.
- **Bounds of the models.** Each model has small constants: two or three calls, one or two controls of a kind, two or three restarts. A defect that needs more is outside the model. Each section gives the bounds.
- **Abstractions.** Each model has integers or small records for message content, payload, and bytes. Each action is one atomic step. A model has the outcomes of a store commit only if its section says so. The models are apart: `scheduling` assumes the store of `lane`, `effects` assumes the reservation of `scheduling`, and no gate checks the composition of two models. `nested` and `tool_list` are the exception, because they import the models below them as instances.
- **Seeds.** A check from a seed is a check of reachable states only if a seed test reaches the seed. The sections of `edits`, `store`, and `tool_retention` list the seeds that are assumptions.
- **Predicates with no fault module.** Each section lists the predicates that no fault module breaks. For these predicates, the gate does not show that the predicate can detect a defect.
- **Predicates that are true by definition.** Some predicates cannot be false in the instance that a check uses. Each section names them.

## The link from model to code

A replay is a Rust test with `#[ignore]` that uses `quint-connect`. It asks Quint for runs of a model. For each step of a run, a driver makes the calls of that action on the real code. After each step, the test compares a projection of the real state with the state of the model. A difference fails the test.

- A replay is a test, not a refinement proof. It shows agreement only for the runs that it replays, and only for the fields that the driver projects. Each section lists the fields that a replay does not compare.
- A driver that calls real code for each action is evidence that the code can do the actions of the model. It is not evidence that the code can do no other action. Some drivers also check that the real code refuses an action that the model does not permit, for example `TrySuccessor`.
- Some model variables are a ghost history that the predicates read. A driver computes these from each pair of saved checkpoints, or records them itself. The section of each model says which.
- **Seeds of the replays.** `quint-connect` reads `QUINT_SEED` when the test is compiled. With `QUINT_SEED=1`, each replay uses seed 1, and the helpers in `src/conformance/corpus.rs` run the fixed corpus only. With no `QUINT_SEED`, a test with the attribute `quint_run` uses a random seed, and a test with the `Corpus` helpers runs its fixed corpus and one more corpus with a random seed.
- **Coverage minima.** A fixed corpus can assert a minimum number of steps for an action (`corpus::at_least`). A minimum shows that the replay took the action on real code. These replays have minima: `lane`, `scheduling`, `nested`, `tool_list`, `unknown_successor`, `mcp`, two of the `edits` corpora, and, with asserts of their own, `effects` and `context`. These replays have no minima: `control`, `delivery`, `store`, `cancellation`, `host`, `tool_retention`, `control_cut`, `responses_ws`, and the two imported corpora of `edits`. For a replay with no minima, the test does not show which actions the sampled runs took.
- **Fixed runs.** A replay can also replay the fixed runs of a trace model, which records its action in the state. `scheduling`, `nested`, `tool_list`, `effects`, `context`, `cancellation`, `host`, and `control_cut` do this.

Sample counts of the replays with `QUINT_SEED=1`:

| Model | Samples and steps |
|---|---|
| `control` | 64 samples of 20 steps |
| `lane` | 256 samples from `init` and 5 corpora of 128 samples from seeds, of 40 steps |
| `scheduling` | 256 samples of 40 steps, and 10 fixed runs |
| `nested` | 512 and 256 samples of 60 steps, and 35 fixed runs |
| `tool_list` | 256 samples of 60 steps, and 17 fixed runs |
| `effects` | 512 samples of 40 steps, and 17 fixed runs. One more fixed run in `tests/quint_composed.rs` |
| `context` | 256 samples of 40 steps, and 19 fixed runs |
| `delivery` | 256 samples of 40 steps |
| `unknown_successor` | 4 corpora of 256 samples of 40 steps |
| `edits` | 2 corpora of 128 samples and 2 corpora of 256 samples of 40 steps. 2 more corpora of 256 samples in `crates/session-traces` |
| `store` | 14 corpora of 128 samples of 40 steps |
| `cancellation` | 256 samples of 40 steps, and 9 fixed runs |
| `mcp` | 14 corpora of 300 samples of 40 steps |
| `host` | 6 corpora of 500 samples of 40 steps, 24 fixed runs, and 500 samples of the round model |
| `tool_retention` | 256 samples of 40 steps |
| `control_cut` | 19 fixed runs of three trace models |
| `responses_ws` | 300 samples of 30 steps |

## Fault modules

This table is a summary of the sections above. "Only a fixed run" means that one fixed sequence of actions shows the defect, and no search or simulation must find it.

| Model | Method that must find the violation | Predicates of `Safe` with no fault module |
|---|---|---|
| `control` | random simulation | `NoBlindReplay`, `ClosedControlHasOwner` |
| `lane` | only a fixed run | `ReleaseOwnedBySuccessor`, `AmbiguousCommitFences`, `PublishedIntentWasCommitted`, `OneLiveOwner`, `ClosedControlHasOwner`, `ClosedReceiptStaysClosed`, `AppliedOnceInContext`, `NoModelWithUncertain` |
| `scheduling` | only a fixed run | `ExclusiveAlone`, `ExclusiveWaitsForEarlier`, `CompletedWorkKept`, `SuppressedIsPaired` |
| `nested` | fixed run and exhaustive search with a step bound. Five predicates have only a fixed run | `NoStartAfterParentEnd`, `BoundedWait`, each predicate of `top::Safe` |
| `tool_list` | fixed run and exhaustive search with a step bound | `SealIsLocal`, `GrantedOnlyIfPresent`, each predicate of `rt::Safe` |
| `effects` | only a fixed run | `IntentBeforeDispatch`, `RetryAddsNoTools` |
| `context` | only a fixed run | `MonotoneCuts`, `TranscriptAppendOnly`, `PersistedSummaryCommitted` |
| `delivery` | only a fixed run | none |
| `unknown_successor` | only a fixed run. `ResultListsNested` also has an exhaustive search | `ResultsBeforeMessages`, `ReceiptSurvives` |
| `edits` | random simulation. Seven modules also have a fixed run | `PreserveEmptiesActive`, `ArchiveSequence`, `NoErasedContext`, `UniqueOperations`, `MailOnce`, `NoInventedUser`, `UserOnce` |
| `store` | fixed run and random simulation | `SourcePresenceMatchesPayload`, `SourceProjection`, `UnboundSourcesIntact`, `ActivePayloadExists`, `PhysicalImagesAgree` |
| `cancellation` | fixed run and random simulation. `LatePollReady` has only a fixed run | none |
| `mcp` | fixed run and random simulation | none |
| `host` | fixed run and random simulation. `NoUncertainStart` and the round model also have an exhaustive search. Four predicates have only a fixed run | `OfferedMatchesState`, `MonitorEqualsList`, `RollbackPreservesToolPresentation`, `SpeculativeHasNoToolPresentation` |
| `tool_retention` | fixed run and random simulation. `RemovedOnlyAtSafeBoundary` also has an exhaustive search | `StoreAgreement` |
| `control_cut` | only a fixed run | `InputOrder`, the conjunct with no name, `Accounting` |
| `responses_ws` | random simulation | `deltaSound`, `usageOnce`, `oneTerminal`, `noBaselineInFlight`, `baselineMatchesServer` |

The `store` model has a fault module for each of its 31 fault constants. No fault of the store is without a control.

## How to run the gates

Tools:

- Quint `0.33.1`. `host/checker.py` refuses a different version. Quint gets Apalache `0.62.4` on its first check, and TLC is in the Apalache package. `host/checker.py` checks the SHA-256 of that package.
- Java 17 or later, as `java` on `PATH`. CI uses Java 21. If `/opt/homebrew/opt/openjdk@21` exists, the gates use it.
- Python 3.11 or later, as `python3` on `PATH`. CI uses Python 3.12.
- Bash 3.2 or later.
- The `control_cut` gate also needs the Rust toolchain, because it runs replays.

Each gate stops before its first check if `quint`, `java`, or `python3` is absent, or if Java or Python is too old.

Commands, from the root of the repository:

```bash
python3 specs/check_gate_test.py    # tests of the gate functions
bash specs/check.sh                 # each model
bash specs/check.sh lane            # one model
QUINT_SEED=1 cargo test --workspace --locked --lib --bins --tests -- --ignored --skip platform_measure_durable_control_latency    # each replay
```

`bash specs/responses-ws/check.sh` is the same gate as `bash specs/check.sh responses_ws`. Two gates that run at the same time on one machine use the same Apalache server, and a bounded check can fail for that reason. Run the gates one at a time, or give each one a different address in `APALACHE_ENDPOINT`, for example `APALACHE_ENDPOINT=localhost:18850`.

A model file with many modules is too large for Quint: Quint 0.33.1 gives no result and exit code 0 ([sawyer-runtime#14](https://github.com/javiermuniz/sawyer-runtime/issues/14)). Thus the fault modules of `edits`, `nested`, `tool_list`, `store`, and `unknown_successor` are in files of their own, and `one_main.py` gives a check a copy of a file with only the modules that it needs.

CI (`.github/workflows/ci.yml`) runs these jobs on each pull request and on each push to `main`:

- `model-check`: one job for each model of the table above, with Quint 0.33.1, Java 21, and Python 3.12. Each job runs the gate of its model. The gates of `nested` and `tool_list` run in four and three jobs, because their searches are too long for one job on a runner with 4 cores. `SHARD=k/n` selects part k of n parts of such a gate. The first unit of a gate has its fixed runs and simulations, and each search and each fault row is one more unit. Unit number i is in the part (i mod n) + 1, so the parts together have each unit one time. These jobs give each TLC search a deadline of 3600 seconds.
- `model-replay`: the replay command above, with `QUINT_SEED=1` and Quint 0.33.1.

If you change a model or the weights of a trace step, measure the fixed corpus of its replay again. Add `--mbt --n-traces=N --seed=1 --out-itf=<dir>/t{seq}.itf.json` to `quint run`, and count the values of `mbt::actionTaken`.
