# Control cut

Run `bash specs/check.sh control_cut` from the repository. The gate needs Quint, Java, Apalache, and the Rust dependencies. It does not install them.

## Bounds and assumptions

`cut.qnt` models two calls from one reply, one owner, and at most three control admissions. Each admission can occur between model actions. `Steer` and `Cancel` cut unreserved work. The first barrier identifies the cause. Later controls do not change that cause.

`CancelModel` groups `ModelFailed` and `ResolveStream` on interruption. A completed answer can win instead. The broad model checks both branches. A malformed or truncated answer can retain its own defect after `Steer`. `Pause` blocks new authorization and reservation. It does not invalidate a pending authorization answer or an existing reservation. `Release` represents explicit authority for a held follow-up. Ordinary follow-ups wait for a finishing boundary. Observation does not cut a tool call.

The gate checks `Safe` through six transitions from `init`. It also checks five transitions from `initSettled`. The mixed witness reaches that exact seed. Simulation uses 2,000 samples, 24 transitions, and seed `0x51a7`. Eleven fixed runs include both cancellation orders and terminal flushes behind uncertainty. These runs reach longer paths than the initial proof. Six faulty variants have deterministic counterexamples: late reservation, fake start, duplicate skip, lost skip, wrong error flag, and early request.

`releasedDrainTest` reaches the next request in five selected steps after both calls settle. This witness assumes continued polling, available budget, no pause, no new barrier, and successful effects. Live authorization waits need an external answer. A pause needs a resume. An uncertain outcome can block pairing. A dropped stream owes no further events. There is no general liveness proof.

## Native evidence

| Source | What it checks |
| --- | --- |
| `trace.qnt` | A visible `team_list` call before `Steer`, the reverse reservation order, and stream drop. |
| `cases.qnt` | Model cancellation, pause and resume, observation, ordinary follow-up, mixed batches, first-barrier identity, and error codes. |
| `matrix.qnt` | Six controls across seven tool states, both with and without a reserved sibling. |

The first two drivers use the public `Controller`, the production runner, and an in-memory `Runtime`. The provider, tool, and policy are fixtures. A channel holds the first answer after a public `ToolcallStart`. The consumer sees a `ToolcallDelta` before admission. No sleeps or external services determine the cut. The reverse trace stops after `ToolExecutionStart`. The checkpoint already contains `Running`, but the tool has not received an invocation.

The drivers compare real control records, journal intents, provider requests, invocation IDs, paired results, and public events. They compare them at marked milestones, not after every internal commit. `Finish` drains all intervening steps. The driver checks `Applied` before the second model intent. It also checks the message in the actual provider request.

The settled mixed cases require one invocation and two ordered results. Both control orders retain the first barrier identity. In the uncertain case, terminal cancellation exposes the second skip without pairing either result. Cancellation admission alone does not permit that flush. The skipped call has no execution start, update, or end. Its message and event agree on the call, reason, and error flag. A control skip is not a tool error. The check failure and policy denial fixtures use identical text but require different codes.

`quint_control_cut_stage_matrix` replays 84 kernel cases. It checks admission followed by `suppress_stale`, not a full `advance` or 84 host runs. The sibling has a parallel reservation. Matrix `Resume` starts unpaused. The dedicated controller replay admits `Pause`, observes the wait, then admits `Resume`. The host drivers are in `crates/host/tests/support/control_cut.rs` and `crates/host/tests/support/control_cut_cases.rs`. The matrix driver is in `tests/support/control_matrix_trace.rs`.

## Future retirement

`retirement.qnt` checks one scheduled authorization or model operation through six transitions. Admission can occur before host entry or during a pending operation. Refresh removes stale authorization without a synthetic decision. Pause and resume preserve it. Steer preserves the model. Refresh signals a cancelled model. The next operation poll drops the provider, or avoids its first entry. Public journal delivery can intervene before that poll.

Four fixed witnesses exercise longer schedules and pre-entry cuts. Three mutants retain a stale authorization, synthesize a denial, or ignore model cancellation. The gate also runs the native drop-counter tests in `tests/runner.rs`. `stale_authorization_is_retired_before_entry_and_while_pending` includes live authorization EOF and checks `AuthorizationUnavailable`. `cancel_preserves_observed_partial_and_cancels_retry_backoff` checks provider drop before preservation. `model_completion_before_cancel_keeps_result_and_usage` checks the other ordering. These are native regressions, not retirement-model replays.

## Limits

The broad model abstracts provider deltas, authorization tickets, store commits, and host buffering. `reserved` and `running` distinguish reservation from invocation. Both correspond to kernel `ToolState::Running`. `Invoke` groups a public start with invocation in the broad model. The reverse native trace separates them.

The milestone models use the same cut predicate. Their finite replays are not a refinement proof for every broad-model interleaving. The host fixtures exercise control, budget, truncation, preflight, and denial codes. `preflight_arguments` denotes schema rejection of parsed arguments. `InvalidArguments` denotes malformed raw arguments. The latter has a broad-model witness, not a host-fixture replay. The public fixtures do not create legacy storage or authorization EOF. Explicit follow-up release has a model witness, not a public controller replay in this gate. Restart, reconciliation, supervised delivery, and arbitrary queue lengths are outside this model.
