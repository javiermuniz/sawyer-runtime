#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
cd "$script_dir/.."
source "$script_dir/check-lib.sh"
require_tools
selected=${1:-all}
python3 "$script_dir/check_gate_test.py"
case "$selected" in all|control|lane|scheduling|nested|tool_list|effects|context|delivery|unknown_successor|edits|store|cancellation|jobs|async_dispatch|mcp|host|tool_retention|control_cut|responses_ws) ;; *) echo "unknown runtime model: $selected" >&2; exit 2;; esac
for model in control lane scheduling nested tool_list effects context delivery unknown_successor edits store cancellation jobs async_dispatch mcp host tool_retention control_cut responses_ws; do
  if [[ "$selected" != all && "$selected" != "$model" && !( "$selected" == lane && "$model" == control ) ]]; then continue; fi
  start=$SECONDS
  # A model with a gate script of its own.
  script=
  case "$model" in
    control_cut) script=specs/control-cut/check.sh;;
    tool_retention) script=specs/kernel/check-tool-retention.sh;;
    nested) script=specs/kernel/check-nested.sh;;
    tool_list) script=specs/kernel/check-tool-list.sh;;
    mcp|host) script="specs/$model/check.sh";;
    responses_ws) script=specs/responses-ws/check.sh;;
  esac
  if [[ -n "$script" ]]; then
    bash "$script"
    echo "$model: $((SECONDS-start)) s"
    continue
  fi
  if [[ "$model" == cancellation ]]; then
    source=specs/cancellation.qnt
    quint typecheck "$source"
    # Ten steps cover two waiters, the abort, and both resumed polls.
    bounded_verify "$source" --main=cancellation_fixed --max-steps=10 --invariant=Safe
    quint test "$source" --main=cancellation_fixed --max-samples=1 | require_quint_tests
    quint run "$source" --main=cancellation_fixed --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    while read -r variant invariant; do
      quint test "$source" --main="cancellation_$variant" --match=counterexampleTest --max-samples=1 | require_quint_tests
      if output=$(quint run "$source" --main="cancellation_$variant" --invariant="$invariant" --max-samples=20000 --max-steps=40 --seed=0x51a7 2>&1); then
        echo "expected cancellation counterexample: $variant" >&2
        exit 1
      fi
      if ! grep -q '^\[violation\]' <<< "$output"; then echo "$output" >&2; exit 1; fi
      echo "$output"
    done <<'CANCELLATION_CASES'
last_waiter RegisteredWaitersNotified
reset StickyCancellation
isolated ClonesAgree
drop DropsDoNotCancel
CANCELLATION_CASES
    quint test "$source" --main=cancellation_reset --match=latePollCounterexampleTest --max-samples=1 | require_quint_tests
    echo "$model: $((SECONDS-start)) s"
    continue
  fi
  if [[ "$model" == async_dispatch ]]; then
    source=specs/host/async_dispatch.qnt
    quint typecheck "$source"
    bounded_verify "$source" --main=async_dispatch_fixed --max-steps=8 --invariant=Safe
    quint test "$source" --main=async_dispatch_fixed --max-samples=1 | require_quint_tests
    quint run "$source" --main=async_dispatch_fixed --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    while read -r variant invariant; do
      quint test "$source" --main="async_dispatch_$variant" --match=counterexampleTest --max-samples=1 | require_quint_tests
      if output=$(quint run "$source" --main="async_dispatch_$variant" --invariant="$invariant" --max-samples=20000 --max-steps=40 --seed=0x51a7 2>&1); then
        echo "expected async_dispatch counterexample: $variant" >&2
        exit 1
      fi
      if ! grep -q '^\[violation\]' <<< "$output"; then echo "$output" >&2; exit 1; fi
      echo "$output"
    done <<'ASYNC_DISPATCH_CASES'
signal_leak HandoffSeversRunAbort
drop_non_idempotent NonIdempotentSyncTimeoutIsUncertain
over_capacity CapacityRespected
double_deliver SingleDelivery
deliver_before_commit NoLostCompletion
stuck_deferred NoStuckDeferred
partial_failure NoLostCompletion
ASYNC_DISPATCH_CASES
    echo "$model: $((SECONDS-start)) s"
    continue
  fi
  if [[ "$model" == lane ]]; then
    for initial in init initBudgetPending initClosedReceipt initUnknownClosed; do
      bounded_verify specs/kernel/lane.qnt --main=lane_bounded --init="$initial" --max-steps=4 --invariant=Safe
    done
  elif [[ "$model" == store ]]; then
    # Shared canonical repository: original chat policy plus import-call cleanup.
    for initial in init initLiveDirty initDeletedDirty initCorrupt initInvalidLegacy initUnequalImport initAbsent initPreserved; do
      bounded_verify specs/kernel/store_fixed.qnt --main=store_fixed --init="$initial" --max-steps=6 --invariant=Safe
    done
    # Reachable write/flush seeds cross ack, replacement and restart boundaries.
    for initial in initWritten initSynced initTailLarge initInteriorDamage initGap initInvalidFinal; do
      bounded_verify specs/kernel/store_fixed.qnt --main=store_fixed --init="$initial" --max-steps=4 --invariant=Safe
    done
  elif [[ "$model" == edits ]]; then
    # Seed-prefix tests establish that the deep mail/retry states are reachable.
    # In particular Clear -> Crash -> Reopen -> redelivery fits within four
    # transitions from initConsumedMail; a shallow initial proof cannot reach it.
    while read -r initial depth; do
      bounded_verify specs/kernel/edits.qnt --main=edits_fixed --init="$initial" --max-steps="$depth" --invariant=Safe
    done <<'EDIT_PROOFS'
init 4
initUnknown 4
initNestedUnknown 4
initRetainedNestedUnknown 2
initCompacted 4
initSafeCompacted 4
initImported 3
initPendingUser 3
initPendingRetry 3
initConsumedMail 4
initMidReplyMail 3
initMailOnly 3
initMailUnknown 2
initMailRetainedUnknown 2
initMailLookalike 2
initAfterRetry 4
initFrozen 2
initBeforeAnswer 2
initClosedOwned 3
initRetainedUnknown 2
initUnknownPendingMail 3
initImportedAttachments 2
initReplayOnly 2
initPreserved 4
initMetadataOnly 2
initRegistered 4
initEmpty 2
initPendingOnly 4
initPreservedPending 4
EDIT_PROOFS
  elif [[ "$model" == unknown_successor ]]; then
    # ReserveNext is 7 steps from `init`. The seed tests show that real actions
    # reach each seed. Five steps from initAnswered have the reservation, the
    # crash, and the reopen. Five steps from initPrepared also have the claim
    # after the reopen.
    for initial in init initSucceeded initAnswered initPrepared; do
      bounded_verify specs/kernel/unknown_successor.qnt --main=unknown_successor_fixed --init="$initial" --max-steps=5 --invariant=Safe
    done
    # The old rules with a search: the fixed runs state the broken invariant,
    # and TLC finds a counterexample for it. The rows after `CASES` below
    # have the old rules with a fixed run only.
    quint typecheck specs/kernel/unknown_successor_faults.qnt
    successor_fault() { # name, fixed runs, invariant, initial action
      quint test specs/kernel/unknown_successor_faults.qnt --main="unknown_successor_$1" --max-samples=1 --match="$2" | require_quint_tests
      TLC_CONFIG=$script_dir/kernel/tlc.json tlc_search negative specs/kernel/unknown_successor_faults.qnt "unknown_successor_$1" "$4" "$3"
    }
    tlc_fault_rows specs/kernel/unknown_successor_cases.tsv successor_fault
  elif [[ "$model" == effects ]]; then
    bounded_verify specs/kernel/effects.qnt --main=effects_fixed --max-steps=6 --invariant=Safe
    for initial in initInterruptedResolution initUncertain initLiveUncertain initKeptObservation; do
      bounded_verify specs/kernel/effects.qnt --main=effects_fixed --init="$initial" --max-steps=4 --invariant=Safe
    done
  elif [[ "$model" == delivery ]]; then
    bounded_verify specs/kernel/delivery.qnt --main=delivery_fixed --max-steps=8 --invariant=Safe
  elif [[ "$model" == context ]]; then
    bounded_verify specs/kernel/context.qnt --main=context_fixed --max-steps=6 --invariant=Safe
  else
    bounded_verify "specs/kernel/$model.qnt" --main="${model}_fixed" --max-steps=8 --invariant=Safe
  fi
  echo "$model verify: $((SECONDS-start)) s"
  samples=10000
  if [[ "$model" == context || "$model" == unknown_successor || "$model" == edits || "$model" == store ]]; then samples=20000; fi
  model_file="specs/kernel/$model.qnt"
  if [[ "$model" == store ]]; then model_file=specs/kernel/store_fixed.qnt; fi
  quint run "$model_file" --main="${model}_fixed" --max-samples="$samples" --max-steps=40 --seed=0x51a7 --invariant=Safe
  if [[ "$model" != control ]]; then
    quint test "$model_file" --main="${model}_fixed" --max-samples=1 | require_quint_tests
  fi
  if [[ "$model" == store ]]; then
    quint test specs/kernel/store_fixed.qnt --main=store_create_over_image --match='.*[Cc]ounterexampleTest' --max-samples=1 | require_quint_tests
    if output=$(quint run specs/kernel/store_fixed.qnt --main=store_create_over_image --init=initLiveDirty --invariant=NoCreateOverExistingImage --max-samples=20000 --max-steps=40 --seed=0x51a7 2>&1); then
      echo "expected create-over-image counterexample" >&2; exit 1
    fi
    if ! grep -q '^\[violation\]' <<< "$output"; then echo "$output" >&2; exit 1; fi
    echo "$output"
    # The old rules of store_faults.qnt: one row for each fault constant. The
    # fixed run states the broken invariant, and the simulation must find a
    # violation of it from the seed. Each check gets a copy of the file with
    # one module: see quint_one.
    quint typecheck specs/kernel/store_faults.qnt
    store_fault() { # name, fixed runs, invariant, seed
      local output
      quint_one test specs/kernel/store_faults.qnt --main="store_$1" --match="$2" --max-samples=1 | require_quint_tests
      if output=$(quint_one run specs/kernel/store_faults.qnt --main="store_$1" --init="$4" --invariant="$3" --max-samples=20000 --max-steps=40 --seed=0x51a7 --verbosity=1 2>&1); then
        echo "expected store counterexample: $1" >&2; exit 1
      fi
      if ! grep -q '^\[violation\]' <<< "$output"; then echo "$output" >&2; exit 1; fi
    }
    tlc_fault_rows specs/kernel/store_cases.tsv store_fault
    # The switches of the import-call faults, with no fault: RETRY_SOURCE_CLEANUP
    # and ALLOW_ERASE are false. The faults of that group need this baseline.
    for initial in init initSources initPrefixSource initImageLaterSource initCorruptLaterSource initSourceLeftover initUncertainSource; do
      quint_one run specs/kernel/store_faults.qnt --main=store_import_once --init="$initial" --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    done
    for initial in initLiveDirty initDeletedDirty initCorrupt initInvalidLegacy initUnequalImport initAbsent initPreserved initWritten initSynced initTailLarge initInteriorDamage initGap initInvalidFinal; do
      quint run specs/kernel/store_fixed.qnt --main=store_fixed --init="$initial" --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    done
  fi
  if [[ "$model" == unknown_successor ]]; then
    for initial in initSucceeded initAnswered initPrepared; do
      quint run specs/kernel/unknown_successor.qnt --main=unknown_successor_fixed --init="$initial" --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    done
  fi
  if [[ "$model" == edits ]]; then
    # The module of each old rule is in edits_faults.qnt. Each check gets a
    # copy of that file with one module: see quint_one.
    for variant in stale_archive archive_as_active drop_pending_archive drop_mail_dedup; do
      quint_one test specs/kernel/edits_faults.qnt --main="edits_$variant" --match=counterexampleTest --max-samples=1 | require_quint_tests
    done
    while read -r variant tests; do
      quint_one test specs/kernel/edits_faults.qnt --main="edits_$variant" --match="$tests" --max-samples=1 | require_quint_tests
    done <<'NESTED_EDIT_TESTS'
drop_nested_audit clearNestedUnknownTest
drop_nested_seal preserveNestedUnknownTest
retract_needs_nested_result retractNestedArchiveTest
NESTED_EDIT_TESTS
    for initial in initUnknown initNestedUnknown initRetainedNestedUnknown initCompacted initSafeCompacted initPreserved initRegistered initMetadataOnly initEmpty initPendingOnly initPreservedPending; do
      quint run specs/kernel/edits.qnt --main=edits_fixed --init="$initial" --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    done
    while read -r variant initial invariant; do
      # Quint can exit before a long trace drains to the pipe. Capture only the summary.
      if output=$(quint_one run specs/kernel/edits_faults.qnt --main="edits_$variant" --init="$initial" --invariant="$invariant" --max-samples=2000 --max-steps=35 --seed=0x51a7 --verbosity=1 2>&1); then
        echo "expected edit counterexample: $variant" >&2
        exit 1
      fi
      if ! grep -q '^\[violation\]' <<< "$output"; then echo "$output" >&2; exit 1; fi
      echo "edit counterexample: $variant"
    done <<'EDIT_CASES'
edit_owned init EditsAtRest
drop_nested_audit initNestedUnknown NestedUnknownStaysUnknown
drop_nested_seal initNestedUnknown PreservedExactly
retract_needs_nested_result initRetainedNestedUnknown NestedArchiveKeepsRetract
ignore_target init EditsMatchSnapshot
reset_counters init MonotonicCounters
keep_erased init NoErasedPayload
drop_mail_dedup initConsumedMail NoErasedPayload
drop_pending_mail init PendingMailSurvives
replay_retry init RetryOnce
accept_late init NoLateAnswer
accept_late_tool initUnknown UnknownStaysUnknown
widen_authority init RestrictionsSurvive
cut_compacted initCompacted NoErasedPayload
ignore_tail_guard initUnknown RetractionHasInput
keep_pending_user initPendingUser NoErasedPayload
truncate_pending initPendingUser PendingRetractUnchanged
duplicate_pending_retry initPendingRetry PendingRetractUnchanged
ignore_mail_boundary initConsumedMail RetainedPrefixUnchanged
keep_unknown_tail initUnknown ClearRemovesTailBlock
keep_frozen initFrozen NoErasedPayload
keep_retract_frozen initFrozen NoErasedPayload
keep_answer_frozen initBeforeAnswer AnswerClearsRequest
user_no_stamp init UniqueControls
reopen_owned initClosedOwned ReopenDropsOwnership
redact_retained_unknown initRetainedUnknown RetainedPrefixUnchanged
early_mail_continues initUnknownPendingMail UnknownNeedsFreshInput
cut_by_provider_role initImportedAttachments RetainedPrefixUnchanged
stale_archive init PreservedExactly
archive_as_active initPreserved NoArchivedContext
drop_pending_archive initPendingOnly InputConserved
EDIT_CASES
  fi

  if [[ "$model" == context ]]; then
    quint test specs/kernel/context_trace.qnt --main=context_trace --match="refine_.*Test" --max-samples=1 | require_quint_tests
    quint run specs/kernel/context_trace.qnt --main=context_trace --init=traceInit --step=traceStep --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=traceSafe
  fi
  if [[ "$model" == scheduling ]]; then
    quint test specs/kernel/scheduling_trace.qnt --main=scheduling_trace --match="refine_.*Test" --max-samples=1 | require_quint_tests
    quint run specs/kernel/scheduling_trace.qnt --main=scheduling_trace --init=traceInit --step=traceStep --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
  fi
  if [[ "$model" == effects ]]; then
    quint run specs/kernel/effects.qnt --main=effects_fixed --init=initKeptObservation --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    quint test specs/kernel/effects_trace.qnt --main=effects_trace --match='refine_.*Test' --max-samples=1 | require_quint_tests
    quint run specs/kernel/effects_trace.qnt --main=effects_trace --init=traceInit --step=traceStep --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=traceSafe
  fi
  if [[ "$model" == lane ]]; then
    # The prefix tests show that real actions reach each seed. The bounded
    # checks above have the first three seeds. The replay uses the other seeds.
    for initial in initBudgetPending initClosedReceipt initUnknownClosed initModelIntent initPublished initLateFollowUp; do
      quint run specs/kernel/lane.qnt --main=lane_fixed --init="$initial" --max-samples=10000 --max-steps=40 --seed=0x51a7 --invariant=Safe
    done
    quint test specs/kernel/lane.qnt --main=lane_child --match='child.*Test' --max-samples=1 | require_quint_tests
  fi
  # Deterministic tests assert the violated invariant in each retained variant.
  # They cannot silently pass because random exploration missed the bad path.
  while read -r area main test; do
    if [[ "$area" == "$model" ]]; then
      quint test "specs/kernel/$area.qnt" --main="$main" --max-samples=1 --match="$test" | require_quint_tests
    fi
  done <<'CASES'
unknown_successor unknown_successor_only_unknown mixedBatchTest
unknown_successor unknown_successor_done_archive archiveUnknownTest
unknown_successor unknown_successor_twice lostAnswerTest
unknown_successor unknown_successor_replay replayTest
unknown_successor unknown_successor_old_message oldMessageTest
unknown_successor unknown_successor_early_projection earlyProjectionTest
unknown_successor unknown_successor_drop_nested nestedArchiveTest
lane lane_observation_epoch observationEpochTest
lane lane_strict_observation_leak strictObservationSuccessorLeakTest|strictObservationBudgetLeakTest|strictObservationUnknownLeakTest
lane lane_early_ack earlyAckTest
lane lane_lost_wake lostWakeTest
lane lane_stale_owner staleOwnerTest|oldCookieBeforeClaimTest
lane lane_old_budget budgetTest
lane lane_old_late pendingSuspensionCloseTest|closedControlTest
lane lane_no_fence noFenceTest
lane lane_silent_fence failedCommitWakeTest|ambiguousCommitWakeTest
scheduling scheduling_old_barrier barrierTest
scheduling scheduling_old_order orderTest|unresolvedDeniedTest
scheduling scheduling_old_auth oldAuthorizationTest|deniedReplayTest|waitingReplayTest
scheduling scheduling_old_policy policyTest
scheduling scheduling_old_fifo fifoBoundaryTest|fifoProgressTest
scheduling scheduling_old_pause pauseHoldTest
scheduling scheduling_late_pause latePauseTest
effects effects_accept_unknown_answer liveUnknownLateAnswerTest
effects effects_old_replay replayTest
effects effects_old_attempt staleAttemptTest|staleResolutionTest
effects effects_old_reset resetTest|keepRetryTest
effects effects_old_cancel cancelUncertainTest
effects effects_guess_absent guessAbsentTest
effects effects_model_unknown modelUnknownTest
effects effects_old_steered_partial steeredResetTest
effects effects_transfer_partial steeredPartialTest
effects effects_rechoose_mode lateResolutionModeTest
effects effects_reset_cancel cancelResetPartialTest
effects effects_reset_steer steerResetCapableTest|steerKeepCrashTest
effects effects_restart_renews restartBudgetTest
effects effects_retry_projects keepRetryTest
effects effects_drop_slot pausedSteerTest
effects effects_strict_observation_projects strictObservationProjectionLeakTest
context context_old_answer staleAnswerTest|oldFailureTest
context context_cut_unread unreadCutTest
context context_cut_pair pairCutTest
context context_renew_overflow overflowRestartTest
context context_keep_fallback fallbackOneRequestTest
context context_summary_gap summaryGapTest
context context_drop_control droppedControlTest
context context_renew_preparation preparationRestartTest
delivery delivery_cursor cursorLossTest
delivery delivery_duplicate unknownWriteTest
delivery delivery_unfenced fenceTest
delivery delivery_conflict conflictTest
jobs jobs_duplicate_delivery counterexampleTest
jobs jobs_stale_branch counterexampleTest
jobs jobs_reopen_wakes counterexampleTest
jobs jobs_consumed_delivers counterexampleTest
jobs jobs_complete_before_register counterexampleTest
CASES

  if [[ "$model" == jobs ]]; then
    while read -r variant invariant; do
      if output=$(quint run specs/kernel/jobs.qnt --main="jobs_$variant" --invariant="$invariant" --max-samples=20000 --max-steps=40 --seed=0x51a7 2>&1); then
        echo "expected jobs counterexample: $variant" >&2
        exit 1
      fi
      if ! grep -q '^\[violation\]' <<< "$output"; then echo "$output" >&2; exit 1; fi
      echo "$output"
    done <<'JOBS_CASES'
duplicate_delivery AtMostOneDelivery
stale_branch StaleNeverCompletes
reopen_wakes ReopenNeverWakes
consumed_delivers ConsumedSuppressesDelivery
complete_before_register CompletionRequiresRegistration
JOBS_CASES
  fi

  if [[ "$model" == control ]]; then
    for item in 'control_old NoStaleDispatch' 'control_fixed NoCompletion' 'control_fixed NoSuccessor'; do
      read -r main invariant <<< "$item"
      if output=$(quint run specs/kernel/control.qnt --main="$main" --max-samples=2000 --max-steps=20 --seed=0x51a7 --invariant="$invariant" 2>&1); then
        echo "expected counterexample: $main $invariant" >&2
        exit 1
      fi
      if ! grep -q '^\[violation\]' <<< "$output"; then echo "$output" >&2; exit 1; fi
    done
  fi
  echo "$model total: $((SECONDS-start)) s"
done
