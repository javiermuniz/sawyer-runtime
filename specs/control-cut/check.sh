#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."
source specs/check-lib.sh
require_tools
spec=specs/control-cut/cut.qnt
quint typecheck "$spec"
bounded_verify "$spec" --server-endpoint="localhost:${CONTROL_CUT_PORT:-18842}" --main=control_cut --max-steps=6 --invariant=Safe
bounded_verify "$spec" --server-endpoint="localhost:${CONTROL_CUT_PORT:-18842}" --main=control_cut --init=initSettled --max-steps=5 --invariant=Safe
quint run "$spec" --main=control_cut --max-steps=24 --max-samples=2000 --seed=0x51a7 --invariant=Safe
quint test "$spec" --main=control_cut --max-samples=1 | require_quint_tests
for mutant in late fake duplicate ordered error lost; do
  output=$(quint test "$spec" --main="${mutant}_cut" --match=badTest --max-samples=1 | require_quint_tests)
  grep -q '1 passing' <<< "$output"
  echo "$output"
done
retire=specs/control-cut/retirement.qnt
bounded_verify "$retire" --server-endpoint="localhost:${CONTROL_CUT_PORT:-18842}" --main=retirement --max-steps=6 --invariant=Safe
quint test "$retire" --main=retirement --max-samples=1 | require_quint_tests
for mutant in leak deny ignore; do
  output=$(quint test "$retire" --main="retirement_$mutant" --match=badTest --max-samples=1 | require_quint_tests)
  grep -q '1 passing' <<< "$output"
  echo "$output"
done
for test in stale_authorization_is_retired_before_entry_and_while_pending external_wait_keeps_the_live_host_decision cancel_preserves_observed_partial_and_cancels_retry_backoff cancel_after_intent_before_poll_does_not_start_provider steer_and_pause_do_not_abort_a_pending_model model_completion_before_cancel_keeps_result_and_usage; do
  cargo test --locked --test runner "$test" -- --exact | require_tests
done
cargo test --locked --test control_cut_matrix | require_tests
cargo test --locked --test control_cut_matrix quint_control_cut_stage_matrix -- --ignored | require_tests
cargo test --locked -p sawyer-runtime-host --test controller_entry control_cut::gated_model_answer_and_reserved_execute | require_tests
cargo test --locked -p sawyer-runtime-host --test controller_entry quint_control_cut -- --ignored --nocapture | require_tests
