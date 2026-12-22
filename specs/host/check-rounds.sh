#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
source ../check-lib.sh
run() { printf 'COMMAND:'; printf ' %q' "$@"; printf '\n'; "$@" < /dev/null; }
run quint test presentation.qnt --main=host_presentation_round_fixed --max-samples=1 | require_quint_tests
run quint run presentation.qnt --main=host_presentation_round_fixed --max-samples=5000 --max-steps=40 --seed=0x51a7 --invariant=Safe
run python3 tlc_verify.py positive presentation.qnt --main=host_presentation_round_fixed --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant=Safe --verbosity=3
for fault in reject_rollback accept_any_older without_speculative skip_round wrong_phase changed_floor; do
  invariant=StructuralRollbackRefused
  if [[ "$fault" == reject_rollback ]]; then invariant=LegitimateRoundObservation; fi
  if [[ "$fault" == accept_any_older ]]; then invariant=StaleHistoryRefused; fi
  main="host_presentation_round_$fault"
  run quint test presentation.qnt --main="$main" --match=counterexampleTest --max-samples=1 | require_quint_tests
  command=(quint run presentation.qnt --main="$main" --max-samples=5000 --max-steps=40 --seed=0x51a7 --invariant="$invariant")
  printf 'COMMAND:'; printf ' %q' "${command[@]}"; printf '\n'
  if output=$("${command[@]}" < /dev/null 2>&1); then
    printf '%s\nMissing expected fault: %s\n' "$output" "$fault" >&2
    exit 1
  fi
  printf '%s\n' "$output"
  if ! [[ "$output" == *'[violation]'* ]]; then
    printf 'Fault failed without a violation: %s\n' "$fault" >&2
    exit 1
  fi
  run python3 tlc_verify.py negative presentation.qnt --main="$main" --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant="$invariant" --verbosity=3
done
