#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
cd "$script_dir"
source ../check-lib.sh
require_tools
log_command() { printf 'COMMAND:'; printf ' %q' "$@"; printf '\n'; }
run() { log_command "$@"; "$@" < /dev/null; }
run_bounded() { log_command quint verify "$@"; bounded_verify "$@"; }
run python3 checker.py
run python3 generate_trace.py --check
run quint typecheck presentation_trace.qnt
run quint typecheck presentation.qnt
run quint test presentation.qnt --main=host_presentation_fixed --max-samples=1 | require_quint_tests
witnesses=(WSequentialEnd WParallelEnd WUncertainFlush WFailedFlush WActiveResumeEnd WSuccessorEnd WNoWork)
witness_log=$(mktemp)
trap 'rm -f "$witness_log"' EXIT
for initial in init initParallel initSequential initResume initUnpaired; do
  run quint run presentation.qnt --main=host_presentation_fixed --init="$initial" --max-samples=100000 --max-steps=40 --seed=0x51a7 --invariant=Safe --witnesses "${witnesses[@]}" | tee -a "$witness_log"
done
# One initial state can have a count of zero for a witness. The total of each
# witness in the five simulations must not be zero: see README.md.
require_witnesses "$witness_log" "${witnesses[@]}"
: > "$witness_log"
run quint run presentation.qnt --main=host_presentation_fixed --step=completionStep --max-samples=5000 --max-steps=40 --seed=0x51a7 --invariant=Safe --witnesses WSequentialEnd WParallelEnd | tee -a "$witness_log"
# This simulation is in the gate for the complete rounds, so it must have both ends.
require_witnesses "$witness_log" WSequentialEnd WParallelEnd
faults_run=0
while read -r fault invariant; do
  faults_run=$((faults_run + 1))
  main="host_presentation_${fault}"
  run quint test presentation.qnt --main="$main" '--match=.*[Cc]ounterexampleTest' --max-samples=1 | require_quint_tests
  run quint run presentation.qnt --main="$main" --max-samples=5000 --max-steps=40 --seed=0x51a7 --invariant=MonitorAndOffers
  log_command quint run presentation.qnt --main="$main" --max-samples=5000 --max-steps=40 --seed=0x51a7 --invariant="$invariant"
  if output=$(quint run presentation.qnt --main="$main" --max-samples=5000 --max-steps=40 --seed=0x51a7 --invariant="$invariant" < /dev/null 2>&1); then
    printf '%s\n' "$output"
    printf 'Missing expected fault: %s\n' "$fault" >&2
    exit 1
  fi
  printf '%s\n' "$output"
  if ! [[ "$output" == *'[violation]'* ]]; then
    printf 'Fault command failed without a violation: %s\n' "$fault" >&2
    exit 1
  fi
done < faults.tsv
if [[ "$faults_run" -eq 0 ]]; then
  printf 'No fault rows were checked\n' >&2
  exit 1
fi
# TLC exhausts the finite monitor model; the output-list oracle runs above.
log_command quint verify presentation.qnt --main=host_presentation_bounded --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant=Safe --verbosity=3
python3 tlc_verify.py positive presentation.qnt --main=host_presentation_bounded --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant=Safe --verbosity=3
log_command quint verify presentation.qnt --main=host_presentation_tlc_negative --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant=NoUncertainStart --verbosity=3
python3 tlc_verify.py negative presentation.qnt --main=host_presentation_tlc_negative --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant=NoUncertainStart --verbosity=3
# Same state graph with the derived observation projected out. The retained
# v8 audit compares this distinct-state count with the recording-on TLC run.
log_command quint verify presentation.qnt --main=host_presentation_projected --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant=Safe --verbosity=3
python3 tlc_verify.py positive presentation.qnt --main=host_presentation_projected --backend=tlc --apalache-version=0.62.4 --tlc-config=tlc.json --init=init --invariant=Safe --verbosity=3
run_bounded presentation.qnt --main=host_presentation_projected --init=init --max-steps=8 --invariant=Safe
# Counter rollback is a separate projection from the three-call output graph.
run bash check-rounds.sh
