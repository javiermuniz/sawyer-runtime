#!/usr/bin/env bash
# The gate for nested.qnt. `bash specs/check.sh nested` runs it.
#
# Apalache is too slow for this model, because the model holds the complete
# round of scheduling.qnt. TLC searches each state that is at most a fixed
# number of steps from `init` and from each seed. For each old rule, TLC must
# find a counterexample: a model that cannot show the defect proves nothing.
set -euo pipefail
cd "$(dirname "$0")"
source ../check-lib.sh
require_tools
model=nested.qnt
seeds=(Parents Running Sibling Waiting Exclusive Detached Closing NestedUnknown Alone Beside Approval)
export TLC_CONFIG=$PWD/tlc.json
here=$(pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# A search from `init`, and from each seed, with the samples of each gate run.
samples() { # model file, main, quint option...
  local file=$1 main=$2
  shift 2
  quint run "$file" --main="$main" "$@" --max-steps=40 --seed=0x51a7 --invariant=Safe
}

python3 nested_gen.py --check
quint typecheck "$model"
# The old rules: one module for each fault constant.
quint typecheck nested_faults.qnt
# Each fixed run, and each seed test: real actions reach each seed.
quint test "$model" --main=nested_fixed --max-samples=1 | require_quint_tests
samples "$model" nested_fixed --max-samples=10000
for seed in "${seeds[@]}"; do
  samples "$model" nested_fixed --init="init$seed" --max-samples=10000
done
# One small model file for each TLC search. See nested_gen.py.
python3 nested_gen.py --bounded "$work"
cd "$work"
tlc_search positive nested_bounded.qnt nested_bounded boundedInit Safe --step=boundedStep
for seed in "${seeds[@]}"; do
  tlc_search positive nested_bounded.qnt nested_bounded "bounded$seed" Safe --step=boundedStep
done
# One row for each old rule: the fixed runs state the broken invariant, and
# TLC finds a counterexample for that invariant from the seed.
fault() { # name, fixed runs, invariant, seed
  quint_one test "$here/nested_faults.qnt" --main="nested_$1" --max-samples=1 --match="$2" | require_quint_tests
  tlc_search negative "nested_bounded_$1.qnt" "nested_bounded_$1" "bounded$4" "$3" --step=boundedStep
}
tlc_fault_rows "$here/nested_cases.tsv" fault
cd "$here"
quint test nested_trace.qnt --main=nested_trace --match="refine_.*Test" --max-samples=1 | require_quint_tests
samples nested_trace.qnt nested_trace --init=traceInit --step=traceStep --max-samples=20000
samples nested_trace.qnt nested_trace --init=traceInit --step=exclusiveStep --max-samples=20000
