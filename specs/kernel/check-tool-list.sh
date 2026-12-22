#!/usr/bin/env bash
# The gate for tool_list.qnt. `bash specs/check.sh tool_list` runs it.
#
# The model holds the complete round of scheduling.qnt and the nested calls
# of nested.qnt, so Apalache is too slow for it. TLC searches each state that
# is at most a fixed number of steps from `init` and from each seed. For each
# old rule, TLC must find a counterexample: a model that cannot show the
# defect proves nothing.
set -euo pipefail
cd "$(dirname "$0")"
source ../check-lib.sh
require_tools
SHARD_GATE=1
model=tool_list.qnt
seeds=(Queued Script Reduced Limited Paired)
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

python3 tool_list_gen.py --check
python3 nested_gen.py --check
quint typecheck "$model"
# The old rules: one module for each fault.
quint typecheck tool_list_faults.qnt
# The gate has these units of work for SHARD: see in_shard in check-lib.sh.
# The first unit has the fixed runs and the random simulations. Each search
# from an initial state is one unit, and each row of tool_list_cases.tsv is
# one unit. Each part does the checks above and writes the model files.
if in_shard; then
  # Each fixed run, and each seed test: real actions reach each seed.
  quint test "$model" --main=tool_list_fixed --max-samples=1 | require_quint_tests
  samples "$model" tool_list_fixed --max-samples=10000
  for seed in "${seeds[@]}"; do
    samples "$model" tool_list_fixed --init="init$seed" --max-samples=10000
  done
  quint test tool_list_trace.qnt --main=tool_list_trace --match="refine_.*Test" --max-samples=1 | require_quint_tests
  samples tool_list_trace.qnt tool_list_trace --init=traceInit --step=traceStep --max-samples=5000
fi
# One small model file for each TLC search. See tool_list_gen.py.
python3 tool_list_gen.py --bounded "$work"
cd "$work"
if in_shard; then
  tlc_search positive tool_list_bounded.qnt tool_list_bounded boundedInit Safe --step=boundedStep
fi
for seed in "${seeds[@]}"; do
  if in_shard; then
    # The file name has the seed in lowercase. Bash 3.2 of macOS has no `${seed,,}`.
    lower=$(tr '[:upper:]' '[:lower:]' <<< "$seed")
    tlc_search positive "tool_list_bounded_$lower.qnt" "tool_list_bounded_$lower" "bounded$seed" Safe --step=boundedStep
  fi
done
# One row for each old rule: the fixed runs state the broken invariant, and
# TLC finds a counterexample for that invariant from the seed.
fault() { # name, fixed runs, invariant, seed
  quint_one test "$here/tool_list_faults.qnt" --main="tool_list_$1" --max-samples=1 --match="$2" | require_quint_tests
  tlc_search negative "tool_list_bounded_$1.qnt" "tool_list_bounded_$1" "bounded$4" "$3" --step=boundedStep
}
tlc_fault_rows "$here/tool_list_cases.tsv" fault
cd "$here"
