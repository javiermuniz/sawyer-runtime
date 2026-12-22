#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
cd "$script_dir"
source ../check-lib.sh
require_tools
quint typecheck lifecycle.qnt
quint typecheck catalog.qnt
quint test lifecycle.qnt --main=mcp_lifecycle_fixed --max-samples=1 | require_quint_tests
quint test lifecycle.qnt --main=mcp_lifecycle_three --max-samples=1 | require_quint_tests
quint test catalog.qnt --main=mcp_catalog_fixed --max-samples=1 | require_quint_tests
# Reachable seeds expose sibling retirement and selected-result/drop races
# without spending every bounded step establishing two network requests.
# This check needs more than the usual 1200 seconds: 1430 s on a loaded
# 16-core machine, and more than 1200 s on a CI runner with 4 cores. The
# depth stays at 8 steps, and the deadline of this one check is 3600 seconds.
BOUNDED_DEADLINE=3600 bounded_verify lifecycle.qnt --main=mcp_lifecycle_fixed --max-steps=8 --invariant=Safe
bounded_verify lifecycle.qnt --main=mcp_lifecycle_fixed --init=initSubmitted --max-steps=6 --invariant=Safe
bounded_verify lifecycle.qnt --main=mcp_lifecycle_fixed --init=initSelected --max-steps=4 --invariant=Safe
bounded_verify lifecycle.qnt --main=mcp_lifecycle_fixed --init=initMixed --max-steps=4 --invariant=Safe
bounded_verify catalog.qnt --main=mcp_catalog_fixed --max-steps=10 --invariant=Safe
bounded_verify catalog.qnt --main=mcp_catalog_fixed --init=initPublished --max-steps=4 --invariant=Safe
for pair in lifecycle:init lifecycle:initMixed lifecycle:initSubmitted lifecycle:initSelected catalog:init catalog:initPublished; do
  model=${pair%%:*}
  initial=${pair#*:}
  quint run "$model.qnt" --main="mcp_${model}_fixed" --init="$initial" --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
done
# The step of the Rust replays: see `traceStep` in each model.
for pair in lifecycle:init lifecycle:initMixed lifecycle:initSubmitted lifecycle:initSelected catalog:init catalog:initPublished; do
  model=${pair%%:*}
  initial=${pair#*:}
  quint run "$model.qnt" --main="mcp_${model}_fixed" --init="$initial" --step=traceStep --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
done
quint run lifecycle.qnt --main=mcp_lifecycle_three --step=traceStep --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant=Safe
while read -r model fault invariant initial; do
  main="mcp_${model}_${fault}"
  quint test "$model.qnt" --main="$main" --match=counterexampleTest --max-samples=1 | require_quint_tests
  if output=$(quint run "$model.qnt" --main="$main" --init="$initial" --max-samples=20000 --max-steps=40 --seed=0x51a7 --invariant="$invariant" 2>&1); then
    echo "missing expected MCP fault: $fault" >&2
    exit 1
  fi
  if ! grep -q '^\[violation\]' <<< "$output"; then
    echo "$output" >&2
    exit 1
  fi
  echo "$output"
done < faults.tsv
