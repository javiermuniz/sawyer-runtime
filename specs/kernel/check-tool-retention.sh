#!/usr/bin/env bash
set -euo pipefail
script_dir=$(cd "$(dirname "$0")" && pwd)
cd "$script_dir/../.."
source specs/check-lib.sh
require_tools
source_file=specs/kernel/tool_retention.qnt
log_command() { printf 'COMMAND:'; printf ' %q' "$@"; printf '\n'; }
run() { log_command "$@"; "$@" < /dev/null; }
run quint typecheck "$source_file"
run quint test "$source_file" --main=tool_retention_fixed '--match=.*Test' --max-samples=1 | require_quint_tests
for initial in init initClosed initUnpaired initMixed initStructural; do
  depth=4
  if [[ "$initial" == init ]]; then depth=8; fi
  log_command quint verify "$source_file" --main=tool_retention_fixed --init="$initial" --max-steps="$depth" --invariant=Safe
  bounded_verify "$source_file" --main=tool_retention_fixed --init="$initial" --max-steps="$depth" --invariant=Safe
  run quint run "$source_file" --main=tool_retention_fixed --init="$initial" --invariant=Safe --max-samples=20000 --max-steps=40 --seed=0x51a7
done
while read -r fault initial invariant; do
  run quint test "$source_file" --main="tool_retention_$fault" --match="${fault}Witness" --max-samples=1 | require_quint_tests
  log_command quint run "$source_file" --main="tool_retention_$fault" --init="$initial" --invariant="$invariant" --max-samples=20000 --max-steps=40 --seed=0x51a7
  if output=$(quint run "$source_file" --main="tool_retention_$fault" --init="$initial" --invariant="$invariant" --max-samples=20000 --max-steps=40 --seed=0x51a7 < /dev/null 2>&1); then
    printf '%s\nMissing expected fault: %s\n' "$output" "$fault" >&2
    exit 1
  fi
  printf '%s\n' "$output"
  if ! [[ "$output" == *'[violation]'* ]]; then
    printf 'Fault command failed without a violation: %s\n' "$fault" >&2
    exit 1
  fi
done <<'FAULTS'
early init RemovedOnlyAtSafeBoundary
unpaired initUnpaired UnpairedRetained
uncertain initStructural UnsettledRetained
partial initStructural WholeRounds
owner initClosed RemovedOnlyAtSafeBoundary
legacy_rule init EligibleGroupsCollected
message_loss initClosed PairedMessagesRetained
reopen_skip init EligibleGroupsCollected
clean_write initClosed ReopenWritesExactlyWhenNeeded
skip_write initClosed ReopenWritesExactlyWhenNeeded
FAULTS
run python3 specs/host/tlc_verify.py positive "$source_file" --main=tool_retention_fixed --backend=tlc --apalache-version=0.62.4 --tlc-config=specs/host/tlc.json --init=init --invariant=Safe --verbosity=3
run python3 specs/host/tlc_verify.py negative "$source_file" --main=tool_retention_early --backend=tlc --apalache-version=0.62.4 --tlc-config=specs/host/tlc.json --init=init --invariant=RemovedOnlyAtSafeBoundary --verbosity=3

# Structural safety superset, not native trace initial states.
run python3 specs/host/tlc_verify.py positive "$source_file" --main=tool_retention_fixed --backend=tlc --apalache-version=0.62.4 --tlc-config=specs/host/tlc.json --init=initStructural --invariant=Safe --verbosity=3
