#!/usr/bin/env bash
# Check the continuation rules for the Responses WebSocket transport.
# Run from any folder. `bash specs/check.sh responses_ws` also runs it.
# Needs the quint CLI, Java 17 or later, and Python 3.11 or later.
set -euo pipefail
cd "$(dirname "$0")"
source ../check-lib.sh
require_tools
trap 'rm -rf _apalache-out' EXIT
SPEC=continuation.qnt
quint typecheck "$SPEC"

# The fixed design.
quint run "$SPEC" --main=fixed --max-samples=20000 --max-steps=30 --seed=0x51a7 --invariant=safe
bounded_verify "$SPEC" --main=fixed --max-steps=8 --invariant=safe

# `quint run` must find a violation of `invariant` in module `main`.
must_violate() {
  local main=$1 invariant=$2 log
  log=$(mktemp)
  if quint run "$SPEC" --main="$main" --max-samples=20000 --max-steps=30 --seed=0x51a7 --invariant="$invariant" >"$log" 2>&1; then
    cat "$log"; rm -f "$log"
    echo "missing violation: $main $invariant" >&2
    exit 1
  fi
  # A parse, type, or evaluation failure is not a counterexample.
  grep -q 'Invariant violated' "$log"
  # Keep the counterexample in the gate log.
  cat "$log"
  rm -f "$log"
}

# The model is not vacuous: the fixed design continues, recovers, and
# completes more than one response.
for witness in neverContinues neverRecovers neverReadsTwoResponses; do
  must_violate fixed "$witness"
done

# The old designs keep their counterexamples.
must_violate oldReuse acceptedIsOwn
must_violate oldReuse toolsOnce
must_violate oldRetry sendsBounded
