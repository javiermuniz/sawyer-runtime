#!/usr/bin/env bash
# Check the continuation spec of Sawyer's Responses WebSocket transport.
# Run from any folder. Needs the quint CLI, and Java 21 for `quint verify`.
set -euo pipefail
cd "$(dirname "$0")"
trap 'rm -rf _apalache-out' EXIT
if [ -d /opt/homebrew/opt/openjdk@21 ]; then
  export JAVA_HOME=/opt/homebrew/opt/openjdk@21
  export PATH="$JAVA_HOME/bin:$PATH"
fi
SPEC=continuation.qnt
quint typecheck "$SPEC"

# The fixed design.
quint run "$SPEC" --main=fixed --max-samples=20000 --max-steps=30 --invariant=safe
quint verify "$SPEC" --main=fixed --max-steps=8 --invariant=safe

# `quint run` must find a violation of `invariant` in module `main`.
must_violate() {
  local main=$1 invariant=$2 log
  log=$(mktemp)
  if quint run "$SPEC" --main="$main" --max-samples=20000 --max-steps=30 --invariant="$invariant" >"$log" 2>&1; then
    cat "$log"; rm -f "$log"
    echo "missing violation: $main $invariant" >&2
    exit 1
  fi
  # A parse, type, or evaluation failure is not a counterexample.
  grep -q 'Invariant violated' "$log"
  # Retain the counterexample and its actual seed in the caller's gate log.
  # A successful exit alone would hide which execution witnessed each fault.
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
