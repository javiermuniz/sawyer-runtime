#!/usr/bin/env bash
set -euo pipefail
# The gate scripts get their shared functions from this file. The CI job
# `model-check` of .github/workflows/ci.yml runs `bash specs/check.sh <model>`
# for one model in each job of its matrix. With no argument, check.sh checks
# each model.
# Each bounded check has a deadline of 1200 seconds, but one check of the MCP
# gate has 3600 seconds. Each TLC search has a deadline of 900 seconds, and
# TLC_DEADLINE can give a different one. Keep the depth of a check. A slow check fails
# the gate with the exit code 124. The gate does not skip it.
check_lib_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

# Apalache and TLC need Java 17 or later. The gates use Java 21 from Homebrew
# if it is there.
if [[ -d /opt/homebrew/opt/openjdk@21 ]]; then
  export JAVA_HOME=/opt/homebrew/opt/openjdk@21
  export PATH="$JAVA_HOME/bin:$PATH"
fi

# Fail before the first check if a tool is absent or too old. Apalache and
# TLC start `java` from PATH and need Java 17 or later. specs/host/checker.py
# needs `hashlib.file_digest`, which is in Python 3.11 and later.
# usage: require_tools
require_tools() {
  local tool line version major
  for tool in quint java python3; do
    if ! command -v "$tool" > /dev/null; then
      echo "the model gates need $tool on PATH: see CONTRIBUTING.md" >&2
      return 1
    fi
  done
  # The first line is, for example, `openjdk version "21.0.5" 2024-10-15`.
  # Java 8 and earlier have the form `1.8.0_461`.
  line=$(java -version 2>&1 | head -n 1) || true
  version=$(sed -n 's/^[^"]*"\([^"]*\)".*$/\1/p' <<< "$line")
  major=${version%%[.+_-]*}
  if [[ "$major" == 1 ]]; then
    version=${version#1.}
    major=${version%%[.+_-]*}
  fi
  if ! [[ "$major" =~ ^[0-9]+$ ]]; then
    echo "the model gates cannot read the Java version from: $line" >&2
    return 1
  fi
  if [[ "$major" -lt 17 ]]; then
    echo "the model gates need Java 17 or later, and \`java\` on PATH is Java $major: see CONTRIBUTING.md" >&2
    return 1
  fi
  if ! python3 -c 'import sys; sys.exit(sys.version_info < (3, 11))'; then
    echo "the model gates need Python 3.11 or later, and \`python3\` on PATH is $(python3 --version 2>&1): see CONTRIBUTING.md" >&2
    return 1
  fi
}

# A search with TLC of each reachable state. `positive` must find no violation
# of the invariant. `negative` must find one: a model that cannot show the
# defect of an old rule gives no evidence.
# usage: tlc_search positive|negative <model file> <main> <init> <invariant> [quint option...]
# TLC_CONFIG names the file with the heap and the workers of TLC. The default
# is specs/host/tlc.json. The deadline of a search is 900 seconds.
# TLC_DEADLINE gives a different deadline in seconds, for a machine with few
# cores: see host/tlc_verify.py.
tlc_search() {
  local expect=$1 file=$2 main=$3 init=$4 invariant=$5
  shift 5
  python3 "$check_lib_dir/host/tlc_verify.py" "$expect" "$file" --main="$main" --backend=tlc \
    --apalache-version=0.62.4 --tlc-config="${TLC_CONFIG:-$check_lib_dir/host/tlc.json}" \
    --init="$init" --invariant="$invariant" --verbosity=3 "$@"
}

# A gate with many searches can run in parts, each part in its own CI job.
# SHARD=k/n selects part k of n parts. With no SHARD, a gate runs each unit.
# A gate that has parts calls `in_shard` one time before each unit of work,
# in the same order in each part. Unit number i, from 0, is in the part
# (i mod n) + 1. Thus each unit is in exactly one part, and the parts
# together have each unit.
# usage: SHARD_GATE=1, and then: if in_shard; then <one unit of work>; fi
SHARD=${SHARD:-1/1}
if ! [[ "$SHARD" =~ ^[1-9][0-9]*/[1-9][0-9]*$ ]] || [[ "${SHARD%/*}" -gt "${SHARD#*/}" ]]; then
  echo "SHARD must be k/n with 1 <= k <= n, and it is: $SHARD" >&2
  exit 2
fi
shard_unit=0
in_shard() {
  # A gate with parts sets SHARD_GATE. In a different gate, a part would
  # skip rows with no message.
  if [[ "$SHARD" != 1/1 && -z "${SHARD_GATE:-}" ]]; then
    echo "this gate has no parts, and SHARD is: $SHARD" >&2
    exit 2
  fi
  local mine=$(( shard_unit % ${SHARD#*/} == ${SHARD%/*} - 1 ))
  shard_unit=$((shard_unit + 1))
  [[ "$mine" -eq 1 ]]
}

# One row for each old rule of a model. A row has four fields with a tab
# between them: the name of the fault, the fixed runs that state the broken
# invariant, that invariant, and the seed of the search. The command gets the
# four fields. It runs the fixed runs, and the search that must find a
# counterexample. A file with no row fails.
# usage: tlc_fault_rows <cases.tsv> <command>
tlc_fault_rows() {
  local rows=0 name tests invariant seed
  while IFS=$'\t' read -r name tests invariant seed; do
    # Each row is one unit of work: see in_shard.
    if in_shard; then
      "$2" "$name" "$tests" "$invariant" "$seed"
      echo "counterexample: $name breaks $invariant from $seed"
    fi
    rows=$((rows+1))
  done < "$1"
  if [[ "$rows" -eq 0 ]]; then echo "no fault row was checked" >&2; exit 1; fi
}

# Copy the output of `cargo test`, and fail if no test passed. A filter that
# matches no test also exits with zero.
# usage: cargo test ... | require_tests
require_tests() { awk '{print} /^test result: ok\. [1-9][0-9]* passed;/ {ran=1} END {exit !ran}'; }

# Copy the output of `quint test`, and fail if no test passed. A wrong module
# name can exit with zero and run no test.
# usage: quint test ... | require_quint_tests
require_quint_tests() { awk '{print} /^[[:space:]]*[1-9][0-9]* passing/ {ran=1} END {exit !ran}'; }

# Fail if a witness has a total of zero in the output of `quint run
# --witnesses`. The log can have the output of many runs. The total of a
# witness is the sum of its counts in these runs. A witness with no line in
# the log also fails.
# usage: require_witnesses <log file> <witness>...
require_witnesses() {
  local log=$1 name total failed=0
  shift
  for name in "$@"; do
    # A line is, for example, `WNoWork was witnessed in 12 trace(s) out of 500 explored (2.40%)`.
    total=$(awk -v name="$name" '$1 == name && $2 == "was" && $3 == "witnessed" {sum += $5; seen = 1} END {print seen ? sum : "absent"}' "$log")
    echo "witness total: $name $total"
    if [[ "$total" == absent || "$total" -eq 0 ]]; then
      echo "the witness $name has no trace in the simulation" >&2
      failed=1
    fi
  done
  return "$failed"
}

# A Quint command for one module of a file with many modules, for example a
# file with the module of each old rule. Quint gets a copy of the file with
# only the modules that the main module needs: see one_main.py. The copy is
# beside the model, so that its imports have the same paths.
# usage: quint_one <quint command> <model file> --main=<module> [quint option...]
quint_one() {
  local command=$1 model=$2 main="" option reduced code=0
  shift 2
  for option in "$@"; do
    if [[ "$option" == --main=* ]]; then main=${option#--main=}; fi
  done
  if [[ -z "$main" ]]; then echo "quint_one: no --main option" >&2; return 2; fi
  reduced="$(dirname "$model")/.one-$main-$$.qnt"
  if python3 "$check_lib_dir/one_main.py" "$model" "$main" > "$reduced"; then
    quint "$command" "$reduced" "$@" || code=$?
  else
    code=1
  fi
  rm -f -- "$reduced"
  return "$code"
}

# A bounded check with Apalache: each state that is at most `--max-steps`
# steps from the initial state. The deadline is 1200 seconds. BOUNDED_DEADLINE
# gives one call a different deadline in seconds. Use it only for a check
# with a measured time above 1200 seconds, and keep the depth of the check.
# The result must have exit code 0 and the report of Apalache with no
# violation.
# Two gates that run at the same time must not share one Apalache server.
# If APALACHE_ENDPOINT is set, for example to `localhost:18850`, each bounded
# check uses the server at that address.
# usage: bounded_verify <model file> [quint option...]
bounded_verify() {
  if [[ -n "${APALACHE_ENDPOINT:-}" ]]; then set -- "$@" "--server-endpoint=$APALACHE_ENDPOINT"; fi
  python3 - "$@" <<'VERIFY'
import os
import signal
import subprocess
import sys

timeout_seconds = int(os.environ.get("BOUNDED_DEADLINE", "1200"))
process = subprocess.Popen(
    ["quint", "verify", *sys.argv[1:]], start_new_session=True,
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
)
try:
    output, _ = process.communicate(timeout=timeout_seconds)
    print(output, end="", flush=True)
    result = process.returncode
    # Quint can exit 0 after Apalache rejects an unsupported expression. The
    # exit code alone is not sufficient: the report of the check must be there.
    if result == 0 and not (
        "[ok] No violation found" in output and "The outcome is: NoError" in output
    ):
        print("the bounded check did not report a result with no violation", file=sys.stderr)
        result = 1
except subprocess.TimeoutExpired:
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
    print(f"the bounded check exceeded its deadline of {timeout_seconds} seconds", file=sys.stderr)
    sys.exit(124)
sys.exit(result)
VERIFY
}
