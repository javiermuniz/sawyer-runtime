#!/usr/bin/env bash
set -euo pipefail
# A selected model is used by the CI matrix; no argument checks the whole area.
# Each proof has a hard deadline. Keep its depth; a slow proof fails the gate
# with 124 instead of silently skipping it.
check_lib_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)

# A search with TLC of each reachable state. `positive` must find no violation
# of the invariant. `negative` must find one: a model that cannot show the
# defect of an old rule proves nothing.
# usage: tlc_search positive|negative <model file> <main> <init> <invariant> [quint option...]
# TLC_CONFIG names the file with the heap and the workers of TLC. The default
# is specs/host/tlc.json.
tlc_search() {
  local expect=$1 file=$2 main=$3 init=$4 invariant=$5
  shift 5
  python3 "$check_lib_dir/host/tlc_verify.py" "$expect" "$file" --main="$main" --backend=tlc \
    --apalache-version=0.62.4 --tlc-config="${TLC_CONFIG:-$check_lib_dir/host/tlc.json}" \
    --init="$init" --invariant="$invariant" --verbosity=3 "$@"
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
    "$2" "$name" "$tests" "$invariant" "$seed"
    echo "counterexample: $name breaks $invariant from $seed"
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

bounded_verify() {
  python3 - "$@" <<'VERIFY'
import os
import signal
import subprocess
import sys

timeout_seconds = 1200
process = subprocess.Popen(
    ["quint", "verify", *sys.argv[1:]], start_new_session=True,
    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
)
try:
    output, _ = process.communicate(timeout=timeout_seconds)
    print(output, end="", flush=True)
    result = process.returncode
    # Quint can exit 0 after Apalache rejects an unsupported expression. Require
    # an actual successful proof, never infer it from the command status alone.
    if result == 0 and not (
        "[ok] No violation found" in output and "The outcome is: NoError" in output
    ):
        print("bounded verification did not report a successful proof", file=sys.stderr)
        result = 1
except subprocess.TimeoutExpired:
    os.killpg(process.pid, signal.SIGTERM)
    try:
        process.wait(timeout=5)
    except subprocess.TimeoutExpired:
        os.killpg(process.pid, signal.SIGKILL)
        process.wait()
    print(f"bounded verification timed out after {timeout_seconds} seconds", file=sys.stderr)
    sys.exit(124)
sys.exit(result)
VERIFY
}
