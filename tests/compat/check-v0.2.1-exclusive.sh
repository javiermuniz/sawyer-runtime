#!/usr/bin/env bash
# The exclusive nested calls of this revision and of tag v0.2.1. The stored
# form is the same in both revisions: checkpoint version 19, and no new
# field. The rule is different. The kernel of v0.2.1 suppresses an exclusive
# nested call of a parallel parent with the cause `ExclusiveNested`. The
# kernel of this revision gives that call its grant, and the call waits.
#
# The script checks both directions with real checkpoints:
# 1. A test of this revision writes a live run with a call that waits.
# 2. The kernel of v0.2.1 reads that checkpoint and takes over the run. It
#    then writes a checkpoint of a run of its own, with the old cause.
# 3. A test of this revision reads the checkpoint of v0.2.1.
#
# The script adds one test module to the library of the tag, and runs it
# there. See old-reader.sh.
set -euo pipefail
source "$(dirname "$0")/old-reader.sh"
old_reader_tree v0.2.1

export EXCLUSIVE_SESSIONS="$work/sessions"
mkdir "$EXCLUSIVE_SESSIONS"
# Run one test of tests/nested.rs of this revision. A filter that matches no
# test also exits with zero, so require the one test.
this_kernel() { # test name
  local output
  output=$(cd "$root" && cargo test --locked --test nested "$1" -- --exact --nocapture 2>&1) || {
    echo "$output" >&2
    exit 1
  }
  echo "$output" | grep -E "^test |^test result" || true
  if ! grep -q "test result: ok. 1 passed" <<< "$output"; then
    echo "the test $1 of this revision did not run" >&2
    exit 1
  fi
}

this_kernel a_waiting_exclusive_nested_call_has_the_stored_form_of_a_granted_call
if [[ ! -s "$EXCLUSIVE_SESSIONS/waiting.json" ]]; then
  echo "this revision did not write waiting.json" >&2
  exit 1
fi
old_reader v021_exclusive.rs src/lib.rs \
  v021_kernel_and_the_exclusive_nested_calls_of_a_later_revision "^waiting.json:|^refused.json:" \
  -p sawyer-runtime --features test-support
if [[ ! -s "$EXCLUSIVE_SESSIONS/refused.json" ]]; then
  echo "the $tag kernel did not write refused.json" >&2
  exit 1
fi
this_kernel a_checkpoint_with_the_cause_exclusive_nested_of_an_older_version_reads
echo "the $tag kernel takes over a run with a waiting exclusive nested call, and this revision reads the cause of $tag"
