#!/usr/bin/env bash
# Give checkpoints of this revision to the reader of tag v0.5.1. Both
# revisions use checkpoint version 19. This revision adds the NotRun variant
# to ToolOutcome, NestedState, and NestedEnd (`not_run` in
# `runtime.nested_calls`). This is the downgrade rule of the v0.6.0 release:
# - A session with no call that did not run after dispatch: the v0.5.1 reader
#   reads its checkpoint and its messages.
# - A session with a model call or nested call that did not run after dispatch:
#   the kernel of v0.5.1 refuses the checkpoint with an error that starts with
#   "unknown variant `NotRun`".
# - A result message whose `runtime.nested_calls` list has a call that did not
#   run: the host codec of v0.5.1 refuses the message with an error that starts
#   with "stale or invalid operation: invalid nested call list: unknown variant `not_run`".
#
# A test of this revision writes the checkpoints and messages. The script adds
# one test to a test module of the tag and runs it there. See old-reader.sh.
set -euo pipefail
source "$(dirname "$0")/old-reader.sh"
old_reader_tree v0.5.1

export V060_SESSIONS="$work/sessions"
mkdir "$V060_SESSIONS"
(cd "$root" && cargo test -p sawyer-runtime-host --lib --locked \
  a_run_with_no_not_run_call_has_the_stored_form_of_v0_5_1)
for name in plain.json messages-plain.json not-run-model.json not-run-nested.json messages-not-run-nested.json; do
  if [[ ! -s "$V060_SESSIONS/$name" ]]; then
    echo "this revision did not write $name" >&2
    exit 1
  fi
done
old_reader v051_reader.rs crates/host/src/codec_tests.rs \
  v051_reader_refuses_only_a_run_with_a_not_run_call "^not-run" -p sawyer-runtime-host
echo "the $tag reader refuses only a session with a call that did not run"
