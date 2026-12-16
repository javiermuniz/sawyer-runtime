#!/usr/bin/env bash
# Give checkpoints of this revision to the reader of tag v0.2.0. Both
# revisions have the checkpoint version 19. The one new part of the stored
# form is the list of the nested calls in a result message, the metadata key
# `runtime.nested_calls`. This is the downgrade rule of the v0.2.1 release:
# - A run with no nested call: the v0.2.0 reader reads its checkpoint.
# - A run in which a tool made a nested call: the host codec of v0.2.0
#   refuses the result message of that tool, with the error
#   "unknown message metadata key: runtime.nested_calls".
#
# A test of this revision makes the two checkpoints with a real run of the
# controller. The script adds one test to a test module of the tag, and runs
# it there. See old-reader.sh.
set -euo pipefail
source "$(dirname "$0")/old-reader.sh"
old_reader_tree v0.2.0

export V021_SESSIONS="$work/sessions"
mkdir "$V021_SESSIONS"
(cd "$root" && cargo test -p sawyer-runtime-host --lib --locked \
  a_run_with_no_nested_call_has_the_stored_form_of_v0_2_0)
for name in plain.json nested.json; do
  if [[ ! -s "$V021_SESSIONS/$name" ]]; then
    echo "this revision did not write $name" >&2
    exit 1
  fi
done
old_reader v020_reader.rs crates/host/src/codec_tests.rs \
  v020_reader_refuses_only_a_run_with_a_nested_call "^nested.json:" -p sawyer-runtime-host
echo "the $tag reader refuses only a checkpoint with a list of nested calls"
